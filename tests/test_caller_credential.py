"""Over HTTP a request runs on its own credential; the host's stored login serves only one without any."""

import asyncio
import contextlib
import socket
import time

import httpx
import pytest
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport

from keboola_mcp_server import auth_login
from keboola_mcp_server.auth_login import Introspection, ProjectAccess, ScopedToken, TokenSet
from keboola_mcp_server.cli import create_http_app
from keboola_mcp_server.config import Config
from keboola_mcp_server.scope import SessionScope, resolve_scope_key

STACK = 'https://connection.test.keboola.com'
HOST = 'kbc_at_host'
CALLER = 'kbc_at_caller'


class _Connection:
    """Records the credential of every call the server makes."""

    def __init__(self) -> None:
        self.sent: list[str] = []
        self.subjects: list[str] = []
        self.refresh_attempts = 0
        self.refresh_failure: int | None = None

    def carried(self, token: str) -> bool:
        return any(token in headers for headers in self.sent)


@pytest.fixture
def connection(monkeypatch: pytest.MonkeyPatch) -> _Connection:
    calls = _Connection()
    real = httpx.AsyncHTTPTransport.handle_async_request

    async def _handle(transport, request: httpx.Request) -> httpx.Response:
        if request.url.host == '127.0.0.1':
            return await real(transport, request)
        if request.url.path.endswith('/refresh'):
            calls.refresh_attempts += 1
            if calls.refresh_failure is None:
                raise httpx.ConnectError('internal detail')
            return httpx.Response(calls.refresh_failure, json={'error': 'internal detail'})
        headers = ('Authorization', 'X-StorageApi-Token', 'X-Subject-Token')
        calls.sent.append(' '.join(request.headers.get(name, '') for name in headers))
        if request.url.path.endswith('/tokens/verify'):
            return httpx.Response(200, json={'owner': {'id': 18}, 'admin': {'role': 'admin'}})
        return httpx.Response(200, json=[] if request.method == 'GET' else {})

    async def _stored_access_token(_url, **_kwargs) -> str:
        return HOST

    def _stored_tokens(_url, **_kwargs) -> TokenSet:
        return TokenSet(
            access_token=HOST, refresh_token='r', expires_at=time.time() + 3600, project_ids=[99], read_only=True
        )

    async def _introspect(_url, *, subject_token, **_kwargs) -> Introspection:
        calls.subjects.append(subject_token)
        return Introspection(user_email='a@b.c', user_id=1, user_name='A', projects=[ProjectAccess(id=18)])

    async def _exchange(_url, *, subject_token, project_ids, read_only) -> ScopedToken:
        calls.subjects.append(subject_token)
        return ScopedToken(
            access_token=f'kbc_at_scoped_of_{subject_token}',
            expires_at=time.time() + 3600,
            project_ids=project_ids,
            read_only=read_only,
        )

    monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
    monkeypatch.setattr(httpx.AsyncHTTPTransport, 'handle_async_request', _handle)
    for module in ('mcp', 'tools.project'):
        monkeypatch.setattr(f'keboola_mcp_server.{module}.get_access_token', _stored_access_token)
        monkeypatch.setattr(f'keboola_mcp_server.{module}.load_tokens', _stored_tokens)
        monkeypatch.setattr(f'keboola_mcp_server.{module}.introspect_token', _introspect)
        monkeypatch.setattr(f'keboola_mcp_server.{module}.exchange_scoped_token', _exchange)
    return calls


@contextlib.asynccontextmanager
async def _serve(**config):
    """The HTTP server as `run_server` wires it; yields its base URL."""
    import uvicorn

    _, app = create_http_app(Config(storage_api_url=STACK, **config), stateless_http=True)
    tools = await _.list_tools(run_middleware=False)
    app.state.mcp_tools_input_schema = {tool.name: tool.parameters for tool in tools}
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(app, host='127.0.0.1', port=port, log_level='warning'))
    task = asyncio.create_task(server.serve())
    try:
        for _attempt in range(100):
            if server.started:
                break
            await asyncio.sleep(0.05)
        yield f'http://127.0.0.1:{port}'
    finally:
        server.should_exit = True
        await asyncio.wait_for(task, 10)


@pytest.mark.parametrize(
    'server_config', [{}, {'storage_token': 'kbc_at_configured'}], ids=['stored_login', 'configured_token']
)
@pytest.mark.parametrize(
    ('tool', 'arguments'),
    [
        ('get_buckets', {}),
        ('get_accessible_projects', {}),
        ('set_project_scope', {'project_ids': [18]}),
    ],
)
@pytest.mark.asyncio
async def test_a_call_with_its_own_token_carries_only_that_one(connection, server_config, tool, arguments) -> None:
    async with _serve(**server_config) as url:
        headers = {'Authorization': f'Bearer {CALLER}', 'X-KBC-ProjectId': '18'}
        async with Client(StreamableHttpTransport(f'{url}/mcp', headers=headers)) as client:
            connection.sent.clear()
            result = await client.call_tool_mcp(tool, arguments)

    assert not result.is_error, result.content[0].text
    assert connection.carried(CALLER)
    assert not connection.carried(HOST)
    assert not connection.carried('kbc_at_configured')
    assert set(connection.subjects) <= {CALLER}


@pytest.mark.asyncio
async def test_the_projects_chosen_at_login_do_not_apply_to_a_caller_with_its_own_token(connection) -> None:
    headers = {'Authorization': f'Bearer {CALLER}'}
    async with _serve() as url, Client(StreamableHttpTransport(f'{url}/mcp', headers=headers)) as client:
        result = await client.call_tool_mcp('get_buckets', {})

    # The login of the host chose a project; this caller has not chosen any yet.
    assert result.is_error
    assert 'no scope has been confirmed' in result.content[0].text
    assert set(connection.subjects) == {CALLER}
    assert not connection.carried(HOST)


@pytest.mark.asyncio
async def test_a_call_without_a_credential_runs_on_the_stored_login(connection) -> None:
    async with _serve() as url, Client(f'{url}/mcp') as client:
        result = await client.call_tool_mcp('get_buckets', {})

    assert not result.is_error, result.content[0].text
    assert connection.carried(HOST)


@pytest.mark.parametrize(
    'headers', [{'Authorization': 'Basic abc'}, {'X-Bearer-Token': 'other'}], ids=['other_scheme', 'bearer_header']
)
@pytest.mark.asyncio
async def test_a_call_with_another_kind_of_credential_never_gets_the_stored_login(connection, headers) -> None:
    async with _serve() as url, Client(StreamableHttpTransport(f'{url}/mcp', headers=headers)) as client:
        await client.call_tool_mcp('get_buckets', {})

    assert not connection.carried(HOST)


@pytest.mark.parametrize(('headers', 'expected'), [({'Authorization': f'Bearer {CALLER}'}, CALLER), ({}, HOST)])
@pytest.mark.asyncio
async def test_the_preview_route_follows_the_same_rule(connection, headers, expected) -> None:
    body = {'toolName': 'update_config', 'toolParams': {'component_id': 'c', 'configuration_id': '1'}}
    async with _serve() as url, httpx.AsyncClient() as client:
        await client.post(f'{url}/preview/configuration', json=body, headers=headers)

    assert connection.carried(expected)
    assert not connection.carried(CALLER if expected == HOST else HOST)


@pytest.mark.parametrize('server_config', [{}, {'storage_token': '18-configured'}], ids=['login', 'legacy_configured'])
@pytest.mark.parametrize(
    'own_token', [[('X-StorageApi-Token', '18-caller')], []], ids=['beside_a_legacy_token', 'alone']
)
@pytest.mark.parametrize(
    ('tool', 'arguments'), [('get_accessible_projects', {}), ('set_project_scope', {'project_ids': [18]})]
)
@pytest.mark.asyncio
async def test_the_scope_tools_never_read_the_login_for_a_caller_with_a_credential(
    connection, server_config, own_token, tool, arguments
) -> None:
    headers = dict([*own_token, ('X-Bearer-Token', CALLER), ('X-KBC-ProjectId', '18')])
    async with _serve(**server_config) as url, Client(StreamableHttpTransport(f'{url}/mcp', headers=headers)) as client:
        connection.sent.clear()
        connection.subjects.clear()
        result = await client.call_tool_mcp(tool, arguments)

    assert not connection.carried(HOST)
    # A bearer token alone is a usable credential only beside a configured Legacy Storage token.
    if own_token or server_config:
        assert not result.is_error, result.content[0].text
        assert set(connection.subjects) == {CALLER}
    else:
        assert result.is_error
        assert connection.subjects == []


@pytest.mark.parametrize(
    ('headers', 'expected'),
    [
        ([('X-Storage-Token', ''), ('X-StorageApi-Token', '18-caller')], '18-caller'),
        ([('X-StorageApi-Token', '18-caller'), ('X-StorageApi-Token', '')], '18-caller'),
        ([('Authorization', ''), ('Authorization', f'Bearer {CALLER}')], CALLER),
        ([('X-StorageApi-Token', '')], '18-configured'),
    ],
    ids=['other_spelling', 'repeated', 'authorization', 'configured_token_kept'],
)
@pytest.mark.asyncio
async def test_an_empty_header_hides_nothing(connection, headers, expected) -> None:
    body = {'toolName': 'update_config', 'toolParams': {'component_id': 'c', 'configuration_id': '1'}}
    async with _serve(storage_token='18-configured') as url, httpx.AsyncClient() as client:
        await client.post(f'{url}/preview/configuration', json=body, headers=headers)

    assert connection.carried(expected)
    assert not connection.carried(HOST)


_FIRST = {'Authorization': 'Bearer kbc_at_first'}
_SECOND = {'Authorization': 'Bearer kbc_at_second'}
_STORAGE_HEADER = {'X-StorageApi-Token': 'kbc_at_first'}


@pytest.mark.parametrize(
    ('issued_to', 'resent_by', 'accepted'),
    [
        ({}, {}, True),
        (_FIRST, _FIRST, True),
        ({}, _FIRST, False),
        (_FIRST, _SECOND, False),
        (_FIRST, {}, False),
        ({}, {'Authorization': 'Basic abc'}, False),
        ({}, _STORAGE_HEADER, False),
        (_STORAGE_HEADER, _STORAGE_HEADER | {'X-Bearer-Token': 'other'}, False),
    ],
    ids=[
        'login_to_login',
        'same_caller',
        'login_to_caller',
        'another_caller',
        'caller_to_login',
        'login_to_basic',
        'login_to_storage_header',
        'another_bearer_header',
    ],
)
@pytest.mark.asyncio
async def test_a_scope_token_serves_only_the_credential_it_was_issued_to(
    connection, monkeypatch, issued_to, resent_by, accepted
) -> None:
    host_token = [HOST]

    async def _rotating_access_token(_url, **_kwargs) -> str:
        return host_token[0]

    for module in ('mcp', 'tools.project'):
        monkeypatch.setattr(f'keboola_mcp_server.{module}.get_access_token', _rotating_access_token)

    async with _serve() as url:
        async with Client(StreamableHttpTransport(f'{url}/mcp', headers=issued_to)) as client:
            scoped = await client.call_tool_mcp('set_project_scope', {'project_ids': [18, 19]})
        assert not scoped.is_error, scoped.content[0].text
        # The login rotates its token between the two calls.
        host_token[0] = f'{HOST}_rotated'
        async with Client(StreamableHttpTransport(f'{url}/mcp', headers=resent_by)) as client:
            connection.sent.clear()
            result = await client.call_tool_mcp(
                'get_buckets', {'scope_token': scoped.structured_content['scope_token']}
            )

    if accepted:
        assert not result.is_error, result.content[0].text
        assert connection.carried('kbc_at_scoped_of_')
    else:
        assert result.is_error
        assert 'cannot be read' in result.content[0].text
        assert not connection.carried('kbc_at_scoped_of_')


@pytest.mark.asyncio
async def test_a_caller_whose_credential_the_server_cannot_use_creates_no_project(connection, monkeypatch) -> None:
    # A host without a login, where nothing else stands in the way of provisioning.
    monkeypatch.setattr('keboola_mcp_server.tools.project.load_tokens', lambda _url, **_kwargs: None)
    headers = {'Authorization': 'Basic abc'}
    async with _serve() as url, Client(StreamableHttpTransport(f'{url}/mcp', headers=headers)) as client:
        result = await client.call_tool_mcp('create_project', {})

    assert result.is_error
    assert 'cannot use' in result.content[0].text
    assert connection.sent == []


@pytest.mark.parametrize(
    ('refresh_failure', 'message'),
    [(None, 'could not be refreshed'), (401, 'has expired')],
    ids=['connection_unreachable', 'refresh_rejected'],
)
@pytest.mark.asyncio
async def test_the_preview_route_answers_503_when_the_login_cannot_be_refreshed(
    connection, monkeypatch, tmp_path, refresh_failure, message
) -> None:
    # The stored login and its refresh are the real ones, over a store of this test.
    monkeypatch.setattr(auth_login, '_CREDENTIALS_PATH', tmp_path / 'credentials.json')
    monkeypatch.setattr('keboola_mcp_server.mcp.get_access_token', auth_login.get_access_token)
    monkeypatch.setattr('keboola_mcp_server.mcp.load_tokens', auth_login.load_tokens)
    auth_login.save_tokens(STACK, TokenSet(access_token=HOST, refresh_token='r', expires_at=time.time() - 60))
    connection.refresh_failure = refresh_failure

    body = {'toolName': 'update_config', 'toolParams': {'component_id': 'c', 'configuration_id': '1'}}
    async with _serve() as url, httpx.AsyncClient() as client:
        connection.refresh_attempts = 0
        response = await client.post(f'{url}/preview/configuration', json=body)

    assert connection.refresh_attempts == 1
    assert response.status_code == 503
    assert message in response.json()['message']
    assert 'internal detail' not in response.text
    assert connection.sent == []


@pytest.mark.asyncio
async def test_a_local_http_server_reads_no_unbound_scope_token(connection) -> None:
    # What a server on the stdio transport, which has no presented credential to bind to, would issue.
    unbound = SessionScope(project_ids=[18], confirmed=True, scoped_token='kbc_at_scoped').to_token(
        resolve_scope_key(Config())
    )
    async with _serve() as url, Client(f'{url}/mcp') as client:
        connection.sent.clear()
        result = await client.call_tool_mcp('get_buckets', {'scope_token': unbound})

    assert result.is_error
    assert 'cannot be read' in result.content[0].text
    assert not connection.carried('kbc_at_scoped')
