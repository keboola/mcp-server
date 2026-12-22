"""Over HTTP a request runs on its own credential; the host's stored login serves only one without any."""

import asyncio
import contextlib
import socket
import time

import httpx
import pytest
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport

from keboola_mcp_server.auth_login import Introspection, ProjectAccess, ScopedToken, TokenSet
from keboola_mcp_server.cli import create_http_app
from keboola_mcp_server.config import Config

STACK = 'https://connection.test.keboola.com'
HOST = 'kbc_at_host'
CALLER = 'kbc_at_caller'


class _Connection:
    """Records the credential of every call the server makes."""

    def __init__(self) -> None:
        self.sent: list[str] = []
        self.subjects: list[str] = []

    def carried(self, token: str) -> bool:
        return any(token in headers for headers in self.sent)


@pytest.fixture
def connection(monkeypatch: pytest.MonkeyPatch) -> _Connection:
    calls = _Connection()
    real = httpx.AsyncHTTPTransport.handle_async_request

    async def _handle(transport, request: httpx.Request) -> httpx.Response:
        if request.url.host == '127.0.0.1':
            return await real(transport, request)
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
