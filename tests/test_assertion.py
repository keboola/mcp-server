"""The assertion of the caller's credential: the exchange, its lifetime, and what leaves this server.

`_FakeStack` answers at the HTTP transport, so every client of the process is seen, whatever built it.
"""

import asyncio
import dataclasses
import json
import time
from contextvars import ContextVar
from dataclasses import dataclass, field
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, Mock

import httpx
import pytest
from fastmcp import Client, Context
from mcp.server.auth.middleware.bearer_auth import AuthenticatedUser
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.testclient import TestClient

from keboola_mcp_server import cli
from keboola_mcp_server.auth_login import Introspection, ProjectAccess, ScopedToken
from keboola_mcp_server.clients import assertion as assertion_module
from keboola_mcp_server.clients.assertion import (
    STORAGE_CONFIG_CREATE_SCOPE,
    STORAGE_WORKSPACE_CREATE_SCOPE,
    AssertionBroker,
    AssertionExchangeError,
    AssertionExchanger,
    AssertionGrant,
    AssertionRefusedError,
)
from keboola_mcp_server.clients.client import KeboolaClient
from keboola_mcp_server.config import Config, ServerRuntimeInfo, assertion_enabled
from keboola_mcp_server.mcp import (
    SEMANTIC_TOOL_NAMES,
    ServerState,
    SessionStateMiddleware,
    is_read_only_tool,
    is_semantic_tool,
)
from keboola_mcp_server.multiproject import MultiProjectMiddleware
from keboola_mcp_server.oauth import ProxyAccessToken, forwarded_address
from keboola_mcp_server.preview import preview_config_diff
from keboola_mcp_server.scope import (
    ReadOnlyTokenCache,
    SessionScope,
    ensure_read_only_token,
    exchange_grant,
)
from keboola_mcp_server.server import create_server
from keboola_mcp_server.session_store.kai_scope import KaiScope
from keboola_mcp_server.workspace import WorkspaceManager, _SnowflakeWorkspace

STACK = 'https://connection.test.keboola.com'
EXCHANGE_URL = f'{STACK}/manage/internal/auth-bridge/assertions/exchange'
PAT = 'kbc_pat_caller-secret'
SESSION = 'kbc_at_session-secret'
SCOPED = 'kbc_at_scoped-secret'
STORAGE_TOKEN = '123-456-storage-secret'
SA_JWT = 'sa.jwt.value'


@dataclass
class _FakeStack:
    project_id: int = 123
    expires_in: int = 300
    refuse_with: httpx.Response | None = None
    role: str = 'admin'
    user_id: str = '42'
    has_models: bool = False
    requests: list[httpx.Request] = field(default_factory=list)
    issued: list[tuple[str, int, str]] = field(default_factory=list)
    """(credential, project, assertion)"""

    async def handle(self, request: httpx.Request) -> httpx.Response:
        await request.aread()
        self.requests.append(request)
        url = str(request.url)
        if url == EXCHANGE_URL:
            if self.refuse_with is not None:
                return self.refuse_with
            credential = request.headers['X-Subject-Token'].removeprefix('Bearer ')
            project_id = json.loads(request.content).get('projectId', self.project_id)
            token = f'kbc_txn_{len(self.issued)}'
            self.issued.append((credential, project_id, token))
            return httpx.Response(
                200,
                json={
                    'access_token': token,
                    'expires_in': self.expires_in,
                    'projectId': project_id,
                    'userId': self.user_id,
                },
            )
        if self.has_models and request.url.host.startswith('metastore.'):
            return httpx.Response(200, json={'data': [{'type': 'semantic-model', 'id': 'model-1'}]})
        if url.endswith('/tokens/verify'):
            return httpx.Response(
                200, json={'owner': {'id': self.project_id, 'features': []}, 'admin': {'role': self.role}}
            )
        if '/dev-branches/456' in url and request.method == 'GET':
            return httpx.Response(200, json={'id': 456, 'isDefault': False})
        return httpx.Response(200, json=[] if request.method == 'GET' else {})

    @property
    def downstream(self) -> list[httpx.Request]:
        return [r for r in self.requests if str(r.url) != EXCHANGE_URL]


@pytest.fixture
def stack(monkeypatch: pytest.MonkeyPatch) -> _FakeStack:
    fake = _FakeStack()

    async def _handle(_transport: httpx.AsyncHTTPTransport, request: httpx.Request) -> httpx.Response:
        return await fake.handle(request)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, 'handle_async_request', _handle)
    return fake


@pytest.fixture
def sa_token_path(monkeypatch: pytest.MonkeyPatch, tmp_path) -> str:
    path = tmp_path / 'sa-token'
    path.write_text(SA_JWT)
    monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', str(path))
    return str(path)


@pytest.fixture
def switch_on(monkeypatch: pytest.MonkeyPatch, sa_token_path: str) -> None:
    monkeypatch.setenv('KEBOOLA_MCP_ASSERTION_ENABLED', 'true')


def _broker(sa_token_path: str, client_ip: str | None = None) -> AssertionBroker:
    return AssertionBroker(
        AssertionExchanger(storage_api_url=STACK, kubernetes_token_path=sa_token_path), client_ip=client_ip
    )


async def _client(broker: AssertionBroker, credential: str, project_id: int | None = 123, **kwargs) -> KeboolaClient:
    return await KeboolaClient.create(
        storage_api_url=STACK,
        storage_token=credential,
        project_id=project_id,
        headers={'X-KBC-ProjectId': str(project_id)} if project_id else {},
        assertion=AssertionGrant(broker, credential=credential),
        **kwargs,
    )


def _assert_no_credential(requests: list[httpx.Request], *credentials: str) -> None:
    assert requests
    for request in requests:
        sent = f'{request.url} {list(request.headers.items())} {request.content!r}'
        for credential in credentials:
            assert credential not in sent, str(request.url)


def _assert_carries_assertion(request: httpx.Request) -> None:
    assert request.headers['Authorization'].startswith('Bearer kbc_txn_'), str(request.url)
    assert request.headers['X-KBC-ProjectId'] == '123'
    assert request.headers['X-Kubernetes-Authorization'] == f'Bearer {SA_JWT}'
    assert 'X-StorageAPI-Token' not in request.headers


class TestExchange:
    @pytest.mark.parametrize(
        ('project_id', 'client_ip', 'expected_body'),
        [
            (123, '203.0.113.7', {'purpose': 'mcpServer', 'projectId': 123}),
            (None, None, {'purpose': 'mcpServer'}),
        ],
    )
    @pytest.mark.asyncio
    async def test_request(self, stack, sa_token_path, project_id, client_ip, expected_body) -> None:
        assertion = await _broker(sa_token_path, client_ip).get(PAT, project_id)

        (request,) = stack.requests
        assert str(request.url) == EXCHANGE_URL
        assert request.headers['X-Subject-Token'] == f'Bearer {PAT}'
        assert request.headers['X-Kubernetes-Authorization'] == f'Bearer {SA_JWT}'
        assert request.headers.get('X-KBC-Client-Ip') == client_ip
        assert json.loads(request.content) == expected_body
        assert (assertion.token, assertion.project_id) == ('kbc_txn_0', 123)
        assert 'kbc_txn_' not in repr(assertion)

    @pytest.mark.parametrize(
        ('answer', 'status', 'message'),
        [
            (httpx.Response(401, json={'code': 'manage.authBridge.authenticationFailed'}), 401, 'sign in again'),
            # This server's identity was refused before any code was set.
            (httpx.Response(401, json={'error': 'Unauthorized'}), 401, r'\(status 401\)\.$'),
            (httpx.Response(401, json={'code': 'manage.assertion.caller'}), 401, r'\(status 401\)\.$'),
            (httpx.Response(403, text='nope'), 403, 'status 403'),
            (httpx.Response(400, json={'code': 'manage.assertion.projectRequired'}), 400, 'set_project_scope'),
            (httpx.Response(500), 502, 'status 500'),
            (httpx.Response(302, headers={'Location': 'https://elsewhere.example'}), 502, 'status 302'),
            (httpx.Response(200, json={'access_token': PAT, 'expires_in': 300, 'projectId': 123}), 502, 'unusable'),
            (httpx.Response(200, json={'access_token': 'kbc_txn_x', 'expires_in': 300, 'projectId': 9}), 502, 'unus'),
            (httpx.Response(200, json={'access_token': 'kbc_txn_x', 'expires_in': 0, 'projectId': 123}), 502, 'unus'),
            (httpx.Response(200, text='<html>'), 502, 'unusable'),
        ],
    )
    @pytest.mark.asyncio
    async def test_refusal_sends_nothing_downstream(self, stack, sa_token_path, answer, status, message) -> None:
        stack.refuse_with = answer
        client = await _client(_broker(sa_token_path), PAT)

        with pytest.raises(AssertionExchangeError, match=message) as err:
            await client.storage_client.verify_token()

        assert err.value.status_code == status
        assert PAT not in str(err.value)
        assert stack.downstream == []

    @pytest.mark.asyncio
    async def test_renews_an_assertion_that_is_about_to_expire(self, stack, sa_token_path, monkeypatch) -> None:
        client = await _client(_broker(sa_token_path), PAT)
        await client.jobs_queue_client.get('jobs')
        await client.jobs_queue_client.get('jobs')

        later = time.monotonic() + stack.expires_in - assertion_module.RENEW_BEFORE_EXPIRY_SECONDS
        monkeypatch.setattr(assertion_module.time, 'monotonic', lambda: later)
        await client.jobs_queue_client.get('jobs')

        sent = [r.headers['Authorization'] for r in stack.downstream]
        assert sent == ['Bearer kbc_txn_0', 'Bearer kbc_txn_0', 'Bearer kbc_txn_1']

    @pytest.mark.asyncio
    async def test_one_exchange_per_request_and_none_shared_between_requests(self, stack, sa_token_path) -> None:
        exchanger = AssertionExchanger(storage_api_url=STACK, kubernetes_token_path=sa_token_path)
        first, second = AssertionBroker(exchanger), AssertionBroker(exchanger)
        clients = [await _client(first, PAT), await _client(second, 'kbc_pat_other-secret')]

        await asyncio.gather(*(c.storage_client.verify_token() for c in clients for _ in range(3)))

        assert sorted(credential for credential, _, _ in stack.issued) == sorted(['kbc_pat_other-secret', PAT])
        by_assertion = {token: credential for credential, _, token in stack.issued}
        used = [by_assertion[r.headers['Authorization'].removeprefix('Bearer ')] for r in stack.downstream]
        assert sorted(used) == sorted(['kbc_pat_other-secret'] * 3 + [PAT] * 3)

    @pytest.mark.asyncio
    async def test_cookies_of_one_caller_are_not_sent_for_another(self, stack, sa_token_path) -> None:
        stack.refuse_with = httpx.Response(401, headers={'Set-Cookie': 'session=first-caller; Path=/'})
        exchanger = AssertionExchanger(storage_api_url=STACK, kubernetes_token_path=sa_token_path)
        for credential in (PAT, 'kbc_pat_other-secret'):
            with pytest.raises(AssertionExchangeError):
                await exchanger.exchange(credential=credential, project_id=123, client_ip=None)

        assert 'Cookie' not in stack.requests[1].headers


class TestNothingButTheAssertionGoesDownstream:
    @pytest.mark.parametrize('credential', [PAT, STORAGE_TOKEN])
    @pytest.mark.asyncio
    async def test_every_client(self, stack, switch_on, sa_token_path, credential) -> None:
        project_id = None if credential == STORAGE_TOKEN else 123
        client = await _client(
            _broker(sa_token_path), credential, project_id, own_stack_storage_api_url=STACK, branch_id='456'
        )
        service_clients = [
            client.storage_client,
            client.writable_storage_client,
            client.jobs_queue_client,
            client.ai_service_client,
            client.data_science_client,
            client.scheduler_client,
            client.stream_client,
            client.sync_actions_client,
            client.metastore_client,
        ]
        for service_client in service_clients:
            raw = service_client.raw_client
            await raw.get('probe')
            await raw.get_text('probe')
            await raw.post('probe', data={})
            await raw.put('probe', data={})
            await raw.patch('probe', data={})
            await raw.delete('probe')
        query_client = await _SnowflakeWorkspace(1, 'schema', client)._create_qs_client()
        await query_client.raw_client.get('probe')
        await (await client.with_branch_id(None)).storage_client.verify_token()

        hosts = {r.url.host.split('.')[0] for r in stack.downstream}
        assert hosts >= {'connection', 'queue', 'ai', 'data-science', 'scheduler', 'stream', 'sync-actions'}
        assert hosts >= {'metastore', 'query'}
        _assert_no_credential(stack.downstream, credential)
        for request in stack.downstream:
            _assert_carries_assertion(request)
            assert 'X-KBC-Service-Scope' not in request.headers
        assert [c for c, _, _ in stack.issued] == [credential]

    @pytest.mark.asyncio
    async def test_workspace_provisioning_names_one_right_per_request(self, stack, switch_on, sa_token_path) -> None:
        client = await _client(_broker(sa_token_path), PAT, own_stack_storage_api_url=STACK)
        manager = WorkspaceManager(client=client, kubernetes_token_path=sa_token_path)

        for scope in (STORAGE_CONFIG_CREATE_SCOPE, STORAGE_WORKSPACE_CREATE_SCOPE):
            provisioning = await manager._provisioning_storage_client(scope)
            await provisioning.raw_client.post('probe', data={})

        assert [r.headers['X-KBC-Service-Scope'] for r in stack.downstream] == [
            'storage:config:create',
            'storage:workspace:create',
        ]
        _assert_no_credential(stack.downstream, PAT)
        for request in stack.downstream:
            _assert_carries_assertion(request)

    @pytest.mark.asyncio
    async def test_fanned_out_project_reuses_the_broker(self, stack, switch_on, sa_token_path) -> None:
        server_state = ServerState(config=Config(storage_api_url=STACK), runtime_info=ServerRuntimeInfo('stdio'))
        broker = _broker(sa_token_path)

        client = await MultiProjectMiddleware.client_for_project(
            server_state, STACK, PAT, 123, False, assertion=AssertionGrant(broker, credential=PAT)
        )
        await client.storage_client.verify_token()

        _assert_no_credential(stack.downstream, PAT)

    @pytest.mark.asyncio
    async def test_tool_calls_and_listing_through_the_middleware(self, stack, switch_on) -> None:
        server = create_server(
            Config(storage_api_url=STACK, storage_token=PAT, project_id='123'),
            runtime_info=ServerRuntimeInfo(transport='stdio'),
        )

        async with Client(server) as mcp_client:
            await mcp_client.list_tools()
            await mcp_client.call_tool('get_buckets', {})

        paths = [r.url.path for r in stack.downstream]
        assert any(path.endswith('/buckets') for path in paths)
        assert any(path.endswith('/events') for path in paths), 'the tool call event'
        assert [r for r in stack.downstream if r.url.host.startswith('metastore.')]
        # One for the listing and one for the tool call: a request never uses another request's assertion.
        assert [credential for credential, _, _ in stack.issued] == [PAT, PAT]
        # Connection's own auth endpoints are where the credential was issued and refuse assertions.
        services = [r for r in stack.downstream if not r.url.path.startswith('/v1/auth/')]
        _assert_no_credential(services, PAT)
        for request in services:
            if not request.url.host.startswith('encryption.'):
                _assert_carries_assertion(request)


def _scope(*project_ids: int, read_only: bool, scoped: bool) -> SessionScope:
    return SessionScope(
        project_ids=list(project_ids),
        read_only=read_only,
        confirmed=True,
        scoped_token=SCOPED if scoped else None,
        scoped_expires_at=time.time() + 3600 if scoped else None,
    )


def _server(**config):
    return create_server(
        Config(storage_api_url=STACK, **{'storage_token': PAT, 'project_id': '123', **config}),
        runtime_info=ServerRuntimeInfo(transport='stdio'),
    )


def _use_scope(monkeypatch: pytest.MonkeyPatch, scope: SessionScope) -> None:
    """Makes `on_request` find `scope` the way it finds one carried by the caller."""
    monkeypatch.setattr(SessionStateMiddleware, '_read_scope_from_request', classmethod(lambda *_: scope))


def _mint(monkeypatch: pytest.MonkeyPatch, *, succeeds: bool, parent: str = PAT) -> None:
    async def _exchange_scoped_token(url, *, subject_token, project_ids, read_only):
        assert (subject_token, read_only) == (parent, True)
        if not succeeds:
            raise RuntimeError('refused')
        return ScopedToken(
            access_token=SCOPED, expires_at=time.time() + 3600, project_ids=project_ids, read_only=read_only
        )

    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', _exchange_scoped_token)


def _services(stack: _FakeStack) -> list[httpx.Request]:
    """Requests to anything but Connection's auth endpoints and the unauthenticated encryption service."""
    return [
        r
        for r in stack.downstream
        if not r.url.path.startswith('/v1/auth/') and not r.url.host.startswith('encryption.')
    ]


def _assert_only_assertions_of(stack: _FakeStack, credential: str) -> set[str]:
    """Every service request carries an assertion of `credential` for its project. Returns the projects."""
    issued = {token: (subject, project) for subject, project, token in stack.issued}
    requests = _services(stack)
    assert requests
    for request in requests:
        subject, project = issued[request.headers['Authorization'].removeprefix('Bearer ')]
        assert subject == credential, str(request.url)
        assert request.headers['X-KBC-ProjectId'] == str(project)
    _assert_no_credential(requests, PAT, SCOPED)
    return {r.headers['X-KBC-ProjectId'] for r in requests}


PREVIEW = {
    'toolName': 'update_config',
    'toolParams': {
        'component_id': 'keboola.ex-x',
        'configuration_id': '1',
        'change_description': 'x',
        'description': 'y',
    },
}


async def _preview_app(config: Config) -> Starlette:
    app = Starlette(exception_handlers=cli._exception_handlers)
    app.state.server_state = ServerState(config=config, runtime_info=ServerRuntimeInfo(transport='stdio'))
    tools = await create_server(config, runtime_info=app.state.server_state.runtime_info).list_tools(
        run_middleware=False
    )
    app.state.mcp_tools_input_schema = {tool.name: tool.parameters for tool in tools}
    app.state.mcp_read_only_tools = {tool.name for tool in tools if is_read_only_tool(tool)}
    app.state.mcp_semantic_tools = {tool.name for tool in tools if is_semantic_tool(tool)}
    app.add_route('/preview/configuration', preview_config_diff, methods=['POST'])
    return app


class TestEntryPoints:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('scoped', 'mint_succeeds', 'subject'),
        [(True, False, SCOPED), (False, True, SCOPED), (False, False, None)],
        ids=['scoped_token', 'restored_without_token_minted', 'restored_without_token_mint_fails'],
    )
    async def test_read_only_scope_of_a_session(
        self, stack, switch_on, monkeypatch, scoped, mint_succeeds, subject
    ) -> None:
        _use_scope(monkeypatch, _scope(123, read_only=True, scoped=scoped))
        _mint(monkeypatch, succeeds=mint_succeeds)

        async with Client(_server()) as mcp_client:
            await mcp_client.list_tools()
            result = await mcp_client.call_tool_mcp('get_buckets', {})

        if subject:
            assert not result.isError
            _assert_only_assertions_of(stack, subject)
        else:
            assert result.isError
            assert 'read-only' in result.content[0].text
            assert stack.requests == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('tool', 'arguments', 'read_only', 'projects'),
        [
            ('get_buckets', {}, True, {'123', '124'}),
            ('get_buckets', {'project_ids': [124]}, True, {'123', '124'}),
            (
                'update_descriptions',
                {'updates': [{'item_id': 'in.c-bucket', 'description': 'x'}], 'project_id': '124'},
                False,
                {'123', '124'},
            ),
        ],
        ids=['fan_out', 'one_other_project', 'write_to_another_project'],
    )
    async def test_multi_project_calls(
        self, stack, switch_on, monkeypatch, tool, arguments, read_only, projects
    ) -> None:
        _use_scope(monkeypatch, _scope(123, 124, read_only=read_only, scoped=True))

        async with Client(_server()) as mcp_client:
            await mcp_client.call_tool_mcp(tool, arguments)

        assert _assert_only_assertions_of(stack, SCOPED) == projects

    @pytest.mark.asyncio
    @pytest.mark.parametrize('refusal', ['exchange_401', 'unbounded_read_only_scope'])
    async def test_listing_tools_survives_a_refusal(self, stack, switch_on, monkeypatch, refusal) -> None:
        if refusal == 'exchange_401':
            stack.refuse_with = httpx.Response(401)
        else:
            _use_scope(monkeypatch, _scope(123, read_only=True, scoped=False))
            _mint(monkeypatch, succeeds=False)

        async with Client(_server()) as mcp_client:
            tools = await mcp_client.list_tools()

        assert tools
        assert stack.downstream == []

    @pytest.mark.asyncio
    async def test_read_only_role_of_the_assertion_refuses_a_write_tool(self, stack, switch_on) -> None:
        stack.role = 'readOnly'

        async with Client(_server()) as mcp_client:
            result = await mcp_client.call_tool_mcp(
                'run_sync_action', {'action_name': 'a', 'component_id': 'keboola.ex-x', 'configuration_id': '1'}
            )

        assert result.isError
        assert 'requires write permissions' in result.content[0].text
        assert not [r for r in stack.requests if r.url.host.startswith('sync-actions.')]

    @pytest.mark.asyncio
    async def test_oauth_url_is_refused_before_a_token_is_asked_for(self, stack, switch_on) -> None:
        async with Client(_server()) as mcp_client:
            result = await mcp_client.call_tool_mcp(
                'create_oauth_url', {'component_id': 'keboola.ex-gmail', 'config_id': '42'}
            )

        assert result.isError
        assert 'Keboola UI' in result.content[0].text
        assert not [r for r in stack.requests if r.url.path.endswith('/tokens') or 'external' in r.url.host]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('storage_token', 'subject'),
        [(PAT, PAT), (STORAGE_TOKEN, 'oauth-bearer-secret')],
        ids=['programmatic_wins', 'bearer_next_to_a_storage_token'],
    )
    async def test_one_credential_when_two_are_supplied(self, stack, switch_on, storage_token, subject) -> None:
        async with Client(_server(storage_token=storage_token, bearer_token='oauth-bearer-secret')) as mcp_client:
            await mcp_client.call_tool_mcp('get_buckets', {})

        assert {credential for credential, _, _ in stack.issued} == {subject}
        _assert_no_credential(_services(stack), storage_token, 'oauth-bearer-secret')

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('mint_succeeds', 'exchange_status'), [(True, 200), (False, 200), (True, 401)], ids=['ok', 'no_token', '401']
    )
    async def test_preview_of_a_read_only_session(
        self, stack, switch_on, monkeypatch, mint_succeeds, exchange_status
    ) -> None:
        if exchange_status != 200:
            stack.refuse_with = httpx.Response(exchange_status)
        scope = _scope(123, read_only=True, scoped=False)
        monkeypatch.setattr(SessionStateMiddleware, '_read_persisted_oauth_scope', classmethod(lambda *_: scope))
        _mint(monkeypatch, succeeds=mint_succeeds)
        config = Config(storage_api_url=STACK, storage_token=PAT, project_id='123')
        app = await _preview_app(config)
        with TestClient(app, raise_server_exceptions=False) as http:
            response = http.post('/preview/configuration', json=PREVIEW)

        if exchange_status != 200:
            assert response.status_code == exchange_status
            assert stack.downstream == []
        elif mint_succeeds:
            _assert_only_assertions_of(stack, SCOPED)
        else:
            assert response.status_code == 403
            assert stack.requests == []


def _kai(monkeypatch: pytest.MonkeyPatch, *, stored: KaiScope | None, introspected: int = 123) -> None:
    """A deployed Kai session: a Kai scope store holding `stored`, or failing when it is None."""
    store = AsyncMock()
    if stored is None:
        store.get.side_effect = RuntimeError('database is down')
    else:
        store.get.return_value = stored
    monkeypatch.setattr('keboola_mcp_server.server.PostgresKaiScopeStore', lambda *_: store)
    introspection = Introspection(
        user_id=42, user_email=None, user_name=None, projects=[ProjectAccess(id=introspected)]
    )
    monkeypatch.setattr('keboola_mcp_server.mcp.introspect_token', AsyncMock(return_value=introspection))
    monkeypatch.setattr('keboola_mcp_server.tools.project.introspect_token', AsyncMock(return_value=introspection))


# Kai sends a session token; introspection refuses a personal access token.
KAI = {'conversation_id': 'conv-1', 'postgres_dsn': 'postgresql://unused', 'storage_token': SESSION}


class TestScopeAndExchangeBounds:
    @pytest.mark.asyncio
    @pytest.mark.parametrize('failure', ['lookup_fails', 'project_lost'])
    async def test_unreadable_kai_scope_sends_nothing(self, stack, switch_on, monkeypatch, failure) -> None:
        stored = None if failure == 'lookup_fails' else KaiScope(project_ids=[99], read_only=True, confirmed=True)
        _kai(monkeypatch, stored=stored)

        async with Client(_server(**KAI)) as mcp_client:
            assert await mcp_client.list_tools()
            result = await mcp_client.call_tool_mcp(
                'update_descriptions', {'updates': [{'item_id': 'in.c-bucket', 'description': 'x'}]}
            )

        assert result.isError
        assert 'could not be read' in result.content[0].text
        assert stack.requests == []

    @pytest.mark.asyncio
    @pytest.mark.parametrize('mint_succeeds', [True, False])
    async def test_listing_of_a_read_only_kai_conversation(self, stack, switch_on, monkeypatch, mint_succeeds) -> None:
        stack.has_models = True
        _kai(monkeypatch, stored=KaiScope(project_ids=[123], read_only=True, confirmed=True))
        _mint(monkeypatch, succeeds=mint_succeeds, parent=SESSION)

        async with Client(_server(**KAI)) as mcp_client:
            names = {tool.name for tool in await mcp_client.list_tools()}

        assert names & SEMANTIC_TOOL_NAMES
        assert 'update_descriptions' not in names
        assert {credential for credential, _, _ in stack.issued} == ({SCOPED} if mint_succeeds else set())

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('stored_read_only', 'user_id', 'write_refusal', 'read_subject'),
        [
            (None, '42', None, PAT),
            (True, '42', 'scoped read-only', SCOPED),
            (True, '', 'personal access token', PAT),
        ],
        ids=['no_stored_scope', 'stored_read_only', 'person_unknown'],
    )
    async def test_personal_access_token_in_a_kai_conversation(
        self, stack, switch_on, monkeypatch, stored_read_only, user_id, write_refusal, read_subject
    ) -> None:
        stack.user_id = user_id
        store = AsyncMock()
        store.get.return_value = (
            None if stored_read_only is None else KaiScope(project_ids=[123], read_only=True, confirmed=True)
        )
        monkeypatch.setattr('keboola_mcp_server.server.PostgresKaiScopeStore', lambda *_: store)
        request = httpx.Request('GET', STACK)
        monkeypatch.setattr(
            'keboola_mcp_server.mcp.introspect_token',
            AsyncMock(
                side_effect=httpx.HTTPStatusError(
                    'refused', request=request, response=httpx.Response(403, request=request)
                )
            ),
        )
        _mint(monkeypatch, succeeds=True)

        async with Client(_server(**{**KAI, 'storage_token': PAT})) as mcp_client:
            names = {tool.name for tool in await mcp_client.list_tools()}
            write = await mcp_client.call_tool_mcp(
                'update_descriptions', {'updates': [{'item_id': 'in.c-bucket', 'description': 'x'}]}
            )
            written = [r for r in stack.downstream if '/metadata' in r.url.path]
            stack.requests.clear()
            read = await mcp_client.call_tool_mcp('get_buckets', {})

        assert ('update_descriptions' in names) is (write_refusal is None)
        assert bool(written) is (write_refusal is None), write.content[0].text
        if write_refusal:
            assert write_refusal in write.content[0].text
        assert not read.isError, read.content[0].text
        _assert_only_assertions_of(stack, read_subject)
        _assert_no_credential(_services(stack), PAT)
        if user_id:
            store.get.assert_awaited_with('conv-1', 42)

    @pytest.mark.asyncio
    async def test_expired_credential(self, stack, switch_on) -> None:
        stack.refuse_with = httpx.Response(401, json={'code': 'manage.authBridge.authenticationFailed'})

        async with Client(_server()) as mcp_client:
            names = {tool.name for tool in await mcp_client.list_tools()}
            result = await mcp_client.call_tool_mcp('get_buckets', {})

        # An expired credential is not a project without models.
        assert names & SEMANTIC_TOOL_NAMES
        assert result.isError
        assert 'has expired' in result.content[0].text

    @pytest.mark.asyncio
    async def test_waiting_requests_share_one_failed_exchange(self, stack, sa_token_path, monkeypatch) -> None:
        monkeypatch.setattr(assertion_module, 'RETRY_DELAYS_SECONDS', (0, 0))
        sent = []

        async def _fail(request: httpx.Request) -> httpx.Response:
            sent.append(request)
            await asyncio.sleep(0)
            raise httpx.ConnectError('down', request=request)

        stack.handle = _fail
        broker = _broker(sa_token_path)

        results = await asyncio.gather(*(broker.get(PAT, 123) for _ in range(3)), return_exceptions=True)

        assert [type(r) for r in results] == [AssertionExchangeError] * 3
        assert len(sent) == 3
        # A later request tries again.
        with pytest.raises(AssertionExchangeError):
            await broker.get(PAT, 123)
        assert len(sent) == 6

    @pytest.mark.asyncio
    async def test_project_listing_of_a_read_only_scope_only_verifies_with_the_parent(
        self, stack, switch_on, monkeypatch
    ) -> None:
        _use_scope(monkeypatch, _scope(123, read_only=True, scoped=True))
        introspection = Introspection(
            user_id=42, user_email=None, user_name=None, projects=[ProjectAccess(id=123), ProjectAccess(id=124)]
        )
        monkeypatch.setattr('keboola_mcp_server.tools.project.introspect_token', AsyncMock(return_value=introspection))

        async with Client(_server()) as mcp_client:
            result = await mcp_client.call_tool_mcp('get_accessible_projects', {})

        assert not result.isError
        issued = {token: credential for credential, _, token in stack.issued}
        with_parent = [r for r in _services(stack) if issued[r.headers['Authorization'].removeprefix('Bearer ')] == PAT]
        assert {r.headers['X-KBC-ProjectId'] for r in with_parent} == {'123', '124'}
        assert all(r.method == 'GET' and r.url.path.endswith('/tokens/verify') for r in with_parent)

    @pytest.mark.asyncio
    async def test_concurrent_callers_of_one_server_never_share_an_assertion(
        self, stack, switch_on, monkeypatch
    ) -> None:
        caller: ContextVar[str] = ContextVar('caller')

        async def _credential_of_the_caller(cls, config, *, refresh=True):
            return dataclasses.replace(config, storage_token=caller.get())

        monkeypatch.setattr(SessionStateMiddleware, '_maybe_use_stored_session', classmethod(_credential_of_the_caller))
        server = _server()

        async def _call(credential: str) -> None:
            caller.set(credential)
            async with Client(server) as mcp_client:
                for _ in range(3):
                    assert not (await mcp_client.call_tool_mcp('get_buckets', {})).isError

        await asyncio.gather(_call(PAT), _call('kbc_pat_other-secret'))

        issued = {token: credential for credential, _, token in stack.issued}
        assert set(issued.values()) == {PAT, 'kbc_pat_other-secret'}
        _assert_no_credential(_services(stack), PAT, 'kbc_pat_other-secret')
        # One assertion serves one request of one caller: a tool call reads buckets with the caller's own.
        used = [
            issued[r.headers['Authorization'].removeprefix('Bearer ')]
            for r in _services(stack)
            if r.url.path.endswith('/buckets')
        ]
        assert sorted(used) == sorted([PAT] * 3 + ['kbc_pat_other-secret'] * 3)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('header', 'status'), [('999', 403), ('123', 200), (None, 200)])
    async def test_preview_stays_in_the_scope(self, stack, switch_on, monkeypatch, header, status) -> None:
        scope = _scope(123, read_only=False, scoped=False)
        monkeypatch.setattr(SessionStateMiddleware, '_read_persisted_oauth_scope', classmethod(lambda *_: scope))
        app = await _preview_app(Config(storage_api_url=STACK, storage_token=PAT))

        with TestClient(app, raise_server_exceptions=False) as http:
            response = http.post(
                '/preview/configuration', json=PREVIEW, headers={'X-KBC-ProjectId': header} if header else {}
            )

        if status == 403:
            assert response.status_code == 403
            assert stack.requests == []
        else:
            assert {project for _, project, _ in stack.issued} == {123}

    @pytest.mark.asyncio
    async def test_preview_of_an_unreadable_kai_scope_is_refused(self, stack, switch_on, monkeypatch) -> None:
        _kai(monkeypatch, stored=None)
        app = await _preview_app(Config(storage_api_url=STACK, project_id='123', **KAI))
        app.state.server_state = ServerState(
            config=app.state.server_state.config,
            runtime_info=ServerRuntimeInfo(transport='stdio'),
            kai_scope_store=AsyncMock(get=AsyncMock(side_effect=RuntimeError('database is down'))),
        )

        with TestClient(app) as http:
            response = http.post('/preview/configuration', json=PREVIEW)

        assert response.status_code == 403
        assert stack.requests == []

    @pytest.mark.asyncio
    async def test_a_writable_token_never_bounds_a_read_only_scope(self, stack, sa_token_path, monkeypatch) -> None:
        async def _writable(url, *, subject_token, project_ids, read_only):
            return type('T', (), {'access_token': SCOPED, 'expires_at': 1.0, 'read_only': False})()

        monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', _writable)
        scope = await ensure_read_only_token(
            SessionScope(project_ids=[123], read_only=True), parent_token=PAT, storage_api_url=STACK
        )

        assert scope.scoped_token is None
        assert exchange_grant(_broker(sa_token_path), scope, parent_token=PAT).refusal

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('error', 'attempts'),
        [(httpx.ConnectTimeout, 3), (httpx.RemoteProtocolError, 3), (httpx.ReadTimeout, 1)],
    )
    async def test_exchange_retries_only_a_failed_or_dropped_connection(
        self, stack, sa_token_path, monkeypatch, error, attempts
    ) -> None:
        monkeypatch.setattr(assertion_module, 'RETRY_DELAYS_SECONDS', (0, 0))
        sent = []

        async def _fail(request: httpx.Request) -> httpx.Response:
            sent.append(request)
            raise error('down', request=request)

        stack.handle = _fail

        with pytest.raises(AssertionExchangeError):
            await _broker(sa_token_path).get(PAT, 123)

        assert len(sent) == attempts

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('assertions', 'cancel_fails'), [(True, False), (True, True), (False, False)])
    async def test_failed_poll_cancels_the_query_only_with_assertions(self, assertions, cancel_fails) -> None:
        workspace = _SnowflakeWorkspace(1, 'schema', Mock(spec=KeboolaClient, uses_assertions=assertions))
        query_client = AsyncMock()
        query_client.submit_job.return_value = 'job-1'
        query_client.get_job_status.side_effect = AssertionExchangeError('renewal failed', status_code=502)
        if cancel_fails:
            query_client.cancel_job.side_effect = AssertionExchangeError('still down', status_code=502)
        workspace._qsclient = query_client

        with pytest.raises(AssertionExchangeError, match='renewal failed'):
            await workspace.execute_query('SELECT 1')

        assert [c.args[0] for c in query_client.cancel_job.await_args_list] == (['job-1'] if assertions else [])

    @pytest.mark.asyncio
    @pytest.mark.parametrize('failure', ['connection_error', 502, 503, 504])
    async def test_exchange_is_repeated_after_a_transient_failure(
        self, stack, sa_token_path, monkeypatch, failure
    ) -> None:
        monkeypatch.setattr(assertion_module, 'RETRY_DELAYS_SECONDS', (0, 0))
        handle = stack.handle
        left = [failure]

        async def _fail_once(request: httpx.Request) -> httpx.Response:
            if left:
                if left.pop() == 'connection_error':
                    raise httpx.ConnectError('down', request=request)
                return httpx.Response(failure)
            return await handle(request)

        stack.handle = _fail_once

        assert (await _broker(sa_token_path).get(PAT, 123)).token == 'kbc_txn_0'


class TestSubject:
    @pytest.mark.parametrize(
        ('scope', 'expected'),
        [
            (None, PAT),
            (SessionScope(project_ids=[123]), PAT),
            (SessionScope(project_ids=[123], scoped_token=SCOPED), SCOPED),
            (SessionScope(project_ids=[123], scoped_token=SCOPED, read_only=True), SCOPED),
            (SessionScope(project_ids=[123], read_only=True), None),
        ],
    )
    def test_the_writable_parent_never_stands_for_a_read_only_scope(self, sa_token_path, scope, expected) -> None:
        grant = exchange_grant(_broker(sa_token_path), scope, parent_token=f'Bearer {PAT}')

        assert grant.credential == expected
        assert (grant.refusal is None) == (expected is not None)

    @pytest.mark.parametrize(('minted', 'expected'), [(True, SCOPED), (False, None)])
    @pytest.mark.asyncio
    async def test_read_only_scope_without_token(self, stack, sa_token_path, monkeypatch, minted, expected) -> None:
        async def _exchange_scoped_token(url, *, subject_token, project_ids, read_only):
            assert (subject_token, read_only) == (PAT, True)
            if not minted:
                raise RuntimeError('refused')
            return type('T', (), {'access_token': SCOPED, 'expires_at': time.time() + 3600, 'read_only': True})()

        monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', _exchange_scoped_token)
        scope = await ensure_read_only_token(
            SessionScope(project_ids=[123], read_only=True), parent_token=PAT, storage_api_url=STACK
        )
        broker = _broker(sa_token_path)
        grant = exchange_grant(broker, scope, parent_token=PAT)
        client = await KeboolaClient.create(storage_api_url=STACK, storage_token=PAT, assertion=grant)

        if expected:
            await client.jobs_queue_client.get('jobs')
            assert [c for c, _, _ in stack.issued] == [expected]
        else:
            with pytest.raises(AssertionRefusedError, match='read-only'):
                await client.jobs_queue_client.get('jobs')
            assert stack.requests == []


def _counting_mint(
    monkeypatch: pytest.MonkeyPatch, *, status: int = 200, lifetime: int = 3600, attempts: list | None = None
) -> list[str]:
    """Fakes the token exchange, answering `status`. Returns the tokens it issued; `attempts` collects the projects
    of every call."""
    minted: list[str] = []

    async def _exchange_scoped_token(url, *, subject_token, project_ids, read_only):
        assert read_only is True
        if attempts is not None:
            attempts.append(project_ids)
        await asyncio.sleep(0)
        if status != 200:
            request = httpx.Request('POST', url)
            httpx.Response(status, request=request).raise_for_status()
        minted.append(f'kbc_at_minted-{len(minted)}')
        return ScopedToken(
            access_token=minted[-1], expires_at=time.time() + lifetime, project_ids=project_ids, read_only=True
        )

    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', _exchange_scoped_token)
    return minted


def _kai_store(monkeypatch: pytest.MonkeyPatch, project_ids: list[int]) -> AsyncMock:
    """A Kai conversation with a stored read-only scope; the store is returned to change the scope."""
    _kai(monkeypatch, stored=None)
    store = AsyncMock()
    store.get.return_value = KaiScope(project_ids=project_ids, read_only=True, confirmed=True)
    monkeypatch.setattr('keboola_mcp_server.server.PostgresKaiScopeStore', lambda *_: store)
    introspection = Introspection(
        user_id=42, user_email=None, user_name=None, projects=[ProjectAccess(id=123), ProjectAccess(id=124)]
    )
    monkeypatch.setattr('keboola_mcp_server.mcp.introspect_token', AsyncMock(return_value=introspection))
    return store


class TestReadOnlyTokenReuse:
    @pytest.mark.asyncio
    async def test_a_kai_conversation_mints_once_per_scope(self, stack, switch_on, monkeypatch) -> None:
        store = _kai_store(monkeypatch, [123])
        minted = _counting_mint(monkeypatch)

        def _stored(project_ids: list[int], read_only: bool) -> None:
            store.get.return_value = KaiScope(project_ids=project_ids, read_only=read_only, confirmed=True)

        async with Client(_server(**KAI)) as mcp_client:

            async def _read() -> None:
                stack.requests.clear()
                result = await mcp_client.call_tool_mcp('get_buckets', {})
                assert not result.isError, result.content[0].text

            await asyncio.gather(*(mcp_client.call_tool_mcp('get_buckets', {}) for _ in range(5)))
            for _ in range(25):
                await mcp_client.list_tools()
                await _read()
            assert len(minted) == 1
            _assert_only_assertions_of(stack, minted[0])

            _stored([123, 124], True)
            await _read()
            await _read()
            assert len(minted) == 2
            _assert_only_assertions_of(stack, minted[1])

            _stored([123, 124], False)
            await _read()
            _assert_only_assertions_of(stack, SESSION)
            _stored([123, 124], True)
            await _read()
            assert len(minted) == 3
            _assert_only_assertions_of(stack, minted[2])

    @pytest.mark.asyncio
    async def test_waiting_calls_share_a_failed_mint(self, monkeypatch) -> None:
        attempts: list[list[int]] = []
        _counting_mint(monkeypatch, status=500, attempts=attempts)
        cache = ReadOnlyTokenCache()

        async def _ensure(project_id: int) -> None:
            scope = SessionScope(project_ids=[project_id], read_only=True)
            bounded = await ensure_read_only_token(
                scope, parent_token=SESSION, storage_api_url=STACK, cache=cache, conversation_id='conv-1'
            )
            assert bounded is scope

        await asyncio.gather(*(_ensure(123) for _ in range(5)))
        assert attempts == [[123]]
        # A call that did not wait for the failed mint tries again.
        await _ensure(123)
        assert attempts == [[123], [123]]
        # The failure answers only calls for the projects it was minted for.
        await asyncio.gather(_ensure(123), _ensure(124))
        assert attempts[2:] == [[123], [124]]

    @pytest.mark.parametrize(
        ('answer', 'mints'),
        [
            ({'code': 'manage.authBridge.authenticationFailed'}, 2),
            # This server's identity was refused, not the token.
            ({'code': 'manage.assertion.caller'}, 1),
            ({'error': 'Unauthorized'}, 1),
        ],
    )
    @pytest.mark.asyncio
    async def test_only_a_refused_token_is_minted_again(self, stack, switch_on, monkeypatch, answer, mints) -> None:
        _kai_store(monkeypatch, [123])
        minted = _counting_mint(monkeypatch)

        async with Client(_server(**KAI)) as mcp_client:
            await mcp_client.call_tool_mcp('get_buckets', {})
            stack.refuse_with = httpx.Response(401, json=answer)
            refused = await mcp_client.call_tool_mcp('get_buckets', {})
            stack.refuse_with = None
            stack.requests.clear()
            answered = await mcp_client.call_tool_mcp('get_buckets', {})

        assert refused.isError
        assert not answered.isError, answered.content[0].text
        assert len(minted) == mints
        _assert_only_assertions_of(stack, minted[-1])

    @pytest.mark.parametrize('project_ids', [[123], [123, 124]])
    @pytest.mark.asyncio
    async def test_the_issuance_limit_is_named(self, stack, switch_on, monkeypatch, project_ids) -> None:
        _kai_store(monkeypatch, project_ids)
        _counting_mint(monkeypatch, status=429)

        async with Client(_server(**KAI)) as mcp_client:
            result = await mcp_client.call_tool_mcp('get_buckets', {})

        text = ' '.join(c.text for c in result.content)
        assert 'limit of newly issued tokens' in text
        assert 'set_project_scope' not in text
        assert stack.requests == []

    @pytest.mark.parametrize(
        ('conversation_id', 'credential', 'lifetime', 'mints'),
        [
            ('conv-1', SESSION, 3600, 1),
            ('conv-2', SESSION, 3600, 2),
            # Another caller, or a narrower credential of the same person.
            ('conv-1', PAT, 3600, 2),
            # Too close to its expiry to be reused.
            ('conv-1', SESSION, 30, 2),
        ],
    )
    @pytest.mark.asyncio
    async def test_a_token_is_reused_only_by_its_conversation_and_credential(
        self, monkeypatch, conversation_id, credential, lifetime, mints
    ) -> None:
        minted = _counting_mint(monkeypatch, lifetime=lifetime)
        cache = ReadOnlyTokenCache()
        scope = SessionScope(project_ids=[123], read_only=True)

        for conversation, parent in (('conv-1', SESSION), (conversation_id, credential)):
            bounded = await ensure_read_only_token(
                scope, parent_token=parent, storage_api_url=STACK, cache=cache, conversation_id=conversation
            )
            assert bounded.scoped_token == minted[-1]

        assert len(minted) == mints

    @pytest.mark.asyncio
    async def test_an_oauth_session_stores_only_the_minted_token(self, switch_on, monkeypatch) -> None:
        minted = _counting_mint(monkeypatch)
        access_token = ProxyAccessToken(
            token='mcp_proxy',
            client_id='claude.ai',
            scopes=['claudai'],
            expires_at=int(time.time() + 3600),
            kbc_access_token=SESSION,
            session_id='session-1',
            scope_project_ids=[123],
            scope_read_only=True,
            scope_confirmed=True,
        )
        http_rq = Request({'type': 'http', 'headers': [], 'user': AuthenticatedUser(access_token)})
        monkeypatch.setattr('keboola_mcp_server.mcp.get_http_request_or_none', lambda: http_rq)
        monkeypatch.setattr(SessionStateMiddleware, 'create_session_state', AsyncMock(return_value={}))
        session_store = AsyncMock()
        ctx = MagicMock(spec=Context)
        ctx.session = SimpleNamespace(state={})
        ctx.request_context.lifespan_context = ServerState(
            config=Config(storage_api_url=STACK),
            runtime_info=ServerRuntimeInfo(transport='http-compat/streamable-http'),
            session_store=session_store,
        )
        context = SimpleNamespace(message=SimpleNamespace(arguments={}), method='tools/call', fastmcp_context=ctx)

        await SessionStateMiddleware().on_request(context, AsyncMock())

        session_store.update_scope.assert_not_awaited()
        call = session_store.update_scoped_token.await_args
        assert call.args == ('session-1',)
        assert (call.kwargs['project_ids'], call.kwargs['read_only'], call.kwargs['confirmed']) == ([123], True, True)
        assert call.kwargs['scoped_token'] == minted[0]

    @pytest.mark.parametrize('assertions', [True, False])
    @pytest.mark.asyncio
    async def test_a_sent_token_of_an_unknown_person(self, stack, sa_token_path, monkeypatch, assertions: bool) -> None:
        """A sent scope is read-only for a person nobody can name. Its writable token is never exchanged; without
        assertions the per-project clients still get it."""
        if assertions:
            monkeypatch.setenv('KEBOOLA_MCP_ASSERTION_ENABLED', 'true')
        _kai(monkeypatch, stored=None)
        stack.user_id = ''
        request = httpx.Request('GET', STACK)
        refusal = httpx.HTTPStatusError('refused', request=request, response=httpx.Response(403, request=request))
        monkeypatch.setattr('keboola_mcp_server.mcp.introspect_token', AsyncMock(side_effect=refusal))
        minted = _counting_mint(monkeypatch)
        writable = 'kbc_at_sent-writable'
        # Two projects, so the calls fan out with the credential of the scope.
        _use_scope(monkeypatch, SessionScope(project_ids=[123, 124], scoped_token=writable, confirmed=True))

        swap = MultiProjectMiddleware._swap_project.__func__
        given: set[str] = set()

        async def _swap(cls, state, server_state, storage_api_url, base_token, *args, **kwargs):
            given.add(base_token)
            await swap(cls, state, server_state, storage_api_url, base_token, *args, **kwargs)

        monkeypatch.setattr(MultiProjectMiddleware, '_swap_project', classmethod(_swap))

        async with Client(_server(**{**KAI, 'storage_token': PAT})) as mcp_client:
            for _ in range(3):
                result = await mcp_client.call_tool_mcp('get_buckets', {})
                assert not result.isError, result.content[0].text

        assert len(minted) == (1 if assertions else 0)
        assert given == ({minted[0]} if assertions else {writable})
        if assertions:
            assert not any(writable in str(r.headers) for r in stack.requests)


class TestDeployment:
    @pytest.mark.asyncio
    async def test_no_client_without_an_assertion(self, stack, switch_on) -> None:
        with pytest.raises(RuntimeError, match='without an assertion'):
            await KeboolaClient.create(storage_api_url=STACK, storage_token=PAT)
        assert stack.requests == []

    @pytest.mark.parametrize(
        ('value', 'expected'), [(None, False), ('', False), ('false', False), ('true', True), ('1', True)]
    )
    def test_switch(self, monkeypatch, value, expected) -> None:
        if value is not None:
            monkeypatch.setenv('KEBOOLA_MCP_ASSERTION_ENABLED', value)
        assert assertion_enabled() is expected

    def test_switch_rejects_an_unknown_value(self, monkeypatch) -> None:
        monkeypatch.setenv('KEBOOLA_MCP_ASSERTION_ENABLED', 'ture')
        with pytest.raises(ValueError, match='KEBOOLA_MCP_ASSERTION_ENABLED'):
            assertion_enabled()

    def test_server_does_not_start_without_a_service_account(self, monkeypatch) -> None:
        monkeypatch.setenv('KEBOOLA_MCP_ASSERTION_ENABLED', 'true')
        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        with pytest.raises(RuntimeError, match='KBC_KUBERNETES_TOKEN_PATH'):
            create_server(Config(storage_api_url=STACK), runtime_info=ServerRuntimeInfo(transport='stdio'))

    def test_no_broker_for_another_stack(self, switch_on) -> None:
        server_state = ServerState(config=Config(storage_api_url=STACK), runtime_info=ServerRuntimeInfo('stdio'))
        with pytest.raises(ValueError, match='own stack'):
            server_state.assertion_broker('https://connection.other.keboola.com')

    def test_no_broker_with_the_switch_off(self, sa_token_path) -> None:
        server_state = ServerState(config=Config(storage_api_url=STACK), runtime_info=ServerRuntimeInfo('stdio'))
        assert server_state.assertion_broker(STACK) is None

    @pytest.mark.asyncio
    async def test_client_refuses_another_stack(self, sa_token_path) -> None:
        with pytest.raises(ValueError, match='assertion'):
            await KeboolaClient.create(
                storage_api_url='https://connection.other.keboola.com',
                storage_token=PAT,
                assertion=AssertionGrant(_broker(sa_token_path), credential=PAT),
            )

    @pytest.mark.parametrize(('hops', 'expected'), [(None, None), ('1', '203.0.113.7'), ('2', '198.51.100.1')])
    @pytest.mark.asyncio
    async def test_client_address_only_from_declared_proxies(self, stack, switch_on, hops, expected) -> None:
        config = Config(storage_api_url=STACK, oauth_trusted_proxy_hops=hops)
        server_state = ServerState(config=config, runtime_info=ServerRuntimeInfo('stdio'))
        request = Request({'type': 'http', 'headers': [(b'x-forwarded-for', b'198.51.100.1, 203.0.113.7')]})

        await server_state.assertion_broker(STACK, request).get(PAT, 123)

        assert stack.requests[0].headers.get('X-KBC-Client-Ip') == expected

    @pytest.mark.parametrize(
        ('header', 'hops', 'expected'),
        [
            (b'2001:db8::1', 1, '2001:db8::1'),
            (b'::ffff:203.0.113.7', 1, '203.0.113.7'),
            (b'203.0.113.7', 2, None),
            (b'not-an-address', 1, None),
            (b'', 1, None),
        ],
    )
    def test_forwarded_address(self, header, hops, expected) -> None:
        scope = {'type': 'http', 'headers': [(b'x-forwarded-for', header)], 'client': ('10.0.0.1', 1)}
        assert forwarded_address(scope, hops) == expected
