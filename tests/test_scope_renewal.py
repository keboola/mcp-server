"""A confirmed scope survives the loss of one of its projects."""

import asyncio
import contextvars
import dataclasses
import json
import time
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import httpx
import pytest
from fastmcp import Client, Context
from fastmcp.exceptions import ToolError
from fastmcp.tools import ToolResult
from mcp.server.auth.middleware.bearer_auth import AuthenticatedUser
from starlette.requests import Request

from keboola_mcp_server.auth_login import Introspection, ProjectAccess, ScopedToken
from keboola_mcp_server.clients.auth_bridge import StorageTokenResolver
from keboola_mcp_server.clients.client import KeboolaClient
from keboola_mcp_server.config import Config, ServerRuntimeInfo
from keboola_mcp_server.mcp import ScopeNoticeMiddleware, ServerState, SessionStateMiddleware
from keboola_mcp_server.multiproject import MultiProjectMiddleware
from keboola_mcp_server.oauth import ProxyAccessToken
from keboola_mcp_server.preview import preview_config_diff
from keboola_mcp_server.scope import (
    READ_ONLY_TOKEN_LIMIT_REFUSAL,
    SCOPE_KEY,
    ReadOnlyTokenCache,
    SessionScope,
    ensure_read_only_token,
    exchange_grant,
    resolve_scope_binding_aad,
    resolve_scope_key,
)
from keboola_mcp_server.scope_renewal import NoProjectLeftError, ScopeRenewals
from keboola_mcp_server.server import create_server
from keboola_mcp_server.session_store.kai_scope import KaiScope
from keboola_mcp_server.tools.project import set_project_scope

STACK = 'https://connection.test.keboola.com'
LOST_CODE = 'auth.pat.insufficientProjectAccess'
CONFIRMED = [18, 83, 90]


def _refusal(status: int, code: str | None = None) -> httpx.HTTPStatusError:
    request = httpx.Request('POST', STACK)
    response = httpx.Response(status, json={'code': code} if code else {}, request=request)
    return httpx.HTTPStatusError('refused', request=request, response=response)


class _Connection:
    """The token exchange and introspection, over the memberships of one person."""

    def __init__(self) -> None:
        self.members = set(CONFIRMED)
        # A session limited to chosen projects lists the lost ones too, without a name.
        self.pinned = False
        self.minted: list[tuple[list[int], bool]] = []
        self.introspections = 0
        self.pat_listings = 0
        self.failure: Exception | None = None
        self.introspection_refused = False
        self.lifetime = 3600

    async def exchange(self, _url, *, subject_token, project_ids, read_only) -> ScopedToken:
        self.minted.append((list(project_ids), read_only))
        await asyncio.sleep(0.01)
        if self.failure:
            raise self.failure
        if not set(project_ids) <= self.members:
            raise _refusal(403, LOST_CODE)
        return ScopedToken(
            access_token=f'kbc_at_scoped_{len(self.minted)}',
            expires_at=time.time() + self.lifetime,
            project_ids=list(project_ids),
            read_only=read_only,
        )

    async def introspect(self, _url, *, subject_token) -> Introspection:
        self.introspections += 1
        if self.introspection_refused:
            raise _refusal(403)
        listed = CONFIRMED if self.pinned else sorted(self.members)
        return self._listing(listed)

    async def list_pat(self, _url, *, subject_token) -> Introspection:
        assert subject_token.startswith('kbc_pat_')
        self.pat_listings += 1
        return self._listing(CONFIRMED if self.pinned else sorted(self.members))

    def _listing(self, listed: list[int]) -> Introspection:
        projects = [ProjectAccess(id=i, name=f'p{i}' if i in self.members else None) for i in listed]
        return Introspection(user_id=1, user_email='a@b.c', user_name='A', projects=projects)


@pytest.fixture
def connection(monkeypatch: pytest.MonkeyPatch) -> _Connection:
    fake = _Connection()
    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', fake.exchange)
    monkeypatch.setattr('keboola_mcp_server.tools.project.exchange_scoped_token', fake.exchange)
    for module in ('mcp', 'scope', 'tools.project'):
        monkeypatch.setattr(f'keboola_mcp_server.{module}.introspect_token', fake.introspect)
    return fake


class _Sessions:
    """One OAuth session row, with the conditions of the Postgres updates."""

    def __init__(self, read_only: bool = False) -> None:
        self.project_ids = list(CONFIRMED)
        self.read_only = read_only
        self.token: str | None = 'kbc_at_stale'
        self.expires_at: datetime | None = datetime.fromtimestamp(time.time() - 1, tz=timezone.utc)
        self.narrowed = False

    async def narrow_scope(
        self,
        _id,
        *,
        previous_project_ids,
        previous_expires_at,
        project_ids,
        read_only,
        confirmed,
        scoped_token,
        scoped_expires_at,
    ) -> bool:
        held = (self.project_ids, self.read_only, self.expires_at)
        if held != (previous_project_ids, read_only, previous_expires_at):
            return False
        self.project_ids, self.token, self.expires_at = list(project_ids), scoped_token, scoped_expires_at
        self.narrowed = True
        return True

    async def update_scope(self, _id, *, project_ids, read_only, confirmed, scoped_token, scoped_expires_at) -> None:
        self.project_ids, self.read_only = list(project_ids), read_only
        self.token, self.expires_at = scoped_token, scoped_expires_at
        self.narrowed = False

    async def update_scoped_token(
        self, _id, *, project_ids, read_only, confirmed, scoped_token, scoped_expires_at
    ) -> None:
        if (self.project_ids, self.read_only) == (project_ids, read_only):
            self.token, self.expires_at = scoped_token, scoped_expires_at

    def access_token(self) -> ProxyAccessToken:
        return ProxyAccessToken(
            token='mcp_proxy',
            client_id='claude.ai',
            scopes=['claudai'],
            expires_at=int(time.time() + 3600),
            kbc_access_token='kbc_at_parent',
            session_id='session-1',
            scope_project_ids=list(self.project_ids),
            scope_read_only=self.read_only,
            scope_confirmed=True,
            scope_scoped_token=self.token,
            scope_scoped_expires_at=self.expires_at,
            scope_narrowed=self.narrowed,
        )


@dataclasses.dataclass
class _Answer:
    scope: SessionScope | None
    notices: list[str]
    # The project of the client the request was built with.
    project: str | None
    # What `set_project_scope` handed to a caller who keeps the scope itself.
    scope_token: str | None = None


# The HTTP request of the current call. A context variable, as calls run at the same time.
_REQUEST: contextvars.ContextVar[Request] = contextvars.ContextVar('request')


class _Deployed:
    """Tool calls through the session and notice middlewares of the deployed server."""

    def __init__(self, sessions: _Sessions | None) -> None:
        self.sessions = sessions
        self.server_state = ServerState(
            config=Config(storage_api_url=STACK),
            runtime_info=ServerRuntimeInfo(transport='http-compat/streamable-http'),
            session_store=sessions,
        )

    async def call(
        self,
        tool: str = 'get_buckets',
        *,
        method: str = 'tools/call',
        headers: dict[str, str] | None = None,
        arguments: dict | None = None,
        tool_error: str | None = None,
        choose: list[int] | None = None,
        dispatch: bool = False,
        annotations: object = None,
    ) -> _Answer:
        """Runs one request. `choose` runs the real `set_project_scope` with these projects, `dispatch` runs a
        writing tool behind the middleware which picks its project."""
        scope_of_request = {
            'type': 'http',
            'headers': [(k.lower().encode(), v.encode()) for k, v in (headers or {}).items()],
        }
        if self.sessions is not None:
            scope_of_request['user'] = AuthenticatedUser(self.sessions.access_token())
        ctx = MagicMock(spec=Context)
        ctx.session = SimpleNamespace(state={}, send_tool_list_changed=AsyncMock())
        ctx.fastmcp.get_tool = AsyncMock(return_value=SimpleNamespace(annotations=annotations))
        ctx.request_context.lifespan_context = self.server_state
        message = SimpleNamespace(name=tool, arguments=dict(arguments or {}))
        context = SimpleNamespace(message=message, method=method, fastmcp_context=ctx)
        seen: dict = {}

        async def _tool(_context) -> ToolResult:
            seen.update(ctx.session.state)
            seen['project'] = ctx.session.state[KeboolaClient.STATE_KEY].project_id
            if tool_error:
                raise ToolError(tool_error)
            if choose is not None:
                seen['scope_token'] = (await set_project_scope(ctx, project_ids=choose)).scope_token
            return ToolResult(content=[])

        async def _dispatched(inner) -> ToolResult:
            return await MultiProjectMiddleware().on_call_tool(inner, _tool)

        async def _session(inner) -> ToolResult:
            return await SessionStateMiddleware().on_request(inner, _dispatched if dispatch else _tool)

        reset = _REQUEST.set(Request(scope_of_request))
        try:
            if method == 'tools/call':
                result = await ScopeNoticeMiddleware().on_call_tool(context, _session)
            else:
                result = await _session(context)
        finally:
            _REQUEST.reset(reset)
        notices = [block.text for block in result.content]
        return _Answer(seen.get(SCOPE_KEY), notices, seen['project'], seen.get('scope_token'))


@pytest.fixture
def deployed_path(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    monkeypatch.setattr('keboola_mcp_server.mcp.get_http_request_or_none', lambda: _REQUEST.get(None))
    token = tmp_path / 'sa-token'
    token.write_text('sa')
    monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', str(token))


@pytest.fixture(autouse=True)
def resolved(monkeypatch: pytest.MonkeyPatch, connection: _Connection) -> list[int]:
    """The auth-bridge, which refuses a project the person is not a member of."""
    projects: list[int] = []

    async def _resolve(_self, *, subject_token, project_id) -> str:
        projects.append(int(project_id))
        if int(project_id) not in connection.members:
            raise _refusal(403)
        return f'{project_id}-legacy'

    monkeypatch.setattr(StorageTokenResolver, 'resolve', _resolve)
    monkeypatch.setattr('keboola_mcp_server.scope.list_pat_projects', connection.list_pat)
    return projects


@pytest.mark.parametrize('pinned', [False, True], ids=['live_list', 'pinned_list'])
@pytest.mark.parametrize('read_only', [False, True], ids=['writable', 'read_only'])
@pytest.mark.asyncio
async def test_one_lost_project_of_three_is_dropped_and_told_once(
    connection: _Connection, deployed_path, pinned: bool, read_only: bool
) -> None:
    connection.pinned = pinned
    # The first of the scope is the active project.
    connection.members = {83, 90}
    sessions = _Sessions(read_only=read_only)
    server = _Deployed(sessions)

    first = await server.call()
    second = await server.call()

    assert first.scope.project_ids == [83, 90]
    assert first.project == second.project == '83'
    assert first.scope.read_only is read_only
    assert sessions.project_ids == [83, 90]
    assert sessions.read_only is read_only
    assert connection.minted == [(CONFIRMED, read_only), ([83, 90], read_only)]
    assert len(first.notices) == 1
    assert '[18]' in first.notices[0]
    assert second.scope.project_ids == [83, 90]
    assert second.notices == []


@pytest.mark.asyncio
async def test_two_calls_at_the_same_time_tell_once(connection: _Connection, deployed_path) -> None:
    connection.members = {18, 90}
    sessions = _Sessions()
    server = _Deployed(sessions)

    answers = await asyncio.gather(server.call(), server.call())

    assert [answer.scope.project_ids for answer in answers] == [[18, 90], [18, 90]]
    assert sum(len(answer.notices) for answer in answers) == 1
    assert (sessions.project_ids, sessions.narrowed) == ([18, 90], True)


@pytest.mark.asyncio
async def test_a_project_given_back_returns_when_it_is_chosen_again(connection: _Connection, deployed_path) -> None:
    connection.members = {83, 90}
    sessions = _Sessions()
    server = _Deployed(sessions)
    await server.call()

    connection.members = set(CONFIRMED)
    sessions.expires_at = datetime.fromtimestamp(time.time() - 1, tz=timezone.utc)
    later = await server.call()

    assert later.scope.project_ids == [83, 90]
    assert connection.minted[-1] == ([83, 90], False)
    assert later.notices == []


@pytest.mark.asyncio
async def test_with_every_project_lost_only_the_scope_tools_run(
    connection: _Connection, deployed_path, resolved: list[int]
) -> None:
    connection.members = set()
    sessions = _Sessions()
    server = _Deployed(sessions)

    for _ in range(3):
        with pytest.raises(NoProjectLeftError, match='set_project_scope'):
            await server.call()
    assert connection.minted == [(CONFIRMED, False)]

    resolved.clear()
    chosen = await server.call('set_project_scope')
    listed = await server.call('get_accessible_projects')

    # No project is named for them, so nothing is asked of the lost ones, and the row is left as it was.
    assert resolved == []
    assert chosen.scope.project_ids == listed.scope.project_ids == CONFIRMED
    assert (sessions.project_ids, sessions.token) == (CONFIRMED, 'kbc_at_stale')


@pytest.mark.asyncio
async def test_memberships_given_back_after_all_were_lost_are_used_again(
    connection: _Connection, deployed_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr('keboola_mcp_server.scope_renewal._REMEMBER_SECONDS', 0)
    connection.members = set()
    server = _Deployed(_Sessions())
    with pytest.raises(NoProjectLeftError):
        await server.call()

    connection.members = set(CONFIRMED)
    again = await server.call()

    assert again.scope.project_ids == CONFIRMED
    assert again.notices == []


@pytest.mark.asyncio
async def test_the_notice_reaches_a_failing_tool_call(connection: _Connection, deployed_path) -> None:
    connection.members = {18, 83}
    server = _Deployed(_Sessions())

    with pytest.raises(ToolError, match=r'the tool failed(.|\n)*\[90\]'):
        await server.call(tool_error='the tool failed')


@pytest.mark.asyncio
async def test_only_a_tool_call_rewrites_the_kept_scope(connection: _Connection, deployed_path) -> None:
    connection.members = {18, 83}
    sessions = _Sessions()
    server = _Deployed(sessions)

    read = await server.call(method='resources/read')
    assert read.scope.project_ids == [18, 83]
    assert sessions.project_ids == CONFIRMED

    called = await server.call()
    assert sessions.project_ids == [18, 83]
    assert len(called.notices) == 1
    # The refused projects are asked for once.
    assert connection.minted.count((CONFIRMED, False)) == 1


@pytest.mark.parametrize(
    'failure',
    [_refusal(401), _refusal(500), _refusal(403, 'auth.pat.neverExpiresNotAllowed'), httpx.ConnectTimeout('slow')],
    ids=['ended', 'server_error', 'other_403', 'timeout'],
)
@pytest.mark.asyncio
async def test_any_other_failure_keeps_the_expiring_token_and_is_tried_again(
    connection: _Connection, deployed_path, failure: Exception
) -> None:
    connection.failure = failure
    sessions = _Sessions()
    server = _Deployed(sessions)

    first = await server.call()
    await server.call()

    assert first.scope.scoped_token == 'kbc_at_stale'
    assert first.scope.project_ids == CONFIRMED
    assert first.notices == []
    assert len(connection.minted) == 2
    assert connection.introspections == 0


@pytest.mark.asyncio
async def test_a_token_which_cannot_list_projects_is_not_renewed_on_every_request(
    connection: _Connection, deployed_path
) -> None:
    connection.members = {18, 83}
    connection.introspection_refused = True
    sessions = _Sessions()
    server = _Deployed(sessions)

    for _ in range(3):
        answer = await server.call()

    assert answer.scope.project_ids == CONFIRMED
    assert len(connection.minted) == 1
    assert connection.introspections == 1


@pytest.mark.asyncio
async def test_a_resent_scope_token_is_narrowed_and_told_once(connection: _Connection, deployed_path) -> None:
    connection.members = {18, 90}
    parent = 'kbc_at_parent'
    server = _Deployed(None)
    scope_token = SessionScope(
        project_ids=CONFIRMED, confirmed=True, scoped_token='kbc_at_stale', scoped_expires_at=time.time() - 1
    ).to_token(resolve_scope_key(server.server_state.config), aad=resolve_scope_binding_aad(parent))
    request = {'headers': {'X-StorageApi-Token': parent}, 'arguments': {'scope_token': scope_token}}

    answers = [await server.call(**request) for _ in range(3)]

    assert [answer.scope.project_ids for answer in answers] == [[18, 90]] * 3
    assert [len(answer.notices) for answer in answers] == [1, 0, 0]
    # No token is kept for the caller, and the refused one is not asked for again.
    assert connection.minted == [(CONFIRMED, False)] + [([18, 90], False)] * 3
    assert len({answer.scope.scoped_token for answer in answers}) == 3


@pytest.mark.parametrize('pinned', [False, True], ids=['live_list', 'pinned_list'])
@pytest.mark.asyncio
async def test_a_conversation_goes_on_in_the_projects_left(
    connection: _Connection, monkeypatch: pytest.MonkeyPatch, pinned: bool
) -> None:
    connection.pinned = pinned

    asked: list[str] = []

    async def _handle(transport, request: httpx.Request) -> httpx.Response:
        if project := request.headers.get('X-KBC-ProjectId'):
            asked.append(project)
        if request.url.path.endswith('/tokens/verify'):
            return httpx.Response(200, json={'owner': {'id': 18}, 'admin': {'role': 'admin'}})
        return httpx.Response(200, json=[] if request.method == 'GET' else {})

    async def _no_login(_url) -> str:
        raise RuntimeError('No stored login.')

    monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
    monkeypatch.setattr(httpx.AsyncHTTPTransport, 'handle_async_request', _handle)
    monkeypatch.setattr('keboola_mcp_server.mcp.get_access_token', _no_login)
    monkeypatch.setattr('keboola_mcp_server.tools.project.get_access_token', _no_login)
    # Due for renewal at once.
    connection.lifetime = 30
    write = ('update_descriptions', {'updates': [{'item_id': 'in.c-bucket', 'description': 'x'}]})
    config = Config(storage_api_url=STACK, storage_token='kbc_at_x')
    server = create_server(config, runtime_info=ServerRuntimeInfo(transport='stdio'))

    async with Client(server, mode='legacy') as client:
        chosen = await client.call_tool_mcp('set_project_scope', {'project_ids': [18, 83]})
        assert not chosen.is_error, chosen.content[0].text
        connection.members = {83}
        asked.clear()
        # The request which finds the loss: it runs in the project left.
        read = await client.call_tool_mcp('get_buckets', {})
        read_of = set(asked)
        unnamed_write = await client.call_tool_mcp(*write)
        unnamed_again = await client.call_tool_mcp(*write)
        connection.members = set()
        nothing_left = await client.call_tool_mcp('get_buckets', {})
        connection.members = {90}
        chosen_again = await client.call_tool_mcp('set_project_scope', {})

    assert not read.is_error, read.content[0].text
    assert any('[18]' in block.text for block in read.content)
    assert read_of == {'83'}
    for refused in (unnamed_write, unnamed_again):
        assert refused.is_error
        assert 'Nothing was written' in refused.content[0].text
    assert nothing_left.is_error
    assert 'every project' in nothing_left.content[0].text
    assert not chosen_again.is_error, chosen_again.content[0].text
    assert chosen_again.structured_content['project_ids'] == [90]


@pytest.mark.asyncio
async def test_with_every_project_lost_another_one_can_be_chosen(connection: _Connection, deployed_path) -> None:
    connection.members = set()
    sessions = _Sessions()
    server = _Deployed(sessions)
    with pytest.raises(NoProjectLeftError):
        await server.call()

    connection.members = {90}
    await server.call('set_project_scope', choose=[90])
    after = await server.call()

    assert sessions.project_ids == [90]
    assert after.scope.project_ids == [90]
    assert after.project == '90'


@pytest.mark.asyncio
async def test_choosing_the_scope_anew_reports_nothing_about_the_old_one(
    connection: _Connection, deployed_path
) -> None:
    connection.members = {83, 90}
    sessions = _Sessions()
    server = _Deployed(sessions)

    chosen = await server.call('set_project_scope', choose=[90])

    assert chosen.notices == []
    assert sessions.project_ids == [90]


@pytest.mark.asyncio
async def test_a_write_naming_no_project_says_how_to_go_on_after_a_narrowing(
    connection: _Connection, deployed_path
) -> None:
    connection.members = {83, 90}
    parent = 'kbc_at_parent'
    server = _Deployed(None)
    scope_token = SessionScope(
        project_ids=CONFIRMED, confirmed=True, scoped_token='kbc_at_stale', scoped_expires_at=time.time() - 1
    ).to_token(resolve_scope_key(server.server_state.config), aad=resolve_scope_binding_aad(parent))
    headers = {'X-StorageApi-Token': parent}

    for _ in range(2):
        with pytest.raises(ToolError, match=r'Nothing was written(.|\n)*\[83, 90\](.|\n)*project_id'):
            await server.call('update_config', headers=headers, arguments={'scope_token': scope_token}, dispatch=True)
    named = await server.call(
        'update_config', headers=headers, arguments={'scope_token': scope_token, 'project_id': 90}, dispatch=True
    )

    assert named.project == '90'


@pytest.mark.parametrize('method', ['tools/call', 'tools/list'])
@pytest.mark.parametrize('scoped_token', ['kbc_at_stale', None], ids=['expired_token', 'no_token_read_only'])
@pytest.mark.asyncio
async def test_with_assertions_the_token_of_the_projects_left_is_exchanged(
    connection: _Connection, deployed_path, monkeypatch: pytest.MonkeyPatch, method: str, scoped_token: str | None
) -> None:
    monkeypatch.setenv('KEBOOLA_MCP_ASSERTION_ENABLED', 'true')
    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', connection.exchange)
    monkeypatch.setattr('keboola_mcp_server.scope.introspect_token', connection.introspect)
    exchanged: list[str] = []

    def _grant(broker, scope, *, parent_token):
        exchanged.append(scope.scoped_token or parent_token)
        return exchange_grant(broker, scope, parent_token=parent_token)

    monkeypatch.setattr('keboola_mcp_server.mcp.exchange_grant', _grant)
    # The first of the scope, its active project, is the lost one.
    connection.members = {83, 90}
    sessions = _Sessions(read_only=scoped_token is None)
    sessions.token = scoped_token
    if scoped_token is None:
        sessions.expires_at = None
    server = _Deployed(sessions)

    answer = await server.call(method=method)

    assert answer.scope.project_ids == [83, 90]
    assert answer.project == '83'
    assert exchanged == [answer.scope.scoped_token]
    assert connection.minted[-1] == ([83, 90], sessions.read_only)
    if method == 'tools/call':
        assert sessions.project_ids == [83, 90]
        assert len(answer.notices) == 1
    else:
        assert sessions.project_ids == CONFIRMED


@pytest.mark.parametrize('read_only', [False, True], ids=['writable', 'read_only'])
@pytest.mark.asyncio
async def test_with_assertions_and_no_project_left_the_scope_tools_run_without_the_expired_token(
    connection: _Connection, deployed_path, monkeypatch: pytest.MonkeyPatch, read_only: bool
) -> None:
    monkeypatch.setenv('KEBOOLA_MCP_ASSERTION_ENABLED', 'true')
    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', connection.exchange)
    monkeypatch.setattr('keboola_mcp_server.scope.introspect_token', connection.introspect)
    exchanged: list[str | None] = []

    def _grant(broker, scope, *, parent_token):
        exchanged.append(scope.scoped_token)
        return exchange_grant(broker, scope, parent_token=parent_token)

    monkeypatch.setattr('keboola_mcp_server.mcp.exchange_grant', _grant)
    connection.members = set()
    sessions = _Sessions(read_only=read_only)
    server = _Deployed(sessions)

    with pytest.raises(NoProjectLeftError):
        await server.call()
    connection.members = {90}
    await server.call('set_project_scope', choose=[90])

    assert exchanged == [None]
    assert sessions.project_ids == [90]

    after = await server.call()

    assert after.scope.project_ids == [90]
    assert after.project == '90'
    assert exchanged[-1] == after.scope.scoped_token


def _resent(server: '_Deployed', parent: str, *, read_only: bool = False) -> dict:
    """The request of a caller who keeps the scope itself, with an expired scoped token."""
    scope_token = SessionScope(
        project_ids=CONFIRMED,
        read_only=read_only,
        confirmed=True,
        scoped_token='kbc_at_stale',
        scoped_expires_at=time.time() - 1,
    ).to_token(resolve_scope_key(server.server_state.config), aad=resolve_scope_binding_aad(parent))
    return {'headers': {'X-StorageApi-Token': parent}, 'arguments': {'scope_token': scope_token}}


@pytest.mark.parametrize('pinned', [False, True], ids=['live_list', 'frozen_list'])
@pytest.mark.parametrize('read_only', [False, True], ids=['writable', 'read_only'])
@pytest.mark.asyncio
async def test_a_personal_access_token_is_narrowed_by_its_own_listing(
    connection: _Connection, deployed_path, pinned: bool, read_only: bool
) -> None:
    connection.pinned = pinned
    connection.members = {83, 90}
    server = _Deployed(None)

    answer = await server.call(**_resent(server, 'kbc_pat_parent', read_only=read_only))

    assert answer.scope.project_ids == [83, 90]
    assert answer.scope.read_only is read_only
    assert connection.minted == [(CONFIRMED, read_only), ([83, 90], read_only)]
    assert (connection.pat_listings, connection.introspections) == (1, 0)


@pytest.mark.asyncio
async def test_the_notice_survives_a_failure_to_build_the_client(
    connection: _Connection, deployed_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _fail(*_args, **_kwargs):
        raise ValueError('no client')

    monkeypatch.setattr(SessionStateMiddleware, 'create_session_state', _fail)
    connection.members = {18, 83}
    server = _Deployed(_Sessions())

    with pytest.raises(ToolError, match=r'The request failed(.|\n)*\[90\]') as failure:
        await server.call()

    # The message of an unexpected error is not the caller's to read.
    assert 'no client' not in str(failure.value)


@pytest.mark.parametrize('parent', ['kbc_at_parent', 'kbc_pat_parent'], ids=['session', 'pat'])
@pytest.mark.parametrize(
    ('failure', 'read_only', 'expected'),
    [
        (_refusal(500), False, 'parent'),
        (_refusal(500), True, 'refused'),
        (None, False, 'narrowed'),
        (None, True, 'narrowed'),
    ],
    ids=['outage_writable', 'outage_read_only', 'lost_writable', 'lost_read_only'],
)
@pytest.mark.asyncio
async def test_with_assertions_an_expired_scoped_token_is_never_exchanged(
    connection: _Connection,
    deployed_path,
    monkeypatch: pytest.MonkeyPatch,
    parent: str,
    failure: Exception | None,
    read_only: bool,
    expected: str,
) -> None:
    monkeypatch.setenv('KEBOOLA_MCP_ASSERTION_ENABLED', 'true')
    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', connection.exchange)
    monkeypatch.setattr('keboola_mcp_server.scope.introspect_token', connection.introspect)
    monkeypatch.setattr('keboola_mcp_server.scope.list_pat_projects', connection.list_pat)
    grants: list = []

    def _grant(broker, scope, *, parent_token):
        grants.append(exchange_grant(broker, scope, parent_token=parent_token))
        return grants[-1]

    monkeypatch.setattr('keboola_mcp_server.mcp.exchange_grant', _grant)
    connection.members = {83, 90}
    connection.failure = failure
    server = _Deployed(None)

    answer = await server.call(**_resent(server, parent, read_only=read_only))

    credential = grants[-1].credential
    assert credential != 'kbc_at_stale'
    if expected == 'parent':
        assert credential == parent
    elif expected == 'refused':
        assert credential is None
        assert grants[-1].refusal
    else:
        assert credential == answer.scope.scoped_token
        assert answer.scope.project_ids == [83, 90]
    assert answer.scope.read_only is read_only


@pytest.mark.asyncio
async def test_a_personal_access_token_with_no_project_left_chooses_by_id(
    connection: _Connection, deployed_path
) -> None:
    connection.members = set()
    server = _Deployed(None)
    request = _resent(server, 'kbc_pat_parent')
    with pytest.raises(NoProjectLeftError, match='ids of other projects'):
        await server.call(**request)

    connection.members = {90}
    chosen = await server.call('set_project_scope', choose=[90], **request)
    after = await server.call(headers=request['headers'], arguments={'scope_token': chosen.scope_token})

    assert after.scope.project_ids == [90]
    assert after.project == '90'


@pytest.mark.parametrize(
    ('members', 'failure', 'named', 'project'),
    [
        ({83, 90}, None, None, '83'),
        (set(), None, None, None),
        ({83, 90}, None, '18', None),
        ({83, 90}, None, '90', '90'),
        ({83, 90}, _refusal(500), None, 'not_renewed'),
        ({83, 90}, None, '', '83'),
    ],
    ids=[
        'the_active_one_lost',
        'all_lost',
        'the_lost_one_named',
        'a_kept_one_named',
        'connection_fails',
        'an_empty_header',
    ],
)
@pytest.mark.parametrize('read_only', [False, True], ids=['writable', 'read_only'])
@pytest.mark.asyncio
async def test_a_preview_drops_a_lost_project_without_rewriting_the_kept_scope(
    connection: _Connection,
    deployed_path,
    monkeypatch: pytest.MonkeyPatch,
    read_only: bool,
    members: set[int],
    failure: Exception | None,
    named: str | None,
    project: str | None,
) -> None:
    class _Built(Exception):
        pass

    built: list[str | None] = []
    exchanged: list[str | None] = []

    async def _build(config, *_args, **kwargs):
        built.append(config.project_id)
        exchanged.append(kwargs['assertion'].credential)
        raise _Built()

    monkeypatch.setenv('KEBOOLA_MCP_ASSERTION_ENABLED', 'true')
    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', connection.exchange)
    monkeypatch.setattr('keboola_mcp_server.scope.introspect_token', connection.introspect)
    monkeypatch.setattr(SessionStateMiddleware, 'create_session_state', _build)
    connection.members = members
    connection.failure = failure
    sessions = _Sessions(read_only=read_only)
    server_state = _Deployed(sessions).server_state
    body = {'toolName': 'update_config', 'toolParams': {'component_id': 'c', 'configuration_id': '1'}}

    async def _receive() -> dict:
        return {'type': 'http.request', 'body': json.dumps(body).encode()}

    request = Request(
        {
            'type': 'http',
            'headers': [(b'x-kbc-projectid', named.encode())] if named is not None else [],
            'user': AuthenticatedUser(sessions.access_token()),
            'app': SimpleNamespace(state=SimpleNamespace(server_state=server_state)),
        },
        _receive,
    )

    if project == 'not_renewed' and read_only:
        # Nothing bounds a read-only scope without its token.
        response = await preview_config_diff(request)
        assert response.status_code == 403
        assert built == []
    elif project == 'not_renewed':
        with pytest.raises(_Built):
            await preview_config_diff(request)
        assert built == ['18']
        assert exchanged == ['kbc_at_parent']
    elif project is None:
        response = await preview_config_diff(request)
        assert response.status_code == 403
        assert (b'outside the confirmed scope' if named else b'set_project_scope') in response.body
        assert built == []
    else:
        with pytest.raises(_Built):
            await preview_config_diff(request)
        assert built == [project]
        # The token of the last mint.
        assert exchanged == [f'kbc_at_scoped_{len(connection.minted)}']
    assert len(connection.minted) <= 2
    assert sessions.project_ids == CONFIRMED
    assert sessions.token == 'kbc_at_stale'


@pytest.mark.asyncio
async def test_with_assertions_a_personal_access_token_with_no_project_left_chooses_by_id(
    connection: _Connection, deployed_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv('KEBOOLA_MCP_ASSERTION_ENABLED', 'true')
    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', connection.exchange)
    monkeypatch.setattr('keboola_mcp_server.scope.list_pat_projects', connection.list_pat)
    connection.members = set()
    server = _Deployed(None)
    request = _resent(server, 'kbc_pat_parent')
    with pytest.raises(NoProjectLeftError, match='ids of other projects'):
        await server.call(**request)

    connection.members = {90}
    chosen = await server.call('set_project_scope', choose=[90], **request)
    after = await server.call(headers=request['headers'], arguments={'scope_token': chosen.scope_token})

    assert after.scope.project_ids == [90]
    assert after.project == '90'


@pytest.mark.parametrize(
    ('tool', 'arguments', 'members'),
    [
        ('update_config', {}, {83}),
        ('merge_merge_request', {'merge_request_id': 5}, {83}),
        ('merge_merge_request', {'merge_request_id': 5}, {18}),
    ],
    ids=['write_one_left', 'merge_active_lost', 'merge_active_kept'],
)
@pytest.mark.asyncio
async def test_a_write_naming_no_project_waits_for_a_choice_after_a_narrowing(
    connection: _Connection, deployed_path, tool: str, arguments: dict, members: set[int]
) -> None:
    connection.members = members
    sessions = _Sessions()
    sessions.project_ids = [18, 83]
    server = _Deployed(sessions)
    await server.call()

    for _ in range(2):
        with pytest.raises(ToolError, match=r'Nothing was written(.|\n)*set_project_scope'):
            await server.call(tool, arguments=arguments, dispatch=True)

    chosen = sorted(members)[:1]
    await server.call('set_project_scope', choose=chosen)
    after = await server.call(tool, arguments=arguments, dispatch=True)
    assert after.project == str(chosen[0])


@pytest.mark.asyncio
async def test_a_narrowed_scope_takes_a_write_which_names_its_project(connection: _Connection, deployed_path) -> None:
    connection.members = {83}
    sessions = _Sessions()
    sessions.project_ids = [18, 83]
    server = _Deployed(sessions)
    await server.call()

    named = await server.call('update_config', arguments={'project_id': 83}, dispatch=True)

    assert named.project == '83'


@pytest.mark.asyncio
async def test_the_scope_never_gains_a_project(connection: _Connection, deployed_path) -> None:
    connection.members = {83, 90, 200}
    server = _Deployed(_Sessions())

    answer = await server.call()

    assert answer.scope.project_ids == [83, 90]
    assert connection.minted[-1] == ([83, 90], False)


@pytest.mark.parametrize(
    ('url', 'credential', 'project_ids', 'read_only'),
    [
        ('https://connection.other.keboola.com', 'kbc_at_a', CONFIRMED, False),
        (STACK, 'kbc_at_b', CONFIRMED, False),
        (STACK, 'kbc_at_a', [18, 90], False),
        (STACK, 'kbc_at_a', CONFIRMED, True),
    ],
    ids=['other_stack', 'other_credential', 'other_projects', 'other_read_only'],
)
@pytest.mark.asyncio
async def test_what_is_remembered_answers_only_the_same_request(
    connection: _Connection, url: str, credential: str, project_ids: list[int], read_only: bool
) -> None:
    renewals = ScopeRenewals()
    connection.members = {83, 90}

    async def renew(key_url: str, key_credential: str, ids: list[int], key_read_only: bool) -> list[int]:
        renewal = await renewals.renew(
            renewals.key(key_url, key_credential, ids, key_read_only),
            ids,
            mint=lambda left: connection.exchange(
                key_url, subject_token=key_credential, project_ids=left, read_only=False
            ),
            introspect=lambda: connection.introspect(key_url, subject_token=key_credential),
        )
        return renewal.project_ids

    assert await renew(STACK, 'kbc_at_a', CONFIRMED, False) == [83, 90]
    connection.members = set(CONFIRMED)

    assert await renew(url, credential, project_ids, read_only) == project_ids


@pytest.mark.asyncio
async def test_an_outage_does_not_line_calls_up(
    connection: _Connection, deployed_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    running = []
    most = []

    async def slow(*_args, **_kwargs):
        running.append(None)
        most.append(len(running))
        await asyncio.sleep(0.05)
        running.pop()
        raise httpx.ConnectTimeout('slow')

    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', slow)
    server = _Deployed(_Sessions())

    await asyncio.gather(*(server.call() for _ in range(5)))

    assert max(most) == 5


@pytest.mark.asyncio
async def test_a_token_refused_after_a_narrowing_is_not_handed_out_again(
    connection: _Connection, deployed_path
) -> None:
    connection.members = {83, 90}
    server = _Deployed(None)

    tokens = [(await server.call(**_resent(server, 'kbc_at_parent'))).scope.scoped_token for _ in range(3)]

    assert len(set(tokens)) == 3


@pytest.mark.parametrize('parent', ['kbc_at_parent', 'kbc_pat_parent'], ids=['session', 'personal_token'])
@pytest.mark.asyncio
async def test_a_new_choice_is_not_answered_from_memory(connection: _Connection, deployed_path, parent: str) -> None:
    connection.members = {83, 90}
    server = _Deployed(None)
    request = _resent(server, parent)
    assert (await server.call(**request)).scope.project_ids == [83, 90]

    connection.members = set(CONFIRMED)
    # The choice is made with another credential than the one narrowed.
    await server.call('set_project_scope', choose=list(CONFIRMED), headers={'X-StorageApi-Token': 'kbc_at_chooser'})
    again = await server.call(**request)

    assert again.scope.project_ids == CONFIRMED
    assert again.notices == []


@pytest.mark.asyncio
async def test_a_narrowing_does_not_replace_the_same_scope_chosen_meanwhile(
    connection: _Connection, deployed_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sessions = _Sessions()
    server = _Deployed(sessions)
    connection.members = {83, 90}

    async def chosen_meanwhile(url, *, subject_token):
        listing = await connection.introspect(url, subject_token=subject_token)
        await sessions.update_scope(
            'session-1',
            project_ids=CONFIRMED,
            read_only=False,
            confirmed=True,
            scoped_token='kbc_at_new',
            scoped_expires_at=datetime.fromtimestamp(time.time() + 3600, tz=timezone.utc),
        )
        return listing

    monkeypatch.setattr('keboola_mcp_server.scope.introspect_token', chosen_meanwhile)

    answer = await server.call()

    assert (sessions.project_ids, sessions.token, sessions.narrowed) == (CONFIRMED, 'kbc_at_new', False)
    assert answer.notices == []


@pytest.mark.asyncio
async def test_access_given_back_during_the_renewal_is_used(
    connection: _Connection, deployed_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    connection.members = {83, 90}

    async def back(url, *, subject_token):
        connection.members = set(CONFIRMED)
        return await connection.introspect(url, subject_token=subject_token)

    monkeypatch.setattr('keboola_mcp_server.scope.introspect_token', back)
    server = _Deployed(_Sessions())

    answer = await server.call()

    assert answer.scope.project_ids == CONFIRMED
    assert answer.scope.scoped_token != 'kbc_at_stale'
    assert answer.notices == []


@pytest.mark.parametrize('read_only', [False, True], ids=['writable', 'read_only'])
@pytest.mark.parametrize('members', [{83}, set()], ids=['one_left', 'none_left'])
@pytest.mark.asyncio
async def test_the_advice_keeps_a_read_only_scope_read_only(
    connection: _Connection, deployed_path, members: set[int], read_only: bool
) -> None:
    connection.members = members
    server = _Deployed(_Sessions(read_only=read_only))

    if members:
        [text] = (await server.call()).notices
    else:
        with pytest.raises(NoProjectLeftError) as error:
            await server.call()
        text = str(error.value)

    assert ('read_only=true' in text) is read_only


@pytest.mark.asyncio
async def test_a_scope_confirmed_during_a_renewal_stays_in_the_conversation(
    connection: _Connection, deployed_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    server = _Deployed(None)
    server.server_state = ServerState(
        config=Config(storage_api_url=STACK), runtime_info=ServerRuntimeInfo(transport='stdio')
    )
    conversation = server.server_state.stdio_conversation
    headers = {'X-StorageApi-Token': 'kbc_at_parent'}
    # Due for renewal at once.
    connection.lifetime = 30
    await server.call('set_project_scope', choose=[18, 83], headers=headers)
    connection.members = {83}
    newer = SessionScope(project_ids=[90], confirmed=True)

    async def chosen_meanwhile(url, *, subject_token):
        conversation[SCOPE_KEY] = newer
        return await connection.introspect(url, subject_token=subject_token)

    monkeypatch.setattr('keboola_mcp_server.scope.introspect_token', chosen_meanwhile)

    await server.call(headers=headers)

    assert conversation[SCOPE_KEY] is newer


@pytest.mark.asyncio
async def test_an_anonymous_request_with_every_project_lost_reaches_the_scope_tools(
    connection: _Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _host_login(_url) -> str:
        return 'kbc_at_host'

    async def _provisioned(config, _scope, _store):
        return dataclasses.replace(config, storage_token='kbc_at_provisioned')

    monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
    monkeypatch.setattr('keboola_mcp_server.mcp.get_access_token', _host_login)
    monkeypatch.setattr('keboola_mcp_server.mcp.get_http_request_or_none', lambda: _REQUEST.get(None))
    monkeypatch.setattr('keboola_mcp_server.mcp.is_anonymous_entry', lambda _rq: True)
    monkeypatch.setattr('keboola_mcp_server.mcp.resolve_provisioned_session', _provisioned)
    connection.members = set()
    server = _Deployed(None)
    scope_token = SessionScope(
        project_ids=[18],
        confirmed=True,
        scoped_token='kbc_at_stale',
        scoped_expires_at=time.time() - 1,
        provisioned_session_id='p',
    ).to_token(resolve_scope_key(server.server_state.config))

    answer = await server.call('set_project_scope', arguments={'scope_token': scope_token})

    assert answer.project is None


@pytest.mark.asyncio
async def test_a_local_request_which_finds_the_loss_is_built_for_a_project_left(
    connection: _Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    async def _no_login(_url) -> str:
        raise RuntimeError('No stored login.')

    monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
    monkeypatch.setattr('keboola_mcp_server.mcp.get_access_token', _no_login)
    monkeypatch.setattr('keboola_mcp_server.mcp.get_http_request_or_none', lambda: _REQUEST.get(None))
    # The first of the scope, the active one, is lost.
    connection.members = {83, 90}
    server = _Deployed(None)

    answer = await server.call(**_resent(server, 'kbc_at_parent'))

    assert answer.scope.project_ids == [83, 90]
    assert answer.project == '83'


def _kai(monkeypatch: pytest.MonkeyPatch, connection: _Connection, ids: list[int]) -> tuple['_Deployed', AsyncMock]:
    """A server with assertions on, whose Kai store holds a read-only scope."""
    monkeypatch.setenv('KEBOOLA_MCP_ASSERTION_ENABLED', 'true')
    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', connection.exchange)
    monkeypatch.setattr('keboola_mcp_server.scope.introspect_token', connection.introspect)
    store = AsyncMock()
    store.get.return_value = KaiScope(ids, True, True)
    server = _Deployed(None)
    server.server_state = dataclasses.replace(server.server_state, kai_scope_store=store)
    return server, store


_KAI_REQUEST = {'headers': {'X-StorageApi-Token': 'kbc_at_parent', 'X-Conversation-Id': 'c1'}}


@pytest.mark.parametrize('members', [{18, 83}, {18, 83, 90}], ids=['one_lost', 'none_lost'])
@pytest.mark.parametrize('asked', [18, 83])
@pytest.mark.asyncio
async def test_a_reordered_scope_is_answered_by_the_project_asked_for(
    connection: _Connection, deployed_path, monkeypatch: pytest.MonkeyPatch, asked: int, members: set[int]
) -> None:
    connection.members = members
    # A session limited to chosen projects still lists a lost one, so the stored scope can be read.
    connection.pinned = True
    server, store = _kai(monkeypatch, connection, list(CONFIRMED))
    await server.call('get_project_info', arguments={'project_id': 18}, dispatch=True, **_KAI_REQUEST)
    store.get.return_value = KaiScope([83, 18, 90], True, True)

    answer = await server.call('get_project_info', arguments={'project_id': asked}, dispatch=True, **_KAI_REQUEST)

    assert answer.scope.project_ids == [p for p in [83, 18, 90] if p in members]
    assert answer.project == str(asked)


@pytest.mark.asyncio
async def test_a_kai_conversation_reuses_the_token_of_the_projects_left(
    connection: _Connection, deployed_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    connection.members = {83, 90}
    # A session limited to chosen projects still lists a lost one, so the stored scope can be read.
    connection.pinned = True
    server, _ = _kai(monkeypatch, connection, list(CONFIRMED))

    answers = [await server.call(**_KAI_REQUEST) for _ in range(3)]

    assert connection.minted == [(CONFIRMED, True), ([83, 90], True)]
    assert [answer.scope.project_ids for answer in answers] == [[83, 90]] * 3
    assert [len(answer.notices) for answer in answers] == [1, 0, 0]


@pytest.mark.asyncio
async def test_a_refused_narrowed_read_only_token_is_not_handed_out_again(
    connection: _Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', connection.exchange)
    monkeypatch.setattr('keboola_mcp_server.scope.introspect_token', connection.introspect)
    connection.members = {83, 90}
    cache = ReadOnlyTokenCache()
    shared = {
        'parent_token': 'kbc_at_parent',
        'storage_api_url': STACK,
        'cache': cache,
        'conversation_id': 'c',
        'renewals': ScopeRenewals(),
    }
    first = await ensure_read_only_token(SessionScope(CONFIRMED, read_only=True), **shared)

    # What the assertion broker does when Connection refuses the token.
    cache.discard(cache.key(STACK, 'c', 'kbc_at_parent'), first.scoped_token)
    second = await ensure_read_only_token(SessionScope(CONFIRMED, read_only=True), **shared)

    assert second.scoped_token != first.scoped_token
    assert (second.project_ids, second.narrowed) == ([83, 90], True)


@pytest.mark.asyncio
async def test_a_read_only_personal_access_token_with_no_token_chooses_by_id(
    connection: _Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', connection.exchange)
    monkeypatch.setattr('keboola_mcp_server.scope.list_pat_projects', connection.list_pat)
    connection.members = set()

    with pytest.raises(NoProjectLeftError) as error:
        await ensure_read_only_token(
            SessionScope(CONFIRMED, read_only=True),
            parent_token='kbc_pat_x',
            storage_api_url=STACK,
            renewals=ScopeRenewals(),
        )

    assert 'ids of other projects' in str(error.value)
    assert 'get_accessible_projects' not in str(error.value)
    assert 'read_only=true' in str(error.value)


@pytest.mark.asyncio
async def test_a_cached_token_minted_for_another_order_keeps_the_order_of_the_scope(
    connection: _Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', connection.exchange)
    monkeypatch.setattr('keboola_mcp_server.scope.introspect_token', connection.introspect)
    connection.members = {18, 83}
    cache = ReadOnlyTokenCache()
    shared = {
        'parent_token': 'kbc_at_parent',
        'storage_api_url': STACK,
        'cache': cache,
        'conversation_id': 'c',
        'renewals': ScopeRenewals(),
    }
    narrowed = await ensure_read_only_token(SessionScope([83, 18, 90], read_only=True), **shared)
    cache.discard(cache.key(STACK, 'c', 'kbc_at_parent'), narrowed.scoped_token)
    other = await ensure_read_only_token(SessionScope([18, 83], read_only=True), **shared)

    again = await ensure_read_only_token(SessionScope([83, 18, 90], read_only=True), **shared)

    assert again.scoped_token == other.scoped_token
    assert again.project_ids == [83, 18]


@pytest.mark.parametrize(
    ('after', 'project_ids'), [(299, [83, 90]), (301, CONFIRMED)], ids=['remembered', 'asked_again']
)
@pytest.mark.asyncio
async def test_a_narrowing_is_remembered_for_five_minutes(
    connection: _Connection, deployed_path, monkeypatch: pytest.MonkeyPatch, after: int, project_ids: list[int]
) -> None:
    connection.members = {83, 90}
    server = _Deployed(None)
    request = _resent(server, 'kbc_at_parent')
    assert (await server.call(**request)).scope.project_ids == [83, 90]

    connection.members = set(CONFIRMED)
    later = time.time() + after
    monkeypatch.setattr('time.time', lambda: later)

    assert (await server.call(**request)).scope.project_ids == project_ids


@pytest.mark.asyncio
async def test_a_second_loss_is_found_while_the_first_is_remembered(connection: _Connection, deployed_path) -> None:
    connection.members = {83, 90}
    server = _Deployed(None)
    request = _resent(server, 'kbc_at_parent')
    assert (await server.call(**request)).scope.project_ids == [83, 90]

    # 7 can be reached and was never chosen.
    connection.members = {7, 90}
    connection.minted.clear()
    answer = await server.call(**request)

    assert answer.scope.project_ids == [90]
    assert [ids for ids, _ in connection.minted] == [[83, 90], CONFIRMED, [90]]


@pytest.mark.parametrize(
    ('members', 'introspection_refused'),
    [({83, 90}, False), (set(), False), ({83, 90}, True)],
    ids=['narrowed', 'none_left', 'cannot_list'],
)
@pytest.mark.asyncio
async def test_a_renewal_which_spans_a_new_choice_is_not_remembered(
    connection: _Connection, members: set[int], introspection_refused: bool
) -> None:
    connection.members = set(members)
    connection.introspection_refused = introspection_refused
    renewals = ScopeRenewals()
    key = renewals.key(STACK, 'kbc_at_parent', CONFIRMED, False)
    listed = asyncio.Event()
    chosen = asyncio.Event()

    async def _mint(ids: list[int]) -> ScopedToken:
        return await connection.exchange(STACK, subject_token='kbc_at_parent', project_ids=ids, read_only=False)

    async def _introspect() -> Introspection:
        try:
            return await connection.introspect(STACK, subject_token='kbc_at_parent')
        finally:
            listed.set()
            await chosen.wait()

    slow = asyncio.create_task(renewals.renew(key, CONFIRMED, mint=_mint, introspect=_introspect))
    await listed.wait()
    connection.members = set(CONFIRMED)
    renewals.forget(CONFIRMED)
    chosen.set()
    await asyncio.gather(slow, return_exceptions=True)

    later = await renewals.renew(key, CONFIRMED, mint=_mint, introspect=_introspect)

    assert (later.project_ids, later.narrowed) == (CONFIRMED, False)


@pytest.mark.asyncio
async def test_a_kai_conversation_keeps_its_narrowed_token_when_all_projects_are_asked_again(
    connection: _Connection, deployed_path, monkeypatch: pytest.MonkeyPatch
) -> None:
    connection.members = {83, 90}
    # A session limited to chosen projects still lists a lost one, so the stored scope can be read.
    connection.pinned = True
    server, _ = _kai(monkeypatch, connection, list(CONFIRMED))
    await server.call(**_KAI_REQUEST)

    # Past the memory of the narrowing, within the life of the token.
    later = time.time() + 301
    monkeypatch.setattr('time.time', lambda: later)
    answer = await server.call(**_KAI_REQUEST)

    assert answer.scope.project_ids == [83, 90]
    assert connection.minted == [(CONFIRMED, True), ([83, 90], True), (CONFIRMED, True)]


@pytest.fixture
def assertions(monkeypatch: pytest.MonkeyPatch, connection: _Connection) -> list:
    """Assertions on; returns the grant of every request."""
    monkeypatch.setenv('KEBOOLA_MCP_ASSERTION_ENABLED', 'true')
    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', connection.exchange)
    monkeypatch.setattr('keboola_mcp_server.scope.introspect_token', connection.introspect)
    grants: list = []

    def _grant(broker, scope, *, parent_token):
        grants.append(exchange_grant(broker, scope, parent_token=parent_token))
        return grants[-1]

    monkeypatch.setattr('keboola_mcp_server.mcp.exchange_grant', _grant)
    return grants


@pytest.fixture
def branches(monkeypatch: pytest.MonkeyPatch) -> list[str | None]:
    """The branch each client would be built for; the lookup itself needs a Storage API."""
    built: list[str | None] = []
    create = SessionStateMiddleware.create_session_state

    async def _create(config, *args, **kwargs):
        built.append(config.branch_id)
        return await create(dataclasses.replace(config, branch_id=None), *args, **kwargs)

    monkeypatch.setattr(SessionStateMiddleware, 'create_session_state', staticmethod(_create))
    return built


_BRANCH = {'X-Branch-Id': '123'}


@pytest.mark.parametrize(
    ('members', 'read_only', 'failure'),
    [(set(), False, None), (set(), True, None), (set(CONFIRMED), True, _refusal(500))],
    ids=['all_lost_writable', 'all_lost_read_only', 'no_read_only_token'],
)
@pytest.mark.parametrize('tool', ['get_accessible_projects', 'set_project_scope'])
@pytest.mark.asyncio
async def test_with_assertions_the_scope_tools_need_no_branch_when_nothing_can_be_sent(
    connection: _Connection,
    deployed_path,
    assertions: list,
    branches: list[str | None],
    tool: str,
    members: set[int],
    read_only: bool,
    failure: Exception | None,
) -> None:
    connection.members, connection.failure = members, failure

    await _Deployed(_Sessions(read_only=read_only)).call(tool, headers=_BRANCH)

    assert branches == [None]


@pytest.mark.parametrize(
    ('switch', 'members', 'tool', 'branch'),
    [
        ('true', set(), 'create_project', None),
        ('true', set(CONFIRMED), 'set_project_scope', '123'),
        ('true', set(CONFIRMED), 'get_buckets', '123'),
        ('false', set(), 'set_project_scope', '123'),
    ],
    ids=['creating_with_none_left', 'scope_tool', 'other_tool', 'switch_off'],
)
@pytest.mark.asyncio
async def test_the_branch_of_a_request_is_kept_otherwise(
    connection: _Connection,
    deployed_path,
    assertions: list,
    branches: list[str | None],
    monkeypatch: pytest.MonkeyPatch,
    switch: str,
    members: set[int],
    tool: str,
    branch: str | None,
) -> None:
    monkeypatch.setenv('KEBOOLA_MCP_ASSERTION_ENABLED', switch)
    connection.members = members

    await _Deployed(_Sessions()).call(tool, headers=_BRANCH)

    assert branches == [branch]


@pytest.mark.parametrize(
    ('tool', 'branch'),
    [('get_accessible_projects', None), ('set_project_scope', None), ('get_buckets', '123')],
)
@pytest.mark.asyncio
async def test_with_assertions_a_session_with_no_scope_chooses_one_on_a_branch(
    connection: _Connection,
    deployed_path,
    assertions: list,
    branches: list[str | None],
    tool: str,
    branch: str | None,
) -> None:
    sessions = _Sessions()
    token = sessions.access_token().model_copy(
        update={
            'scope_project_ids': None,
            'scope_confirmed': False,
            'scope_scoped_token': None,
            'scope_scoped_expires_at': None,
        }
    )
    sessions.access_token = lambda: token

    await _Deployed(sessions).call(tool, headers=_BRANCH)

    assert branches == [branch]


async def _conversation_with_another_credential(read_only: bool = False) -> tuple['_Deployed', dict[str, str]]:
    """A conversation whose scope was chosen with one credential and which now presents another one."""
    server = _Deployed(None)
    server.server_state = ServerState(
        config=Config(storage_api_url=STACK), runtime_info=ServerRuntimeInfo(transport='stdio')
    )
    server.server_state.stdio_conversation[SCOPE_KEY] = SessionScope(
        project_ids=CONFIRMED,
        read_only=read_only,
        confirmed=True,
        scoped_token='kbc_at_scoped_of_another',
        scoped_expires_at=time.time() + 3600,
    )
    return server, {'X-StorageApi-Token': 'kbc_at_parent'}


@pytest.mark.asyncio
async def test_with_assertions_another_credential_with_no_project_left_chooses_again(
    connection: _Connection, deployed_path, assertions: list, branches: list[str | None]
) -> None:
    connection.members = set()
    server, headers = await _conversation_with_another_credential()

    answer = await server.call('set_project_scope', headers=headers | _BRANCH)

    assert branches == [None]
    assert answer.project is None


@pytest.mark.parametrize('status', [429, 500])
@pytest.mark.parametrize('method', ['tools/call', 'tools/list'])
@pytest.mark.parametrize('held_by', ['session', 'conversation'])
@pytest.mark.asyncio
async def test_with_assertions_a_read_only_scope_is_renewed_once_in_a_request(
    connection: _Connection, deployed_path, assertions: list, held_by: str, method: str, status: int
) -> None:
    connection.failure = _refusal(status)
    if held_by == 'session':
        server, headers = _Deployed(_Sessions(read_only=True)), {}
    else:
        server, headers = await _conversation_with_another_credential(read_only=True)
        if method == 'tools/list':
            server.server_state.stdio_conversation[SCOPE_KEY] = dataclasses.replace(
                server.server_state.stdio_conversation[SCOPE_KEY], scoped_expires_at=time.time() - 1
            )

    await server.call(method=method, headers=headers)

    assert len(connection.minted) == 1
    assert assertions[-1].credential is None
    assert (assertions[-1].refusal == READ_ONLY_TOKEN_LIMIT_REFUSAL) is (status == 429)


@pytest.mark.asyncio
async def test_with_assertions_a_scope_with_no_token_and_no_project_left_refuses_other_tools(
    connection: _Connection, deployed_path, assertions: list
) -> None:
    connection.members = set()
    sessions = _Sessions(read_only=True)
    sessions.token = sessions.expires_at = None

    with pytest.raises(NoProjectLeftError):
        await _Deployed(sessions).call()

    assert assertions == []


@pytest.mark.asyncio
async def test_with_assertions_choosing_a_scope_neither_rewrites_nor_reports_the_old_one(
    connection: _Connection, deployed_path, assertions: list
) -> None:
    connection.members = {83, 90}
    sessions = _Sessions(read_only=True)
    sessions.token = sessions.expires_at = None

    answer = await _Deployed(sessions).call('set_project_scope')

    assert answer.scope.project_ids == [83, 90]
    assert answer.notices == []
    assert sessions.project_ids == CONFIRMED


@pytest.mark.asyncio
async def test_with_assertions_a_refused_renewal_is_not_repeated_when_a_scope_is_chosen_meanwhile(
    connection: _Connection, deployed_path, assertions: list, monkeypatch: pytest.MonkeyPatch
) -> None:
    connection.members = set()
    server = _Deployed(_Sessions(read_only=True))

    async def chosen_meanwhile(url, *, subject_token):
        listing = await connection.introspect(url, subject_token=subject_token)
        # A choice drops what is remembered, and the membership is back.
        server.server_state.scope_renewals.forget(CONFIRMED)
        connection.members = set(CONFIRMED)
        return listing

    monkeypatch.setattr('keboola_mcp_server.scope.introspect_token', chosen_meanwhile)

    await server.call('get_accessible_projects')

    assert connection.minted == [(CONFIRMED, True)]


@pytest.mark.asyncio
async def test_with_assertions_a_scope_with_no_token_and_no_project_left_is_chosen_again(
    connection: _Connection, deployed_path, assertions: list
) -> None:
    connection.members = set()
    sessions = _Sessions(read_only=True)
    sessions.token = sessions.expires_at = None

    answer = await _Deployed(sessions).call('set_project_scope')

    assert answer.project is None
    assert connection.minted == [(CONFIRMED, True)]


@pytest.mark.parametrize('credential', ['kbc_at_parent', 'Bearer kbc_at_parent'], ids=['bare', 'with_scheme'])
@pytest.mark.asyncio
async def test_a_project_lost_again_after_it_was_back_is_told_again(
    connection: _Connection, deployed_path, monkeypatch: pytest.MonkeyPatch, credential: str
) -> None:
    # A session limited to chosen projects still lists a lost one, so the stored scope can be read.
    connection.pinned = True
    server, _ = _kai(monkeypatch, connection, list(CONFIRMED))
    request = {'headers': {'X-StorageApi-Token': credential, 'X-Conversation-Id': 'c1'}}
    now = time.time()
    notices: list[int] = []

    for members in ({83, 90}, set(CONFIRMED), {83, 90}):
        connection.members = members
        monkeypatch.setattr('time.time', lambda moment=now: moment)
        notices.append(len((await server.call(**request)).notices))
        # Past the life of the token and of what is remembered.
        now += connection.lifetime + 1

    assert notices == [1, 0, 1]


@pytest.mark.parametrize(
    ('tool', 'arguments', 'annotations', 'swaps'),
    [
        ('get_project_info', {'project_id': 83}, None, 1),
        ('get_buckets', {}, SimpleNamespace(read_only_hint=True), len(CONFIRMED)),
    ],
    ids=['one_project', 'every_project'],
)
@pytest.mark.parametrize('read_only', [False, True], ids=['writable', 'read_only'])
@pytest.mark.asyncio
async def test_with_assertions_another_project_gets_the_grant_of_the_request(
    connection: _Connection,
    deployed_path,
    monkeypatch: pytest.MonkeyPatch,
    read_only: bool,
    tool: str,
    arguments: dict,
    annotations: object,
    swaps: int,
) -> None:
    monkeypatch.setenv('KEBOOLA_MCP_ASSERTION_ENABLED', 'true')
    start = time.time()
    sessions = _Sessions(read_only=read_only)
    # Not yet due for renewal when the request starts, due a moment later.
    sessions.token = 'kbc_at_valid'
    sessions.expires_at = datetime.fromtimestamp(start + 60.5, tz=timezone.utc)
    create = SessionStateMiddleware.create_session_state
    swap = MultiProjectMiddleware._swap_project
    grants = []

    async def _create(*args, **kwargs):
        state = await create(*args, **kwargs)
        monkeypatch.setattr('time.time', lambda: start + 1)
        return state

    async def _swap(*args, **kwargs):
        grants.append(kwargs['assertion'])
        return await swap(*args, **kwargs)

    monkeypatch.setattr(SessionStateMiddleware, 'create_session_state', staticmethod(_create))
    monkeypatch.setattr(MultiProjectMiddleware, '_swap_project', staticmethod(_swap))
    monkeypatch.setattr('time.time', lambda: start)

    await _Deployed(sessions).call(tool, arguments=arguments, dispatch=True, annotations=annotations)

    assert [(grant.credential, grant.refusal) for grant in grants] == [('kbc_at_valid', None)] * swaps
