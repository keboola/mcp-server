"""A confirmed scope holds for the later requests of a conversation, over real transports."""

import asyncio
import contextlib
import socket
import time
from unittest.mock import MagicMock, patch

import httpx
import httpx2
import pytest
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport

from keboola_mcp_server.auth_login import ScopedToken, TokenSet
from keboola_mcp_server.config import Config, ServerRuntimeInfo
from keboola_mcp_server.mcp import SCOPE_CREDENTIAL_KEY, ServerState, remember_scope
from keboola_mcp_server.scope import SCOPE_KEY, SessionScope
from keboola_mcp_server.server import create_server

STACK = 'https://connection.test.keboola.com'
WRITE = ('update_descriptions', {'updates': [{'item_id': 'in.c-bucket', 'description': 'x'}]})


@pytest.fixture(autouse=True)
def connection_fake(monkeypatch: pytest.MonkeyPatch) -> None:
    real = httpx.AsyncHTTPTransport.handle_async_request

    async def _handle(transport, request: httpx.Request) -> httpx.Response:
        if request.url.host == '127.0.0.1':
            return await real(transport, request)
        if request.url.path.endswith('/tokens/verify'):
            return httpx.Response(200, json={'owner': {'id': 18}, 'admin': {'role': 'admin'}})
        return httpx.Response(200, json=[] if request.method == 'GET' else {})

    async def _exchange(_url, *, subject_token, project_ids, read_only) -> ScopedToken:
        return ScopedToken(
            access_token='kbc_at_scoped', expires_at=time.time() + 3600, project_ids=project_ids, read_only=read_only
        )

    monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
    monkeypatch.setattr(httpx.AsyncHTTPTransport, 'handle_async_request', _handle)
    monkeypatch.setattr('keboola_mcp_server.tools.project.exchange_scoped_token', _exchange)


@contextlib.asynccontextmanager
async def _serve(transport: str, storage_token: str | None = 'kbc_at_x'):
    """Yields what a `Client` connects to."""
    info = ServerRuntimeInfo(transport=transport, stateless_http=False)
    config = Config(storage_api_url=STACK, storage_token=storage_token, project_id='18')
    server = create_server(config, runtime_info=info)
    if transport == 'stdio':
        yield server
        return
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
    task = asyncio.create_task(
        server.run_http_async(
            transport='streamable-http', host='127.0.0.1', port=port, stateless_http=False, show_banner=False
        )
    )
    try:
        for _ in range(100):
            await asyncio.sleep(0.05)
            with contextlib.suppress(OSError):
                writer = (await asyncio.open_connection('127.0.0.1', port))[1]
                writer.close()
                break
        yield f'http://127.0.0.1:{port}/mcp'
    finally:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task


async def _confirm_read_only(client: Client) -> dict:
    result = await client.call_tool_mcp('set_project_scope', {'project_ids': [18], 'read_only': True})
    assert not result.is_error, result.content[0].text
    return result.structured_content


@pytest.mark.parametrize(('transport', 'mode'), [('stdio', 'auto'), ('stdio', 'legacy'), ('streamable-http', 'legacy')])
@pytest.mark.asyncio
async def test_a_confirmed_read_only_scope_refuses_the_next_write(transport: str, mode: str) -> None:
    async with _serve(transport) as target, Client(target, mode=mode) as client:
        confirmed = await _confirm_read_only(client)
        write = await client.call_tool_mcp(*WRITE)

    assert confirmed['scope_token'] is None
    assert write.is_error, write.content[0].text
    assert 'scoped read-only' in write.content[0].text


@pytest.mark.asyncio
async def test_a_client_the_server_cannot_remember_gets_a_scope_token() -> None:
    """A streamable-http client that sends self-contained requests shares no connection between them."""
    async with _serve('streamable-http') as target, Client(target, mode='auto') as client:
        confirmed = await _confirm_read_only(client)
        tools = {tool.name: tool for tool in await client.list_tools()}
        write = await client.call_tool_mcp(WRITE[0], {**WRITE[1], 'scope_token': confirmed['scope_token']})

    assert 'scope_token' in tools[WRITE[0]].input_schema['properties']
    assert write.is_error, write.content[0].text
    assert 'scoped read-only' in write.content[0].text


@pytest.mark.asyncio
async def test_the_scope_of_one_http_client_is_not_another_s() -> None:
    async with (
        _serve('streamable-http') as target,
        Client(target, mode='legacy') as first,
        Client(target, mode='legacy') as second,
    ):
        await _confirm_read_only(first)
        other = await second.call_tool_mcp(*WRITE)
        own = await first.call_tool_mcp(*WRITE)

    assert 'scoped read-only' not in other.content[0].text
    assert 'scoped read-only' in own.content[0].text


@pytest.mark.parametrize('confirmed_meanwhile', [False, True], ids=['kept', 'another_scope_wins'])
@pytest.mark.asyncio
async def test_a_reminted_token_never_replaces_a_scope_confirmed_meanwhile(
    monkeypatch: pytest.MonkeyPatch, confirmed_meanwhile: bool
) -> None:
    reminted: list[list[int]] = []
    minting, release = asyncio.Event(), asyncio.Event()

    async def _expiring(_url, *, subject_token, project_ids, read_only) -> ScopedToken:
        # The writable token of the first confirmation is due for a re-mint at once.
        lifetime = 3600 if read_only else 30
        return ScopedToken(
            access_token='kbc_at_scoped',
            expires_at=time.time() + lifetime,
            project_ids=project_ids,
            read_only=read_only,
        )

    async def _remint(_url, *, subject_token, project_ids, read_only) -> ScopedToken:
        reminted.append(project_ids)
        minting.set()
        await release.wait()
        return ScopedToken(
            access_token='kbc_at_new', expires_at=time.time() + 3600, project_ids=project_ids, read_only=read_only
        )

    monkeypatch.setattr('keboola_mcp_server.tools.project.exchange_scoped_token', _expiring)
    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', _remint)

    async with _serve('stdio') as target, Client(target) as client:
        result = await client.call_tool_mcp('set_project_scope', {'project_ids': [18]})
        assert not result.is_error, result.content[0].text
        older = asyncio.create_task(client.call_tool_mcp('get_buckets', {}))
        await asyncio.wait_for(minting.wait(), timeout=10)
        if confirmed_meanwhile:
            await asyncio.wait_for(_confirm_read_only(client), timeout=10)
        release.set()
        await asyncio.wait_for(older, timeout=10)
        write = await client.call_tool_mcp(*WRITE)

    # The next request finds a fresh token, so nothing is minted again.
    assert len(reminted) == 1
    assert ('scoped read-only' in write.content[0].text) is confirmed_meanwhile


class _Credential(httpx2.Auth):
    """The credential of the next requests: a header of an HTTP client, or the stored login of a stdio server."""

    def __init__(self) -> None:
        self.token = 'kbc_at_first'

    def auth_flow(self, request: httpx2.Request):
        request.headers['Authorization'] = f'Bearer {self.token}'
        yield request


@pytest.mark.parametrize('second_can_mint', [True, False], ids=['mints_its_own', 'cannot_mint'])
@pytest.mark.parametrize('transport', ['stdio', 'streamable-http'])
@pytest.mark.asyncio
async def test_a_scoped_token_is_never_sent_for_another_credential(
    monkeypatch: pytest.MonkeyPatch, transport: str, second_can_mint: bool
) -> None:
    credential = _Credential()
    minted_from: list[str] = []
    sent: list[str] = []

    async def _exchange(_url, *, subject_token, project_ids, read_only) -> ScopedToken:
        if subject_token == 'kbc_at_second' and not second_can_mint:
            raise httpx.ConnectError('refused')
        minted_from.append(subject_token)
        return ScopedToken(
            access_token=f'kbc_at_scoped_of_{subject_token}',
            expires_at=time.time() + 3600,
            project_ids=project_ids,
            read_only=read_only,
        )

    async def _stored_access_token(_url) -> str:
        if transport != 'stdio':
            raise RuntimeError('No stored login.')
        return credential.token

    def _stored_tokens(_url) -> TokenSet | None:
        if transport != 'stdio':
            return None
        return TokenSet(access_token=credential.token, refresh_token='r', expires_at=time.time() + 3600)

    fake = httpx.AsyncHTTPTransport.handle_async_request

    async def _record(http_transport, request: httpx.Request) -> httpx.Response:
        if request.url.host != '127.0.0.1':
            sent.append(f'{request.headers.get("Authorization")} {request.headers.get("X-StorageApi-Token")}')
        return await fake(http_transport, request)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, 'handle_async_request', _record)
    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', _exchange)
    monkeypatch.setattr('keboola_mcp_server.tools.project.exchange_scoped_token', _exchange)
    for module in ('mcp', 'tools.project'):
        monkeypatch.setattr(f'keboola_mcp_server.{module}.get_access_token', _stored_access_token)
    monkeypatch.setattr('keboola_mcp_server.mcp.load_tokens', _stored_tokens)

    async with _serve(transport, storage_token=None) as served:
        target = served if transport == 'stdio' else StreamableHttpTransport(served, auth=credential)
        async with Client(target, mode='legacy') as client:
            await _confirm_read_only(client)
            credential.token = 'kbc_at_second'
            sent.clear()
            read = await client.call_tool_mcp('get_buckets', {})
            read_sent = list(sent)
            write = await client.call_tool_mcp(*WRITE)
            # Works without a token of its own, and leaves the one of the first credential in place.
            await client.call_tool_mcp('get_accessible_projects', {})
            credential.token = 'kbc_at_first'
            sent.clear()
            back = await client.call_tool_mcp('get_buckets', {})
            back_sent = list(sent)
            credential.token = 'kbc_at_second'
            chosen_again = await client.call_tool_mcp('set_project_scope', {'project_ids': [18]})

    # Also a credential that could not open the scope may choose one.
    assert not chosen_again.is_error, chosen_again.content[0].text
    assert not any('scoped_of_kbc_at_first' in headers for headers in read_sent)
    if second_can_mint:
        assert not read.is_error, read.content[0].text
        assert any('scoped_of_kbc_at_second' in headers for headers in read_sent)
        assert write.is_error
        assert 'scoped read-only' in write.content[0].text
        assert minted_from[:2] == ['kbc_at_first', 'kbc_at_second']
    else:
        # The request goes on with the second credential itself, still read-only.
        assert not read.is_error, read.content[0].text
        assert any('kbc_at_second' in headers for headers in read_sent)
        assert not any('scoped_of_' in headers for headers in read_sent)
        assert write.is_error
        assert 'scoped read-only' in write.content[0].text
    assert not back.is_error, back.content[0].text
    if not second_can_mint:
        # The first credential still has its token: nothing was minted for it again.
        assert minted_from == ['kbc_at_first']
    assert any('scoped_of_kbc_at_first' in headers for headers in back_sent)
    assert not any('kbc_at_second' in headers for headers in back_sent)


@pytest.mark.asyncio
async def test_a_request_held_while_another_credential_writes_never_gets_the_earlier_token(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    current = 'kbc_at_first'
    held, release = asyncio.Event(), asyncio.Event()
    calls_until_held = 0
    sent: list[str] = []

    async def _exchange(_url, *, subject_token, project_ids, read_only) -> ScopedToken:
        return ScopedToken(
            access_token=f'kbc_at_scoped_of_{subject_token}',
            expires_at=time.time() + 3600,
            project_ids=project_ids,
            read_only=read_only,
        )

    async def _stored_access_token(_url) -> str:
        nonlocal calls_until_held
        token = current
        if calls_until_held:
            calls_until_held -= 1
            if not calls_until_held:
                held.set()
                await asyncio.wait_for(release.wait(), 10)
        return token

    def _stored_tokens(_url) -> TokenSet:
        return TokenSet(access_token=current, refresh_token='r', expires_at=time.time() + 3600)

    fake = httpx.AsyncHTTPTransport.handle_async_request

    async def _record(http_transport, request: httpx.Request) -> httpx.Response:
        sent.append(f'{request.headers.get("Authorization")} {request.headers.get("X-StorageApi-Token")}')
        return await fake(http_transport, request)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, 'handle_async_request', _record)
    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', _exchange)
    monkeypatch.setattr('keboola_mcp_server.tools.project.exchange_scoped_token', _exchange)
    for module in ('mcp', 'tools.project'):
        monkeypatch.setattr(f'keboola_mcp_server.{module}.get_access_token', _stored_access_token)
    monkeypatch.setattr('keboola_mcp_server.mcp.load_tokens', _stored_tokens)

    async with _serve('stdio', storage_token=None) as target, Client(target, mode='legacy') as client:
        await _confirm_read_only(client)
        current = 'kbc_at_second'
        sent.clear()
        # The first call of a request looks after the stored login; the second one comes after the scope is read.
        calls_until_held = 2
        waiting = asyncio.create_task(client.call_tool_mcp('get_buckets', {}))
        await asyncio.wait_for(held.wait(), 10)
        other = await asyncio.wait_for(client.call_tool_mcp('get_buckets', {}), 10)
        release.set()
        late = await asyncio.wait_for(waiting, 10)

    assert not other.is_error, other.content[0].text
    assert not late.is_error, late.content[0].text
    assert not any('scoped_of_kbc_at_first' in headers for headers in sent)


@pytest.mark.asyncio
async def test_a_scope_chosen_again_is_minted_from_the_presented_credential(monkeypatch: pytest.MonkeyPatch) -> None:
    minted_from: list[str] = []

    async def _exchange(_url, *, subject_token, project_ids, read_only) -> ScopedToken:
        minted_from.append(subject_token)
        return ScopedToken(
            access_token='kbc_at_scoped', expires_at=time.time() + 3600, project_ids=project_ids, read_only=read_only
        )

    async def _no_stored_login(_url) -> str:
        raise RuntimeError('No stored login.')

    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', _exchange)
    monkeypatch.setattr('keboola_mcp_server.tools.project.exchange_scoped_token', _exchange)
    for module in ('mcp', 'tools.project'):
        monkeypatch.setattr(f'keboola_mcp_server.{module}.get_access_token', _no_stored_login)
    monkeypatch.setattr('keboola_mcp_server.mcp.load_tokens', lambda _url: None)

    async with _serve('streamable-http') as target, Client(target, mode='legacy') as client:
        await _confirm_read_only(client)
        again = await client.call_tool_mcp('set_project_scope', {'project_ids': [18, 19], 'read_only': False})
        write = await client.call_tool_mcp(WRITE[0], {**WRITE[1], 'project_id': 18})

    assert not again.is_error, again.content[0].text
    assert minted_from == ['kbc_at_x', 'kbc_at_x']
    assert 'scoped read-only' not in write.content[0].text


@pytest.mark.asyncio
async def test_a_failed_renewal_runs_the_call_on_the_parent_and_the_next_one_tries_again(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    renewals: list[str] = []
    sent: list[str] = []

    async def _expiring(_url, *, subject_token, project_ids, read_only) -> ScopedToken:
        return ScopedToken(
            access_token='kbc_at_scoped', expires_at=time.time() + 30, project_ids=project_ids, read_only=read_only
        )

    async def _renew(_url, *, subject_token, project_ids, read_only) -> ScopedToken:
        renewals.append(subject_token)
        if len(renewals) == 1:
            # What Connection answers once the person lost one of the projects of the scope.
            request = httpx.Request('POST', STACK)
            raise httpx.HTTPStatusError('refused', request=request, response=httpx.Response(403, request=request))
        return ScopedToken(
            access_token='kbc_at_new', expires_at=time.time() + 3600, project_ids=project_ids, read_only=read_only
        )

    fake = httpx.AsyncHTTPTransport.handle_async_request

    async def _record(http_transport, request: httpx.Request) -> httpx.Response:
        sent.append(f'{request.headers.get("Authorization")} {request.headers.get("X-StorageApi-Token")}')
        return await fake(http_transport, request)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, 'handle_async_request', _record)
    monkeypatch.setattr('keboola_mcp_server.tools.project.exchange_scoped_token', _expiring)
    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', _renew)

    async with _serve('stdio') as target, Client(target, mode='legacy') as client:
        await _confirm_read_only(client)
        sent.clear()
        on_parent = await client.call_tool_mcp('get_buckets', {})
        parent_sent = list(sent)
        write = await client.call_tool_mcp(*WRITE)
        sent.clear()
        answered = await client.call_tool_mcp('get_buckets', {})

    assert not on_parent.is_error, on_parent.content[0].text
    assert parent_sent
    assert all('kbc_at_x' in headers for headers in parent_sent)
    assert write.is_error
    assert 'scoped read-only' in write.content[0].text
    assert not answered.is_error, answered.content[0].text
    assert renewals == ['kbc_at_x', 'kbc_at_x']
    assert all('kbc_at_new' in headers for headers in sent)


@pytest.mark.parametrize('fingerprint', ['of-a-credential', None])
def test_without_a_credential_the_conversation_keeps_no_token_and_no_handle(fingerprint: str | None) -> None:
    server_state = ServerState(
        config=Config(), runtime_info=ServerRuntimeInfo(transport='stdio'), stdio_conversation={}
    )
    ctx = MagicMock()
    ctx.session.state = {SCOPE_CREDENTIAL_KEY: fingerprint}
    ctx.request_context.lifespan_context = server_state
    scope = SessionScope(project_ids=[18], scoped_token='kbc_at_scoped', provisioned_session_id='row', confirmed=True)

    with patch.object(ServerState, 'from_context', return_value=server_state):
        remember_scope(ctx, scope)

    kept = server_state.stdio_conversation[SCOPE_KEY]
    assert kept.project_ids == [18]
    assert (kept.scoped_token, kept.provisioned_session_id) == (
        ('kbc_at_scoped', 'row') if fingerprint else (None, None)
    )


@pytest.mark.asyncio
async def test_a_renewal_refused_for_an_ended_credential_says_what_helps(monkeypatch: pytest.MonkeyPatch) -> None:
    async def _expiring(_url, *, subject_token, project_ids, read_only) -> ScopedToken:
        return ScopedToken(
            access_token='kbc_at_scoped', expires_at=time.time() + 30, project_ids=project_ids, read_only=read_only
        )

    async def _refused(_url, **_kwargs) -> ScopedToken:
        request = httpx.Request('POST', STACK)
        raise httpx.HTTPStatusError('refused', request=request, response=httpx.Response(401, request=request))

    monkeypatch.setattr('keboola_mcp_server.tools.project.exchange_scoped_token', _expiring)
    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', _refused)

    async with _serve('stdio') as target, Client(target, mode='legacy') as client:
        await _confirm_read_only(client)
        refused = await client.call_tool_mcp('get_buckets', {})

    assert refused.is_error
    assert 'A new token is needed' in refused.content[0].text


@pytest.mark.parametrize(('storage_token', 'listed'), [(None, True), ('kbc_at_x', False)], ids=['none', 'a_token'])
@pytest.mark.asyncio
async def test_a_caller_without_a_credential_sees_the_scope_token_argument(
    monkeypatch: pytest.MonkeyPatch, storage_token: str | None, listed: bool
) -> None:
    async def _no_stored_login(_url) -> str:
        raise RuntimeError('No stored login.')

    monkeypatch.setattr('keboola_mcp_server.mcp.get_access_token', _no_stored_login)
    monkeypatch.setattr('keboola_mcp_server.mcp.load_tokens', lambda _url: None)

    async with _serve('streamable-http', storage_token=storage_token) as target, Client(target, mode='legacy') as c:
        tools = await c.list_tools()

    assert tools
    assert any('scope_token' in tool.input_schema.get('properties', {}) for tool in tools) is listed


class _BearerBesideStorageToken(httpx2.Auth):
    """Callers who share a Legacy Storage token and differ in the bearer."""

    token = 'kbc_at_first'

    def auth_flow(self, request: httpx2.Request):
        request.headers['X-StorageApi-Token'] = '18-shared'
        request.headers['X-Bearer-Token'] = self.token
        yield request


@pytest.mark.asyncio
async def test_a_kept_scope_is_bound_to_the_bearer_beside_a_legacy_token(monkeypatch: pytest.MonkeyPatch) -> None:
    sent: list[str] = []

    async def _exchange(_url, *, subject_token, project_ids, read_only) -> ScopedToken:
        return ScopedToken(
            access_token=f'kbc_at_scoped_of_{subject_token}',
            expires_at=time.time() + 3600,
            project_ids=project_ids,
            read_only=read_only,
        )

    async def _no_stored_login(_url) -> str:
        raise RuntimeError('No stored login.')

    fake = httpx.AsyncHTTPTransport.handle_async_request

    async def _record(http_transport, request: httpx.Request) -> httpx.Response:
        if request.url.host != '127.0.0.1':
            sent.append(f'{request.headers.get("Authorization")} {request.headers.get("X-StorageApi-Token")}')
        return await fake(http_transport, request)

    monkeypatch.setattr(httpx.AsyncHTTPTransport, 'handle_async_request', _record)
    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', _exchange)
    monkeypatch.setattr('keboola_mcp_server.tools.project.exchange_scoped_token', _exchange)
    for module in ('mcp', 'tools.project'):
        monkeypatch.setattr(f'keboola_mcp_server.{module}.get_access_token', _no_stored_login)
    monkeypatch.setattr('keboola_mcp_server.mcp.load_tokens', lambda _url: None)

    credential = _BearerBesideStorageToken()
    async with (
        _serve('streamable-http', storage_token=None) as url,
        Client(StreamableHttpTransport(url, auth=credential), mode='legacy') as client,
    ):
        # Two projects, so that reads fan out with the kept scoped token.
        scoped = await client.call_tool_mcp('set_project_scope', {'project_ids': [18, 19]})
        assert not scoped.is_error, scoped.content[0].text
        sent.clear()
        await client.call_tool_mcp('get_buckets', {})
        assert any('scoped_of_kbc_at_first' in headers for headers in sent)
        credential.token = 'kbc_at_second'
        sent.clear()
        read = await client.call_tool_mcp('get_buckets', {})

    assert not read.is_error, read.content[0].text
    assert any('scoped_of_kbc_at_second' in headers for headers in sent)
    assert not any('scoped_of_kbc_at_first' in headers for headers in sent)
