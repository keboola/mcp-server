"""A confirmed scope holds for the later requests of a conversation, over real transports."""

import asyncio
import contextlib
import socket
import time

import httpx
import pytest
from fastmcp import Client

from keboola_mcp_server.auth_login import ScopedToken
from keboola_mcp_server.config import Config, ServerRuntimeInfo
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
async def _serve(transport: str):
    """Yields what a `Client` connects to."""
    info = ServerRuntimeInfo(transport=transport, stateless_http=False)
    server = create_server(Config(storage_api_url=STACK, storage_token='kbc_at_x', project_id='18'), runtime_info=info)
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
        # Only the older request waits; the confirmation re-mints too before it replaces the scope.
        if not minting.is_set():
            minting.set()
            await release.wait()
        return ScopedToken(
            access_token='kbc_at_new', expires_at=time.time() + 3600, project_ids=project_ids, read_only=read_only
        )

    monkeypatch.setattr('keboola_mcp_server.tools.project.exchange_scoped_token', _expiring)
    monkeypatch.setattr('keboola_mcp_server.mcp.exchange_scoped_token', _remint)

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
    assert len(reminted) == (2 if confirmed_meanwhile else 1)
    assert ('scoped read-only' in write.content[0].text) is confirmed_meanwhile
