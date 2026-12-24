"""Over a real HTTP server: a pod token is refused before anything is passed on, other credentials are not."""

import asyncio
import base64
import contextlib
import json
import socket

import httpx
import pytest
import uvicorn
from fastmcp import Client
from fastmcp.client.transports import StreamableHttpTransport

from keboola_mcp_server.cli import create_http_app
from keboola_mcp_server.config import Config
from keboola_mcp_server.pod_identity import is_pod_token

STACK = 'https://connection.test.keboola.com'
STORAGE_TOKEN = '18-synthetic'


def _jwt(claims: object) -> str:
    """A synthetic, unsigned token with the given payload."""
    parts = [{'alg': 'none'}, claims]
    encoded = [base64.urlsafe_b64encode(json.dumps(part).encode()).decode().rstrip('=') for part in parts]
    return '.'.join([*encoded, 'sig'])


POD = _jwt({'sub': 'system:serviceaccount:synthetic:app-record-1-1'})
OTHER_JWT = _jwt({'sub': 'user-1'})


@pytest.mark.parametrize(
    ('token', 'expected'),
    [
        (POD, True),
        (OTHER_JWT, False),
        (_jwt({'iss': 'x'}), False),
        (_jwt({'sub': 1}), False),
        (_jwt(['system:serviceaccount:a:b']), False),
        (f'kbc_txn_{POD}', False),
        ('kbc_at_abc', False),
        ('kbc_pat_abc', False),
        (STORAGE_TOKEN, False),
        ('a.!!!.c', False),
        ('a.b.c', False),
        ('', False),
        # One payload of each length modulo three: two of them need base64 padding added.
        (_jwt({'sub': 'system:serviceaccount:a:b'}), True),
        (_jwt({'sub': 'system:serviceaccount:a:bc'}), True),
        (_jwt({'sub': 'system:serviceaccount:a:bcd'}), True),
        (f"a.{base64.urlsafe_b64encode(b'[' * 100_000).decode()}.c", False),
    ],
)
def test_is_pod_token(token: str, expected: bool) -> None:
    assert is_pod_token(token) is expected


@pytest.fixture
def downstream(monkeypatch: pytest.MonkeyPatch) -> list[httpx.Request]:
    sent: list[httpx.Request] = []
    real = httpx.AsyncHTTPTransport.handle_async_request

    async def _handle(transport, request: httpx.Request) -> httpx.Response:
        if request.url.host == '127.0.0.1':
            return await real(transport, request)
        sent.append(request)
        if request.url.path.endswith('/tokens/verify'):
            return httpx.Response(200, json={'owner': {'id': 18, 'features': []}, 'admin': {'role': 'admin'}})
        if request.url.path.endswith('/dev-branches'):
            return httpx.Response(200, json=[{'id': 1, 'name': 'Main', 'isDefault': True}])
        return httpx.Response(200, json=[] if request.method == 'GET' else {})

    monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
    monkeypatch.setattr(httpx.AsyncHTTPTransport, 'handle_async_request', _handle)
    return sent


@contextlib.asynccontextmanager
async def _serve(switch: str | None = 'true'):
    """The HTTP server as `run_server` wires it; yields its base URL."""
    config = Config(storage_api_url=STACK, keboola_mcp_assertion_enabled=switch)
    _, app = create_http_app(config, stateless_http=True)
    with socket.socket() as sock:
        sock.bind(('127.0.0.1', 0))
        port = sock.getsockname()[1]
    server = uvicorn.Server(uvicorn.Config(app, host='127.0.0.1', port=port, log_level='warning'))
    task = asyncio.create_task(server.serve())
    try:
        for _ in range(100):
            if server.started:
                break
            await asyncio.sleep(0.05)
        yield f'http://127.0.0.1:{port}'
    finally:
        server.should_exit = True
        await asyncio.wait_for(task, 10)


@pytest.mark.parametrize(
    'headers',
    [
        [('Authorization', f'Bearer {POD}')],
        [('Authorization', POD)],
        [('X-Bearer-Token', POD), ('X-StorageApi-Token', STORAGE_TOKEN)],
        [('Bearer-Token', POD)],
        [('KBC_Bearer_Token', POD)],
        [('X-StorageApi-Token', POD)],
        [('X-StorageApi-Token', f'x Bearer {POD}')],
        [('X-StorageApi-Token', f'{OTHER_JWT},{POD}')],
        [('X-StorageApi-Token', f'{OTHER_JWT} {POD}')],
        [('Authorization', f'Bearer {OTHER_JWT}, Bearer {POD}')],
        [('X-Workspace-Id', 'abc'), ('X-StorageApi-Token', POD)],
        [('KBC-Storage-Token', POD)],
        [('Storage-Api-Token', POD)],
        [('X-StorageApi-Token', STORAGE_TOKEN), ('X-StorageApi-Token', POD)],
        [('X-StorageApi-Token', POD), ('X-StorageApi-Token', STORAGE_TOKEN)],
    ],
)
@pytest.mark.parametrize('path', ['/mcp', '/mcp/', '/sse', '/preview/configuration'])
@pytest.mark.asyncio
async def test_a_pod_token_is_refused_before_anything_is_passed_on(downstream, path, headers) -> None:
    async with _serve() as url, httpx.AsyncClient() as client:
        response = await client.post(f'{url}{path}', json={}, headers=headers)

    assert response.status_code == 403
    assert response.json()['error'] == 'auth.podIdentityRefused'
    assert downstream == []


@pytest.mark.parametrize(
    'headers',
    [
        {'X-StorageApi-Token': STORAGE_TOKEN},
        {'X-StorageApi-Token': STORAGE_TOKEN, 'X-Bearer-Token': OTHER_JWT},
        {'X-StorageApi-Token': 'kbc_at_abc', 'X-KBC-ProjectId': '18'},
        {'Authorization': 'Bearer kbc_at_abc', 'X-KBC-ProjectId': '18'},
        {'Authorization': 'Bearer kbc_pat_abc', 'X-KBC-ProjectId': '18'},
    ],
    ids=['storage_token', 'other_jwt', 'session_token_header', 'session_token', 'personal_access_token'],
)
@pytest.mark.asyncio
async def test_other_credentials_work_as_before(downstream, headers) -> None:
    async with _serve() as url, Client(StreamableHttpTransport(f'{url}/mcp', headers=headers)) as client:
        tools = await client.list_tools()

    assert tools
    assert downstream


@pytest.mark.parametrize(
    'headers',
    [
        {'Authorization': f'Bearer {POD}'},
        {'X-StorageApi-Token': POD},
        {'X-Bearer-Token': POD},
    ],
    ids=['authorization', 'storage_header', 'bearer_header'],
)
@pytest.mark.parametrize('switch', [None, 'false', 'treu'])
@pytest.mark.asyncio
async def test_without_the_switch_a_pod_token_is_not_looked_for(downstream, switch, headers) -> None:
    initialize = {
        'jsonrpc': '2.0',
        'id': 1,
        'method': 'initialize',
        'params': {'protocolVersion': '2025-06-18', 'capabilities': {}, 'clientInfo': {'name': 't', 'version': '1'}},
    }
    accept = {'Accept': 'application/json, text/event-stream'}
    async with _serve(switch) as url, httpx.AsyncClient() as client:
        response = await client.post(f'{url}/mcp', json=initialize, headers={**headers, **accept})

    assert response.status_code == 200


@pytest.mark.parametrize(
    'setting', [('X-Workspace-Id', 'abc'), ('X-Workspace-Scope', 'foo'), ('X-Storage-Api-Url', '?x')]
)
@pytest.mark.asyncio
async def test_a_malformed_setting_header_does_not_fail_the_refusal_check(downstream, setting) -> None:
    async with _serve() as url, httpx.AsyncClient() as client:
        response = await client.get(f'{url}/health-check', headers=dict([setting]))

    assert response.status_code == 200
