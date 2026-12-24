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
async def _serve(**config):
    """The HTTP server as `run_server` wires it; yields its base URL."""
    _, app = create_http_app(Config(storage_api_url=STACK, **config), stateless_http=True)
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
        {'X-StorageApi-Token': STORAGE_TOKEN, 'Authorization': f'Bearer {POD}'},
        {'X-Storage-Token': STORAGE_TOKEN, 'Authorization': POD},
    ],
    ids=['beside_storage_api_token', 'beside_storage_token'],
)
@pytest.mark.asyncio
async def test_a_pod_token_in_authorization_beside_a_storage_token_is_ignored(downstream, headers) -> None:
    async with _serve() as url, Client(StreamableHttpTransport(f'{url}/mcp', headers=headers)) as client:
        tools = await client.list_tools()

    assert tools
    assert downstream
    assert not [r for r in downstream if any(POD in value for value in r.headers.values())]


@pytest.mark.parametrize(
    'headers',
    [
        {'X-StorageApi-Token': '', 'Authorization': f'Bearer {POD}'},
        {'X-StorageApi-Token': STORAGE_TOKEN, 'X-Bearer-Token': POD},
        {'X-StorageApi-Token': POD, 'Authorization': f'Bearer {POD}'},
    ],
    ids=['empty_storage_token', 'in_the_bearer_header', 'in_the_storage_header'],
)
@pytest.mark.asyncio
async def test_a_pod_token_is_still_refused_where_it_would_be_read(downstream, headers) -> None:
    async with _serve() as url, httpx.AsyncClient() as client:
        response = await client.post(f'{url}/mcp', json={}, headers=headers)

    assert response.status_code == 403
    assert downstream == []


@pytest.mark.parametrize(
    'headers',
    [
        {'Authorization': f'Bearer {POD}'},
        {'X-StorageApi-Token': POD},
        {'X-Bearer-Token': POD},
    ],
    ids=['authorization', 'storage_header', 'bearer_header'],
)
@pytest.mark.parametrize('path', ['/', '/health-check', '/nowhere', '/sse'])
@pytest.mark.asyncio
async def test_a_route_which_reads_no_credential_ignores_a_pod_token(downstream, path, headers) -> None:
    async with _serve() as url, httpx.AsyncClient() as client:
        response = await client.get(f'{url}{path}', headers=headers)
        without = await client.get(f'{url}{path}')

    assert response.status_code == without.status_code
    assert downstream == []


@pytest.mark.parametrize(
    ('own_token', 'headers'),
    [
        (STORAGE_TOKEN, {'Authorization': f'Bearer {POD}'}),
        ('kbc_at_own', {'Authorization': f'Bearer {POD}'}),
        ('kbc_at_own', {'X-Bearer-Token': POD}),
    ],
    ids=['legacy', 'programmatic', 'programmatic_replaces_the_bearer'],
)
@pytest.mark.asyncio
async def test_a_server_with_its_own_token_ignores_a_pod_token(downstream, own_token, headers) -> None:
    async with (
        _serve(storage_token=own_token) as url,
        Client(StreamableHttpTransport(f'{url}/mcp', headers={**headers, 'X-KBC-ProjectId': '18'})) as client,
    ):
        await client.call_tool_mcp('get_buckets', {})

    sent = [' '.join(request.headers.values()) for request in downstream]
    assert any(own_token in values for values in sent)
    assert not any(POD in values for values in sent)


@pytest.mark.parametrize(
    ('own_token', 'headers'),
    [
        (STORAGE_TOKEN, {'X-Bearer-Token': POD}),
        (STORAGE_TOKEN, {'X-StorageApi-Token': POD}),
        ('kbc_at_own', {'X-StorageApi-Token': POD}),
    ],
    ids=['bearer_beside_a_legacy_token', 'header_replaces_legacy', 'header_replaces_programmatic'],
)
@pytest.mark.parametrize('path', ['/mcp', '/preview/configuration'])
@pytest.mark.asyncio
async def test_a_server_with_its_own_token_refuses_a_pod_token_it_would_send(
    downstream, path, own_token, headers
) -> None:
    async with _serve(storage_token=own_token) as url, httpx.AsyncClient() as client:
        response = await client.post(f'{url}{path}', json={}, headers=headers)

    assert response.status_code == 403
    assert downstream == []


@pytest.mark.parametrize(
    'setting', [('X-Workspace-Id', 'abc'), ('X-Workspace-Scope', 'foo'), ('X-Storage-Api-Url', '?x')]
)
@pytest.mark.asyncio
async def test_a_malformed_setting_header_does_not_fail_the_refusal_check(downstream, setting) -> None:
    async with _serve() as url, httpx.AsyncClient() as client:
        response = await client.get(f'{url}/health-check', headers=dict([setting]))

    assert response.status_code == 200
