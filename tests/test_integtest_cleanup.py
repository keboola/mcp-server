from unittest.mock import AsyncMock

import httpx
import pytest
from pytest_mock import MockerFixture

from integtests.cleanup import purge_configuration
from keboola_mcp_server.clients.base import RawKeboolaClient
from keboola_mcp_server.clients.storage import AsyncStorageClient


@pytest.mark.asyncio
@pytest.mark.parametrize(
    'failure',
    [
        pytest.param(httpx.Response(503, text='upstream connect error or disconnect/reset before headers'), id='503'),
        pytest.param(httpx.ReadTimeout('lost response'), id='read_timeout'),
        pytest.param(httpx.ReadError('connection reset'), id='read_error'),
        pytest.param(httpx.Response(500, json={}), id='500'),
    ],
)
async def test_purge_configuration_repeats_an_unclear_delete_until_404(
    mocker: MockerFixture, failure: httpx.Response | Exception
) -> None:
    """Through the real client and transport: a failed cleanup DELETE is repeated until Connection answers 404."""
    send = mocker.patch.object(
        httpx.AsyncHTTPTransport,
        'handle_async_request',
        side_effect=[failure, httpx.Response(204), httpx.Response(204), httpx.Response(404, json={'error': 'gone'})],
    )
    mocker.patch('httpx_retries.Retry.asleep', new=AsyncMock())
    pause = mocker.patch('integtests.cleanup.asyncio.sleep', new=AsyncMock())
    raw_client = RawKeboolaClient(base_api_url='https://api.example.com', api_token='test-token')

    await purge_configuration(AsyncStorageClient(raw_client=raw_client, branch_id='123'), 'c', '1')

    assert send.await_count == 4
    assert pause.await_count == 1  # only after the failed DELETE
