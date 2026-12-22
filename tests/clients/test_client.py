import importlib.metadata
import json
import logging
from collections.abc import Mapping
from typing import Any
from unittest.mock import AsyncMock, Mock, PropertyMock, patch

import httpx
import pytest
from httpx_retries import RetryTransport
from pytest_mock import MockerFixture

from keboola_mcp_server.clients import client as client_module
from keboola_mcp_server.clients.auth_bridge import (
    READ_ONLY_CREDENTIAL_REFUSED,
    StorageTokenExchangeError,
    StorageTokenResolver,
)
from keboola_mcp_server.clients.base import (
    RETRY_UNPROCESSED,
    KeboolaServiceClient,
    RawKeboolaClient,
    RetryPolicy,
    UnknownOutcomeError,
)
from keboola_mcp_server.clients.client import BranchNotFoundError, KeboolaClient, get_metadata_property
from keboola_mcp_server.clients.storage import AsyncStorageClient
from keboola_mcp_server.config import ServerRuntimeInfo, pass_on_bearer_enabled
from keboola_mcp_server.errors import is_caller_error
from keboola_mcp_server.mcp import build_tracing_headers
from keboola_mcp_server.scope import READ_ONLY_SCOPE_UNBOUNDED_REFUSAL

# The calls that repeat only a provably unprocessed request (RETRY_UNPROCESSED).
_UNPROCESSED_ONLY_CALLS = [
    pytest.param('merge_request_request_review', {'merge_request_id': 7}, id='request_review'),
    pytest.param('merge_request_approve', {'merge_request_id': 7}, id='approve'),
    pytest.param('merge_request_request_changes', {'merge_request_id': 7}, id='request_changes'),
    pytest.param('merge_request_merge', {'merge_request_id': 7}, id='merge'),
    pytest.param('configuration_delete', {'component_id': 'c', 'configuration_id': '1'}, id='delete'),
]


@pytest.fixture
def keboola_client() -> KeboolaClient:
    return KeboolaClient(storage_api_url='https://connection.test.keboola.com', legacy_storage_token='test-token')


@pytest.fixture
def mock_http_request() -> httpx.Request:
    """Create a mock HTTP request."""
    request = Mock(spec=httpx.Request)
    request.url = 'https://api.example.com/test'
    request.method = 'GET'
    request.headers = {}
    return request


@pytest.fixture
def mock_http_response_500(mock_http_request: httpx.Request) -> httpx.Response:
    """Create a mock HTTP response with 500 status."""
    response = Mock(spec=httpx.Response)
    response.status_code = 500
    response.reason_phrase = 'Internal Server Error'
    response.url = 'https://api.example.com/test'
    response.request = mock_http_request
    response.is_error = True
    response.raise_for_status.side_effect = httpx.HTTPStatusError(
        message=f"{response.reason_phrase} for url '{response.url}'", request=mock_http_request, response=response
    )
    return response


@pytest.fixture
def mock_http_response_404(mock_http_request: httpx.Request) -> httpx.Response:
    """Create a mock HTTP response with 404 status."""
    response = Mock(spec=httpx.Response)
    response.status_code = 404
    response.reason_phrase = 'Not Found'
    response.url = 'https://api.example.com/test'
    response.request = mock_http_request
    response.is_error = True
    response.raise_for_status.side_effect = httpx.HTTPStatusError(
        message=f"{response.reason_phrase} for url '{response.url}'", request=mock_http_request, response=response
    )
    return response


@pytest.fixture
def mock_http_response_401(mock_http_request: httpx.Request) -> httpx.Response:
    """Create a mock HTTP response with 401 status."""
    response = Mock(spec=httpx.Response)
    response.status_code = 401
    response.reason_phrase = 'Unauthorized'
    response.url = 'https://api.example.com/test'
    response.request = mock_http_request
    response.is_error = True
    response.raise_for_status.side_effect = httpx.HTTPStatusError(
        message=f"{response.reason_phrase} for url '{response.url}'", request=mock_http_request, response=response
    )
    return response


class TestRawKeboolaClient:
    """Test suite for enhanced HTTP client error handling."""

    @pytest.fixture
    def raw_client(self) -> RawKeboolaClient:
        """Create a RawKeboolaClient instance for testing."""
        return RawKeboolaClient(base_api_url='https://api.example.com', api_token='test-token')

    @pytest.mark.parametrize(
        ('retry', 'expected_type'),
        [
            pytest.param(True, RetryTransport, id='default_retries'),
            pytest.param(False, httpx.AsyncHTTPTransport, id='opt_out'),
            pytest.param(RETRY_UNPROCESSED, RetryTransport, id='unprocessed_only'),
        ],
    )
    def test_create_transport_retry_opt_out(
        self, raw_client: RawKeboolaClient, retry: RetryPolicy, expected_type: type
    ) -> None:
        """A call that starts a non-idempotent operation (e.g. a merge job) can opt out of the retry policy."""
        transport = raw_client._create_transport(retry=retry)

        assert type(transport) is expected_type

    @pytest.mark.asyncio
    @pytest.mark.parametrize('retry', [True, False], ids=['default_retries', 'opt_out'])
    async def test_post_passes_the_retry_choice_to_its_transport(
        self, raw_client: RawKeboolaClient, mocker, retry: bool
    ) -> None:
        """A POST that starts a non-idempotent operation (a draft workload) is sent once, never retried."""
        transport = httpx.MockTransport(lambda request: httpx.Response(201, json={}))
        create_transport = mocker.patch.object(raw_client, '_create_transport', return_value=transport)

        await raw_client.post('drafts', data={}, retry=retry)

        create_transport.assert_called_once_with(retry=retry)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('responses', 'retry', 'expected_calls', 'expected_error'),
        [
            pytest.param(
                [(409, {'context': {'reason': 'appBusy'}}), (201, {'ok': True})], True, 2, None, id='busy_then_ok'
            ),
            pytest.param([(409, {'context': {'reason': 'appBusy'}})] * 5, True, 4, 'appBusy', id='busy_gives_up'),
            pytest.param([(409, {'context': {'reason': 'openDrafts'}})], True, 1, 'openDrafts', id='other_reason'),
            pytest.param([(409, {'error': 'no reason'})], True, 1, '409', id='no_reason'),
            pytest.param([(409, {'context': {'reason': 'appBusy'}})], False, 1, 'appBusy', id='retry_opt_out'),
        ],
    )
    async def test_post_retries_app_busy_conflict_a_few_times(
        self,
        raw_client: RawKeboolaClient,
        mocker,
        responses: list[tuple[int, dict]],
        retry: bool,
        expected_calls: int,
        expected_error: str | None,
    ) -> None:
        """A 409 `appBusy` is repeated a bounded number of times; any other 409 and an opted-out call are not."""
        sleep = mocker.patch('keboola_mcp_server.clients.base.asyncio.sleep', new_callable=AsyncMock)
        queue = list(responses)
        calls: list[httpx.Request] = []

        def handler(request: httpx.Request) -> httpx.Response:
            calls.append(request)
            status, body = queue.pop(0)
            return httpx.Response(status, json=body)

        mocker.patch.object(raw_client, '_create_transport', return_value=httpx.MockTransport(handler))

        if expected_error is None:
            assert await raw_client.post('x', data={'a': 1}, retry=retry) == {'ok': True}
        else:
            with pytest.raises(httpx.HTTPStatusError, match=expected_error):
                await raw_client.post('x', data={'a': 1}, retry=retry)

        assert len(calls) == expected_calls
        assert sleep.await_count == (expected_calls - 1 if retry else 0)

    @pytest.mark.asyncio
    async def test_post_returns_an_empty_dict_for_no_content(self, raw_client: RawKeboolaClient, mocker) -> None:
        transport = httpx.MockTransport(lambda request: httpx.Response(204))
        mocker.patch.object(raw_client, '_create_transport', return_value=transport)

        assert await raw_client.post('x', data={}) == {}

    @pytest.mark.asyncio
    async def test_service_client_post_forwards_the_retry_opt_out(self) -> None:
        """A service client's non-idempotent POST reaches the raw client still opted out of retries."""
        raw_client = Mock(spec=RawKeboolaClient)
        raw_client.post = AsyncMock(return_value={})

        await KeboolaServiceClient(raw_client).post('drafts', data={}, retry=False)

        raw_client.post.assert_awaited_once_with(endpoint='drafts', data={}, params=None, timeout=None, retry=False)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('method', 'kwargs'), _UNPROCESSED_ONLY_CALLS)
    @pytest.mark.parametrize('first', ['read_timeout', 'read_error', 409, 500, 502, 503, 504])
    async def test_unclear_outcome_is_not_repeated(
        self, raw_client: RawKeboolaClient, mocker: MockerFixture, first: str | int, method: str, kwargs: dict[str, Any]
    ) -> None:
        """
        Through the real transport: after a read timeout, a lost response or a 409/5xx the request may have been
        processed (a proxy 502/503 "reset before headers" included), so it is sent once and the failure is reported.
        """
        transport_failures = {'read_timeout': httpx.ReadTimeout('slow'), 'read_error': httpx.ReadError('reset')}
        failure = transport_failures.get(first) or httpx.Response(first, json={})
        send = mocker.patch.object(
            httpx.AsyncHTTPTransport, 'handle_async_request', side_effect=[failure, httpx.Response(200, json={'id': 1})]
        )
        mocker.patch('httpx_retries.Retry.asleep', new=AsyncMock())

        unknown = method != 'merge_request_merge' and first != 409 and first != 500
        # merge keeps its own handling of a lost response (it re-reads the merge request), so it gets the raw error
        raw_error = type(transport_failures[first]) if first in transport_failures else httpx.HTTPStatusError
        with pytest.raises(UnknownOutcomeError if unknown else raw_error) as raised:
            await getattr(AsyncStorageClient(raw_client=raw_client, branch_id='123'), method)(**kwargs)

        assert send.await_count == 1
        if unknown:
            reasons = {'read_timeout': 'a timeout', 'read_error': 'the response was lost'}
            reason = reasons.get(first, f'HTTP {first}')
            assert f'is unknown ({reason}):' in str(raised.value)
            assert not is_caller_error(raised.value)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('method', 'kwargs'), _UNPROCESSED_ONLY_CALLS)
    @pytest.mark.parametrize('first', [429, 'connect_error', 'connect_timeout'])
    async def test_provably_unprocessed_request_is_repeated(
        self, raw_client: RawKeboolaClient, mocker: MockerFixture, first: str | int, method: str, kwargs: dict[str, Any]
    ) -> None:
        """A 429 is refused before processing, and a connection error is raised before the request is sent."""
        failures = {'connect_error': httpx.ConnectError('refused'), 'connect_timeout': httpx.ConnectTimeout('slow')}
        failure = failures.get(first) or httpx.Response(first, json={})
        send = mocker.patch.object(
            httpx.AsyncHTTPTransport, 'handle_async_request', side_effect=[failure, httpx.Response(200, json={'id': 1})]
        )
        mocker.patch('httpx_retries.Retry.asleep', new=AsyncMock())

        await getattr(AsyncStorageClient(raw_client=raw_client, branch_id='123'), method)(**kwargs)

        assert send.await_count == 2

    @pytest.mark.asyncio
    async def test_unprocessed_retry_gives_up_after_three_attempts(
        self, raw_client: RawKeboolaClient, mocker: MockerFixture
    ) -> None:
        send = mocker.patch.object(
            httpx.AsyncHTTPTransport, 'handle_async_request', side_effect=[httpx.Response(429, json={})] * 4
        )
        mocker.patch('httpx_retries.Retry.asleep', new=AsyncMock())

        with pytest.raises(httpx.HTTPStatusError):
            await AsyncStorageClient(raw_client=raw_client, branch_id='123').merge_request_approve(7)

        assert send.await_count == 3

    @pytest.mark.asyncio
    @pytest.mark.parametrize(('retry_after', 'expected_sleep'), [('1', 1.0), ('60', 10.0)], ids=['honoured', 'capped'])
    async def test_unprocessed_retry_honours_retry_after(
        self, raw_client: RawKeboolaClient, mocker: MockerFixture, retry_after: str, expected_sleep: float
    ) -> None:
        mocker.patch.object(
            httpx.AsyncHTTPTransport,
            'handle_async_request',
            side_effect=[httpx.Response(429, headers={'Retry-After': retry_after}), httpx.Response(204)],
        )
        sleep = mocker.patch('httpx_retries.retry.asyncio.sleep', new=AsyncMock())

        await AsyncStorageClient(raw_client=raw_client, branch_id='123').configuration_delete('c', '1')

        sleep.assert_awaited_once_with(expected_sleep)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('method', 'kwargs'),
        [
            pytest.param('merge_request_update', {'merge_request_id': 7, 'payload': {}}, id='update'),
            pytest.param(
                'configuration_metadata_delete',
                {'component_id': 'c', 'configuration_id': '1', 'metadata_id': '2'},
                id='other_delete',
            ),
        ],
    )
    @pytest.mark.parametrize('first', ['read_timeout', 409])
    async def test_other_calls_keep_the_default_retry_policy(
        self, raw_client: RawKeboolaClient, mocker: MockerFixture, first: str | int, method: str, kwargs: dict[str, Any]
    ) -> None:
        """The control: calls outside the opt-outs are still repeated after a timeout or a 409."""
        failure = httpx.ReadTimeout('lost response') if first == 'read_timeout' else httpx.Response(first, json={})
        send = mocker.patch.object(
            httpx.AsyncHTTPTransport, 'handle_async_request', side_effect=[failure, httpx.Response(200, json={})]
        )
        mocker.patch('httpx_retries.Retry.asleep', new=AsyncMock())

        await getattr(AsyncStorageClient(raw_client=raw_client, branch_id='123'), method)(**kwargs)

        assert send.await_count == 2

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('second', 'request_count'),
        [('read_timeout', 2), (409, 2), (503, 2), (502, 2), (429, 3)],
        ids=['timeout_not_repeated', '409_not_repeated', '503_not_repeated', '502_not_repeated', '429_repeated'],
    )
    async def test_skip_trash_purge_is_repeated_only_when_unprocessed(
        self, raw_client: RawKeboolaClient, mocker: MockerFixture, second: str | int, request_count: int
    ) -> None:
        """The first DELETE succeeds; the second one (the purge) is repeated only after a provably unprocessed try."""
        failure = httpx.ReadTimeout('lost response') if second == 'read_timeout' else httpx.Response(second, json={})
        send = mocker.patch.object(
            httpx.AsyncHTTPTransport,
            'handle_async_request',
            side_effect=[httpx.Response(204), failure, httpx.Response(204)],
        )
        mocker.patch('httpx_retries.Retry.asleep', new=AsyncMock())
        call = AsyncStorageClient(raw_client=raw_client, branch_id='123').configuration_delete(
            component_id='c', configuration_id='1', skip_trash=True
        )

        if second == 429:
            await call
        elif second == 409:
            with pytest.raises(httpx.HTTPStatusError):
                await call
        else:
            with pytest.raises(UnknownOutcomeError, match='The outcome of removing configuration c/1 from the trash'):
                await call

        assert send.await_count == request_count

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('method', 'kwargs', 'expected'),
        [
            pytest.param(
                'configuration_delete',
                {'component_id': 'keboola.ex-db', 'configuration_id': '42'},
                'The outcome of deleting configuration keboola.ex-db/42 is unknown (HTTP 503): the delete may or may '
                "not have been applied. Read the configuration's current state with get_configs before repeating it: "
                'repeating a delete that already went through removes the configuration permanently instead of moving '
                'it to the trash.',
                id='delete',
            ),
            pytest.param(
                'merge_request_approve',
                {'merge_request_id': 7},
                'The outcome of approving merge request 7 is unknown (HTTP 503): the change may or may not have been '
                "applied. Read the merge request's current state with get_merge_requests before repeating it.",
                id='approve',
            ),
        ],
    )
    async def test_unknown_outcome_message(
        self, raw_client: RawKeboolaClient, mocker: MockerFixture, method: str, kwargs: dict[str, Any], expected: str
    ) -> None:
        mocker.patch.object(httpx.AsyncHTTPTransport, 'handle_async_request', return_value=httpx.Response(503))

        with pytest.raises(UnknownOutcomeError) as raised:
            await getattr(AsyncStorageClient(raw_client=raw_client, branch_id='123'), method)(**kwargs)

        assert str(raised.value) == expected

    @pytest.mark.asyncio
    @pytest.mark.parametrize('status', [400, 404, 422, 500])
    async def test_clear_failure_keeps_its_error(
        self, raw_client: RawKeboolaClient, mocker: MockerFixture, status: int
    ) -> None:
        """A 4xx or a 500 is Connection's own answer: it is not blurred into an unknown outcome."""
        mocker.patch.object(
            httpx.AsyncHTTPTransport,
            'handle_async_request',
            return_value=httpx.Response(status, json={'error': 'Refused.', 'code': 'x'}),
        )

        with pytest.raises(httpx.HTTPStatusError, match='Refused.'):
            await AsyncStorageClient(raw_client=raw_client, branch_id='123').configuration_delete('c', '1')

    def test_raise_for_status_500_with_exception_id(
        self, raw_client: RawKeboolaClient, mock_http_response_500: httpx.Response
    ):
        """Test that HTTP 500 errors are enhanced with exception ID when available."""

        # Mock response with valid JSON containing exception ID
        mock_http_response_500.json.return_value = {
            'exceptionId': 'exc-123-456',
            'message': 'Application error',
            'errorCode': 'DB_ERROR',
            'requestId': 'req-789',
        }

        match = (
            "Internal Server Error for url 'https://api.example.com/test'\n"
            'Exception ID: exc-123-456\n'
            'When contacting Keboola support please provide the exception ID.'
        )
        with pytest.raises(httpx.HTTPStatusError, match=match):
            raw_client._raise_for_status(mock_http_response_500)

    @pytest.mark.parametrize(
        ('response_fixture', 'expected_level'),
        [
            ('mock_http_response_404', 'WARNING'),
            ('mock_http_response_401', 'WARNING'),
            ('mock_http_response_500', 'ERROR'),
        ],
    )
    def test_raise_for_status_logs_api_error_by_status_class(
        self, raw_client: RawKeboolaClient, response_fixture: str, expected_level: str, request, caplog
    ):
        """4xx is the caller's/data problem (WARNING); only 5xx is an ERROR. Error details are structured fields."""
        response = request.getfixturevalue(response_fixture)
        response.json.return_value = {'error': 'boom', 'code': 'storage.tables.notFound', 'exceptionId': 'exc-1'}

        with pytest.raises(httpx.HTTPStatusError):
            raw_client._raise_for_status(response)

        records = [r for r in caplog.records if r.getMessage().startswith('API error data')]
        assert [r.levelname for r in records] == [expected_level]
        assert records[0].http_status == response.status_code
        assert records[0].error_code == 'storage.tables.notFound'
        assert records[0].exception_id == 'exc-1'

    def test_raise_for_status_500_without_exception_id(
        self, raw_client: RawKeboolaClient, mock_http_response_500: httpx.Response
    ):
        """Test that HTTP 500 errors without exception ID fall back gracefully."""

        # Mock response with JSON but no exception ID
        mock_http_response_500.json.return_value = {'message': 'Internal server error', 'errorCode': 'INTERNAL_ERROR'}

        with pytest.raises(httpx.HTTPStatusError, match="Internal Server Error for url 'https://api.example.com/test'"):
            raw_client._raise_for_status(mock_http_response_500)

    def test_raise_for_status_500_with_malformed_json(
        self, raw_client: RawKeboolaClient, mock_http_response_500: httpx.Response
    ):
        """Test that HTTP 500 errors with malformed JSON fall back to standard error handling."""

        # Mock response with invalid JSON
        type(mock_http_response_500).text = PropertyMock(return_value='Invalid JSON')
        mock_http_response_500.json.side_effect = ValueError('Invalid JSON')

        match = "Internal Server Error for url 'https://api.example.com/test'\nAPI error: Invalid JSON"
        with pytest.raises(httpx.HTTPStatusError, match=match):
            raw_client._raise_for_status(mock_http_response_500)

    def test_raise_for_status_404_uses_standard_exception(
        self, raw_client: RawKeboolaClient, mock_http_response_404: httpx.Response
    ):
        """Test that HTTP 404 errors use standard HTTPStatusError."""

        mock_http_response_404.json.return_value = {
            'exceptionId': 'exc-123-456',
            'error': 'The bucket "foo.bar.baz" was not found in the project "123"',
            'code': 'storage.buckets.notFound',
        }

        match = (
            "Not Found for url 'https://api.example.com/test'\n"
            'API error: The bucket "foo.bar.baz" was not found in the project "123"\n'
            'Exception ID: exc-123-456\n'
            'When contacting Keboola support please provide the exception ID.'
        )
        with pytest.raises(httpx.HTTPStatusError, match=match):
            raw_client._raise_for_status(mock_http_response_404)

    @pytest.mark.parametrize(
        ('request_headers', 'expect_hint'),
        [({'Authorization': 'Bearer kbc_at_x'}, True), ({'X-StorageAPI-Token': 'legacy-token'}, False)],
    )
    def test_raise_for_status_401_project_scope_hint(
        self,
        raw_client: RawKeboolaClient,
        mock_http_response_401: httpx.Response,
        request_headers: dict[str, str],
        expect_hint: bool,
    ):
        """A 401 on a programmatic (Bearer) session often means the project scope was never confirmed or has
        gone stale -- the message steers the agent to get_accessible_projects/set_project_scope instead of
        implying the credential itself is invalid. A legacy Storage token has no scope to fix: no hint."""

        mock_http_response_401.request.headers = request_headers
        mock_http_response_401.json.return_value = {'error': 'Invalid access token', 'code': 'storage.tokenInvalid'}

        with pytest.raises(httpx.HTTPStatusError) as exc_info:
            raw_client._raise_for_status(mock_http_response_401)
        assert ('set_project_scope' in str(exc_info.value)) is expect_hint

    @pytest.mark.asyncio
    async def test_get_method_integration_with_enhanced_error_handling(
        self, raw_client: RawKeboolaClient, mock_http_response_500: httpx.Response
    ):
        """Test that GET method integrates with enhanced error handling."""

        # Mock the HTTP client to return a 500 error
        with patch('httpx.AsyncClient') as mock_client_class:
            mock_client_class.return_value.__aenter__.return_value = (mock_client := AsyncMock())
            mock_client.get.return_value = mock_http_response_500
            mock_http_response_500.json.return_value = {'exceptionId': 'test-exc-123', 'message': 'Test error message'}

            match = (
                "Internal Server Error for url 'https://api.example.com/test'\n"
                'Exception ID: test-exc-123\n'
                'When contacting Keboola support please provide the exception ID.'
            )
            with pytest.raises(httpx.HTTPStatusError, match=match):
                await raw_client.get('test-endpoint')

    @pytest.mark.asyncio
    async def test_post_preserves_non_ascii_characters(self, raw_client: RawKeboolaClient):
        """Test that POST requests preserve non-ASCII characters (e.g. Czech diacritics) in JSON payloads."""
        with patch('httpx.AsyncClient') as mock_client_class:
            mock_client_class.return_value.__aenter__.return_value = (mock_client := AsyncMock())
            mock_client.post.return_value = (response := Mock(spec=httpx.Response))
            response.status_code = 200
            response.json.return_value = {}

            data = {'script': "SELECT * WHERE name = 'Česká republika'"}
            await raw_client.post('test-endpoint', data=data)

            call_kwargs = mock_client.post.call_args
            content_bytes = call_kwargs.kwargs['content']
            content_str = content_bytes.decode('utf-8')

            # Verify non-ASCII characters are preserved, not escaped to \uXXXX
            assert 'Česká republika' in content_str
            assert '\\u010c' not in content_str


class TestAsyncStorageClient:
    @pytest.fixture
    def storage_client(self, mocker: MockerFixture) -> AsyncStorageClient:
        raw = mocker.AsyncMock(RawKeboolaClient)
        return AsyncStorageClient(raw_client=raw, branch_id=None)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('limit', 'offset', 'expected_params'),
        [
            pytest.param(50, 0, {'runId': '456', 'limit': 50, 'offset': 0, 'forceUuid': 'true'}, id='basic'),
            pytest.param(10, 100, {'runId': '456', 'limit': 10, 'offset': 100, 'forceUuid': 'true'}, id='with_offset'),
        ],
    )
    async def test_list_events(
        self,
        storage_client: AsyncStorageClient,
        limit: int,
        offset: int,
        expected_params: dict[str, Any],
    ):
        """Tests list_events calls the correct endpoint with the right params."""
        storage_client.raw_client.get.return_value = []

        await storage_client.list_events(job_id='456', limit=limit, offset=offset)

        storage_client.raw_client.get.assert_called_once_with(
            endpoint='events',
            params=expected_params,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('message', 'component_id', 'configuration_id', 'event_type', 'params', 'results', 'duration', 'run_id'),
        [
            ('foo', 'bar', None, None, None, None, None, None),
            ('foo', 'bar', 'baz', 'error', {'param1': 'value1'}, {'result1': 'value1'}, 123, '987654321'),
        ],
    )
    async def test_trigger_event(
        self,
        message: str,
        component_id: str,
        configuration_id: str | None,
        event_type: str | None,
        params: Mapping[str, Any] | None,
        results: Mapping[str, Any],
        duration: int | None,
        run_id: str | None,
        keboola_client: KeboolaClient,
    ):
        with patch('httpx.AsyncClient') as mock_client_class:
            mock_client_class.return_value.__aenter__.return_value = (mock_client := AsyncMock())
            mock_client.post.return_value = (response := Mock(spec=httpx.Response))
            response.status_code = 200
            response.json.return_value = {'id': '13008826', 'uuid': '01958f48-b1fc-7f05-b9b9-8a4a7b385bc3'}

            result = await keboola_client.storage_client.trigger_event(
                message=message,
                component_id=component_id,
                configuration_id=configuration_id,
                event_type=event_type,
                params=params,
                results=results,
                duration=duration,
                run_id=run_id,
            )

            assert result == {'id': '13008826', 'uuid': '01958f48-b1fc-7f05-b9b9-8a4a7b385bc3'}
            expected_payload = {
                key: value
                for key, value in [
                    ('message', message),
                    ('component', component_id),
                    ('configurationId', configuration_id),
                    ('type', event_type),
                    ('params', params),
                    ('results', results),
                    ('duration', duration),
                    ('runId', run_id),
                ]
                if value
            }
            mock_client.post.assert_called_once_with(
                'https://connection.test.keboola.com/v2/storage/events',
                params=None,
                headers={
                    'Content-Type': 'application/json',
                    'Accept-Encoding': 'gzip',
                    'X-StorageAPI-Token': 'test-token',
                },
                content=json.dumps(expected_payload, ensure_ascii=False).encode('utf-8'),
            )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('description', 'component_access', 'expires_in', 'expected_data'),
        [
            # Basic token creation with just description
            ('Test token', None, None, {'description': 'Test token'}),
            # Token with component access
            (
                'OAuth token',
                ['keboola.ex-google-analytics-v4'],
                None,
                {'description': 'OAuth token', 'componentAccess': ['keboola.ex-google-analytics-v4']},
            ),
            # Token with expiration
            ('Short-lived token', None, 3600, {'description': 'Short-lived token', 'expiresIn': 3600}),
            # Token with all parameters
            (
                'Full token',
                ['keboola.ex-gmail', 'keboola.ex-google-analytics-v4'],
                7200,
                {
                    'description': 'Full token',
                    'componentAccess': ['keboola.ex-gmail', 'keboola.ex-google-analytics-v4'],
                    'expiresIn': 7200,
                },
            ),
        ],
    )
    async def test_token_create(
        self,
        description: str,
        component_access: list[str] | None,
        expires_in: int | None,
        expected_data: dict[str, Any],
        keboola_client: KeboolaClient,
    ):
        """Test token creation with various parameter combinations."""
        with patch('httpx.AsyncClient') as mock_client_class:
            mock_client_class.return_value.__aenter__.return_value = (mock_client := AsyncMock())
            mock_client.post.return_value = (response := Mock(spec=httpx.Response))
            response.status_code = 201
            response.json.return_value = {
                'id': '12345',
                'token': 'KBC_TOKEN_TEST_12345',
                'description': description,
                'created': '2023-01-01T00:00:00+00:00',
                'expiresIn': expires_in,
                'componentAccess': component_access or [],
            }

            result = await keboola_client.storage_client.token_create(
                description=description, component_access=component_access, expires_in=expires_in
            )

            # Verify the response
            assert result['token'] == 'KBC_TOKEN_TEST_12345'
            assert result['description'] == description

            # Verify the API call was made with correct parameters
            mock_client.post.assert_called_once_with(
                'https://connection.test.keboola.com/v2/storage/tokens',
                params=None,
                headers={
                    'Content-Type': 'application/json',
                    'Accept-Encoding': 'gzip',
                    'X-StorageAPI-Token': 'test-token',
                },
                content=json.dumps(expected_data, ensure_ascii=False).encode('utf-8'),
            )


class TestKeboolaClient:
    @pytest.fixture
    def runtime_config(self) -> ServerRuntimeInfo:
        return ServerRuntimeInfo(transport='stdio', server_id='test')

    @pytest.fixture
    def keboola_client_with_headers(self, runtime_config: ServerRuntimeInfo) -> KeboolaClient:
        headers = build_tracing_headers(runtime_config)
        return KeboolaClient(
            storage_api_url='https://connection.test.keboola.com', legacy_storage_token='test-token', headers=headers
        )

    @pytest.mark.asyncio
    async def test_keboola_client_passing_headers(self, keboola_client_with_headers: KeboolaClient):
        with patch('httpx.AsyncClient') as mock_client_class:
            mock_client_class.return_value.__aenter__.return_value = (mock_client := AsyncMock())
            mock_client.get.return_value = (response := Mock(spec=httpx.Response))
            response.status_code = 201
            response.json.return_value = {'test': 'test'}
            result = await keboola_client_with_headers.storage_client.verify_token()
            assert result == {'test': 'test'}
            kbc_version = importlib.metadata.version('keboola-mcp-server')
            mcp_version = importlib.metadata.version('mcp')
            fastmcp_version = importlib.metadata.version('fastmcp')
            mock_client.get.assert_called_once_with(
                'https://connection.test.keboola.com/v2/storage/tokens/verify',
                params=None,
                headers={
                    'Content-Type': 'application/json',
                    'Accept-Encoding': 'gzip',
                    'X-StorageAPI-Token': 'test-token',
                    'User-Agent': f'Keboola MCP Server/{kbc_version} app_env=local transport=stdio',
                    'MCP-Server-Transport': 'stdio',
                    'MCP-Server-Versions': (
                        f'keboola-mcp-server/{kbc_version} mcp/{mcp_version} fastmcp/{fastmcp_version}'
                    ),
                },
            )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('status_code', 'expected_match'),
        [
            (404, 'Branch "non-existent-branch" not found'),
            (500, 'Internal Server Error'),
        ],
        ids=['not_found', 'server_error'],
    )
    async def test_with_branch_id_http_error(
        self, keboola_client: KeboolaClient, status_code: int, expected_match: str
    ):
        with patch('httpx.AsyncClient') as mock_client_class:
            mock_client_class.return_value.__aenter__.return_value = (mock_client := AsyncMock())

            response = Mock(spec=httpx.Response)
            response.status_code = status_code
            response.is_error = True
            response.text = '{"error":"some error"}'
            response.json.return_value = {'error': 'some error'}
            response.request = Mock(spec=httpx.Request)
            response.raise_for_status.side_effect = httpx.HTTPStatusError(
                'Internal Server Error', request=response.request, response=response
            )
            mock_client.get.return_value = response

            with pytest.raises(httpx.HTTPStatusError, match=expected_match) as exc_info:
                await keboola_client.with_branch_id('non-existent-branch')
            mock_client.get.assert_called_once()
            # a 404 is typed so `SessionStateMiddleware` can serve the session from production instead
            assert isinstance(exc_info.value, BranchNotFoundError) is (status_code == 404)
            if status_code == 404:
                assert exc_info.value.branch_id == 'non-existent-branch'

    def test_metastore_client_url_derivation(self) -> None:
        client = KeboolaClient(
            storage_api_url='https://connection.canary-orion.keboola.dev',
            legacy_storage_token='sapi_token_456',
        )

        assert client.metastore_client.raw_client.base_api_url == 'https://metastore.canary-orion.keboola.dev'
        assert client.metastore_client.raw_client.headers['X-StorageAPI-Token'] == 'sapi_token_456'

    # The clients below use the bearer token (Authorization header) when one is available and fall
    # back to the raw storage token (X-StorageAPI-Token) otherwise. Data-science needs it for
    # admin-context git-credential endpoints (AI-3398). Jobs-queue/AI-service/sync-actions are
    # deliberately NOT in this list — see test_queue_backed_clients_never_use_bearer_token.
    @pytest.mark.parametrize(
        'client_attr',
        [
            'scheduler_client',
            'metastore_client',
            'data_science_client',
        ],
    )
    @pytest.mark.parametrize(
        ('bearer_token', 'storage_token', 'expected_token'),
        [
            ('oauth_bearer_123', 'sapi_token_456', 'Bearer oauth_bearer_123'),
            (None, 'sapi_token_456', 'sapi_token_456'),
            ('', 'sapi_token_456', 'sapi_token_456'),
        ],
        ids=['with_bearer_token', 'without_bearer_token', 'empty_bearer_token'],
    )
    def test_client_bearer_token_selection(
        self, client_attr: str, bearer_token: str | None, storage_token: str, expected_token: str
    ):
        """Clients use the bearer token when available, falling back to the storage token."""
        client = KeboolaClient(
            storage_api_url='https://connection.keboola.com',
            legacy_storage_token=storage_token,
            bearer_token=bearer_token,
        )

        headers = getattr(client, client_attr).raw_client.headers

        if expected_token.startswith('Bearer '):
            assert headers.get('Authorization') == expected_token
            assert 'X-StorageAPI-Token' not in headers
        else:
            assert headers.get('X-StorageAPI-Token') == expected_token
            assert 'Authorization' not in headers

    @pytest.mark.parametrize(
        'client_attr',
        ['jobs_queue_client', 'ai_service_client', 'sync_actions_client'],
    )
    def test_queue_backed_clients_never_use_bearer_token(self, client_attr: str) -> None:
        """Regression for INC-02580 / SUPPORT-17416.

        The Job Queue re-sends the credential it receives to Storage as a legacy Storage token
        (NewJobFactory, hardcoded AuthType::STORAGE_TOKEN), so an OAuth bearer forwarded here comes
        back as `Invalid access token` and every run_job of an OAuth session fails. These three
        clients must therefore always send the Storage token, even when a bearer token is present.
        """
        client = KeboolaClient(
            storage_api_url='https://connection.keboola.com',
            legacy_storage_token='sapi_token_456',
            bearer_token='oauth_bearer_123',
        )

        headers = getattr(client, client_attr).raw_client.headers

        assert headers.get('X-StorageAPI-Token') == 'sapi_token_456'
        assert 'Authorization' not in headers


@pytest.mark.parametrize(
    ('headers', 'expected'),
    [
        ({'X-KBC-ProjectId': '558'}, '558'),
        ({'User-Agent': 'test'}, None),
        (None, None),
    ],
    ids=['project_header', 'other_headers', 'no_headers'],
)
def test_project_id_from_headers(headers: dict[str, str] | None, expected: str | None):
    client = KeboolaClient(
        storage_api_url='https://connection.keboola.com',
        legacy_storage_token='dummy-token',
        headers=headers,
    )
    assert client.project_id == expected


def test_flow_schema_cache_roundtrip():
    client = KeboolaClient(
        storage_api_url='https://connection.keboola.com',
        legacy_storage_token='dummy-token',
    )
    assert client.get_cached_flow_schema('keboola.flow') is None
    schema = {'type': 'object'}
    client.cache_flow_schema('keboola.flow', schema)
    assert client.get_cached_flow_schema('keboola.flow') is schema
    # other flow types are independent
    assert client.get_cached_flow_schema('keboola.orchestrator') is None


@pytest.mark.parametrize(
    ('metadata', 'key', 'provider', 'preferred_providers', 'default', 'expected'),
    [
        # Basic retrieval by key
        (
            [{'key': 'description', 'value': 'Test description'}, {'key': 'owner', 'value': 'John Doe'}],
            'description',
            None,
            None,
            None,
            'Test description',
        ),
        # Key not found returns None
        (
            [{'key': 'description', 'value': 'Test description'}],
            'nonexistent',
            None,
            None,
            None,
            None,
        ),
        # Key not found returns default value
        (
            [{'key': 'description', 'value': 'Test description'}],
            'nonexistent',
            None,
            None,
            'default_value',
            'default_value',
        ),
        # Filter by provider
        (
            [
                {'key': 'description', 'value': 'Provider A description', 'provider': 'provider-a'},
                {'key': 'description', 'value': 'Provider B description', 'provider': 'provider-b'},
            ],
            'description',
            'provider-b',
            None,
            None,
            'Provider B description',
        ),
        # Most recent by timestamp
        (
            [
                {'key': 'description', 'value': 'Old description', 'timestamp': '2024-01-01T00:00:00Z'},
                {'key': 'description', 'value': 'New description', 'timestamp': '2024-12-01T00:00:00Z'},
                {'key': 'description', 'value': 'Middle description', 'timestamp': '2024-06-01T00:00:00Z'},
            ],
            'description',
            None,
            None,
            None,
            'New description',
        ),
        # Handles missing timestamps
        (
            [
                {'key': 'description', 'value': 'No timestamp'},
                {'key': 'description', 'value': 'With timestamp', 'timestamp': '2024-01-01T00:00:00Z'},
            ],
            'description',
            None,
            None,
            None,
            'With timestamp',
        ),
        # Preferred providers prioritized
        (
            [
                {
                    'key': 'description',
                    'value': 'Provider A',
                    'provider': 'provider-a',
                    'timestamp': '2024-01-01T00:00:00Z',
                },
                {
                    'key': 'description',
                    'value': 'Provider B',
                    'provider': 'provider-b',
                    'timestamp': '2024-01-02T00:00:00Z',
                },
                {
                    'key': 'description',
                    'value': 'Provider C',
                    'provider': 'provider-c',
                    'timestamp': '2024-01-03T00:00:00Z',
                },
                {
                    'key': 'description',
                    'value': 'Provider X',
                    'provider': 'provider-X',  # not in the preferred_providers list
                    'timestamp': '2024-01-03T00:00:00Z',
                },
            ],
            'description',
            None,
            ['provider-b', 'provider-c', 'provider-a'],
            None,
            'Provider B',
        ),
        # Timestamp used when same provider preference
        (
            [
                {
                    'key': 'description',
                    'value': 'Old preferred',
                    'provider': 'provider-a',
                    'timestamp': '2024-01-01T00:00:00Z',
                },
                {
                    'key': 'description',
                    'value': 'New preferred',
                    'provider': 'provider-a',
                    'timestamp': '2024-12-01T00:00:00Z',
                },
            ],
            'description',
            None,
            ['provider-a'],
            None,
            'New preferred',
        ),
        # Empty metadata list returns None
        (
            [],
            'description',
            None,
            None,
            None,
            None,
        ),
        # Empty metadata list returns default
        (
            [],
            'description',
            None,
            None,
            'default_value',
            'default_value',
        ),
        # None value returns default
        (
            [{'key': 'description', 'value': None}],
            'description',
            None,
            None,
            'default_value',
            'default_value',
        ),
        # Combined provider and timestamp filtering
        (
            [
                {
                    'key': 'description',
                    'value': 'Provider A old',
                    'provider': 'provider-a',
                    'timestamp': '2024-01-01T00:00:00Z',
                },
                {
                    'key': 'description',
                    'value': 'Provider A new',
                    'provider': 'provider-a',
                    'timestamp': '2024-12-01T00:00:00Z',
                },
                {
                    'key': 'description',
                    'value': 'Provider B',
                    'provider': 'provider-b',
                    'timestamp': '2024-12-31T00:00:00Z',
                },
            ],
            'description',
            'provider-a',
            None,
            None,
            'Provider A new',
        ),
        # Metadata entries without the provider field
        (
            [
                {'key': 'description', 'value': 'No provider entry', 'timestamp': '2024-01-01T00:00:00Z'},
                {
                    'key': 'description',
                    'value': 'With provider',
                    'provider': 'provider-a',
                    'timestamp': '2024-01-02T00:00:00Z',
                },
            ],
            'description',
            None,
            ['provider-a'],
            None,
            'With provider',
        ),
    ],
    ids=[
        'basic_retrieval_by_key',
        'key_not_found_returns_none',
        'key_not_found_returns_default',
        'filter_by_provider',
        'most_recent_by_timestamp',
        'handles_missing_timestamps',
        'preferred_providers_prioritized',
        'timestamp_used_when_same_preference',
        'empty_metadata_list_returns_none',
        'empty_metadata_list_returns_default',
        'none_value_returns_default',
        'combined_provider_and_timestamp',
        'no_provider_in_metadata',
    ],
)
def test_get_metadata_property(
    metadata: list[Mapping[str, Any]],
    key: str,
    provider: str | None,
    preferred_providers: list[str] | None,
    default: Any,
    expected: Any,
):
    """Test get_metadata_property with various scenarios."""
    result = get_metadata_property(
        metadata=metadata,
        key=key,
        provider=provider,
        preferred_providers=preferred_providers,
        default=default,
    )
    assert result == expected


class TestKeboolaClientCreate:
    """`KeboolaClient.create` classifies a raw caller credential into `legacy_storage_token` /
    `bearer_token` and, for a programmatic token narrowed to one project, exchanges it for that
    project's legacy Storage token via the auth-bridge -- the one place PSGO-280's fix lives,
    replacing the near-identical logic that used to be duplicated in `create_session_state`
    (mcp.py) and `client_for_project` (multiproject.py)."""

    @pytest.mark.asyncio
    async def test_legacy_token_passes_through_untouched(self) -> None:
        client = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com', storage_token='sapi_token_456'
        )

        assert client.legacy_storage_token == 'sapi_token_456'
        assert client.bearer_token is None

    @pytest.mark.asyncio
    async def test_legacy_token_with_separate_oauth_bearer(self) -> None:
        # An OAuth session: a legacy Storage token plus a separately-supplied bearer. Neither is
        # programmatic-shaped, so no resolver call is attempted even when one is available.
        resolver = AsyncMock(spec=StorageTokenResolver)
        client = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com',
            storage_token='sapi_token_456',
            bearer_token='oauth_bearer_123',
            project_id='42',
            token_resolver=resolver,
        )

        assert client.legacy_storage_token == 'sapi_token_456'
        assert client.bearer_token == 'oauth_bearer_123'
        resolver.resolve.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('storage_token', 'bearer_token', 'warns'),
        [
            pytest.param('sapi_token_456', None, True, id='bare_storage_token'),
            pytest.param('sapi_token_456', 'oauth_bearer_123', False, id='oauth_session'),
            pytest.param('kbc_at_abc', None, False, id='programmatic_token'),
        ],
    )
    async def test_bare_storage_token_deprecation_warning(
        self, caplog, storage_token: str, bearer_token: str | None, warns: bool
    ) -> None:
        # Only a bare per-project Storage token presented on its own is deprecated (it stops being accepted on
        # 1 December 2026); an OAuth session carries a Storage token next to its bearer and a programmatic token
        # is the replacement. The warning is logged once per process and never contains the token.
        client_module._warn_bare_storage_token.cache_clear()

        with caplog.at_level(logging.WARNING, logger=client_module.LOG.name):
            for _ in range(2):
                await KeboolaClient.create(
                    storage_api_url='https://connection.keboola.com',
                    storage_token=storage_token,
                    bearer_token=bearer_token,
                )

        messages = [r.getMessage() for r in caplog.records if 'deprecated' in r.getMessage()]
        if not warns:
            assert messages == []
        else:
            assert len(messages) == 1
            assert messages[0] == client_module.BARE_STORAGE_TOKEN_DEPRECATION_MESSAGE
            assert storage_token not in messages[0]
            assert '1 December 2026' in messages[0]

    @pytest.mark.asyncio
    @pytest.mark.parametrize('project_id', [None, '42', 42], ids=['no_project', 'str_project', 'int_project'])
    async def test_programmatic_token_without_resolver_is_untouched(self, project_id) -> None:
        # No token_resolver at all (e.g. a local/non-deployed server) -- never attempt an exchange,
        # regardless of whether a project is known.
        client = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com', storage_token='kbc_at_abc', project_id=project_id
        )

        assert client.bearer_token == 'kbc_at_abc'
        assert client.legacy_storage_token == 'kbc_at_abc'

    @pytest.mark.asyncio
    async def test_programmatic_token_without_project_id_skips_resolve(self) -> None:
        # A resolver is available, but with no project known yet (e.g. before
        # get_accessible_projects/set_project_scope) there is nothing to resolve against.
        resolver = AsyncMock(spec=StorageTokenResolver)
        client = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com', storage_token='kbc_at_abc', token_resolver=resolver
        )

        assert client.bearer_token == 'kbc_at_abc'
        assert client.legacy_storage_token == 'kbc_at_abc'
        resolver.resolve.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_programmatic_token_strips_bearer_scheme_before_resolving(self) -> None:
        resolver = AsyncMock(spec=StorageTokenResolver)
        resolver.resolve = AsyncMock(return_value='legacy-project-42-token')

        client = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com',
            storage_token='Bearer kbc_at_abc',
            project_id='42',
            token_resolver=resolver,
        )

        assert client.bearer_token == 'kbc_at_abc'
        assert client.legacy_storage_token == 'legacy-project-42-token'
        resolver.resolve.assert_awaited_once_with(subject_token='kbc_at_abc', project_id=42)

    @pytest.mark.asyncio
    async def test_resolution_subject_is_bridged_while_the_token_stays_the_bearer(self) -> None:
        resolver = AsyncMock(spec=StorageTokenResolver)
        resolver.resolve = AsyncMock(return_value='legacy-project-42-token')

        client = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com',
            storage_token='kbc_at_readonly',
            project_id='42',
            token_resolver=resolver,
            resolution_subject='kbc_at_parent',
            readonly=True,
        )

        assert client.bearer_token == 'kbc_at_readonly'
        assert client.legacy_storage_token == 'legacy-project-42-token'
        assert client.readonly is True
        resolver.resolve.assert_awaited_once_with(subject_token='kbc_at_parent', project_id=42)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('code', 'expected_readonly'),
        [(READ_ONLY_CREDENTIAL_REFUSED, True), ('manage.authBridge.mintRefused', None), (None, None)],
        ids=['read_only_refused', 'other_code', 'no_code'],
    )
    async def test_read_only_refusal_makes_the_client_read_only(self, code, expected_readonly) -> None:
        resolver = AsyncMock(spec=StorageTokenResolver)
        resolver.resolve = AsyncMock(side_effect=StorageTokenExchangeError('rejected', status_code=403, code=code))

        client = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com',
            storage_token='kbc_pat_abc',
            project_id='42',
            token_resolver=resolver,
        )

        assert client.bearer_token == 'kbc_pat_abc'
        assert client.readonly is expected_readonly

    @pytest.mark.asyncio
    async def test_programmatic_token_resolves_legacy_token_for_the_given_project(self) -> None:
        resolver = AsyncMock(spec=StorageTokenResolver)
        resolver.resolve = AsyncMock(return_value='legacy-project-42-token')

        client = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com',
            storage_token='kbc_at_abc',
            project_id='42',
            token_resolver=resolver,
        )

        # The Bearer form (Storage/data-science/scheduler/metastore) still carries the original
        # programmatic token; only legacy_storage_token (queue/AI-service/sync-actions) is swapped.
        assert client.bearer_token == 'kbc_at_abc'
        assert client.legacy_storage_token == 'legacy-project-42-token'
        resolver.resolve.assert_awaited_once_with(subject_token='kbc_at_abc', project_id=42)

    @pytest.mark.asyncio
    async def test_pass_on_skips_the_exchange(self, monkeypatch) -> None:
        # DMD-3510: with the pass-on switch on, the three targets verify the bearer themselves, so
        # the direct auth-bridge call is removed for this use -- no resolver call at all, and the
        # raw programmatic token stays both the bearer and the (unused) legacy slot.
        monkeypatch.setenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', 'true')
        resolver = AsyncMock(spec=StorageTokenResolver)

        client = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com',
            storage_token='kbc_at_abc',
            project_id='42',
            token_resolver=resolver,
        )

        assert client.bearer_token == 'kbc_at_abc'
        assert client.legacy_storage_token == 'kbc_at_abc'
        resolver.resolve.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'error',
        [
            StorageTokenExchangeError('resolver rejected', status_code=403),
            OSError('token file missing'),
            ValueError('token file empty'),
        ],
        ids=['exchange_error', 'os_error', 'value_error'],
    )
    async def test_falls_back_to_raw_token_when_resolve_fails(self, error: Exception) -> None:
        resolver = AsyncMock(spec=StorageTokenResolver)
        resolver.resolve = AsyncMock(side_effect=error)

        client = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com',
            storage_token='kbc_at_abc',
            project_id='42',
            token_resolver=resolver,
        )

        assert client.bearer_token == 'kbc_at_abc'
        assert client.legacy_storage_token == 'kbc_at_abc'

    @pytest.mark.asyncio
    async def test_non_numeric_project_id_degrades_to_fallback_not_500(self) -> None:
        # project_id can come straight off the caller-supplied X-KBC-ProjectId header -- a
        # malformed value must degrade like any other resolver failure, not crash the request.
        resolver = AsyncMock(spec=StorageTokenResolver)

        client = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com',
            storage_token='kbc_at_abc',
            project_id='not-a-number',
            token_resolver=resolver,
        )

        assert client.legacy_storage_token == 'kbc_at_abc'
        resolver.resolve.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_branch_id_is_applied(self, mocker) -> None:
        mocker.patch.object(KeboolaClient, 'with_branch_id', AsyncMock(return_value='branched'))

        result = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com', storage_token='sapi_token_456', branch_id='123'
        )

        assert result == 'branched'
        KeboolaClient.with_branch_id.assert_awaited_once_with('123')

    @pytest.mark.asyncio
    async def test_missing_branch_error_carries_the_production_client(self, mocker) -> None:
        """The credentials were already classified/exchanged; the fallback must not redo that work."""
        request = httpx.Request('GET', 'https://connection.keboola.com/v2/storage/dev-branches/123')
        error = BranchNotFoundError(
            'Branch "123" not found', branch_id='123', request=request, response=httpx.Response(404, request=request)
        )
        mocker.patch.object(KeboolaClient, 'with_branch_id', AsyncMock(side_effect=error))

        with pytest.raises(BranchNotFoundError) as exc_info:
            await KeboolaClient.create(
                storage_api_url='https://connection.keboola.com', storage_token='sapi_token_456', branch_id='123'
            )

        production = exc_info.value.production_client
        assert isinstance(production, KeboolaClient)
        assert production.branch_id is None
        assert production.legacy_storage_token == 'sapi_token_456'

    @pytest.mark.asyncio
    async def test_raises_on_missing_storage_api_url(self) -> None:
        with pytest.raises(ValueError, match='Storage API URL'):
            await KeboolaClient.create(storage_api_url='', storage_token='sapi_token_456')

    @pytest.mark.asyncio
    async def test_raises_on_missing_storage_token(self) -> None:
        with pytest.raises(ValueError, match='Storage API token'):
            await KeboolaClient.create(storage_api_url='https://connection.keboola.com', storage_token='')


class TestQueueFamilyTokenLocalBearerFallback:
    """A local (non-deployed) server has no auth-bridge exchange available at all (DMD-1939), so a
    programmatic token given to jobs-queue/AI-service/sync-actions there is always the raw,
    un-exchanged kbc_at_/kbc_pat_ value -- sending that as the legacy X-StorageApi-Token 401s
    (INC-02580/SUPPORT-17416). Verified against canary-orion: with X-KBC-ProjectId also present,
    those services accept the same Bearer credential Storage already uses, so a local server sends
    that instead. A deployed server (able to run the exchange) is untouched either way."""

    @pytest.mark.asyncio
    async def test_local_programmatic_token_uses_bearer_for_queue_family(self, monkeypatch) -> None:
        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        client = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com', storage_token='kbc_at_abc', project_id='42'
        )

        for service_client in (client.jobs_queue_client, client.ai_service_client, client.sync_actions_client):
            headers = service_client.raw_client.headers
            assert headers.get('Authorization') == 'Bearer kbc_at_abc'
            assert 'X-StorageAPI-Token' not in headers

    @pytest.mark.asyncio
    async def test_local_legacy_token_keeps_legacy_header(self, monkeypatch) -> None:
        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        client = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com', storage_token='sapi_token_456'
        )

        headers = client.jobs_queue_client.raw_client.headers
        assert headers.get('X-StorageAPI-Token') == 'sapi_token_456'
        assert 'Authorization' not in headers

    @pytest.mark.asyncio
    async def test_deployed_resolved_token_keeps_legacy_header(self, monkeypatch) -> None:
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        resolver = AsyncMock(spec=StorageTokenResolver)
        resolver.resolve = AsyncMock(return_value='legacy-project-42-token')

        client = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com',
            storage_token='kbc_at_abc',
            project_id='42',
            token_resolver=resolver,
        )

        headers = client.jobs_queue_client.raw_client.headers
        assert headers.get('X-StorageAPI-Token') == 'legacy-project-42-token'
        assert 'Authorization' not in headers

    @pytest.mark.asyncio
    async def test_deployed_resolve_failure_keeps_legacy_header_not_bearer(self, monkeypatch) -> None:
        # Infra keeps the pre-existing (documented) 401-on-failure degradation rather than silently
        # switching to Bearer -- only a local server (no exchange to even attempt) falls back to it.
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        resolver = AsyncMock(spec=StorageTokenResolver)
        resolver.resolve = AsyncMock(side_effect=StorageTokenExchangeError('resolver rejected', status_code=403))

        client = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com',
            storage_token='kbc_at_abc',
            project_id='42',
            token_resolver=resolver,
        )

        headers = client.jobs_queue_client.raw_client.headers
        assert headers.get('X-StorageAPI-Token') == 'kbc_at_abc'
        assert 'Authorization' not in headers


class TestQueueFamilyTokenPassOn:
    """DMD-3510: with the pass-on switch on (`KEBOOLA_API_PASS_ON_BEARER_ENABLED`), a deployed
    server sends the caller's programmatic bearer with `X-KBC-ProjectId` to jobs-queue/AI-service/
    sync-actions -- the same credential the other clients get -- and skips the auth-bridge exchange
    for this use. The switch is the one the receiving 2.5 services read, off by default: the
    targets accept a bearer only after their own 2.5 releases. Every credential that is not a
    `kbc_at_`/`kbc_pat_` token keeps the present path."""

    @pytest.mark.asyncio
    async def test_deployed_pass_on_sends_the_bearer_with_the_project_header(self, monkeypatch) -> None:
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        monkeypatch.setenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', 'true')
        resolver = AsyncMock(spec=StorageTokenResolver)

        client = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com',
            storage_token='kbc_at_abc',
            project_id='42',
            token_resolver=resolver,
            headers={'X-KBC-ProjectId': '42'},
        )

        for service_client in (client.jobs_queue_client, client.ai_service_client, client.sync_actions_client):
            headers = service_client.raw_client.headers
            assert headers.get('Authorization') == 'Bearer kbc_at_abc'
            assert headers.get('X-KBC-ProjectId') == '42'
            assert 'X-StorageAPI-Token' not in headers
        resolver.resolve.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_deployed_pass_on_keeps_the_legacy_path_for_other_credentials(self, monkeypatch) -> None:
        # A genuine legacy Storage token is not one of the two named kinds: present path kept.
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        monkeypatch.setenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', 'true')
        resolver = AsyncMock(spec=StorageTokenResolver)

        client = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com',
            storage_token='sapi_token_456',
            project_id='42',
            token_resolver=resolver,
        )

        headers = client.jobs_queue_client.raw_client.headers
        assert headers.get('X-StorageAPI-Token') == 'sapi_token_456'
        assert 'Authorization' not in headers
        resolver.resolve.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_deployed_pass_on_read_only_session_sends_the_scoped_credential(self, monkeypatch) -> None:
        # DMD-3510: a read-only session is bounded by its scoped token. The three targets get that
        # credential -- never the writable parent the base client is built from -- and the bridge is
        # never called, so the parent is never sent anywhere.
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        monkeypatch.setenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', 'true')
        resolver = AsyncMock(spec=StorageTokenResolver)

        client = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com',
            storage_token='kbc_at_parent',
            project_id='42',
            token_resolver=resolver,
            headers={'X-KBC-ProjectId': '42'},
            readonly=True,
            queue_family_credential='kbc_at_scoped_readonly',
        )

        for service_client in (client.jobs_queue_client, client.ai_service_client, client.sync_actions_client):
            headers = service_client.raw_client.headers
            assert headers.get('Authorization') == 'Bearer kbc_at_scoped_readonly'
            assert headers.get('X-KBC-ProjectId') == '42'
            assert 'kbc_at_parent' not in str(headers)
        resolver.resolve.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_switch_off_keeps_todays_exchange(self, monkeypatch) -> None:
        # Class B of the freeze rules: with the switch off the behavior is exactly today's -- the
        # exchange runs and the three targets get the resolved legacy token.
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        monkeypatch.delenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', raising=False)
        resolver = AsyncMock(spec=StorageTokenResolver)
        resolver.resolve = AsyncMock(return_value='legacy-project-42-token')

        client = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com',
            storage_token='kbc_at_abc',
            project_id='42',
            token_resolver=resolver,
        )

        headers = client.jobs_queue_client.raw_client.headers
        assert headers.get('X-StorageAPI-Token') == 'legacy-project-42-token'
        assert 'Authorization' not in headers
        resolver.resolve.assert_awaited_once_with(subject_token='kbc_at_abc', project_id=42)

    @pytest.mark.parametrize(
        ('value', 'expected'),
        [
            pytest.param(None, False, id='unset'),
            pytest.param('', False, id='empty'),
            pytest.param('false', False, id='false'),
            pytest.param('0', False, id='zero'),
            pytest.param('true', True, id='true'),
            pytest.param('1', True, id='one'),
            pytest.param('yes', True, id='yes'),
            pytest.param('TRUE', True, id='upper_true'),
        ],
    )
    def test_switch_parsing(self, monkeypatch, value: str | None, expected: bool) -> None:
        if value is None:
            monkeypatch.delenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', raising=False)
        else:
            monkeypatch.setenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', value)

        assert pass_on_bearer_enabled() is expected


class TestQueueFamilyRefusal:
    """DMD-3510 security-review follow-up (artifact a-9208a2a28042, finding 1): a read-only scope
    that could not be bounded -- no scoped token, and minting one failed or was not allowed on this
    request -- gives the jobs-queue/AI-service/sync-actions targets NO credential at all. Any call
    through the three clients fails with the clear refusal error; the writable parent is never sent
    as a fall back. Honored on the bearer path (the pass-on switch on, or a local server, which
    never exchanges); the switched-off deployed path (the auth-bridge exchange) stays as today."""

    @pytest.mark.asyncio
    async def test_bearer_path_refusal_fails_the_three_targets_with_the_clear_error(self, monkeypatch) -> None:
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        monkeypatch.setenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', 'true')
        resolver = AsyncMock(spec=StorageTokenResolver)

        client = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com',
            storage_token='kbc_at_parent',
            project_id='42',
            token_resolver=resolver,
            headers={'X-KBC-ProjectId': '42'},
            readonly=True,
            queue_family_refusal=READ_ONLY_SCOPE_UNBOUNDED_REFUSAL,
        )

        for prop in ('jobs_queue_client', 'ai_service_client', 'sync_actions_client'):
            with pytest.raises(RuntimeError, match='read-only'):
                getattr(client, prop)
        # The refusal is lazy and queue-family only: Storage calls are unaffected.
        assert client.storage_client is not None
        # No credential at all reached the three targets -- above all not the writable parent.
        for raw in (client._jobs_queue_client, client._ai_service_client, client._sync_actions_client):
            assert 'kbc_at_parent' not in str(raw.raw_client.headers)
            assert not raw.raw_client.headers.get('Authorization')
            assert not raw.raw_client.headers.get('X-StorageAPI-Token')
        resolver.resolve.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_local_server_honors_the_refusal_with_the_switch_off(self, monkeypatch) -> None:
        # A local server never exchanges, so its bearer fallback is a credential-sending path: the
        # refusal binds there with the switch off too.
        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        monkeypatch.delenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', raising=False)

        client = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com',
            storage_token='kbc_at_parent',
            project_id='42',
            readonly=True,
            queue_family_refusal=READ_ONLY_SCOPE_UNBOUNDED_REFUSAL,
        )

        for prop in ('jobs_queue_client', 'ai_service_client', 'sync_actions_client'):
            with pytest.raises(RuntimeError, match='read-only'):
                getattr(client, prop)
        for raw in (client._jobs_queue_client, client._ai_service_client, client._sync_actions_client):
            assert 'kbc_at_parent' not in str(raw.raw_client.headers)

    @pytest.mark.asyncio
    async def test_switched_off_deployed_path_ignores_the_refusal(self, monkeypatch) -> None:
        # Class B of the freeze rules: with the switch off on a deployed server the three targets
        # keep the exchanged legacy token exactly as today; the refusal is a bearer-path bound only.
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        monkeypatch.delenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', raising=False)
        resolver = AsyncMock(spec=StorageTokenResolver)
        resolver.resolve = AsyncMock(return_value='legacy-project-42-token')

        client = await KeboolaClient.create(
            storage_api_url='https://connection.keboola.com',
            storage_token='kbc_at_parent',
            project_id='42',
            token_resolver=resolver,
            readonly=True,
            queue_family_refusal=READ_ONLY_SCOPE_UNBOUNDED_REFUSAL,
        )

        headers = client.jobs_queue_client.raw_client.headers
        assert headers.get('X-StorageAPI-Token') == 'legacy-project-42-token'
        assert client.ai_service_client is not None
        assert client.sync_actions_client is not None

    @pytest.mark.asyncio
    @pytest.mark.parametrize('branch_id', [None, 'feature-1'], ids=['production_rebuild', 'dev_branch_rebuild'])
    async def test_with_branch_id_keeps_the_refusal(self, monkeypatch, mocker, branch_id) -> None:
        # Review finding 3: with_branch_id rebuilds the client at two sites and previously dropped
        # the queue-family bound -- a branched client must keep the refusal.
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        monkeypatch.setenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', 'true')
        client = KeboolaClient(
            storage_api_url='https://connection.keboola.com',
            legacy_storage_token='kbc_at_parent',
            branch_id='999',
            readonly=True,
            queue_family_refusal=READ_ONLY_SCOPE_UNBOUNDED_REFUSAL,
        )
        client.storage_client.dev_branch_detail = mocker.AsyncMock(return_value={'isDefault': False})

        branched = await client.with_branch_id(branch_id)

        assert branched is not client
        for prop in ('jobs_queue_client', 'ai_service_client', 'sync_actions_client'):
            with pytest.raises(RuntimeError, match='read-only'):
                getattr(branched, prop)
        for raw in (branched._jobs_queue_client, branched._ai_service_client, branched._sync_actions_client):
            assert 'kbc_at_parent' not in str(raw.raw_client.headers)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('branch_id', [None, 'feature-1'], ids=['production_rebuild', 'dev_branch_rebuild'])
    async def test_with_branch_id_keeps_the_scoped_credential(self, monkeypatch, mocker, branch_id) -> None:
        # The same two rebuild sites must keep the bounding scoped credential, not fall back to
        # the session's own bearer.
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        monkeypatch.setenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', 'true')
        client = KeboolaClient(
            storage_api_url='https://connection.keboola.com',
            legacy_storage_token='kbc_at_parent',
            branch_id='999',
            readonly=True,
            queue_family_credential='kbc_at_scoped_readonly',
        )
        client.storage_client.dev_branch_detail = mocker.AsyncMock(return_value={'isDefault': False})

        branched = await client.with_branch_id(branch_id)

        assert branched is not client
        for service_client in (branched.jobs_queue_client, branched.ai_service_client, branched.sync_actions_client):
            headers = service_client.raw_client.headers
            assert headers.get('Authorization') == 'Bearer kbc_at_scoped_readonly'
            assert 'kbc_at_parent' not in str(headers)


class TestStepUpStorageClient:
    """
    KeboolaClient.step_up_storage_client builds the Kubernetes step-up Storage client.

    The stack that the server itself belongs to is resolved once, when the server starts, and passed
    to the client as `own_stack_storage_api_url` (see `ServerState.own_stack_storage_api_url`); the
    step-up header is attached only when the session talks to that very stack.
    """

    OWN_STACK_URL = 'https://connection.keboola.com'

    @pytest.mark.parametrize(
        'own_stack_storage_api_url',
        [
            OWN_STACK_URL,
            # The default port is just another spelling of the same endpoint. `KeboolaClient` drops
            # the port when building its own Storage API URL, so this must still be our own stack.
            f'{OWN_STACK_URL}:443',
        ],
        ids=['plain', 'default_port'],
    )
    def test_attaches_step_up_header_and_keeps_user_token(self, tmp_path, own_stack_storage_api_url):
        token_file = tmp_path / 'token'
        token_file.write_text('sa-jwt\n')
        client = KeboolaClient(
            storage_api_url=self.OWN_STACK_URL,
            legacy_storage_token='user-token',
            headers={'User-Agent': 'test'},
            own_stack_storage_api_url=own_stack_storage_api_url,
        )

        stepped = client.step_up_storage_client(str(token_file))

        headers = stepped.raw_client.headers
        # The SA JWT rides as the step-up header ...
        assert headers['X-Kubernetes-Authorization'] == 'Bearer sa-jwt'
        # ... alongside the user's own token (no privileged token is minted) ...
        assert headers['X-StorageAPI-Token'] == 'user-token'
        # ... and pre-existing headers are preserved.
        assert headers['User-Agent'] == 'test'

    def test_uses_bearer_for_programmatic_token(self, tmp_path):
        # A programmatic (kbc_at_/kbc_pat_) session's token must ride as Authorization: Bearer, not
        # X-StorageAPI-Token, which Storage API rejects outright for that token shape.
        token_file = tmp_path / 'token'
        token_file.write_text('sa-jwt')
        client = KeboolaClient(
            storage_api_url='https://connection.keboola.com',
            legacy_storage_token='kbc_at_abc',
            bearer_token='kbc_at_abc',
        )

        stepped = client.step_up_storage_client(str(token_file))

        headers = stepped.raw_client.headers
        assert headers['Authorization'] == 'Bearer kbc_at_abc'
        assert 'X-StorageAPI-Token' not in headers

    @pytest.mark.parametrize('readonly', [None, True, False])
    def test_always_writable_regardless_of_client_readonly(self, tmp_path, readonly):
        # Provisioning (what step-up exists for) is server-side plumbing, not a user-visible
        # mutation -- it must succeed even under a read-only confirmed scope. See the "Security
        # hardening" RFC increment.
        token_file = tmp_path / 'token'
        token_file.write_text('sa-jwt')
        client = KeboolaClient(
            storage_api_url=self.OWN_STACK_URL,
            legacy_storage_token='user-token',
            readonly=readonly,
            own_stack_storage_api_url=self.OWN_STACK_URL,
        )

        stepped = client.step_up_storage_client(str(token_file))

        assert stepped.raw_client.readonly is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize('branch_id', [None, '123'], ids=['main_branch', 'dev_branch'])
    async def test_own_stack_survives_branch_switch(self, tmp_path, mocker, branch_id):
        """`with_branch_id()` builds a new client, which must keep knowing which stack is ours."""
        token_file = tmp_path / 'token'
        token_file.write_text('sa-jwt')
        client = KeboolaClient(
            storage_api_url=self.OWN_STACK_URL,
            legacy_storage_token='user-token',
            branch_id='999',
            own_stack_storage_api_url=self.OWN_STACK_URL,
        )
        client.storage_client.dev_branch_detail = mocker.AsyncMock(return_value={'isDefault': False})

        branched = await client.with_branch_id(branch_id)

        assert branched is not client
        assert (
            branched.step_up_storage_client(str(token_file)).raw_client.headers['X-Kubernetes-Authorization']
            == 'Bearer sa-jwt'
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize('branch_id', [None, '123'], ids=['main_branch', 'dev_branch'])
    @pytest.mark.parametrize('readonly', [None, True, False])
    async def test_with_branch_id_preserves_readonly(self, mocker, branch_id, readonly):
        # Regression: with_branch_id() constructs a brand-new KeboolaClient for a non-default
        # branch_id, and previously dropped `readonly` in doing so -- silently making a read-only
        # confirmed scope's client writable again on the routine (non-adversarial) act of switching
        # to a dev branch. See the "Security hardening" RFC increment.
        client = KeboolaClient(
            storage_api_url='https://connection.keboola.com',
            legacy_storage_token='user-token',
            branch_id='999',
            readonly=readonly,
        )
        client.storage_client.dev_branch_detail = mocker.AsyncMock(return_value={'isDefault': False})

        branched = await client.with_branch_id(branch_id)

        assert branched is not client
        assert branched.readonly == readonly

    def test_fails_loudly_on_empty_token_file(self, tmp_path):
        token_file = tmp_path / 'token'
        token_file.write_text('  \n')
        client = KeboolaClient(
            storage_api_url=self.OWN_STACK_URL,
            legacy_storage_token='user-token',
            own_stack_storage_api_url=self.OWN_STACK_URL,
        )

        with pytest.raises(ValueError, match='token file is empty'):
            client.step_up_storage_client(str(token_file))

    def test_fails_loudly_on_missing_token_file(self, tmp_path):
        client = KeboolaClient(
            storage_api_url=self.OWN_STACK_URL,
            legacy_storage_token='user-token',
            own_stack_storage_api_url=self.OWN_STACK_URL,
        )

        with pytest.raises(FileNotFoundError):
            client.step_up_storage_client(str(tmp_path / 'missing'))

    @pytest.mark.parametrize(
        ('storage_api_url', 'own_stack_storage_api_url'),
        [
            # Another (genuine) Keboola stack ...
            ('https://connection.north-europe.azure.keboola.com', OWN_STACK_URL),
            # A genuinely different port is a different endpoint.
            (OWN_STACK_URL, f'{OWN_STACK_URL}:8443'),
            # A server with no stack of its own (locally run) has no stack to step up on.
            (OWN_STACK_URL, None),
        ],
        ids=['other_stack', 'other_port', 'no_own_stack'],
    )
    def test_no_step_up_header_for_foreign_stack(self, tmp_path, storage_api_url, own_stack_storage_api_url):
        """The ServiceAccount JWT belongs to this server's stack and must not travel anywhere else."""
        # A readable token file, so that it is the destination check — not a missing file — that
        # keeps the header away.
        token_file = tmp_path / 'token'
        token_file.write_text('sa-jwt')
        client = KeboolaClient(
            storage_api_url=storage_api_url,
            legacy_storage_token='user-token',
            own_stack_storage_api_url=own_stack_storage_api_url,
        )

        stepped = client.step_up_storage_client(str(token_file))

        assert 'X-Kubernetes-Authorization' not in (stepped.raw_client.headers or {})
        # Falls back to the plain client, but still writable -- see `writable_storage_client`.
        assert stepped.raw_client.readonly is None

    @pytest.mark.parametrize(
        'lookalike_url',
        [
            # Satisfies the old 'connection.' prefix check but not a genuine keboola.com/dev
            # suffix -- normalize_storage_api_url (Security hardening RFC increment) now rejects
            # these outright, so they can never even become a session's storage_api_url, let
            # alone reach the step-up destination check.
            'https://connection.keboola.com.attacker.example',
            'https://connection.attacker.example',
        ],
    )
    def test_lookalike_domain_rejected_before_construction(self, lookalike_url) -> None:
        with pytest.raises(ValueError, match='Invalid Keboola Storage API URL'):
            KeboolaClient(
                storage_api_url=lookalike_url,
                legacy_storage_token='user-token',
                own_stack_storage_api_url=self.OWN_STACK_URL,
            )

    def test_foreign_stack_fallback_is_writable_even_under_a_readonly_client(self, tmp_path):
        # The exemption must hold even when the caller's own client is genuinely read-only --
        # provisioning is server-side plumbing, not a user-visible mutation.
        token_file = tmp_path / 'token'
        token_file.write_text('sa-jwt')
        client = KeboolaClient(
            storage_api_url='https://connection.other.keboola.com',
            legacy_storage_token='user-token',
            readonly=True,
            own_stack_storage_api_url=self.OWN_STACK_URL,
        )
        assert client.readonly is True  # sanity: the client itself really is read-only

        stepped = client.step_up_storage_client(str(token_file))

        assert stepped.raw_client.readonly is None


class TestAsyncStorageClientMergeRequests:
    @pytest.fixture
    def storage_client(self, mocker: MockerFixture) -> AsyncStorageClient:
        raw = mocker.AsyncMock(RawKeboolaClient)
        return AsyncStorageClient(raw_client=raw, branch_id='123')

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('method', 'kwargs', 'verb', 'expected_call'),
        [
            pytest.param('merge_requests_list', {}, 'get', {'endpoint': 'merge-request'}, id='list'),
            pytest.param(
                'merge_request_detail',
                {'merge_request_id': 7},
                'get',
                {'endpoint': 'merge-request/7', 'params': None},
                id='detail',
            ),
            pytest.param(
                'merge_request_detail',
                {'merge_request_id': 7, 'include_activity_log': True},
                'get',
                {'endpoint': 'merge-request/7', 'params': {'include': 'activityLog'}},
                id='detail_with_activity_log',
            ),
            pytest.param(
                'merge_request_conflicts',
                {'merge_request_id': 7},
                'get',
                {'endpoint': 'merge-request/7/conflicts'},
                id='conflicts',
            ),
            pytest.param(
                'branch_table_changes',
                {'branch_id': 55},
                'get',
                {'endpoint': 'branch/55/changes/tables'},
                id='branch_table_changes',
            ),
            pytest.param(
                'merge_request_create',
                {'branch_from_id': '123', 'branch_into_id': 1, 'title': 'T'},
                'post',
                {
                    'endpoint': 'merge-request',
                    'data': {'branchFromId': 123, 'branchIntoId': 1, 'title': 'T', 'autoMergeStrategy': 'none'},
                },
                id='create_minimal',
            ),
            pytest.param(
                'merge_request_create',
                {
                    'branch_from_id': 123,
                    'branch_into_id': 1,
                    'title': 'T',
                    'description': 'D',
                    'reviewer_ids': [5, 6],
                    'auto_merge_strategy': 'scheduled',
                    'auto_merge_at': '2026-09-08T10:00:00+00:00',
                },
                'post',
                {
                    'endpoint': 'merge-request',
                    'data': {
                        'branchFromId': 123,
                        'branchIntoId': 1,
                        'title': 'T',
                        'autoMergeStrategy': 'scheduled',
                        'description': 'D',
                        'reviewerIds': [5, 6],
                        'autoMergeAt': '2026-09-08T10:00:00+00:00',
                    },
                },
                id='create_full',
            ),
            pytest.param(
                'merge_request_update',
                {'merge_request_id': 7, 'payload': {'title': 'New', 'autoMergeStrategy': 'none'}},
                'put',
                {'endpoint': 'merge-request/7', 'data': {'title': 'New', 'autoMergeStrategy': 'none'}},
                id='update',
            ),
            pytest.param(
                'merge_request_request_review',
                {'merge_request_id': 7},
                'put',
                {'endpoint': 'merge-request/7/request-review', 'retry': 'unprocessed'},
                id='request_review',
            ),
            pytest.param(
                'merge_request_approve',
                {'merge_request_id': 7},
                'put',
                {'endpoint': 'merge-request/7/approve', 'retry': 'unprocessed'},
                id='approve',
            ),
            pytest.param(
                'merge_request_request_changes',
                {'merge_request_id': 7},
                'put',
                {'endpoint': 'merge-request/7/request-changes', 'data': None, 'retry': 'unprocessed'},
                id='request_changes_no_reason',
            ),
            pytest.param(
                'merge_request_request_changes',
                {'merge_request_id': 7, 'reason': 'fix it'},
                'put',
                {'endpoint': 'merge-request/7/request-changes', 'data': {'reason': 'fix it'}, 'retry': 'unprocessed'},
                id='request_changes_with_reason',
            ),
            pytest.param(
                'merge_request_merge',
                {'merge_request_id': 7},
                'put',
                {'endpoint': 'merge-request/7/merge', 'retry': 'unprocessed'},
                id='merge_without_retry',
            ),
            pytest.param(
                'configuration_diff',
                {'component_id': 'keboola.ex-db', 'configuration_id': '42'},
                'get',
                {'endpoint': 'branch/123/components/keboola.ex-db/configs/42/diff'},
                id='diff_is_branch_scoped',
            ),
            pytest.param(
                'configuration_rebase',
                {'component_id': 'keboola.ex-db', 'configuration_id': '42', 'version': 9, 'diff': {'name': 'n'}},
                'post',
                {
                    'endpoint': 'branch/123/components/keboola.ex-db/configs/42/rebase',
                    'data': {'version': 9, 'diff': {'name': 'n'}},
                },
                id='rebase_envelope_is_version_and_diff',
            ),
            pytest.param(
                'configuration_rebase',
                {'component_id': 'keboola.ex-db', 'configuration_id': '42', 'version': 9, 'diff': {}},
                'post',
                {
                    'endpoint': 'branch/123/components/keboola.ex-db/configs/42/rebase',
                    'data': {'version': 9, 'diff': {}},
                },
                id='rebase_delete_tombstone',
            ),
        ],
    )
    async def test_merge_request_methods(
        self,
        storage_client: AsyncStorageClient,
        method: str,
        kwargs: dict[str, Any],
        verb: str,
        expected_call: dict[str, Any],
    ):
        """Every MR method hits the project-level (never branch-prefixed) endpoint with the exact payload;
        the two conflict-resolution methods and the source branch's storage changes are branch-scoped."""
        raw_verb = getattr(storage_client.raw_client, verb)
        raw_verb.return_value = {'id': 7}

        result = await getattr(storage_client, method)(**kwargs)

        assert result == {'id': 7}
        raw_verb.assert_called_once()
        _, called_kwargs = raw_verb.call_args
        for key, value in expected_call.items():
            assert called_kwargs.get(key) == value, f'{key}: {called_kwargs.get(key)!r} != {value!r}'
        # Only the branch-scoped calls carry a branch: /diff and /rebase on the session branch, and the storage changes
        # of the merge request's source branch, which is addressed by its own id.
        assert (
            not called_kwargs['endpoint'].startswith('branch/')
            or method.startswith('configuration_')
            or method == 'branch_table_changes'
        )
