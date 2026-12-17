import asyncio
import json
import logging
import re
from http import HTTPStatus
from pathlib import Path
from typing import Any, Final, Literal, Union, cast
from urllib.parse import urlparse, urlunparse

import httpx
from httpx_retries import Retry, RetryTransport

# NB: keep as typing.Union, not `X | Y` -- these use a string forward reference ('JsonStruct') for the
# recursive type, and the eagerly-evaluated `|` operator doesn't support forward-ref strings the way
# typing.Union does.
JsonPrimitive = Union[int, float, str, bool, None]  # noqa: UP007
JsonDict = dict[str, Union[JsonPrimitive, 'JsonStruct']]
JsonList = list[Union[JsonPrimitive, 'JsonStruct']]
JsonStruct = Union[JsonDict, JsonList]  # noqa: UP007

LOG = logging.getLogger(__name__)

# Delays before the repeats of a POST answered with 409 `context.reason == 'appBusy'`: the app is being changed by
# another request and the call is safe to repeat. Anything else behind a 409 is a final answer.
_APP_BUSY_RETRY_DELAYS_SECONDS = (1.0, 2.0, 4.0)

# A genuine Keboola stack host: a `connection.` label, any number of region/cloud-provider
# subdomain labels, ending in `.keboola.com`/`.keboola.dev` (multi-tenant stacks), `.keboola.cloud`
# (single-tenant stacks), or `.keboola-testing.com` (test stacks, e.g. kbc-testing-azure-east-us-2).
# `hostname.startswith('connection.')` alone is not a domain allowlist -- `connection.attacker.tld`
# would satisfy it -- see the "Security hardening" RFC increment. A fixed host-shape allowlist,
# scoped to this server's own kind of host (redirect URIs are no longer checked this way: Connection's
# client registry decides, see `oauth.py`'s `ConnectionClientRegistry`).
_STORAGE_API_HOST_RE = re.compile(
    r'^connection\.(?:[a-z0-9-]+\.)*(?:keboola\.(?:com|dev|cloud)|keboola-testing\.com)$', re.IGNORECASE
)


def normalize_storage_api_url(storage_api_url: str) -> str:
    """
    Validates a Keboola Storage API URL and returns its canonical ``https://connection.<suffix>`` base.

    :raises ValueError: if the host is missing or is not a genuine ``connection.*.keboola.(com|dev)`` host.
    """
    parsed = urlparse(storage_api_url)
    if not parsed.hostname or not _STORAGE_API_HOST_RE.fullmatch(parsed.hostname):
        raise ValueError(f'Invalid Keboola Storage API URL: {storage_api_url}')
    return urlunparse(('https', parsed.hostname, '', '', '', ''))


def read_service_account_jwt(path: str) -> str:
    """
    Reads the projected Kubernetes ServiceAccount JWT from ``path``.

    Read per call so kubelet rotation of the projected token is honored.

    :raises ValueError: if the token file is empty.
    """
    jwt = Path(path).read_text().strip()
    if not jwt:
        raise ValueError(f'Kubernetes ServiceAccount token file is empty: {path}')
    return jwt


# Transport errors raised before a request left: retrying a non-idempotent call after one starts nothing twice.
NEVER_SENT_ERRORS: tuple[type[httpx.TransportError], ...] = (
    httpx.ConnectError,
    httpx.ConnectTimeout,
    httpx.PoolTimeout,
)


# The retry policy of a call:
# - True: the default policy (timeouts, 409, 429 and 5xx, for idempotent methods).
# - False: never repeated (only connection establishment is retried by httpcore).
# - RETRY_UNPROCESSED: repeated only when the outcome proves Connection did not process the request: a 429, or a
#   transport error raised before the request was sent. Never after a read timeout or a 409/5xx, which can follow a
#   processed request (a proxy 502/503 "reset before headers" included).
RETRY_UNPROCESSED: Final = 'unprocessed'
RetryPolicy = bool | Literal['unprocessed']


class UnknownOutcomeError(RuntimeError):
    """
    A write whose outcome is unknown: the request was sent, but the answer (a 502/503/504, or a lost response) does not
    say whether Connection applied it. Not a caller error: the caller did nothing wrong, the infrastructure did.
    """


def unclear_outcome(error: Exception) -> str | None:
    """
    Why the outcome of a sent write is unknown, or None when the answer is clear. A 502, 503 or 504 can come from a
    proxy after the request reached Connection; a transport error after sending loses the answer. A 500 or a 4xx is
    Connection's own answer, and a connection error raised before sending means nothing was sent.
    """
    if isinstance(error, httpx.HTTPStatusError):
        status = error.response.status_code
        return f'HTTP {status}' if status in (502, 503, 504) else None
    if isinstance(error, httpx.TransportError) and not isinstance(error, NEVER_SENT_ERRORS):
        return 'the response was lost' if not isinstance(error, httpx.TimeoutException) else 'a timeout'
    return None


class InvalidArgumentError(ValueError):
    """An argument was rejected locally, before any request was made."""


class RawKeboolaClient:
    """
    Raw async client for Keboola services.

    Implements the basic HTTP methods (GET, POST, PUT, DELETE)
    and can be used to implement high-level functions in clients for individual services.
    """

    def __init__(
        self,
        base_api_url: str,
        api_token: str | None,
        headers: dict[str, Any] | None = None,
        timeout: httpx.Timeout | None = None,
        readonly: bool | None = None,
    ) -> None:
        self.base_api_url = base_api_url
        self.headers = {
            'Content-Type': 'application/json',
            'Accept-Encoding': 'gzip',
        }
        if api_token:
            if api_token.startswith('Bearer '):
                self.headers['Authorization'] = api_token
            else:
                self.headers['X-StorageAPI-Token'] = api_token
        self.timeout = timeout or httpx.Timeout(connect=5.0, read=60.0, write=10.0, pool=5.0)
        # Store retry config, not the transport - transports cannot be shared across concurrent AsyncClient instances
        self._retry = Retry(
            total=3,
            backoff_factor=1.0,
            max_backoff_wait=10,
            status_forcelist=frozenset(Retry.RETRYABLE_STATUS_CODES | {HTTPStatus.CONFLICT}),
        )
        # RETRY_UNPROCESSED: at most 3 attempts; waits up to 2 s, then up to 4 s (full jitter), or the 429's
        # Retry-After, capped at 10 s.
        self._unprocessed_retry = Retry(
            total=2,
            backoff_factor=1.0,
            max_backoff_wait=10,
            allowed_methods=frozenset({'GET', 'HEAD', 'POST', 'PUT', 'PATCH', 'DELETE'}),
            status_forcelist=frozenset({HTTPStatus.TOO_MANY_REQUESTS}),
            retry_on_exceptions=NEVER_SENT_ERRORS,
        )
        if headers:
            self.headers.update(headers)
        self.readonly = readonly

    def _create_transport(self, *, retry: RetryPolicy = True) -> httpx.AsyncBaseTransport:
        """
        Creates a new transport instance. Each AsyncClient instance needs its own transport.
        The transports cannot be shared among the AsyncClient instances.

        :param retry: When False, a plain transport without the retry policy is returned. Use it for a call that
            starts a non-idempotent server-side operation (e.g. a merge job): repeating it after a timeout could
            turn a started operation into a misleading "already running" error. RETRY_UNPROCESSED repeats only a 429
            and a request that was never sent; see `RETRY_UNPROCESSED`.
        """
        if retry == RETRY_UNPROCESSED:
            return RetryTransport(retry=self._unprocessed_retry)
        if not retry:
            # httpcore retries only connection establishment, never a sent request: safe for a non-idempotent PUT.
            return httpx.AsyncHTTPTransport(retries=2)
        return RetryTransport(retry=self._retry)

    @staticmethod
    def _raise_for_status(response: httpx.Response, soft_errors: bool = False) -> None:
        """
        Checks the HTTP response status code and raises an exception with a detailed message. The message will
        include "error" and "exceptionId" fields if they are present in the response.

        :param soft_errors: For a best-effort call whose caller falls back on failure: a 404 is logged at DEBUG,
            any other error at WARNING.
        """
        try:
            response.raise_for_status()
        except httpx.HTTPStatusError as e:
            message_parts = [str(e)]

            try:
                error_data = response.json()
                # 4xx (not found, access denied, invalid token) is the caller's/data problem and is
                # routine -- only a 5xx is this deployment's problem worth ERROR-level alerting.
                log = LOG.error if response.status_code >= HTTPStatus.INTERNAL_SERVER_ERROR else LOG.warning
                if soft_errors:
                    log = LOG.debug if response.status_code == HTTPStatus.NOT_FOUND else LOG.warning
                log(
                    f'API error data: {error_data}',
                    extra={
                        'http_status': response.status_code,
                        'error_code': error_data.get('code'),
                        'exception_id': error_data.get('exceptionId'),
                    },
                )

                if error_msg := error_data.get('exception'):
                    # Query Service error message
                    message_parts.append(f'API error: {error_msg}')

                elif error_msg := error_data.get('error'):
                    # SAPI error message
                    message_parts.append(f'API error: {error_msg}')
                    if (detail := error_data.get('message')) and detail != error_msg:
                        # Stream API puts an error code into "error" and the human readable text into "message"
                        message_parts.append(f'API error detail: {detail}')

                context = error_data.get('context')
                if isinstance(context, dict) and isinstance(reason := context.get('reason'), str):
                    message_parts.append(f'API error reason: {reason}')

                if exception_id := error_data.get('exceptionId'):
                    message_parts.append(f'Exception ID: {exception_id}')
                    message_parts.append('When contacting Keboola support please provide the exception ID.')

            except ValueError:
                try:
                    if response.text:
                        message_parts.append(f'API error: {response.text}')
                except Exception:
                    LOG.debug('Failed to read response.text while building the error message.', exc_info=True)

            if response.status_code == HTTPStatus.UNAUTHORIZED and response.request.headers.get(
                'Authorization', ''
            ).startswith('Bearer '):
                # A 401 on a programmatic (Bearer) session is often a project scope that was never
                # confirmed (or has gone stale), not an actually-invalid credential -- steer the agent
                # toward the tools that fix that instead of telling the user to re-authenticate. Not
                # added to a legacy Storage token (X-StorageAPI-Token): it is bound to one project and
                # has no scope to fix. Harmless to suggest on a single pinned project: the tools just
                # say so.
                message_parts.append(
                    'If this session\'s Keboola project scope may be unset or stale, call '
                    '"get_accessible_projects" to see which project(s) this session can reach, then '
                    '"set_project_scope" to (re-)confirm which one(s) to work with -- this is a common '
                    'cause of a 401 here and does not necessarily mean the credential itself is invalid.'
                )

            raise httpx.HTTPStatusError('\n'.join(message_parts), request=response.request, response=response) from e

    async def get(
        self,
        endpoint: str,
        params: dict[str, Any] | None = None,
        headers: dict[str, Any] | None = None,
        timeout: httpx.Timeout | None = None,
        retry: bool = True,
        soft_errors: bool = False,
    ) -> JsonStruct:
        """
        Makes a GET request to the service API.

        :param endpoint: API endpoint to call
        :param params: Query parameters for the request
        :param headers: Additional headers for the request
        :param timeout: Optional per-call timeout override; falls back to the client default when None
        :param retry: Whether to apply the retry policy (timeouts, 429/5xx, 409); see `_create_transport`
        :param soft_errors: Log a 404 at DEBUG and other errors at WARNING; see `_raise_for_status`
        :return: API response as dictionary
        """
        headers = self.headers | (headers or {})
        async with httpx.AsyncClient(
            timeout=timeout or self.timeout, transport=self._create_transport(retry=retry)
        ) as client:
            response = await client.get(
                f'{self.base_api_url}/{endpoint}',
                params=params,
                headers=headers,
            )
            self._raise_for_status(response, soft_errors=soft_errors)
            return cast(JsonStruct, response.json())

    async def get_text(
        self,
        endpoint: str,
        params: dict[str, Any] | None = None,
        headers: dict[str, Any] | None = None,
    ) -> str:
        """
        Makes a GET request to the service API and returns the response as text.

        :param endpoint: API endpoint to call
        :param params: Query parameters for the request
        :param headers: Additional headers for the request
        :return: API response as text
        """
        headers = self.headers | (headers or {})
        async with httpx.AsyncClient(timeout=self.timeout, transport=self._create_transport()) as client:
            response = await client.get(
                f'{self.base_api_url}/{endpoint}',
                params=params,
                headers=headers,
            )
            self._raise_for_status(response)
            return cast(str, response.text)

    async def post(
        self,
        endpoint: str,
        data: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
        headers: dict[str, Any] | None = None,
        timeout: httpx.Timeout | None = None,
        retry: bool = True,
    ) -> JsonStruct:
        """
        Makes a POST request to the service API.

        :param endpoint: API endpoint to call
        :param data: Request payload
        :param params: Query parameters for the request
        :param headers: Additional headers for the request
        :param timeout: Optional per-call timeout override; falls back to the client default when None
        :param retry: Whether to apply the retry policy; False for calls that start a non-idempotent operation
        :return: API response as dictionary
        """
        if self.readonly:
            raise RuntimeError(f'Forbidden POST operation on a readonly client: {self.base_api_url}')

        headers = self.headers | (headers or {})
        transport = self._create_transport(retry=retry)
        content = json.dumps(data or {}, ensure_ascii=False).encode('utf-8')
        async with httpx.AsyncClient(timeout=timeout or self.timeout, transport=transport) as client:
            delays = iter(_APP_BUSY_RETRY_DELAYS_SECONDS if retry else ())
            while True:
                response = await client.post(
                    f'{self.base_api_url}/{endpoint}', params=params, headers=headers, content=content
                )
                delay = next(delays, None)
                if delay is None or not self._is_app_busy(response):
                    break
                LOG.info('POST %s: the app is busy, repeating in %.0fs', endpoint, delay)
                await asyncio.sleep(delay)
            self._raise_for_status(response)
            if response.status_code == HTTPStatus.NO_CONTENT or not response.content:
                return {}
            return cast(JsonStruct, response.json())

    @staticmethod
    def _is_app_busy(response: httpx.Response) -> bool:
        if response.status_code != HTTPStatus.CONFLICT:
            return False
        try:
            body = response.json()
        except ValueError:
            return False
        context = body.get('context') if isinstance(body, dict) else None
        return isinstance(context, dict) and context.get('reason') == 'appBusy'

    async def put(
        self,
        endpoint: str,
        data: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
        headers: dict[str, Any] | None = None,
        retry: RetryPolicy = True,
    ) -> JsonStruct:
        """
        Makes a PUT request to the service API.

        :param endpoint: API endpoint to call
        :param data: Request payload
        :param params: Query parameters for the request
        :param headers: Additional headers for the request
        :param retry: The retry policy: True, False or RETRY_UNPROCESSED; see `_create_transport`
        :return: API response as dictionary
        """
        if self.readonly:
            raise RuntimeError(f'Forbidden PUT operation on a readonly client: {self.base_api_url}')

        headers = self.headers | (headers or {})
        async with httpx.AsyncClient(timeout=self.timeout, transport=self._create_transport(retry=retry)) as client:
            response = await client.put(
                f'{self.base_api_url}/{endpoint}',
                params=params,
                headers=headers,
                content=json.dumps(data or {}, ensure_ascii=False).encode('utf-8'),
            )
            self._raise_for_status(response)
            return cast(JsonStruct, response.json())

    async def delete(
        self,
        endpoint: str,
        headers: dict[str, Any] | None = None,
        retry: RetryPolicy = True,
    ) -> JsonStruct | None:
        """
        Makes a DELETE request to the service API.

        :param endpoint: API endpoint to call
        :param headers: Additional headers for the request
        :param retry: The retry policy: True, False or RETRY_UNPROCESSED; see `_create_transport`
        :return: API response as dictionary
        """
        if self.readonly:
            raise RuntimeError(f'Forbidden DELETE operation on a readonly client: {self.base_api_url}')

        headers = self.headers | (headers or {})
        async with httpx.AsyncClient(timeout=self.timeout, transport=self._create_transport(retry=retry)) as client:
            response = await client.delete(
                f'{self.base_api_url}/{endpoint}',
                headers=headers,
            )
            self._raise_for_status(response)

            if response.content:
                return cast(JsonStruct, response.json())

            return None

    async def patch(
        self,
        endpoint: str,
        data: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
        headers: dict[str, Any] | None = None,
    ) -> JsonStruct:
        """
        Makes a PATCH request to the service API.

        :param endpoint: API endpoint to call
        :param data: Request payload
        :param params: Query parameters for the request
        :param headers: Additional headers for the request
        :return: API response as dictionary
        """
        if self.readonly:
            raise RuntimeError(f'Forbidden PATCH operation on a readonly client: {self.base_api_url}')

        headers = self.headers | (headers or {})
        async with httpx.AsyncClient(timeout=self.timeout, transport=self._create_transport()) as client:
            response = await client.patch(
                f'{self.base_api_url}/{endpoint}',
                params=params,
                headers=headers,
                content=json.dumps(data or {}, ensure_ascii=False).encode('utf-8'),
            )
            self._raise_for_status(response)
            return cast(JsonStruct, response.json())


class KeboolaServiceClient:
    """
    Base class for Keboola service clients.

    Implements the basic HTTP methods (GET, POST, PUT, DELETE)
    and is used as a base class for clients for individual services.
    """

    def __init__(self, raw_client: RawKeboolaClient) -> None:
        """
        Creates a client instance.

        The inherited classes should implement the `create` method
        rather than overriding this constructor.

        :param raw_client: The raw client to use
        """
        self.raw_client = raw_client

    async def get(
        self,
        endpoint: str,
        params: dict[str, Any] | None = None,
        timeout: httpx.Timeout | None = None,
        retry: bool = True,
        soft_errors: bool = False,
    ) -> JsonStruct:
        """
        Makes a GET request to the service API.

        :param endpoint: API endpoint to call
        :param params: Query parameters for the request
        :param timeout: Optional per-call timeout override; falls back to the client default when None
        :param retry: Whether to apply the retry policy; False for a best-effort call
        :param soft_errors: Log a 404 at DEBUG and other errors at WARNING; for a best-effort call
        :return: API response as dictionary
        """
        # Forwarded only when overridden, so the default call to the raw client stays the plain one.
        extra: dict[str, Any] = {}
        if timeout is not None:
            extra['timeout'] = timeout
        if not retry:
            extra['retry'] = False
        if soft_errors:
            extra['soft_errors'] = True
        return await self.raw_client.get(endpoint=endpoint, params=params, **extra)

    async def get_text(
        self,
        endpoint: str,
        params: dict[str, Any] | None = None,
    ) -> str:
        """
        Makes a GET request to the service API.

        :param endpoint: API endpoint to call
        :param params: Query parameters for the request
        :return: API response as text
        """
        return await self.raw_client.get_text(endpoint=endpoint, params=params)

    async def post(
        self,
        endpoint: str,
        data: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
        timeout: httpx.Timeout | None = None,
        retry: bool = True,
    ) -> JsonStruct:
        """
        Makes a POST request to the service API.

        :param endpoint: API endpoint to call
        :param data: Request payload
        :param params: Query parameters for the request
        :param timeout: Optional per-call timeout override; falls back to the client default when None
        :param retry: Whether to apply the retry policy; False for calls that start a non-idempotent operation
        :return: API response as dictionary
        """
        # Forwarded only when opting out, so the default call to the raw client stays the plain one.
        extra: dict[str, Any] = {} if retry else {'retry': False}
        return await self.raw_client.post(endpoint=endpoint, data=data, params=params, timeout=timeout, **extra)

    async def put(
        self,
        endpoint: str,
        data: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
        retry: RetryPolicy = True,
    ) -> JsonStruct:
        """
        Makes a PUT request to the service API.

        :param endpoint: API endpoint to call
        :param data: Request payload
        :param params: Query parameters for the request
        :param retry: Whether to apply the retry policy; False for calls that start a non-idempotent operation
        :return: API response as dictionary
        """
        # Forwarded only when opting out, so the default call to the raw client stays the plain one.
        extra: dict[str, Any] = {} if retry is True else {'retry': retry}
        return await self.raw_client.put(endpoint=endpoint, data=data, params=params, **extra)

    async def delete(
        self,
        endpoint: str,
        retry: RetryPolicy = True,
    ) -> JsonStruct | None:
        """
        Makes a DELETE request to the service API.

        :param endpoint: API endpoint to call
        :param retry: Whether to apply the retry policy; False when repeating the call has a different effect
        :return: API response as dictionary
        """
        # Forwarded only when opting out, so the default call to the raw client stays the plain one.
        extra: dict[str, Any] = {} if retry is True else {'retry': retry}
        return await self.raw_client.delete(endpoint=endpoint, **extra)

    async def patch(
        self,
        endpoint: str,
        data: dict[str, Any] | None = None,
        params: dict[str, Any] | None = None,
    ) -> JsonStruct:
        """
        Makes a PATCH request to the service API.

        :param endpoint: API endpoint to call
        :param data: Request payload
        :param params: Query parameters for the request
        :return: API response as dictionary
        """
        return await self.raw_client.patch(endpoint=endpoint, data=data, params=params)
