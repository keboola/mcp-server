"""Assertions of the caller's credential.

This server is an entry service: it shows the caller's credential to Connection, gets a short-lived
assertion bound to one project, and sends only the assertion to the services behind it. The wire
contract is `docs/features/auth-bridge-assertions.md` in keboola/connection.

Lifetimes:

* `AssertionExchanger` lives as long as the server. It holds a connection pool and no credential.
* `AssertionBroker` lives for one incoming request. It is the only holder of assertions, so two
  callers can never share one.
* `AssertionAuth` puts the current assertion on every outgoing request of one service client, which
  keeps work that outlasts an assertion (job or query polling) authenticated.

No credential or assertion value is logged or placed in an exception message.
"""

import asyncio
import dataclasses
import logging
import time
from collections.abc import AsyncGenerator, Callable, Generator
from http import HTTPStatus
from http.cookiejar import CookieJar, DefaultCookiePolicy

import httpx
from fastmcp.exceptions import ToolError

from keboola_mcp_server.clients.base import normalize_storage_api_url, read_service_account_jwt

LOG = logging.getLogger(__name__)

# The value of Connection's closed list of purposes that names this server.
PURPOSE = 'mcpServer'
# The header naming a right of this service that the person's role does not give.
SERVICE_SCOPE_HEADER = 'X-KBC-Service-Scope'
STORAGE_CONFIG_CREATE_SCOPE = 'storage:config:create'
STORAGE_EVENTS_CREATE_SCOPE = 'storage:events:create'
STORAGE_WORKSPACE_CREATE_SCOPE = 'storage:workspace:create'
# An assertion this close to its expiry is exchanged again. Covers the transport's retry backoff.
RENEW_BEFORE_EXPIRY_SECONDS = 60
# Waits before repeating an exchange whose connection failed or that got a gateway error. A read timeout is
# not repeated: a client gives up on a listing after 30 s.
RETRY_DELAYS_SECONDS = (0.5, 1.0)
ASSERTION_PREFIX = 'kbc_txn_'
PROJECT_REQUIRED_CODE = 'manage.assertion.projectRequired'
# The only 401 that is about the caller's credential. Any other one, with or without a code, refuses this
# server's own identity.
CREDENTIAL_REFUSED_CODE = 'manage.authBridge.authenticationFailed'

_EXCHANGE_ENDPOINT = 'manage/internal/auth-bridge/assertions/exchange'
_TIMEOUT = httpx.Timeout(connect=5.0, read=30.0, write=10.0, pool=5.0)
_RETRY_STATUSES = frozenset(
    {int(HTTPStatus.BAD_GATEWAY), int(HTTPStatus.SERVICE_UNAVAILABLE), int(HTTPStatus.GATEWAY_TIMEOUT)}
)
# The connection was not made, or was dropped.
_RETRY_ERRORS = (httpx.ConnectError, httpx.ConnectTimeout, httpx.ReadError, httpx.WriteError, httpx.RemoteProtocolError)
_PASS_THROUGH_STATUSES = frozenset(
    {int(HTTPStatus.BAD_REQUEST), int(HTTPStatus.UNAUTHORIZED), int(HTTPStatus.FORBIDDEN)}
)


class AssertionRefusedError(ToolError):
    """Nothing is sent downstream. A `ToolError`, so the reason reaches the caller also when it is raised in a
    middleware."""


class AssertionExchangeError(AssertionRefusedError):
    """The exchange failed.

    :ivar status_code: 400/401/403 as Connection answered them; anything else is 502.
    :ivar code: Connection's error code, when it sent one.
    """

    def __init__(self, message: str, status_code: int, code: str | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code

    def __str__(self) -> str:
        return self.args[0]


@dataclasses.dataclass(frozen=True)
class Assertion:
    token: str = dataclasses.field(repr=False)
    project_id: int
    expires_at: float
    """`time.monotonic()` deadline."""
    user_id: int | None = None
    """The person behind the credential; None for a Storage token of no person."""


class AssertionExchanger:
    """Calls Connection's exchange endpoint with this server's ServiceAccount identity."""

    def __init__(
        self,
        *,
        storage_api_url: str,
        kubernetes_token_path: str,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.storage_api_url = normalize_storage_api_url(storage_api_url)
        self._url = f'{self.storage_api_url}/{_EXCHANGE_ENDPOINT}'
        self.kubernetes_token_path = kubernetes_token_path
        self._transport = transport
        self._http: httpx.AsyncClient | None = None

    def _client(self) -> httpx.AsyncClient:
        if self._http is None or self._http.is_closed:
            # The client is shared by all callers, so it must never store or replay a cookie.
            cookies = CookieJar(policy=DefaultCookiePolicy(allowed_domains=[]))
            self._http = httpx.AsyncClient(timeout=_TIMEOUT, transport=self._transport, cookies=cookies)
        return self._http

    async def aclose(self) -> None:
        if self._http is not None:
            await self._http.aclose()
            self._http = None

    async def exchange(self, *, credential: str, project_id: int | None, client_ip: str | None) -> Assertion:
        """
        :param credential: The caller's credential, without a `Bearer ` prefix.
        :param project_id: The project to bind to; None lets Connection derive it from the credential.
        :param client_ip: The end user's address, where Connection applies the IP allowlist of a PAT.
        :raises AssertionExchangeError: On any refusal or failure.
        """
        headers = {
            'Accept': 'application/json',
            'X-Kubernetes-Authorization': f'Bearer {read_service_account_jwt(self.kubernetes_token_path)}',
            'X-Subject-Token': f'Bearer {credential}',
        }
        if client_ip:
            headers['X-KBC-Client-Ip'] = client_ip
        body: dict[str, object] = {'purpose': PURPOSE}
        if project_id is not None:
            body['projectId'] = project_id

        requested_at = time.monotonic()
        response = await self._post(headers, body)
        if response.status_code != HTTPStatus.OK:
            raise self._refusal(response)

        try:
            answer = response.json()
            token = answer['access_token']
            expires_in = int(answer['expires_in'])
            bound_project_id = int(answer['projectId'])
            user_id = int(answer['userId']) if answer.get('userId') else None
            if not isinstance(token, str) or not token.startswith(ASSERTION_PREFIX) or expires_in <= 0:
                raise ValueError('not an assertion')
            if project_id is not None and bound_project_id != project_id:
                raise ValueError('another project')
        except (ValueError, KeyError, TypeError):
            raise AssertionExchangeError(
                'Connection answered the credential exchange with an unusable assertion.',
                status_code=int(HTTPStatus.BAD_GATEWAY),
            ) from None
        return Assertion(
            token=token, project_id=bound_project_id, expires_at=requested_at + expires_in, user_id=user_id
        )

    async def _post(self, headers: dict[str, str], body: dict[str, object]) -> httpx.Response:
        """Sends the exchange, repeating it after a transient failure; it changes nothing in Connection."""
        delays = iter(RETRY_DELAYS_SECONDS)
        while True:
            delay = next(delays, None)
            try:
                response = await self._client().post(self._url, headers=headers, json=body)
            except httpx.HTTPError as e:
                if delay is None or not isinstance(e, _RETRY_ERRORS):
                    # Not chained: the request object carries the credential.
                    raise AssertionExchangeError(
                        f'Could not reach Connection to exchange the credential ({type(e).__name__}).',
                        status_code=int(HTTPStatus.BAD_GATEWAY),
                    ) from None
            else:
                if delay is None or response.status_code not in _RETRY_STATUSES:
                    return response
            await asyncio.sleep(delay)

    @staticmethod
    def _refusal(response: httpx.Response) -> AssertionExchangeError:
        status = response.status_code
        mapped = status if status in _PASS_THROUGH_STATUSES else int(HTTPStatus.BAD_GATEWAY)
        try:
            answer = response.json()
        except ValueError:
            answer = None
        code = answer.get('code') if isinstance(answer, dict) else None
        code = code if isinstance(code, str) else None
        # A status that is not passed through is a failure of this server or of Connection.
        log = LOG.error if mapped == int(HTTPStatus.BAD_GATEWAY) else LOG.warning
        log(f'Credential exchange failed: Connection status {status}, code {code}.')
        message = f'Connection refused to exchange the credential for an assertion (status {status}).'
        if status == HTTPStatus.UNAUTHORIZED and code == CREDENTIAL_REFUSED_CODE:
            message += ' The session or token has expired or was revoked: sign in again and retry.'
        if code == PROJECT_REQUIRED_CODE:
            message = (
                'This credential is not bound to one project. Call "get_accessible_projects" and then '
                '"set_project_scope" to choose the project(s) to work with.'
            )
        return AssertionExchangeError(message, status_code=mapped, code=code)


class AssertionBroker:
    """The assertions of one incoming request: one per credential and project."""

    def __init__(self, exchanger: AssertionExchanger, *, client_ip: str | None = None) -> None:
        self._exchanger = exchanger
        self._client_ip = client_ip
        self._assertions: dict[tuple[str, int | None], Assertion] = {}
        self._locks: dict[tuple[str, int | None], asyncio.Lock] = {}
        self._failures: dict[tuple[str, int | None], tuple[int, AssertionExchangeError]] = {}
        self._on_expired: dict[str, Callable[[], None]] = {}
        self.read_only_refusal: str | None = None
        """Why this request got no read-only token, when the reason is worth telling the caller."""

    def on_expired(self, credential: str, callback: Callable[[], None]) -> None:
        """Calls `callback` when Connection refuses `credential` as expired or revoked."""
        self._on_expired[credential] = callback

    @property
    def storage_api_url(self) -> str:
        """The one stack these assertions may be sent to."""
        return self._exchanger.storage_api_url

    @property
    def kubernetes_token_path(self) -> str:
        return self._exchanger.kubernetes_token_path

    async def get(self, credential: str, project_id: int | None) -> Assertion:
        key = (credential, project_id)
        failures_before, _ = self._failures.get(key, (0, None))
        async with self._locks.setdefault(key, asyncio.Lock()):
            assertion = self._assertions.get(key)
            if assertion is None or assertion.expires_at - time.monotonic() <= RENEW_BEFORE_EXPIRY_SECONDS:
                failures, failure = self._failures.get(key, (0, None))
                # An exchange that failed while this request waited answers it too; a later one tries again.
                if failure is not None and failures != failures_before:
                    raise AssertionExchangeError(str(failure), status_code=failure.status_code, code=failure.code)
                try:
                    assertion = await self._exchanger.exchange(
                        credential=credential, project_id=project_id, client_ip=self._client_ip
                    )
                except AssertionExchangeError as e:
                    self._failures[key] = (failures + 1, e)
                    refused = e.status_code == HTTPStatus.UNAUTHORIZED and e.code == CREDENTIAL_REFUSED_CODE
                    if refused and (expired := self._on_expired.get(credential)):
                        expired()
                    raise
                self._assertions[key] = assertion
            return assertion


@dataclasses.dataclass(frozen=True)
class AssertionGrant:
    """What one `KeboolaClient` authenticates with: the request's broker and the credential to exchange,
    or the reason why it must send nothing."""

    broker: AssertionBroker
    credential: str | None = dataclasses.field(default=None, repr=False)
    refusal: str | None = None


class AssertionAuth(httpx.Auth):
    """Authenticates each outgoing request with the current assertion and this server's identity."""

    def __init__(self, grant: AssertionGrant, project_id: str | None) -> None:
        self._grant = grant
        self._project_id = project_id

    def sync_auth_flow(self, request: httpx.Request) -> Generator[httpx.Request, httpx.Response, None]:
        raise RuntimeError('Assertions are only available to asynchronous clients.')

    async def async_auth_flow(self, request: httpx.Request) -> AsyncGenerator[httpx.Request, httpx.Response]:
        if self._grant.refusal is not None or not self._grant.credential:
            raise AssertionRefusedError(self._grant.refusal or 'There is no credential to exchange for an assertion.')
        assertion = await self._grant.broker.get(
            self._grant.credential, int(self._project_id) if self._project_id else None
        )
        request.headers.pop('X-StorageAPI-Token', None)
        request.headers['Authorization'] = f'Bearer {assertion.token}'
        request.headers['X-KBC-ProjectId'] = str(assertion.project_id)
        jwt = read_service_account_jwt(self._grant.broker.kubernetes_token_path)
        request.headers['X-Kubernetes-Authorization'] = f'Bearer {jwt}'
        yield request
