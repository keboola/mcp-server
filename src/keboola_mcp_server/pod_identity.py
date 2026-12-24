"""Refuses the token of a Kubernetes pod, a ServiceAccount JWT, wherever a caller presents a credential.

The server passes a caller's credential on to other Keboola services, so the refusal happens before anything reads it.
Only a request whose pod token would be read is refused. Where the server does not look at it, because the route
takes no credential or the request runs on another token, the request is answered as usual.
"""

import base64
import json
import logging
import re
from typing import Final

from starlette._utils import get_route_path
from starlette.datastructures import Headers
from starlette.types import ASGIApp, Receive, Scope, Send

from keboola_mcp_server.anonymous_entry import ANONYMOUS_MOUNT_PATH
from keboola_mcp_server.auth_login import load_tokens
from keboola_mcp_server.clients.auth_bridge import is_programmatic_token
from keboola_mcp_server.config import Config, deployed_sa_token_path

LOG = logging.getLogger(__name__)

POD_IDENTITY_REFUSED_CODE: Final[str] = 'auth.podIdentityRefused'
_SERVICE_ACCOUNT_SUBJECT_PREFIX: Final[str] = 'system:serviceaccount:'
# A Keboola assertion is not a pod token, although its subject may name a ServiceAccount.
_ASSERTION_PREFIX: Final[str] = 'kbc_txn_'
# Commas too: a proxy may join repeated headers into one value.
_VALUE_SEPARATORS: Final[re.Pattern[str]] = re.compile(r'[\s,]+')
# The routes which read a caller's credential, without a trailing slash.
_CREDENTIAL_PATHS: Final[frozenset[str]] = frozenset({'/mcp', ANONYMOUS_MOUNT_PATH, '/preview/configuration'})


def is_pod_token(token: str) -> bool:
    """Whether `token` is a ServiceAccount JWT. The signature is not checked: the answer only refuses it."""
    if token.startswith(_ASSERTION_PREFIX):
        return False
    parts = token.split('.')
    if len(parts) != 3:
        return False
    try:
        payload = base64.b64decode(parts[1] + '=' * (-len(parts[1]) % 4), altchars=b'-_', validate=True)
        claims = json.loads(payload)
    except (ValueError, RecursionError):
        return False
    subject = claims.get('sub') if isinstance(claims, dict) else None
    return isinstance(subject, str) and subject.startswith(_SERVICE_ACCOUNT_SUBJECT_PREFIX)


def _holds_pod_token(value: str) -> bool:
    """Whether a header value holds a pod token, alone, behind a scheme or in a list."""
    return any(is_pod_token(part) for part in _VALUE_SEPARATORS.split(value))


def _is_header_of(name: str, value: str, field: str) -> bool:
    """Whether `Config` reads this header as `field`, under any accepted spelling. Only the name decides: no value is
    parsed, so a malformed setting header is answered further in.
    """
    return bool(Config.count_header_values({name: value}, field))


def _server_token(config: Config) -> str | None:
    """The token a request without a Storage token header runs on: the configured one, else on a local server the
    stored login.
    """
    if config.storage_token:
        return config.storage_token
    if deployed_sa_token_path() or not config.storage_api_url:
        return None
    tokens = load_tokens(config.storage_api_url)
    return tokens.access_token if tokens else None


def _pod_token_would_be_read(headers: Headers, config: Config) -> bool:
    """Whether the request presents a pod token where this server would use it.

    A Storage token header is always used. `Authorization` is used only when there is no Storage token at all, and a
    bearer token header is replaced by a programmatic Storage token.
    """
    storage = [(name, value) for name, value in headers.items() if _is_header_of(name, value, 'storage_token')]
    if any(_holds_pod_token(value) for _, value in storage):
        return True

    in_authorization = any(name == 'authorization' and _holds_pod_token(value) for name, value in headers.items())
    in_bearer = any(
        _is_header_of(name, value, 'bearer_token') and _holds_pod_token(value) for name, value in headers.items()
    )
    if not in_authorization and not in_bearer:
        return False

    sent = [value for _, value in storage if value.strip()]
    token = sent[-1] if sent else _server_token(config)
    return (in_authorization and not token) or (in_bearer and not is_programmatic_token(token))


class PodIdentityRefusalMiddleware:
    """Answers 403 to a request whose pod token would be read. Pure ASGI, so that it does not buffer the transport.

    :param config: The server's own configuration.
    """

    def __init__(self, app: ASGIApp, config: Config) -> None:
        self._app = app
        self._config = config

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if (
            scope['type'] != 'http'
            or get_route_path(scope).rstrip('/') not in _CREDENTIAL_PATHS
            or not _pod_token_would_be_read(Headers(scope=scope), self._config)
        ):
            await self._app(scope, receive, send)
            return

        LOG.info('Refused a request that presented a Kubernetes workload token.')
        body = json.dumps(
            {
                'error': POD_IDENTITY_REFUSED_CODE,
                'error_description': 'This service does not accept Kubernetes workload tokens.',
            }
        ).encode()
        await send(
            {
                'type': 'http.response.start',
                'status': 403,
                'headers': [(b'content-type', b'application/json'), (b'content-length', str(len(body)).encode())],
            }
        )
        await send({'type': 'http.response.body', 'body': body})
