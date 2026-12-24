"""Refuses the token of a Kubernetes pod, a ServiceAccount JWT, wherever a caller presents a credential.

The server passes a caller's credential on to other Keboola services, so the refusal happens before anything reads it.
"""

import base64
import json
import logging
import re
from typing import Final

from starlette.datastructures import Headers
from starlette.types import ASGIApp, Receive, Scope, Send

from keboola_mcp_server.config import Config

LOG = logging.getLogger(__name__)

POD_IDENTITY_REFUSED_CODE: Final[str] = 'auth.podIdentityRefused'
_SERVICE_ACCOUNT_SUBJECT_PREFIX: Final[str] = 'system:serviceaccount:'
# A Keboola assertion is not a pod token, although its subject may name a ServiceAccount.
_ASSERTION_PREFIX: Final[str] = 'kbc_txn_'
# Commas too: a proxy may join repeated headers into one value.
_VALUE_SEPARATORS: Final[re.Pattern[str]] = re.compile(r'[\s,]+')
_CREDENTIAL_FIELDS: Final[tuple[str, ...]] = ('storage_token', 'bearer_token')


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


def _carries_pod_token(headers: Headers) -> bool:
    """Whether any header that can hold a credential holds a pod token, alone, behind a scheme or in a list.

    Asks `Config` which names those are, so that every spelling and repetition is seen. Only the name decides: no
    value is parsed here, so a malformed setting header is answered further in.

    `Authorization` beside a Storage token is not looked at: the request runs on the Storage token and nothing
    reads the other header.
    """
    beside_storage_token = any(
        value.strip() and Config.count_header_values({name: value}, 'storage_token') for name, value in headers.items()
    )
    for name, value in headers.items():
        if name == 'authorization':
            if beside_storage_token:
                continue
        elif not any(Config.count_header_values({name: value}, field) for field in _CREDENTIAL_FIELDS):
            continue
        if any(is_pod_token(part) for part in _VALUE_SEPARATORS.split(value)):
            return True
    return False


class PodIdentityRefusalMiddleware:
    """Answers 403 to a request that presents a pod token. Pure ASGI, so that it does not buffer the transport."""

    def __init__(self, app: ASGIApp) -> None:
        self._app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope['type'] != 'http' or not _carries_pod_token(Headers(scope=scope)):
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
