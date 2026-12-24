import asyncio
import base64
import dataclasses
import hashlib
import json
import logging
import secrets
import time
from collections.abc import Mapping
from datetime import datetime, timedelta, timezone
from http import HTTPStatus
from typing import Any, cast
from unittest import mock
from urllib.parse import parse_qs, urlparse

import httpx
import pytest
from mcp.server.auth.provider import AccessToken, AuthorizationParams, RefreshToken, TokenError
from mcp.shared.auth import InvalidRedirectUriError, OAuthClientInformationFull
from pydantic import AnyHttpUrl, AnyUrl
from starlette.exceptions import HTTPException

from keboola_mcp_server.auth_login import Introspection, ProjectAccess, ScopedToken
from keboola_mcp_server.clients.auth_bridge import OAuthTokenExchangeError
from keboola_mcp_server.oauth import (
    RECONNECT_MESSAGE,
    DatabaseUnavailableMiddleware,
    ExpiredSessionMiddleware,
    ProxyRefreshToken,
    SimpleOAuthProvider,
    UntrustedAuthorizeRedirectMiddleware,
    _ExtendedAuthorizationCode,
    _OAuthClientInformationFull,
)
from keboola_mcp_server.session_store.repository import OAuthSession

JWT_KEY = 'secret'


def _status_error(status: int) -> httpx.HTTPStatusError:
    request = httpx.Request('POST', 'https://connection.example/v1/auth/token/refresh')
    return httpx.HTTPStatusError(f'{status}', request=request, response=httpx.Response(status, request=request))


def _project(project_id: int) -> ProjectAccess:
    return ProjectAccess(id=project_id, name=None, role=None)


class FakeSessionStore:
    """In-memory `SessionStore` (no real Postgres) for exercising `SimpleOAuthProvider` in isolation."""

    def __init__(self) -> None:
        self._sessions: dict[str, OAuthSession] = {}
        self._access_tokens: dict[str, str] = {}
        self._refresh_tokens: dict[str, str] = {}
        self._next_id = 0

    def _new_token_pair(self, session_id: str) -> tuple[str, str]:
        access_token = f'at_{session_id}_{secrets.token_hex(4)}'
        refresh_token = f'rt_{session_id}_{secrets.token_hex(4)}'
        self._access_tokens[access_token] = session_id
        self._refresh_tokens[refresh_token] = session_id
        return access_token, refresh_token

    async def create(
        self,
        *,
        client_id,
        user_email,
        kbc_access_token,
        kbc_refresh_token,
        kbc_access_expires_at,
        oauth_projectless: bool = True,
        resource: str | None = None,
    ) -> tuple[str, str, OAuthSession]:
        self._next_id += 1
        session_id = str(self._next_id)
        session = OAuthSession(
            id=session_id,
            client_id=client_id,
            user_email=user_email,
            kbc_access_token=kbc_access_token,
            kbc_refresh_token=kbc_refresh_token,
            kbc_access_expires_at=kbc_access_expires_at,
            scope_project_ids=None,
            scope_read_only=False,
            scope_confirmed=False,
            scope_scoped_token=None,
            scope_scoped_expires_at=None,
            oauth_projectless=oauth_projectless,
            resource=resource,
        )
        self._sessions[session_id] = session
        access_token, refresh_token = self._new_token_pair(session_id)
        return access_token, refresh_token, session

    async def get_by_access_token(self, access_token: str) -> OAuthSession | None:
        session_id = self._access_tokens.get(access_token)
        return self._sessions.get(session_id) if session_id else None

    async def get_by_refresh_token(self, refresh_token: str) -> OAuthSession | None:
        session_id = self._refresh_tokens.get(refresh_token)
        return self._sessions.get(session_id) if session_id else None

    async def rotate_kbc_tokens(
        self, session_id: str, *, kbc_access_token: str, kbc_refresh_token: str, kbc_access_expires_at: datetime
    ) -> None:
        session = self._sessions[session_id]
        self._sessions[session_id] = dataclasses.replace(
            session,
            kbc_access_token=kbc_access_token,
            kbc_refresh_token=kbc_refresh_token,
            kbc_access_expires_at=kbc_access_expires_at,
        )

    async def rotate_opaque_tokens(self, session_id: str) -> tuple[str, str]:
        self._access_tokens = {k: v for k, v in self._access_tokens.items() if v != session_id}
        self._refresh_tokens = {k: v for k, v in self._refresh_tokens.items() if v != session_id}
        return self._new_token_pair(session_id)

    async def update_scope(
        self, session_id: str, *, project_ids, read_only, confirmed, scoped_token, scoped_expires_at
    ) -> None:
        session = self._sessions[session_id]
        self._sessions[session_id] = dataclasses.replace(
            session,
            scope_project_ids=project_ids,
            scope_read_only=read_only,
            scope_confirmed=confirmed,
            scope_scoped_token=scoped_token,
            scope_scoped_expires_at=scoped_expires_at,
        )

    async def set_kbc_refresh_expires_at(self, session_id: str, expires_at: datetime) -> None:
        self._sessions[session_id] = dataclasses.replace(self._sessions[session_id], kbc_refresh_expires_at=expires_at)

    async def revoke(self, session_id: str) -> None:
        self._sessions.pop(session_id, None)

    async def revoke_if_kbc_refresh_token(self, session_id: str, kbc_refresh_token: str) -> bool:
        session = self._sessions.get(session_id)
        if session is None or session.kbc_refresh_token != kbc_refresh_token:
            return False
        await self.revoke(session_id)
        return True


class TestDatabaseUnavailableMiddleware:
    """A Postgres outage during bearer-token verification must surface as a clean, retryable 503
    -- not Starlette's bare "Internal Server Error" default. See DatabaseUnavailableMiddleware's
    docstring: a non-AuthenticationError raised inside AuthenticationBackend.authenticate() (this
    server's load_access_token) bypasses AuthenticationMiddleware's own exception handling, and
    FastMCP's Starlette app registers no exception_handlers at all -- this middleware is the only
    layer that can turn it into a response.
    """

    @pytest.fixture
    def oauth_provider(self) -> SimpleOAuthProvider:
        return SimpleOAuthProvider(
            storage_api_url='https://sapi',
            mcp_server_url='https://mcp',
            callback_endpoint='/callback',
            client_id='mcp-server-id',
            client_secret='mcp-server-secret',
            server_url='https://oauth',
            scope='scope',
            jwt_secret=JWT_KEY,
            session_store=FakeSessionStore(),
        )

    def test_get_middleware_prepends_database_unavailable_middleware(self, oauth_provider: SimpleOAuthProvider) -> None:
        middleware = oauth_provider.get_middleware()
        # UntrustedAuthorizeRedirectMiddleware must be outermost (see its docstring), so
        # DatabaseUnavailableMiddleware -- previously outermost -- now follows it.
        assert middleware[0].cls is UntrustedAuthorizeRedirectMiddleware
        assert middleware[1].cls is DatabaseUnavailableMiddleware
        assert middleware[2].cls is ExpiredSessionMiddleware
        # The base class's AuthenticationMiddleware/AuthContextMiddleware must still follow --
        # confirms this wraps, rather than replaces, the inherited middleware.
        assert any(m.cls.__name__ == 'AuthenticationMiddleware' for m in middleware[3:])

    @pytest.mark.parametrize(
        ('request_headers', 'status', 'rewritten'),
        [
            # a token was presented and rejected: same 401, a description that says what to do
            ({'Authorization': 'Bearer dead-token'}, 401, True),
            # first contact without a token keeps the SDK's text, it is not an ended session
            ({}, 401, False),
            # only a rejected token is rewritten
            ({'Authorization': 'Bearer dead-token'}, 403, False),
        ],
        ids=['rejected_token', 'no_token', 'other_status'],
    )
    def test_expired_session_middleware_rewrites_only_the_description_of_a_rejected_token(
        self, request_headers: dict[str, str], status: int, rewritten: bool
    ) -> None:
        from starlette.applications import Starlette
        from starlette.middleware import Middleware
        from starlette.responses import JSONResponse
        from starlette.routing import Route
        from starlette.testclient import TestClient

        challenge = 'Bearer error="invalid_token", error_description="Authentication required", resource_metadata="https://mcp/.well-known/oauth-protected-resource"'

        async def endpoint(request):
            return JSONResponse(
                {'error': 'invalid_token', 'error_description': 'Authentication required'},
                status_code=status,
                headers={'WWW-Authenticate': challenge},
            )

        app = Starlette(routes=[Route('/mcp', endpoint)], middleware=[Middleware(ExpiredSessionMiddleware)])
        response = TestClient(app).get('/mcp', headers=request_headers)

        assert response.status_code == status
        if rewritten:
            assert response.json() == {'error': 'invalid_token', 'error_description': RECONNECT_MESSAGE}
            assert response.headers['www-authenticate'] == (
                f'Bearer error="invalid_token", error_description="{RECONNECT_MESSAGE}", '
                'resource_metadata="https://mcp/.well-known/oauth-protected-resource"'
            )
            assert int(response.headers['content-length']) == len(response.content)
        else:
            assert response.json()['error_description'] == 'Authentication required'
            assert response.headers['www-authenticate'] == challenge

    @pytest.mark.parametrize(
        ('description', 'rewritten'),
        [
            ('Authentication required', True),
            # only the two generic texts are rewritten: any other description is left exactly as it is. (A refused
            # foreign resource gets the generic text from FastMCP; that case runs through the real stack in
            # `test_expired_session_middleware_on_the_hosted_stack_...`.)
            ('Some other invalid_token description', False),
        ],
        ids=['sdk_generic', 'non_generic_description'],
    )
    def test_expired_session_middleware_handles_a_multi_chunk_401_body(self, description: str, rewritten: bool) -> None:
        from starlette.applications import Starlette
        from starlette.middleware import Middleware
        from starlette.responses import StreamingResponse
        from starlette.routing import Route
        from starlette.testclient import TestClient

        challenge = f'Bearer error="invalid_token", error_description="{description}"'
        original = json.dumps({'error': 'invalid_token', 'error_description': description})

        async def endpoint(request):
            async def chunks():
                for i in range(0, len(original), 10):
                    yield original[i : i + 10].encode()

            return StreamingResponse(
                chunks(), status_code=401, media_type='application/json', headers={'WWW-Authenticate': challenge}
            )

        app = Starlette(routes=[Route('/mcp', endpoint)], middleware=[Middleware(ExpiredSessionMiddleware)])
        response = TestClient(app).get('/mcp', headers={'Authorization': 'Bearer dead-token'})

        assert response.status_code == 401
        if rewritten:
            # one replacement body, exactly as long as its content-length says: no original chunk follows it
            assert response.json() == {'error': 'invalid_token', 'error_description': RECONNECT_MESSAGE}
            assert int(response.headers['content-length']) == len(response.content)
        else:
            assert response.content.decode() == original
            assert response.headers['www-authenticate'] == challenge

    @pytest.mark.parametrize(
        ('request_headers', 'rewritten'),
        [
            ({'Authorization': 'Bearer dead-token'}, True),
            # no credentials and a non-Bearer scheme are not a rejected token: FastMCP's missing-auth challenge stays
            ({}, False),
            ({'Authorization': 'Basic Zm9vOmJhcg=='}, False),
        ],
        ids=['rejected_bearer', 'no_token', 'basic_scheme'],
    )
    def test_expired_session_middleware_rewrites_the_challenge_fastmcp_emits(
        self, request_headers: dict[str, str], rewritten: bool
    ) -> None:
        from fastmcp.server.auth.middleware import RequireAuthMiddleware
        from pydantic import AnyHttpUrl
        from starlette.applications import Starlette
        from starlette.middleware import Middleware
        from starlette.responses import PlainTextResponse
        from starlette.routing import Route
        from starlette.testclient import TestClient

        async def inner(scope, receive, send):
            await PlainTextResponse('should not be reached')(scope, receive, send)

        # The same guard FastMCP puts in front of the /mcp endpoint; with no AuthenticationMiddleware in front of it,
        # every presented bearer token is a rejected one.
        guarded = RequireAuthMiddleware(
            inner, [], AnyHttpUrl('https://mcp/.well-known/oauth-protected-resource'), challenge_scopes=['scope']
        )
        app = Starlette(routes=[Route('/mcp', guarded)], middleware=[Middleware(ExpiredSessionMiddleware)])
        response = TestClient(app).get('/mcp', headers=request_headers)

        assert response.status_code == 401
        challenge = response.headers['www-authenticate']
        if rewritten:
            assert response.json() == {'error': 'invalid_token', 'error_description': RECONNECT_MESSAGE}
            assert challenge.startswith(f'Bearer error="invalid_token", error_description="{RECONNECT_MESSAGE}"')
            assert 'resource_metadata="https://mcp/.well-known/oauth-protected-resource"' in challenge
            assert 'scope="scope"' in challenge
            assert int(response.headers['content-length']) == len(response.content)
        else:
            assert 'error=' not in challenge
            assert RECONNECT_MESSAGE not in challenge

    @pytest.mark.parametrize(
        ('session_resource', 'known_token', 'rewritten'),
        [
            # a revoked or unknown token: the generic rejection is explained as an ended session
            (None, False, True),
            # a live session minted for this server is accepted: no 401 at all
            ('https://mcp/mcp', True, None),
            # a live session bound to another resource, refused under `enforce`: FastMCP's generic text stays, the
            # session has not ended
            ('https://elsewhere.example/mcp', True, False),
        ],
        ids=['unknown_token', 'own_resource', 'foreign_resource_enforced'],
    )
    @pytest.mark.asyncio
    async def test_expired_session_middleware_on_the_hosted_stack_tells_an_ended_session_from_a_foreign_resource(
        self, session_resource: str | None, known_token: bool, rewritten: bool | None
    ) -> None:
        from fastmcp.server.auth.middleware import RequireAuthMiddleware
        from pydantic import AnyHttpUrl
        from starlette.applications import Starlette
        from starlette.responses import PlainTextResponse
        from starlette.routing import Route
        from starlette.testclient import TestClient

        store = FakeSessionStore()
        provider = SimpleOAuthProvider(
            storage_api_url='https://sapi',
            mcp_server_url='https://mcp',
            callback_endpoint='/callback',
            client_id='mcp-server-id',
            client_secret='mcp-server-secret',
            server_url='https://oauth',
            scope='scope',
            jwt_secret=JWT_KEY,
            session_store=store,
            resource_binding='enforce',
        )
        token = 'unknown-token'
        if known_token:
            token, _rt, _session = await store.create(
                client_id='claude.ai',
                user_email=None,
                kbc_access_token='kbc_at_x',
                kbc_refresh_token='kbc_rt_x',
                kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
                resource=session_resource,
            )

        async def inner(scope, receive, send):
            await PlainTextResponse('reached')(scope, receive, send)

        # The middleware stack and the guard the hosted app runs in front of /mcp: the provider's own bearer
        # authentication decides, FastMCP's RequireAuthMiddleware writes the 401.
        guarded = RequireAuthMiddleware(
            inner, [], AnyHttpUrl('https://mcp/.well-known/oauth-protected-resource'), challenge_scopes=['scope']
        )
        app = Starlette(routes=[Route('/mcp', guarded)], middleware=provider.get_middleware())
        response = TestClient(app).get('/mcp', headers={'Authorization': f'Bearer {token}'})

        if rewritten is None:
            assert response.status_code == 200
            return
        assert response.status_code == 401
        challenge = response.headers['www-authenticate']
        assert 'error="invalid_token"' in challenge
        assert (RECONNECT_MESSAGE in challenge) is rewritten
        assert (response.json()['error_description'] == RECONNECT_MESSAGE) is rewritten
        if not rewritten:
            assert 'Authentication failed' in response.json()['error_description']

    @pytest.mark.asyncio
    async def test_translates_database_unavailable_error_to_503(self) -> None:
        from starlette.applications import Starlette
        from starlette.middleware import Middleware
        from starlette.routing import Route
        from starlette.testclient import TestClient

        from keboola_mcp_server.session_store import DatabaseUnavailableError

        async def endpoint(request):
            raise DatabaseUnavailableError('Postgres is unavailable (OSError).')

        app = Starlette(
            routes=[Route('/', endpoint)],
            middleware=[Middleware(DatabaseUnavailableMiddleware)],
        )
        client = TestClient(app, raise_server_exceptions=False)

        response = client.get('/')

        assert response.status_code == 503
        assert response.json() == {'message': 'Service temporarily unavailable: the session database is unreachable.'}

    @pytest.mark.asyncio
    async def test_lets_other_errors_and_websockets_through_unchanged(self) -> None:
        from starlette.applications import Starlette
        from starlette.middleware import Middleware
        from starlette.routing import Route
        from starlette.testclient import TestClient

        async def endpoint(request):
            raise ValueError('a genuine bug')

        app = Starlette(routes=[Route('/', endpoint)], middleware=[Middleware(DatabaseUnavailableMiddleware)])
        client = TestClient(app, raise_server_exceptions=False)

        response = client.get('/')

        # Not our concern to handle -- falls through to Starlette's own error handling, unchanged.
        assert response.status_code == 500


class TestUntrustedAuthorizeRedirectMiddleware:
    """Vojtěch Biberle's blocking review finding on AI-2883 (independently confirmed against a
    Claude review of the same PR): the pinned mcp SDK's `AuthorizationHandler` validates the raw
    request against its `AuthorizationRequest` model *before* `provider.authorize()` ever runs, and
    its `error_response()` fallback can redirect straight to an attacker-supplied `redirect_uri`
    for a request that fails that validation (e.g. missing the required `code_challenge`) -- an
    open redirect (CWE-601) that never reaches `_authorize()`'s Connection registry check at all.
    """

    _TRUSTED_ORIGINS = frozenset({('https', 'mcp.example', 443), ('https', 'oauth.example', 443)})

    @pytest.fixture
    def app(self):
        from mcp.server.auth.routes import create_auth_routes
        from mcp.server.auth.settings import RevocationOptions
        from starlette.applications import Starlette
        from starlette.middleware import Middleware

        provider = SimpleOAuthProvider(
            storage_api_url='https://sapi',
            mcp_server_url='https://mcp.example',
            callback_endpoint='/callback',
            client_id='mcp-server-id',
            client_secret='mcp-server-secret',
            server_url='https://oauth.example',
            scope='scope',
            jwt_secret=JWT_KEY,
            session_store=FakeSessionStore(),
        )
        # every route the guard covers must exist here, or a `/register/` request would 404 instead of redirect
        routes = create_auth_routes(
            provider,
            issuer_url=AnyHttpUrl('https://mcp.example'),
            client_registration_options=provider.client_registration_options,
            revocation_options=RevocationOptions(enabled=True),
        )
        return Starlette(
            routes=routes,
            middleware=[Middleware(UntrustedAuthorizeRedirectMiddleware, trusted_origins=self._TRUSTED_ORIGINS)],
        )

    def test_blocks_open_redirect_from_a_request_that_fails_sdk_validation(self, app) -> None:
        from starlette.testclient import TestClient

        client = TestClient(app, raise_server_exceptions=False)

        # Missing the required `code_challenge` field fails AuthorizationRequest.model_validate()
        # before provider.authorize() ever runs -- exactly the path the SDK's error_response()
        # fallback uses to redirect to a caller-supplied redirect_uri for an invalid request.
        response = client.get(
            '/authorize',
            params={
                'client_id': 'attacker-client',
                'redirect_uri': 'https://attacker.example/cb',
                'response_type': 'code',
            },
            follow_redirects=False,
        )

        assert response.status_code == 400
        assert 'attacker.example' not in response.headers.get('location', '')

    def test_blocks_open_redirect_under_the_production_mcp_mount(self, app) -> None:
        """Vojtěch Biberle's blocking review finding: cli.py mounts the FastMCP app at `/mcp`, so
        Starlette presents the route as `/mcp/authorize` (root_path='/mcp'); a raw `scope['path']`
        comparison with '/authorize' skipped the guard there."""
        from starlette.applications import Starlette
        from starlette.routing import Mount
        from starlette.testclient import TestClient

        mounted = Starlette(routes=[Mount('/mcp', app)])
        client = TestClient(mounted, raise_server_exceptions=False)

        response = client.get(
            '/mcp/authorize',
            params={
                'client_id': 'attacker-client',
                'redirect_uri': 'https://attacker.example/cb',
                'response_type': 'code',
            },
            follow_redirects=False,
        )

        assert response.status_code == 400
        assert 'attacker.example' not in response.headers.get('location', '')

    @pytest.mark.parametrize('prefix', ['', '/mcp'])
    @pytest.mark.parametrize(
        'path', ['/authorize/', '/register/', '/token/', '/revoke/', '/.well-known/oauth-authorization-server/']
    )
    def test_blocks_the_slash_redirect_built_from_a_hostile_host_header(self, app, prefix: str, path: str) -> None:
        """Starlette answers `/authorize/` with a 307 whose Location comes from the request's Host header; the
        guard used to match only the exact `/authorize`, so that redirect (root and under the `/mcp` mount) went
        out unchecked (Vojtěch Biberle review, AI-2883)."""
        from starlette.applications import Starlette
        from starlette.routing import Mount
        from starlette.testclient import TestClient

        target = Starlette(routes=[Mount('/mcp', app)]) if prefix else app
        client = TestClient(target, raise_server_exceptions=False)

        response = client.get(prefix + path, headers={'Host': 'attacker.example'}, follow_redirects=False)

        assert response.status_code == 400
        assert 'attacker.example' not in response.headers.get('location', '')

    @pytest.mark.parametrize(
        ('redirect_uri', 'expected_status'),
        [
            ('https://mcp.example/callback', 302),  # the configured origin
            ('https://mcp.example:443/callback', 302),  # the default port spelled out is the same origin
            ('https://mcp.example:444/callback', 400),  # another port on an allowed host is another origin
            ('http://mcp.example/callback', 400),  # another scheme is another origin
            ('https://mcp.example:0/callback', 400),  # an explicit port 0 is not the default port
        ],
    )
    def test_compares_the_whole_origin_not_only_the_hostname(
        self, app, redirect_uri: str, expected_status: int
    ) -> None:
        from starlette.testclient import TestClient

        client = TestClient(app, raise_server_exceptions=False)

        response = client.get(
            '/authorize',
            params={'client_id': 'some-client', 'redirect_uri': redirect_uri, 'response_type': 'code'},
            follow_redirects=False,
        )

        assert response.status_code == expected_status

    def test_lets_a_trusted_host_error_redirect_through(self, app) -> None:
        from starlette.testclient import TestClient

        client = TestClient(app, raise_server_exceptions=False)

        # Same malformed request, but redirect_uri already points at this server's own callback
        # host -- still a legitimate target the SDK's fallback may redirect to, so it must pass.
        response = client.get(
            '/authorize',
            params={
                'client_id': 'some-client',
                'redirect_uri': 'https://mcp.example/callback',
                'response_type': 'code',
            },
            follow_redirects=False,
        )

        assert response.status_code == 302
        assert response.headers['location'].startswith('https://mcp.example/callback')

    def test_lets_non_redirect_and_non_authorize_traffic_through_unchanged(self, app) -> None:
        from starlette.testclient import TestClient

        client = TestClient(app, raise_server_exceptions=False)

        response = client.get('/.well-known/oauth-authorization-server')

        assert response.status_code == 200


_KEY = b'k' * 32


class TestConnectionClientIdentity:
    """`_connection_client_id`/`_sanitize_client_name` -- the mapping between the mcp SDK's own
    client bookkeeping and the identity Connection's oauth2_client registry actually understands
    (see AI-2883 RFC, Resolution Strategy §4)."""

    @pytest.mark.parametrize(
        ('redirect_uri', 'client_id'),
        [
            ('https://claude.ai/api/mcp/auth_callback', 'claude-ai'),
            # DMD-2478: pre-registered by PreRegisterChatGptOAuthClientMigration (DMD-2475)
            ('https://chatgpt.com/connector_platform_oauth_redirect', 'chatgpt'),
            # DMD-2642: pre-registered by PreRegisterCursorOAuthClientMigration (AI-4022)
            ('https://www.cursor.com/agents/mcp/oauth/callback', 'cursor'),
            # DMD-2600: pre-registered by PreRegisterLocalMcpOAuthClientMigration (DMD-2599), on any port
            ('http://127.0.0.1/callback', 'local-mcp-client'),
            ('http://127.0.0.1:53123/callback', 'local-mcp-client'),
            ('http://[::1]/callback', 'local-mcp-client'),
            ('http://[::1]:40000/callback', 'local-mcp-client'),
        ],
    )
    def test_well_known_redirect_uri_maps_to_pre_registered_client_id(self, redirect_uri: str, client_id: str):
        from keboola_mcp_server.oauth import _connection_client_id

        assert _connection_client_id(redirect_uri, _KEY) == client_id

    def test_cursor_desktop_callback_is_not_mapped_to_cursor(self):
        """Connection pre-registers it for `cursor`, but any local agent can listen on that port, so it is treated
        like every other loopback callback (DMD-2642)."""
        from keboola_mcp_server.oauth import _connection_client_id

        assert _connection_client_id('http://localhost:8787/callback', _KEY).startswith('mcp-')

    @pytest.mark.parametrize(
        'redirect_uri',
        [
            # Connection's row matches localhost port-exact and does not carry it, so these tools stay on Flow B
            'http://localhost:53123/callback',
            'http://127.0.0.1:53123/other',
            'http://127.0.0.1:53123/callback?x=1',
            'https://127.0.0.1:53123/callback',
            'http://user@127.0.0.1:53123/callback',
        ],
    )
    def test_other_loopback_callbacks_are_not_mapped_to_the_local_client(self, redirect_uri: str):
        from keboola_mcp_server.oauth import _connection_client_id, _well_known_redirect_uri

        assert _well_known_redirect_uri(redirect_uri) is None
        assert _connection_client_id(redirect_uri, _KEY).startswith('mcp-')

    def test_a_loopback_callback_is_looked_up_without_its_port(self):
        """Caches, the limiter exemption and the Connection call are keyed on this one value, so a tool's random port never
        adds an entry or a call to Connection."""
        from keboola_mcp_server.oauth import _well_known_redirect_uri

        assert {_well_known_redirect_uri(f'http://127.0.0.1:{port}/callback') for port in (1, 53123, 65535)} == {
            'http://127.0.0.1/callback'
        }
        assert _well_known_redirect_uri('http://[::1]:40000/callback') == 'http://[::1]/callback'

    def test_unknown_redirect_uri_derives_a_stable_short_id(self):
        from keboola_mcp_server.oauth import _connection_client_id

        first = _connection_client_id('https://my.tool/oauth/callback', _KEY)
        second = _connection_client_id('https://my.tool/oauth/callback', _KEY)
        different = _connection_client_id('https://other.tool/oauth/callback', _KEY)

        assert first == second  # stable across the SDK minting a fresh uuid on every /register
        assert first != different
        assert len(first) <= 32  # Connection's oauth2_client.identifier / pending_mcp_client cap

    def test_derived_id_depends_on_the_deployment_key(self):
        """Nobody without the key can compute the id, so nobody can approve it in Connection out of band."""
        from keboola_mcp_server.oauth import _connection_client_id

        uri = 'https://my.tool/oauth/callback'
        public_derivation = f'mcp-{hashlib.sha256(uri.encode()).hexdigest()[:24]}'  # what the id used to be

        assert _connection_client_id(uri, _KEY) != _connection_client_id(uri, b'x' * 32)
        assert _connection_client_id(uri, _KEY) != public_derivation

    def test_derived_id_fits_even_for_a_very_long_redirect_uri(self):
        from keboola_mcp_server.oauth import _connection_client_id

        assert len(_connection_client_id('https://example.com/' + 'a' * 2000, _KEY)) <= 32

    @pytest.mark.parametrize(
        'host',
        # 127.0.0.1 and [::1] map to `local-mcp-client` instead (DMD-2600)
        ['localhost'],
    )
    def test_loopback_client_id_is_stable_across_ephemeral_ports(self, host: str) -> None:
        """A loopback tool (Claude Code, VS Code, MCP Inspector, Codex, Gemini CLI, ...) reconnects
        with a new ephemeral port every time (RFC 8252 §7.3); the derived id must not change, or
        every reconnect needs a fresh human approval and leaves behind a permanent, never-cleaned-up
        oauth2_client row on every stack (Vojtěch Biberle review, AI-2883). A dynamically approved client
        is registered in Connection against this server's own callback, so the port never reaches Connection's own
        matching, which is why 'localhost' is included too. The flip side, accepted in the RFC (section 4): two
        distinct local apps whose callbacks differ only by port share one registration, which this test pins."""
        from keboola_mcp_server.oauth import _connection_client_id

        first = _connection_client_id(f'http://{host}:54321/callback', _KEY)
        second = _connection_client_id(f'http://{host}:9999/callback', _KEY)

        assert first == second

    @pytest.mark.parametrize(
        ('name', 'expected'),
        [
            ('My Custom Tool', 'My Custom Tool'),
            ('a' * 200, 'a' * 128),  # Connection's client_name cap
            ('\U0001f680' * 200, '\U0001f680' * 32),  # the cap is in bytes: 32 four-byte emoji, not 128 characters
            ('Evil\u200bName', 'EvilName'),  # zero-width space stripped
            ('Evil\u202eName', 'EvilName'),  # bidi override stripped
            ('Evil\x00Name', 'EvilName'),  # control character stripped
            # Connection's cap is 128 UTF-8 *bytes*, not characters
            ('\u00e9' * 65, '\u00e9' * 64),
            ('\u00e9' * 64, '\u00e9' * 64),  # exactly 128 bytes, kept as is
            ('a' * 127 + '\u00e9', 'a' * 127),  # a multibyte char straddling the cap is dropped, not split
        ],
    )
    def test_sanitize_client_name(self, name: str, expected: str):
        from keboola_mcp_server.oauth import _sanitize_client_name

        result = _sanitize_client_name(name)

        assert result == expected
        assert len(result.encode()) <= 128

    @pytest.mark.parametrize(
        ('client_id', 'expected'),
        [
            ('abc-123', 'abc-123'),
            ('x\ny=forged record', 'xy=forged record'),  # newline would forge a log line
            ('Evil\u202eId', 'EvilId'),  # bidi override stripped
            ('a' * 100, 'a' * 64),  # capped
        ],
    )
    def test_sanitize_client_id_for_log(self, client_id: str, expected: str):
        from keboola_mcp_server.oauth import _sanitize_client_id_for_log

        assert _sanitize_client_id_for_log(client_id) == expected


class TestConnectionClientRegistry:
    """The in-process client-name cache (`ConnectionClientRegistry`) -- display-only, bounded
    (AI-2883 RFC Decisions §4)."""

    def test_remembers_and_returns_client_name(self):
        from keboola_mcp_server.oauth import ConnectionClientRegistry

        registry = ConnectionClientRegistry('https://oauth')
        registry.remember_client_name('client-a', 'My Tool')

        assert registry.get_client_name('client-a') == 'My Tool'
        assert registry.get_client_name('unknown-client') is None
        assert registry.get_client_name(None) is None

    def test_ignores_missing_client_id_or_name(self):
        from keboola_mcp_server.oauth import ConnectionClientRegistry

        registry = ConnectionClientRegistry('https://oauth')
        registry.remember_client_name(None, 'My Tool')
        registry.remember_client_name('client-a', '')

        assert registry.get_client_name('client-a') is None

    def test_sanitizes_and_caps_name_length_at_insertion_not_just_at_display(self):
        """/register is unauthenticated -- an arbitrarily long raw name stored per entry would let
        a caller inflate memory well past what the entry-count cap alone bounds (Copilot review
        finding). The cap must apply when the name is stored, not only when later read for the
        approval-screen payload."""
        from keboola_mcp_server.oauth import ConnectionClientRegistry

        registry = ConnectionClientRegistry('https://oauth')
        registry.remember_client_name('client-a', 'a' * 1_000_000)
        registry.remember_client_name('client-b', '\n\t\r')  # sanitizes to '' -- must not be stored

        assert registry.get_client_name('client-a') == 'a' * 128
        assert registry.get_client_name('client-b') is None

    def test_evicts_oldest_entry_once_over_capacity(self, monkeypatch: pytest.MonkeyPatch):
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import ConnectionClientRegistry

        monkeypatch.setattr(oauth_module, '_MAX_CACHED_CLIENT_NAMES', 2)
        registry = ConnectionClientRegistry('https://oauth')

        registry.remember_client_name('client-1', 'Tool 1')
        registry.remember_client_name('client-2', 'Tool 2')
        registry.remember_client_name('client-3', 'Tool 3')  # evicts client-1 (oldest)

        assert registry.get_client_name('client-1') is None
        assert registry.get_client_name('client-2') == 'Tool 2'
        assert registry.get_client_name('client-3') == 'Tool 3'


class TestSlidingWindowRateLimiter:
    def test_allows_up_to_max_calls_then_blocks(self):
        from keboola_mcp_server.oauth import _SlidingWindowRateLimiter

        limiter = _SlidingWindowRateLimiter(max_calls=3, window_seconds=60.0)

        assert limiter.try_acquire() is True
        assert limiter.try_acquire() is True
        assert limiter.try_acquire() is True
        assert limiter.try_acquire() is False  # 4th call within the window is refused

    def test_recovers_once_the_window_elapses(self, monkeypatch: pytest.MonkeyPatch):
        import time

        from keboola_mcp_server.oauth import _SlidingWindowRateLimiter

        limiter = _SlidingWindowRateLimiter(max_calls=1, window_seconds=60.0)
        now = 1_000.0
        monkeypatch.setattr(time, 'monotonic', lambda: now)

        assert limiter.try_acquire() is True
        assert limiter.try_acquire() is False

        now += 60.01  # past the window: the earlier call falls out of the sliding window
        assert limiter.try_acquire() is True


class TestSimpleOAuthProvider:
    @pytest.fixture
    def oauth_provider(self) -> SimpleOAuthProvider:
        return SimpleOAuthProvider(
            storage_api_url='https://sapi',
            mcp_server_url='https://mcp',
            callback_endpoint='/callback',
            client_id='mcp-server-id',
            client_secret='mcp-server-secret',
            server_url='https://oauth',
            scope='scope',
            jwt_secret=JWT_KEY,
            session_store=FakeSessionStore(),
            record_refresh_expiry=True,
            dynamic_client_approval=True,  # off by default; these tests exercise the approval flow
        )

    @pytest.fixture
    def provider_with_binding(self):
        """The `oauth_provider` fixture's provider, in a given resource-binding mode."""

        def build(resource_binding: str) -> SimpleOAuthProvider:
            return SimpleOAuthProvider(
                storage_api_url='https://sapi',
                mcp_server_url='https://mcp',
                callback_endpoint='/callback',
                client_id='mcp-server-id',
                client_secret='mcp-server-secret',
                server_url='https://oauth',
                scope='scope',
                jwt_secret=JWT_KEY,
                session_store=FakeSessionStore(),
                dynamic_client_approval=True,
                resource_binding=resource_binding,
            )

        return build

    def test_dynamic_client_approval_is_off_unless_enabled(self) -> None:
        provider = SimpleOAuthProvider(
            storage_api_url='https://sapi',
            mcp_server_url='https://mcp',
            callback_endpoint='/callback',
            client_id='mcp-server-id',
            client_secret='mcp-server-secret',
            server_url='https://oauth',
            scope='scope',
            jwt_secret=JWT_KEY,
            session_store=FakeSessionStore(),
        )
        assert provider._dynamic_client_approval is False

    @staticmethod
    def authorization_code(
        *,
        scopes: list[str] | None = None,
        expires_at: float | None = None,
        oauth_projectless: bool = True,
        resource: str | None = None,
        code_challenge: str = 'foo-code-challenge',
    ) -> Mapping[str, Any]:
        auth_code = _ExtendedAuthorizationCode(
            code='foo',
            scopes=scopes or [],
            expires_at=expires_at or time.time() + 5 * 60,  # 5 minutes from now
            client_id='foo-client-id',
            code_challenge=code_challenge,
            resource=resource,
            redirect_uri=AnyUrl('foo://bar'),
            redirect_uri_provided_explicitly=True,
            oauth_access_token=AccessToken(token='oauth-access-token', client_id='mcp-server', scopes=['foo']),
            oauth_refresh_token=RefreshToken(token='oauth-refresh-token', client_id='mcp-server', scopes=['foo']),
            oauth_projectless=oauth_projectless,
        )
        auth_code_raw = auth_code.model_dump()
        auth_code_raw['redirect_uri'] = str(auth_code_raw['redirect_uri'])  # AnyUrl is not JSON serializable
        return auth_code_raw

    @staticmethod
    def consent_state() -> Mapping[str, Any]:
        """The consent state `authorize()` encodes."""
        return {
            'redirect_uri': 'foo://bar',
            'redirect_uri_provided_explicitly': 'True',
            'scopes': [],
            'code_challenge': 'foo-code-challenge',
            'state': 'client-state',
            'client_id': 'foo-client-id',
            'expires_at': time.time() + 5 * 60,
            'projectless': True,
        }

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('auth_code', 'key', 'expected'),
        [
            # valid, no scopes
            (code := authorization_code(), JWT_KEY, _ExtendedAuthorizationCode.model_validate(code)),
            # valid, scopes
            (
                code := authorization_code(scopes=['foo', 'bar']),
                JWT_KEY,
                _ExtendedAuthorizationCode.model_validate(code),
            ),
            # expired, no scopes
            (code := authorization_code(expires_at=1), JWT_KEY, _ExtendedAuthorizationCode.model_validate(code)),
            # wrong encryption key
            (code := authorization_code(), '!@#$%^&', None),
            # a consent state is signed with the same secret: an unknown code (invalid_grant), not a validation error
            (consent_state(), JWT_KEY, None),
        ],
    )
    async def test_load_authorization_code(
        self,
        auth_code: Mapping[str, Any],
        key: str,
        expected: _ExtendedAuthorizationCode,
        oauth_provider: SimpleOAuthProvider,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ):
        from keboola_mcp_server import oauth as oauth_module

        monkeypatch.setattr(oauth_module, '_OAUTH_LOG_ALL', False)  # the gated _log_debug may log the code
        client_info = OAuthClientInformationFull(client_id='foo-client-id', redirect_uris=[AnyUrl('foo://bar')])
        auth_code_str = oauth_provider._encode(auth_code, key=key)
        with caplog.at_level(logging.DEBUG, logger='keboola_mcp_server.oauth'):
            loaded_auth_code = await oauth_provider.load_authorization_code(client_info, auth_code_str)
        assert loaded_auth_code == expected
        # no row logs the JWT or its tokens: a JWS payload, even one with a broken signature, is readable without the key
        assert auth_code_str not in caplog.text
        assert 'oauth-access-token' not in caplog.text
        assert 'oauth-refresh-token' not in caplog.text

    @pytest.mark.parametrize(
        ('raw_at', 'raw_rt', 'scopes', 'at_expires_in', 'rt_expires_in'),
        [
            ('foo', 'bar', ['email'], 3600, 168 * 3600),
            ('foo', 'bar', ['user', 'email'], 3600, 168 * 3600),
            ('foo', 'bar', [], 3600, 168 * 3600),
            ('foo', 'bar', [], 1, 3600),  # 168 * 1 second rounded up to the nearest hour -> 3600
            ('foo', 'bar', [], 7200, 168 * 3600),
        ],
    )
    def test_read_oauth_tokens(
        self,
        raw_at: str,
        raw_rt: str,
        scopes: list[str],
        at_expires_in: int,
        rt_expires_in: int,
        oauth_provider: SimpleOAuthProvider,
    ):
        access_token, refresh_token = oauth_provider._read_oauth_tokens(
            data={'access_token': raw_at, 'refresh_token': raw_rt, 'expires_in': at_expires_in}, scopes=scopes
        )

        assert access_token.token == raw_at
        assert access_token.scopes == scopes
        assert 0 <= at_expires_in - (access_token.expires_at - time.time()) < 1

        assert refresh_token.token == raw_rt
        assert refresh_token.scopes == scopes
        assert 0 <= rt_expires_in - (refresh_token.expires_at - time.time()) < 1

    def test_an_expired_oauth_token_is_refused_without_logging_the_tokens(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ):
        from keboola_mcp_server import oauth as oauth_module

        monkeypatch.setattr(oauth_module, '_OAUTH_LOG_ALL', False)
        data = {'access_token': 'league-at', 'refresh_token': 'league-rt', 'expires_in': 0}

        with caplog.at_level(logging.DEBUG, logger='keboola_mcp_server.oauth'), pytest.raises(HTTPException) as exc:
            oauth_provider._read_oauth_tokens(data=data, scopes=[])

        assert exc.value.status_code == 400
        assert 'Received already expired token' in caplog.text
        assert 'league-at' not in caplog.text
        assert 'league-rt' not in caplog.text

    @pytest.mark.parametrize(
        ('uri', 'valid'),
        [
            # This hook only checks *shape* -- the real trust decision (is client_id + this exact
            # redirect_uri registered?) happens against Connection in SimpleOAuthProvider.authorize(),
            # not here (see AI-2883 RFC). The shape allowed here is exactly what Connection will
            # ever register: https (any host -- Connection decides), cursor:// restricted to
            # Connection's own fixed host allowlist, or http:// restricted to loopback (RFC 8252).
            # This is NOT the old per-domain trust list -- an unknown https host is still accepted
            # here and left to Connection -- but a shape Connection could never register is rejected
            # outright, so it can't be used as an open-redirect target if something later in
            # authorize() fails unexpectedly (see authorize()'s ERROR-branch docstring).
            (AnyUrl('https://claude.ai/api/mcp/auth_callback'), True),
            (AnyUrl('https://anything.example.com/callback'), True),  # unknown host: fine here, Connection decides
            (AnyUrl('http://localhost:8080/callback'), True),
            (AnyUrl('http://127.0.0.1:54750/callback'), True),
            (AnyUrl('http://[::1]:8080/callback'), True),
            (AnyUrl('cursor://anysphere.cursor-mcp/callback'), True),
            (AnyUrl('cursor://anysphere.cursor-retrieval/callback'), True),
            (AnyUrl('cursor://some-other-host/callback'), False),  # not in the fixed cursor host allowlist
            (AnyUrl('http://evil.example/callback'), False),  # non-loopback http is not a shape Connection allows
            (AnyUrl('myapp://localhost/callback'), False),  # unrecognized custom scheme
            (AnyUrl('file:///etc/passwd'), False),
            (AnyUrl('intent://x/#Intent;scheme=http;end'), False),
            (AnyUrl('mailto:a@b.com'), False),
            (AnyUrl('javascript://alert(1)'), False),
            (AnyUrl('data://text/html,<script>alert(1)</script>'), False),
            (AnyUrl('vbscript://msgbox(1)'), False),
            (AnyUrl('https://user:pass@evil.example/cb'), False),  # userinfo
            (AnyUrl('https://claude.ai@evil.example/cb'), False),  # userinfo dressed up as a trusted host
            (AnyUrl('https://evil.example/cb#frag'), False),  # fragment
            # An empty-but-present fragment parses to '' (falsy), not None -- a truthiness check
            # would silently accept this (Copilot review finding); it must still be rejected.
            (AnyUrl('https://evil.example/cb#'), False),  # empty fragment
            (AnyUrl('https://evil.example/' + 'a' * 2048), False),  # over the 2048-char cap
            (None, False),  # no redirect_uri
        ],
    )
    def test_validate_redirect_uri(self, uri: AnyUrl | None, valid: bool):
        info = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo')
        if valid:
            actual = info.validate_redirect_uri(uri)
            assert actual == uri
        else:
            with pytest.raises(InvalidRedirectUriError):
                info.validate_redirect_uri(uri)

    @staticmethod
    def _stub_client_registration(monkeypatch: pytest.MonkeyPatch, status) -> list[tuple[str, str]]:
        """Answers `status` for every pair; returns the (connection_client_id, redirect_uri) pairs asked about."""
        from keboola_mcp_server import oauth as oauth_module

        checked: list[tuple[str, str]] = []

        async def _fake(self, connection_client_id: str, redirect_uri: str):
            checked.append((connection_client_id, redirect_uri))
            return status

        monkeypatch.setattr(oauth_module.ConnectionClientRegistry, 'check_registration', _fake)
        return checked

    @pytest.mark.parametrize(
        ('redirect_uri', 'pre_registered'),
        [
            # pre-registered by Keboola in Connection (claude-ai, chatgpt, cursor)
            ('https://claude.ai/api/mcp/auth_callback', True),
            ('https://chatgpt.com/connector_platform_oauth_redirect', True),
            ('https://www.cursor.com/agents/mcp/oauth/callback', True),
            # became REGISTERED via the dynamic-approval screen (Flow B)
            ('https://my-self-service-tool.example/cb', False),
        ],
    )
    @pytest.mark.asyncio
    async def test_authorize_registered_client_gets_projectless_scope(
        self,
        oauth_provider: SimpleOAuthProvider,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        redirect_uri: str,
        pre_registered: bool,
    ):
        """Every REGISTERED client -- pre-registered or dynamically approved -- gets the whole-stack
        'projectless' grant via /oauth/consent, and the request is logged at INFO with its callback
        and whether it was pre-registered (Connection keeps no registry listing to inspect later)."""
        from keboola_mcp_server.oauth import _WELL_KNOWN_CONNECTION_CLIENT_IDS, _ClientRegistration

        checked = self._stub_client_registration(monkeypatch, _ClientRegistration.REGISTERED)
        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        params = AuthorizationParams(
            redirect_uri=AnyUrl(redirect_uri),
            redirect_uri_provided_explicitly=True,
            code_challenge='challenge',
            state='client-state',
            scopes=None,
        )
        with caplog.at_level(logging.INFO):
            auth_url = await oauth_provider.authorize(client, params)

        parsed = urlparse(auth_url)
        assert parsed.path == '/oauth/consent'
        query = parse_qs(parsed.query)
        assert query['scope'] == ['claudai projectless']

        if pre_registered:
            # one check, of the literal id against the client's own URI (the limiter exemption and the stale-REGISTERED
            # fallback key on that pair)
            assert checked == [(_WELL_KNOWN_CONNECTION_CLIENT_IDS[redirect_uri], redirect_uri)]
        else:
            assert checked[0][1] == oauth_provider._mcp_callback_url

        [record] = [r for r in caplog.records if 'Registered client proceeding to consent' in r.message]
        assert record.levelno == logging.INFO
        assert f'redirect_uri={redirect_uri}' in record.message
        assert f'pre_registered={pre_registered}' in record.message
        assert 'client_id=foo-client-id' in record.message

    @staticmethod
    async def _named_client_id(oauth_provider: SimpleOAuthProvider, name: str) -> str:
        """The client id the regional `/register` hands a local tool that reported `name`."""
        info = OAuthClientInformationFull(
            client_id='foo-client-id',
            client_name=name,
            redirect_uris=[AnyUrl('http://127.0.0.1:53123/callback')],
            token_endpoint_auth_method='none',
        )
        await oauth_provider.register_client(info)
        assert info.client_id != 'foo-client-id'
        return cast(str, info.client_id)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('redirect_uri', 'named', 'expected_name'),
        [
            ('http://127.0.0.1:53123/callback', True, 'Codex'),
            ('http://[::1]:40000/callback', True, 'Codex'),
            # a tool that reported no name: Connection shows the row's own name
            ('http://127.0.0.1:53123/callback', False, None),
            # a reported name is never sent for another row, whatever the client id carries
            ('https://chatgpt.com/connector_platform_oauth_redirect', True, None),
        ],
    )
    async def test_authorize_sends_a_local_tools_reported_name_to_consent(
        self,
        oauth_provider: SimpleOAuthProvider,
        monkeypatch: pytest.MonkeyPatch,
        redirect_uri: str,
        named: bool,
        expected_name: str | None,
    ):
        """DMD-2600: a local tool on the shared `local-mcp-client` row is named on Connection's consent screen by the
        name it reported, signed for this flow (v2 `mcp_client_name_sig`), next to the unchanged v1 claim. Connection
        is asked once, about the row and the callback without the port."""
        from keboola_mcp_server.oauth import (
            _WELL_KNOWN_CONNECTION_CLIENT_IDS,
            _ClientRegistration,
            _sign_mcp_client_id,
            _sign_mcp_client_name,
            _well_known_redirect_uri,
        )

        checked = self._stub_client_registration(monkeypatch, _ClientRegistration.REGISTERED)
        client_id = await self._named_client_id(oauth_provider, 'Codex') if named else 'foo-client-id'
        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id=client_id)
        params = AuthorizationParams(
            redirect_uri=AnyUrl(redirect_uri),
            redirect_uri_provided_explicitly=True,
            code_challenge='challenge',
            state='client-state',
            scopes=None,
        )

        query = parse_qs(urlparse(await oauth_provider.authorize(client, params)).query)

        key = cast(str, _well_known_redirect_uri(redirect_uri))
        assert checked == [(_WELL_KNOWN_CONNECTION_CLIENT_IDS[key], key)]
        state_jwt = query['state'][0]
        mcp_client_id = query['mcp_client_id'][0]
        assert query['mcp_client_sig'] == [
            _sign_mcp_client_id(oauth_provider._oauth_client_secret, mcp_client_id, state_jwt)
        ]
        if expected_name is None:
            assert 'mcp_client_name' not in query
            assert 'mcp_client_name_sig' not in query
            return
        assert mcp_client_id == 'local-mcp-client'
        assert query['mcp_client_name'] == [expected_name]
        assert query['mcp_client_name_sig'] == [
            _sign_mcp_client_name(oauth_provider._oauth_client_secret, mcp_client_id, expected_name, state_jwt)
        ]
        # the client gets its own callback back, port included
        assert oauth_provider._decode(state_jwt)['redirect_uri'] == redirect_uri

    @pytest.mark.asyncio
    async def test_authorize_asks_connection_about_a_local_tool_once_whatever_its_port(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        """A local tool listens on a new port on every login. The pair is cached and exempt from the local limiter
        under the callback without the port, so a new port costs Connection no call."""
        from keboola_mcp_server import oauth as oauth_module

        calls: list[dict[str, Any]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            calls.append(json.loads(request.content))
            return httpx.Response(200, json={})

        monkeypatch.setattr(
            oauth_module,
            '_create_http_client',
            lambda **_kw: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        )
        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        for port in (53123, 53124, 60000):
            params = AuthorizationParams(
                redirect_uri=AnyUrl(f'http://127.0.0.1:{port}/callback'),
                redirect_uri_provided_explicitly=True,
                code_challenge='challenge',
                state='client-state',
                scopes=None,
            )
            assert urlparse(await oauth_provider.authorize(client, params)).path == '/oauth/consent'

        assert calls == [{'client_id': 'local-mcp-client', 'redirect_uri': 'http://127.0.0.1/callback'}]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('redirect_uri', 'named', 'expected_body'),
        [
            (
                'http://127.0.0.1:53123/callback',
                True,
                {'app_client_id': 'local-mcp-client', 'reported_client_name': 'Codex'},
            ),
            ('http://127.0.0.1:53123/callback', False, {'app_client_id': None, 'reported_client_name': None}),
            (
                'https://chatgpt.com/connector_platform_oauth_redirect',
                True,
                {'app_client_id': None, 'reported_client_name': None},
            ),
        ],
    )
    async def test_exchange_authorization_code_carries_a_local_tools_reported_name(
        self,
        oauth_provider: SimpleOAuthProvider,
        monkeypatch: pytest.MonkeyPatch,
        redirect_uri: str,
        named: bool,
        expected_body: dict[str, str | None],
    ):
        """DMD-2600: Connection stores the reported name on the session it issues, for the account's session list."""
        from keboola_mcp_server import oauth as oauth_module

        monkeypatch.setattr(oauth_module, 'deployed_sa_token_path', lambda: '/tmp/sa-token')
        monkeypatch.setattr(
            oauth_module, 'introspect_token', mock.AsyncMock(side_effect=httpx.ConnectError('unreachable'))
        )
        captured: dict[str, Any] = {}
        self._stub_exchanger(monkeypatch, captured)
        client_id = await self._named_client_id(oauth_provider, 'Codex') if named else 'foo-client-id'
        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id=client_id)
        auth_code = _ExtendedAuthorizationCode.model_validate(
            {**self.authorization_code(), 'client_id': client_id, 'redirect_uri': redirect_uri}
        )

        await oauth_provider.exchange_authorization_code(client, auth_code)

        assert captured['body'] == expected_body

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('registered_against', 'expected_path', 'expected_checks'),
        [
            # approved since AI-3995: registered against this server's callback
            ('callback', '/oauth/consent', 1),
            # approved BEFORE AI-3995: registered against its own redirect_uri; must keep working (a new approval
            # would end in League rejecting the mismatching redirect_uri as `invalid_client`)
            ('own_redirect_uri', '/oauth/consent', 2),
            # genuinely new
            (None, '/oauth/authorize', 2),
        ],
    )
    async def test_authorize_admits_a_client_registered_against_its_own_redirect_uri(
        self,
        oauth_provider: SimpleOAuthProvider,
        monkeypatch: pytest.MonkeyPatch,
        registered_against: str | None,
        expected_path: str,
        expected_checks: int,
    ):
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import _ClientRegistration

        own = 'https://my.tool/oauth/callback'
        registered_uri = {'callback': oauth_provider._mcp_callback_url, 'own_redirect_uri': own}.get(registered_against)
        checked: list[str] = []

        async def _fake(self, connection_client_id: str, redirect_uri: str):
            checked.append(redirect_uri)
            return (
                _ClientRegistration.REGISTERED if redirect_uri == registered_uri else _ClientRegistration.NOT_REGISTERED
            )

        monkeypatch.setattr(oauth_module.ConnectionClientRegistry, 'check_registration', _fake)
        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        params = AuthorizationParams(
            redirect_uri=AnyUrl(own),
            redirect_uri_provided_explicitly=True,
            code_challenge='challenge',
            state='client-state',
            scopes=None,
        )

        auth_url = await oauth_provider.authorize(client, params)

        assert urlparse(auth_url).path == expected_path
        assert len(checked) == expected_checks
        # the new form is always asked first
        assert checked[0] == oauth_provider._mcp_callback_url

    @pytest.mark.asyncio
    async def test_authorize_unregistered_client_redirects_to_connection_approval(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        from keboola_mcp_server.oauth import _ClientRegistration

        self._stub_client_registration(monkeypatch, _ClientRegistration.NOT_REGISTERED)
        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        await oauth_provider.register_client(client.model_copy(update={'client_name': 'My Custom Tool'}))
        params = AuthorizationParams(
            redirect_uri=AnyUrl('https://my.tool/oauth/callback'),
            redirect_uri_provided_explicitly=True,
            code_challenge='challenge',
            state='client-state',
            scopes=None,
        )

        auth_url = await oauth_provider.authorize(client, params)

        parsed = urlparse(auth_url)
        # Must be Connection's own /oauth/authorize -- PendingMcpClientApprovalListener only gates
        # that route, never /oauth/consent (RFC Decisions §3-4).
        assert parsed.path == '/oauth/authorize'
        query = parse_qs(parsed.query)
        assert query['response_type'] == ['code']
        assert 'code_challenge' in query
        assert query['code_challenge_method'] == ['S256']

        # The outer client_id/redirect_uri must match the payload exactly -- Connection's listener
        # requires the query's client_id to equal the payload's.
        from keboola_mcp_server.oauth import _connection_client_id

        connection_client_id = query['client_id'][0]
        assert connection_client_id == _connection_client_id(
            'https://my.tool/oauth/callback', oauth_provider._client_id_key
        )
        # The approval is registered against this server's own callback, never the caller's
        # redirect_uri (RFC Decision §15); the real target goes into the displayed name instead.
        assert query['redirect_uri'] == [oauth_provider._mcp_callback_url]
        assert query['return_to_client_after_approval'] == ['1']

        decoded = json.loads(base64.urlsafe_b64decode(query['pending_mcp_client'][0]))
        assert decoded == {
            'client_id': connection_client_id,
            'client_name': 'My Custom Tool (redirects to https://my.tool)',
            'redirect_uri': oauth_provider._mcp_callback_url,
        }

        # `state` carries the original authorize request back to handle_oauth_callback().
        state = oauth_provider._decode(query['state'][0])
        assert state['pending'] is True
        assert state['redirect_uri'] == 'https://my.tool/oauth/callback'
        assert state['state'] == 'client-state'

    @pytest.mark.parametrize(
        ('client_name', 'redirect_uri', 'expected'),
        [
            ('My Tool', 'https://my.tool/cb', 'My Tool (redirects to https://my.tool)'),
            ('Cursor', 'http://localhost:9876/callback', 'Cursor (redirects to http://localhost:9876)'),
            # a long name is shortened first, the destination stays whole
            ('N' * 200, 'https://my.tool/cb', 'N' * 97 + ' (redirects to https://my.tool)'),
            # multi-byte characters: 24 four-byte emoji (96 bytes) + the 31-byte suffix, not 97 characters
            ('\U0001f680' * 200, 'https://my.tool/cb', '\U0001f680' * 24 + ' (redirects to https://my.tool)'),
        ],
    )
    def test_approval_client_name_fits_connections_cap_and_keeps_the_destination(
        self, client_name: str, redirect_uri: str, expected: str
    ):
        from keboola_mcp_server.oauth import _approval_client_name

        name = _approval_client_name(client_name, redirect_uri)
        assert name == expected
        assert len(name.encode()) <= 128  # Connection counts bytes (PHP strlen), not characters

    def test_mcp_client_signature_is_unambiguous_for_ids_and_states_containing_dots(self):
        """With a plain '.' separator a signature for ("a", "b.c") would also verify ("a.b", "c")."""
        from keboola_mcp_server.oauth import _sign_mcp_client_id

        assert _sign_mcp_client_id('secret', 'a', 'b.c') != _sign_mcp_client_id('secret', 'a.b', 'c')
        assert _sign_mcp_client_id('secret', 'a', 'b') == _sign_mcp_client_id('secret', 'a', 'b')
        assert _sign_mcp_client_id('secret', 'a', 'b') != _sign_mcp_client_id('other', 'a', 'b')

    def test_mcp_client_signature_known_answer(self) -> None:
        """The signature Connection recomputes (PHP, same inputs, same message layout) must stay byte-for-byte the same:
        HMAC-SHA256 over `<len(id)>:<id>:<state>` keyed with the broker's client secret, as lowercase hex. A fixed vector
        pins that contract without re-implementing it here."""
        from keboola_mcp_server.oauth import _sign_mcp_client_id

        assert (
            _sign_mcp_client_id('broker-secret', 'mcp-0123456789abcdef01234567', 'state.jwt.value')
            == '6f21b75053aecb737a45bddc7093e67bc0bda5b9e0d093873d6cc01430ab359b'
        )

    def test_mcp_client_name_signature_known_answer(self) -> None:
        """The vectors Connection's RequestingMcpClientNameResolverTest pins for `mcp_client_name_sig` (DMD-2599): lengths
        in UTF-8 bytes, so a non-ASCII name ("C\u00f6dex \u2713" is 10 bytes) must sign the same in both languages."""
        from keboola_mcp_server.oauth import _sign_mcp_client_name

        assert (
            _sign_mcp_client_name('broker-secret', 'local-mcp-client', 'Codex', 'flow-state')
            == '018bada4539cffddb9a1da9076cc6ca5221f590c5c2cc0dcc38f79e6e34de7ff'
        )
        assert (
            _sign_mcp_client_name('broker-secret', 'local-mcp-client', 'C\u00f6dex \u2713', 'flow-state')
            == '93811f0ef5f6c80f9178db88bb578835e5a4b232602eed27c7bbd528a834daf2'
        )

    def test_approval_client_name_keeps_the_end_of_a_very_long_host(self):
        """The final labels of a hostname are what identify the destination, so a host too long to fit
        loses its start, never its end (Copilot review, AI-3995)."""
        from keboola_mcp_server.oauth import _approval_client_name

        host = '.'.join(['a' * 60] * 3) + '.evil.example'
        name = _approval_client_name('My Tool', f'https://{host}/cb')

        assert len(name.encode()) <= 128
        assert name.endswith('.evil.example)')
        assert '(redirects to https://...' in name
        assert name.startswith('My Tool')

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'registered_name',
        [
            None,  # never called register_client() at all
            '\n\t\r',  # called it, but with a name that sanitizes to '' -- must still fall back
        ],
    )
    async def test_authorize_unregistered_client_without_name_falls_back_to_connection_client_id(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch, registered_name: str | None
    ):
        from keboola_mcp_server.oauth import _ClientRegistration, _connection_client_id

        self._stub_client_registration(monkeypatch, _ClientRegistration.NOT_REGISTERED)
        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='never-registered')
        if registered_name is not None:
            await oauth_provider.register_client(client.model_copy(update={'client_name': registered_name}))
        params = AuthorizationParams(
            redirect_uri=AnyUrl('https://another.tool/cb'),
            redirect_uri_provided_explicitly=True,
            code_challenge='challenge',
            state='client-state',
            scopes=None,
        )

        auth_url = await oauth_provider.authorize(client, params)

        decoded = json.loads(base64.urlsafe_b64decode(parse_qs(urlparse(auth_url).query)['pending_mcp_client'][0]))
        assert (
            decoded['client_name']
            == f'{_connection_client_id("https://another.tool/cb", oauth_provider._client_id_key)} (redirects to https://another.tool)'
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('registration_after_approval', 'connection_code'),
        [
            ('REGISTERED', 'connection-code'),
            # Connection no longer issues a code when it approves a new client (AI-3995)
            ('REGISTERED', None),
            ('NOT_REGISTERED', 'connection-code'),
            ('ERROR', None),
        ],
    )
    async def test_callback_after_approval_continues_to_consent_without_exchanging_the_code(
        self,
        oauth_provider: SimpleOAuthProvider,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        registration_after_approval: str,
        connection_code: str | None,
    ):
        """AI-3995: after the user clicks Allow on the new-client screen, the browser comes back to
        this server's /oauth/callback with the (unredeemable) Connection code and the pending state.
        A registered client is sent straight on to /oauth/consent with a normal state; anything else
        fails closed. The Connection code is never exchanged."""
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import _ClientRegistration, _connection_client_id, _sign_mcp_client_id

        self._stub_client_registration(monkeypatch, _ClientRegistration.NOT_REGISTERED)
        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        params = AuthorizationParams(
            redirect_uri=AnyUrl('https://my.tool/oauth/callback'),
            redirect_uri_provided_explicitly=True,
            code_challenge='challenge',
            state='client-state',
            scopes=None,
        )
        pending_url = await oauth_provider.authorize(client, params)
        pending_state = parse_qs(urlparse(pending_url).query)['state'][0]

        self._stub_client_registration(monkeypatch, _ClientRegistration[registration_after_approval])
        monkeypatch.setattr(
            oauth_module, '_create_http_client', lambda **_kw: pytest.fail('the Connection code must not be exchanged')
        )

        if registration_after_approval != 'REGISTERED':
            with pytest.raises(HTTPException) as exc:
                await oauth_provider.handle_oauth_callback(connection_code, pending_state)
            assert exc.value.status_code == 400
            return

        with caplog.at_level(logging.INFO):
            consent_url = await oauth_provider.handle_oauth_callback(connection_code, pending_state)

        # the interim audit record of which callback was sent to consent (Connection keeps no list of
        # registered clients) must exist on this path too, not only for a client that is registered up front
        [record] = [r for r in caplog.records if 'Registered client proceeding to consent' in r.message]
        assert 'client_id=foo-client-id' in record.message
        assert 'pre_registered=False' in record.message

        parsed = urlparse(consent_url)
        assert parsed.path == '/oauth/consent'
        query = parse_qs(parsed.query)
        assert query['scope'] == ['claudai projectless']
        assert query['redirect_uri'] == [oauth_provider._mcp_callback_url]
        # lets Connection's consent screen name the app that is asking, not just the broker
        assert query['mcp_client_id'] == [
            _connection_client_id('https://my.tool/oauth/callback', oauth_provider._client_id_key)
        ]
        # ... and authenticated, bound to this very flow's state (Connection recomputes it with the broker secret)
        assert query['mcp_client_sig'] == [
            _sign_mcp_client_id(oauth_provider._oauth_client_secret, query['mcp_client_id'][0], query['state'][0])
        ]
        state = oauth_provider._decode(query['state'][0])
        assert 'pending' not in state
        assert state['redirect_uri'] == 'https://my.tool/oauth/callback'
        assert state['code_challenge'] == 'challenge'

    @pytest.mark.asyncio
    async def test_callback_without_code_is_rejected_for_a_normal_state(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        """Only the post-approval (pending) callback may arrive without a code; every other state still needs it."""
        from keboola_mcp_server.oauth import _ClientRegistration

        self._stub_client_registration(monkeypatch, _ClientRegistration.REGISTERED)
        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        params = AuthorizationParams(
            redirect_uri=AnyUrl('https://my.tool/oauth/callback'),
            redirect_uri_provided_explicitly=True,
            code_challenge='challenge',
            state='client-state',
            scopes=None,
        )
        consent_url = await oauth_provider.authorize(client, params)
        state = parse_qs(urlparse(consent_url).query)['state'][0]

        with pytest.raises(HTTPException) as exc:
            await oauth_provider.handle_oauth_callback(None, state)
        assert exc.value.status_code == 400

    @pytest.mark.asyncio
    async def test_authorize_redirects_to_own_callback_when_connection_check_errors(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        """Must NOT raise AuthorizeError: the mcp SDK's own handler would catch that and redirect
        to the caller-supplied redirect_uri (now host-unrestricted) with the error params -- an
        open redirect once Connection can be made to error on demand (e.g. by exhausting its rate
        limit). Redirecting to this server's own /oauth/callback keeps the browser on our origin."""
        from keboola_mcp_server.oauth import _ClientRegistration

        self._stub_client_registration(monkeypatch, _ClientRegistration.ERROR)
        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        params = AuthorizationParams(
            redirect_uri=AnyUrl('https://attacker.example/steal'),
            redirect_uri_provided_explicitly=True,
            code_challenge='challenge',
            state='client-state',
            scopes=None,
        )

        auth_url = await oauth_provider.authorize(client, params)

        parsed = urlparse(auth_url)
        assert f'{parsed.scheme}://{parsed.netloc}{parsed.path}' == 'https://mcp/callback'
        query = parse_qs(parsed.query)
        assert query['error'] == ['temporarily_unavailable']

    @pytest.mark.asyncio
    async def test_authorize_redirects_to_own_callback_on_unexpected_exception(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        """Anything unexpected raised past the registration check must ALSO redirect to this
        server's own /oauth/callback, not escape authorize() -- if it did, the mcp SDK's generic
        `except Exception` handler in AuthorizationHandler.handle would redirect to the
        caller-supplied redirect_uri instead (already validated non-fatally by
        validate_redirect_uri, which now accepts any https host): an open redirect triggerable by
        anything that makes _authorize() raise after registration succeeds (Copilot review
        finding)."""
        from keboola_mcp_server.oauth import _ClientRegistration

        self._stub_client_registration(monkeypatch, _ClientRegistration.REGISTERED)
        monkeypatch.setattr(oauth_provider, '_encode', mock.Mock(side_effect=RuntimeError('encoding blew up')))
        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        params = AuthorizationParams(
            redirect_uri=AnyUrl('https://attacker.example/steal'),
            redirect_uri_provided_explicitly=True,
            code_challenge='challenge',
            state='client-state',
            scopes=None,
        )

        auth_url = await oauth_provider.authorize(client, params)

        parsed = urlparse(auth_url)
        assert f'{parsed.scheme}://{parsed.netloc}{parsed.path}' == 'https://mcp/callback'
        query = parse_qs(parsed.query)
        assert query['error'] == ['temporarily_unavailable']

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('status_code', 'body', 'expected'),
        [
            (200, '{}', 'REGISTERED'),
            # A 200 with an unexpected body (a misconfigured proxy, an SSO/captive-portal page, a
            # WAF challenge answering at this exact URL without ever reaching Connection) must not
            # be trusted as REGISTERED just because the status code matches (Copilot review
            # finding) -- Connection's real 200 is always the empty JSON object '{}'.
            (200, '<html>not connection</html>', 'ERROR'),
            (200, '{"unexpected": true}', 'ERROR'),
            (404, '', 'NOT_REGISTERED'),
            (429, '', 'ERROR'),
            (500, 'boom', 'ERROR'),
            (400, '{"error": "bad"}', 'ERROR'),
        ],
    )
    async def test_check_client_registration_maps_connection_response(
        self,
        oauth_provider: SimpleOAuthProvider,
        monkeypatch: pytest.MonkeyPatch,
        status_code: int,
        body: str,
        expected: str,
    ):
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import _ClientRegistration

        captured: dict[str, Any] = {}

        def handler(request: httpx.Request) -> httpx.Response:
            captured['url'] = str(request.url)
            captured['json'] = json.loads(request.content)
            return httpx.Response(status_code, text=body)

        monkeypatch.setattr(
            oauth_module,
            '_create_http_client',
            lambda **_kwargs: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        )

        result = await oauth_provider._client_registry.check_registration(
            'claude-ai', 'https://claude.ai/api/mcp/auth_callback'
        )

        assert result is getattr(_ClientRegistration, expected)
        assert captured['url'] == 'https://oauth/oauth/clients/validate'
        assert captured['json'] == {'client_id': 'claude-ai', 'redirect_uri': 'https://claude.ai/api/mcp/auth_callback'}

    @pytest.mark.asyncio
    async def test_check_client_registration_fails_closed_on_network_error(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import _ClientRegistration

        def handler(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError('connection refused', request=request)

        monkeypatch.setattr(
            oauth_module,
            '_create_http_client',
            lambda **_kwargs: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        )

        result = await oauth_provider._client_registry.check_registration(
            'claude-ai', 'https://claude.ai/api/mcp/auth_callback'
        )

        assert result is _ClientRegistration.ERROR

    @pytest.mark.asyncio
    async def test_check_client_registration_never_follows_a_redirect(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        """A redirect from Connection's own URL to *anything* that answers 200 (a misconfigured
        proxy/gateway, a login page, a catch-all landing page) must never be silently followed and
        read as "client is registered" -- that would turn an infra misconfiguration into a false
        REGISTERED for a security-critical check. Regression test for a real finding."""
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import _ClientRegistration

        call_count = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal call_count
            call_count += 1
            if str(request.url) == 'https://oauth/oauth/clients/validate':
                return httpx.Response(302, headers={'Location': 'https://oauth/some-landing-page'})
            # Only reached if the client (incorrectly) chases the redirect.
            return httpx.Response(200, json={})

        monkeypatch.setattr(
            oauth_module,
            '_create_http_client',
            lambda **_kwargs: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        )

        result = await oauth_provider._client_registry.check_registration(
            'claude-ai', 'https://claude.ai/api/mcp/auth_callback'
        )

        assert result is _ClientRegistration.ERROR
        assert call_count == 1  # never chased the redirect to the second URL

    @pytest.mark.asyncio
    async def test_check_client_registration_caches_positive_results(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        """A REGISTERED verdict is cached so /authorize spam for an already-registered client
        can't 1:1 amplify into Connection's own (IP-shared) rate limit on /oauth/clients/validate."""
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import _ClientRegistration

        call_count = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal call_count
            call_count += 1
            return httpx.Response(200, json={})

        monkeypatch.setattr(
            oauth_module,
            '_create_http_client',
            lambda **_kwargs: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        )

        registry = oauth_provider._client_registry
        first = await registry.check_registration('claude-ai', 'https://claude.ai/api/mcp/auth_callback')
        second = await registry.check_registration('claude-ai', 'https://claude.ai/api/mcp/auth_callback')

        assert first is _ClientRegistration.REGISTERED
        assert second is _ClientRegistration.REGISTERED
        assert call_count == 1  # second call was served from cache, no second HTTP request

        # Neither half of the key alone admits a call: every dynamically-approved client shares this
        # server's own callback, and one client can be registered against several redirect_uris.
        third = await registry.check_registration('mcp-another-client', 'https://claude.ai/api/mcp/auth_callback')
        fourth = await registry.check_registration('claude-ai', 'https://other.example/callback')
        assert third is _ClientRegistration.REGISTERED
        assert fourth is _ClientRegistration.REGISTERED
        assert call_count == 3

    @pytest.mark.asyncio
    async def test_check_client_registration_never_caches_not_registered(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        """NOT_REGISTERED must never be cached: an admin clicking Allow expects the *next* retry
        to work immediately, not wait out a stale negative cache entry (Copilot review finding). Only a pair that
        cannot be approved by a user, a well-known one, is paused after a "not registered" answer (see
        test_failing_connection_is_not_called_once_per_request)."""
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import _ClientRegistration

        call_count = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal call_count
            call_count += 1
            return httpx.Response(404)

        monkeypatch.setattr(
            oauth_module,
            '_create_http_client',
            lambda **_kwargs: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        )

        registry = oauth_provider._client_registry
        first = await registry.check_registration('mcp-x', 'https://tool.example/cb')
        second = await registry.check_registration('mcp-x', 'https://tool.example/cb')

        assert first is _ClientRegistration.NOT_REGISTERED
        assert second is _ClientRegistration.NOT_REGISTERED
        assert call_count == 2  # neither call was served from a cache

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('redirect_uris', 'expected_calls'),
        [
            # 100 concurrent cache misses for the (limiter-exempt) well-known pair share ONE Connection call
            (['https://claude.ai/api/mcp/auth_callback'] * 100, 1),
            # only identical pairs are merged: three distinct redirect_uris still make three calls
            (['https://a.example/cb', 'https://b.example/cb', 'https://c.example/cb'] * 5, 3),
        ],
    )
    async def test_check_client_registration_coalesces_concurrent_cache_misses(
        self,
        oauth_provider: SimpleOAuthProvider,
        monkeypatch: pytest.MonkeyPatch,
        redirect_uris: list[str],
        expected_calls: int,
    ):
        """Concurrent /authorize requests that miss the cache for the same pair must not each call
        Connection: the well-known pairs bypass the local limiter, so without single-flight a burst at
        process start or cache expiry fans out 1:1 into Connection's shared per-IP limit (Vojtěch Biberle
        review, AI-2883)."""
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import _ClientRegistration

        call_count = 0

        async def handler(request: httpx.Request) -> httpx.Response:
            nonlocal call_count
            call_count += 1
            await asyncio.sleep(0.01)  # keep the call in flight while the other requests arrive
            return httpx.Response(200, json={})

        monkeypatch.setattr(
            oauth_module,
            '_create_http_client',
            lambda **_kwargs: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        )

        registry = oauth_provider._client_registry
        results = await asyncio.gather(*(registry.check_registration('mcp-x', uri) for uri in redirect_uris))

        assert set(results) == {_ClientRegistration.REGISTERED}
        assert call_count == expected_calls
        assert registry._in_flight == {}  # finished calls are not kept around

    @pytest.mark.asyncio
    @pytest.mark.parametrize('approval_on', [True, False])
    @pytest.mark.parametrize('registration', ['REGISTERED', 'NOT_REGISTERED', 'ERROR'])
    async def test_authorize_routes_by_registration_and_the_dynamic_approval_switch(
        self,
        oauth_provider: SimpleOAuthProvider,
        monkeypatch: pytest.MonkeyPatch,
        registration: str,
        approval_on: bool,
    ):
        """Every combination of the registry's answer and the dynamic-approval switch: a registered client always
        goes to consent, an error always fails closed to our own origin, and an unregistered one goes to
        Connection's approval screen only while the switch is on -- otherwise it is refused on our own origin
        (never at the caller's redirect_uri) and no approval screen is ever built."""
        from keboola_mcp_server.oauth import _ClientRegistration

        self._stub_client_registration(monkeypatch, _ClientRegistration[registration])
        monkeypatch.setattr(oauth_provider, '_dynamic_client_approval', approval_on)
        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        params = AuthorizationParams(
            redirect_uri=AnyUrl('https://my.tool/oauth/callback'),
            redirect_uri_provided_explicitly=True,
            code_challenge='challenge',
            state='client-state',
            scopes=None,
        )

        url = urlparse(await oauth_provider.authorize(client, params))
        query = parse_qs(url.query)

        mcp_host = urlparse(oauth_provider._mcp_callback_url).netloc
        if registration == 'REGISTERED':
            assert url.path == '/oauth/consent'
            assert query['scope'] == ['claudai projectless']  # unchanged by the switch
        elif registration == 'ERROR':
            assert url.netloc == mcp_host
            assert query['error'] == ['temporarily_unavailable']
        elif approval_on:
            assert url.path == '/oauth/authorize'
            assert 'pending_mcp_client' in query
        else:
            assert url.netloc == mcp_host
            assert url.path == urlparse(oauth_provider._mcp_callback_url).path
            assert query['error'] == ['unregistered_client']
            assert 'pending_mcp_client' not in query

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'redirect_uri',
        [
            'https://claude.ai/api/mcp/auth_callback',
            'https://chatgpt.com/connector_platform_oauth_redirect',
            'https://www.cursor.com/agents/mcp/oauth/callback',
            'http://127.0.0.1:53123/callback',
            'http://[::1]:40000/callback',
        ],
    )
    @pytest.mark.parametrize('approval_on', [True, False])
    async def test_authorize_refuses_a_pre_registered_client_missing_in_connection_whatever_the_approval_switch(
        self,
        oauth_provider: SimpleOAuthProvider,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        redirect_uri: str,
        approval_on: bool,
    ):
        """Deployed ahead of the Connection migration that registers the row: approving the literal id would leave a
        row bound to this server's callback that no login can use and the migration stops on, so it fails closed, is
        logged at WARNING, and uses none of the daily approval budget."""
        from keboola_mcp_server.oauth import _ApprovalBudget, _ClientRegistration

        self._stub_client_registration(monkeypatch, _ClientRegistration.NOT_REGISTERED)
        monkeypatch.setattr(oauth_provider, '_dynamic_client_approval', approval_on)
        monkeypatch.setattr(oauth_provider, '_approval_daily_limit', 1)
        monkeypatch.setattr(oauth_provider, '_approval_budget', _ApprovalBudget(1))
        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        params = AuthorizationParams(
            redirect_uri=AnyUrl(redirect_uri),
            redirect_uri_provided_explicitly=True,
            code_challenge='challenge',
            state='client-state',
            scopes=None,
        )

        with caplog.at_level(logging.INFO):
            url = urlparse(await oauth_provider.authorize(client, params))
        query = parse_qs(url.query)

        assert url.netloc == urlparse(oauth_provider._mcp_callback_url).netloc
        assert query['error'] == ['pre_registered_client_missing']
        assert 'pending_mcp_client' not in query
        assert oauth_provider._approval_budget._granted_at == {}
        [record] = [r for r in caplog.records if 'Pre-registered client not registered in Connection' in r.message]
        assert record.levelno == logging.WARNING

    @pytest.mark.asyncio
    @pytest.mark.parametrize('approval_on', [True, False])
    @pytest.mark.parametrize('registration', ['REGISTERED', 'NOT_REGISTERED', 'ERROR'])
    async def test_authorize_never_logs_the_derived_connection_client_id(
        self,
        oauth_provider: SimpleOAuthProvider,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        registration: str,
        approval_on: bool,
    ):
        """The derived id is the secret that keeps a user from approving the pair out of band, so no log line on
        any path may carry it (Vojtěch Biberle review)."""
        from keboola_mcp_server.oauth import _ClientRegistration, _connection_client_id

        redirect_uri = 'https://my.tool/oauth/callback'
        self._stub_client_registration(monkeypatch, _ClientRegistration[registration])
        monkeypatch.setattr(oauth_provider, '_dynamic_client_approval', approval_on)
        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        params = AuthorizationParams(
            redirect_uri=AnyUrl(redirect_uri),
            redirect_uri_provided_explicitly=True,
            code_challenge='challenge',
            state='client-state',
            scopes=None,
        )

        with caplog.at_level(logging.DEBUG):
            await oauth_provider.authorize(client, params)

        assert caplog.records  # the path did log something, so the assertion below is not vacuous
        assert _connection_client_id(redirect_uri, oauth_provider._client_id_key) not in caplog.text

    @pytest.mark.asyncio
    async def test_an_approval_made_out_of_band_under_the_public_id_does_not_register_the_pair(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        """Connection accepts an unsigned approval payload from any logged-in user, so a user can approve the pair
        under any id they can compute. With the switch off, a pair approved under the id this server used to derive
        from the redirect_uri alone (computable by anyone) must still be refused (Vojtěch Biberle review)."""
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import _ClientRegistration

        redirect_uri = 'https://my.tool/oauth/callback'
        public_id = f'mcp-{hashlib.sha256(redirect_uri.encode()).hexdigest()[:24]}'
        asked: list[str] = []

        async def _connection_knows_only_the_public_id(self, connection_client_id: str, uri: str):
            asked.append(connection_client_id)
            return (
                _ClientRegistration.REGISTERED
                if connection_client_id == public_id
                else _ClientRegistration.NOT_REGISTERED
            )

        monkeypatch.setattr(
            oauth_module.ConnectionClientRegistry, 'check_registration', _connection_knows_only_the_public_id
        )
        monkeypatch.setattr(oauth_provider, '_dynamic_client_approval', False)
        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        params = AuthorizationParams(
            redirect_uri=AnyUrl(redirect_uri),
            redirect_uri_provided_explicitly=True,
            code_challenge='challenge',
            state='client-state',
            scopes=None,
        )

        url = urlparse(await oauth_provider.authorize(client, params))

        assert asked and public_id not in asked
        assert parse_qs(url.query)['error'] == ['unregistered_client']  # refused, never sent to consent

    @pytest.mark.asyncio
    async def test_the_daily_approval_budget_caps_new_clients_but_not_retries(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        """With dynamic approval on and a cap of 2, the third distinct unknown client of the day is refused on our own
        origin and logged at WARNING (the line an alert keys on), while a client already sent to approval can come
        back -- the approval round trip is followed by a second login -- without using up more of the budget."""
        from keboola_mcp_server.oauth import _ApprovalBudget, _ClientRegistration

        self._stub_client_registration(monkeypatch, _ClientRegistration.NOT_REGISTERED)
        monkeypatch.setattr(oauth_provider, '_approval_daily_limit', 2)
        monkeypatch.setattr(oauth_provider, '_approval_budget', _ApprovalBudget(2))
        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')

        async def outcome(uri: str) -> str:
            params = AuthorizationParams(
                redirect_uri=AnyUrl(uri),
                redirect_uri_provided_explicitly=True,
                code_challenge='challenge',
                state='client-state',
                scopes=None,
            )
            url = urlparse(await oauth_provider.authorize(client, params))
            return 'approval' if url.path == '/oauth/authorize' else parse_qs(url.query)['error'][0]

        assert await outcome('https://one.example/cb') == 'approval'
        assert await outcome('https://two.example/cb') == 'approval'
        assert await outcome('https://three.example/cb') == 'approval_limit_reached'
        assert await outcome('https://one.example/cb') == 'approval'  # a retry of a client already sent costs nothing

    @pytest.mark.parametrize(
        ('elapsed_seconds', 'expected_after'),
        [
            (3600.0, False),  # an hour later the window still holds both clients
            (24 * 3600.0 + 1, True),  # a day later the budget is free again
        ],
    )
    def test_approval_budget_window_slides(
        self, monkeypatch: pytest.MonkeyPatch, elapsed_seconds: float, expected_after: bool
    ) -> None:
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import _ApprovalBudget

        now = [1000.0]
        monkeypatch.setattr(oauth_module.time, 'monotonic', lambda: now[0])
        budget = _ApprovalBudget(2)
        assert budget.try_acquire('a') and budget.try_acquire('b')
        assert not budget.try_acquire('c')

        now[0] += elapsed_seconds

        assert budget.try_acquire('c') is expected_after

    def test_the_approval_budget_is_off_unless_a_limit_is_given(self, oauth_provider: SimpleOAuthProvider) -> None:
        assert oauth_provider._approval_budget is None  # no cap by default: behaviour is unchanged unless configured

    def test_default_rate_limit_keeps_the_fleet_under_connections_shared_ceiling(self):
        """The limiter is per process but Connection's ceiling is per shared egress IP: the default budget times
        the largest replica count we deploy must stay below it (Vojtěch Biberle review, AI-2883)."""
        from keboola_mcp_server import oauth as oauth_module

        fleet_budget = oauth_module._VALIDATE_RATE_LIMIT_MAX_CALLS * oauth_module._ASSUMED_MAX_REPLICAS
        assert fleet_budget < oauth_module._CONNECTION_VALIDATE_LIMIT_PER_WINDOW

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('replicas', 'limit', 'expected_total_calls'),
        [
            (5, None, 500),  # the default budget, at the largest replica count it is sized for
            (3, 7, 21),  # a configured budget applies per process
        ],
    )
    async def test_flooding_distinct_redirect_uris_across_replicas_stays_under_connections_ceiling(
        self, monkeypatch: pytest.MonkeyPatch, replicas: int, limit: int | None, expected_total_calls: int
    ):
        """Several replicas share one egress IP and so one upstream budget. A caller varying redirect_uri on every
        request (never cached) must not push the replicas' combined calls past it."""
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import ConnectionClientRegistry, _ClientRegistration

        upstream_calls = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal upstream_calls
            upstream_calls += 1
            return httpx.Response(404)

        monkeypatch.setattr(
            oauth_module,
            '_create_http_client',
            lambda **_kwargs: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        )
        registries = [
            ConnectionClientRegistry('https://connection.example', validate_rate_limit=limit) for _ in range(replicas)
        ]

        results = await asyncio.gather(
            *(
                registry.check_registration(f'mcp-{i}', f'https://flood-{r}-{i}.example/cb')
                for r, registry in enumerate(registries)
                for i in range(1000)
            )
        )

        assert upstream_calls == expected_total_calls
        assert upstream_calls < oauth_module._CONNECTION_VALIDATE_LIMIT_PER_WINDOW
        # everything over the budget failed closed
        assert results.count(_ClientRegistration.ERROR) == replicas * 1000 - expected_total_calls

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('redirect_uri', 'later_status', 'age_seconds', 'expected'),
        [
            # Connection cannot answer (a 429 from someone else's flood, an outage): the first-party pair that was
            # registered a moment ago keeps working
            ('https://claude.ai/api/mcp/auth_callback', 429, 10, 'REGISTERED'),
            ('https://claude.ai/api/mcp/auth_callback', 500, 10, 'REGISTERED'),
            # a definite "not registered" (deactivated) is never overridden
            ('https://claude.ai/api/mcp/auth_callback', 404, 10, 'NOT_REGISTERED'),
            # too long ago to vouch for
            ('https://claude.ai/api/mcp/auth_callback', 429, 3601, 'ERROR'),
            # only a well-known pair is ever served from memory
            ('https://tool.example/cb', 429, 10, 'ERROR'),
        ],
    )
    async def test_well_known_pair_survives_connection_being_unavailable(
        self, monkeypatch: pytest.MonkeyPatch, redirect_uri: str, later_status: int, age_seconds: float, expected: str
    ):
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import ConnectionClientRegistry, _ClientRegistration

        status = 200

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(status, json={}) if status == 200 else httpx.Response(status)

        monkeypatch.setattr(
            oauth_module,
            '_create_http_client',
            lambda **_kwargs: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        )
        registry = ConnectionClientRegistry('https://connection.example')
        assert await registry.check_registration('x', redirect_uri) is _ClientRegistration.REGISTERED

        # the cache entry expires, then Connection answers differently
        registry._registration_cache.clear()
        if redirect_uri in registry._last_known_registered:
            registry._last_known_registered[redirect_uri] -= age_seconds
        status = later_status

        assert await registry.check_registration('x', redirect_uri) is _ClientRegistration[expected]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('redirect_uri', 'later_status', 'expected_calls', 'expected', 'pause'),
        [
            # Connection keeps failing: the well-known pair is served from memory and Connection is called once,
            # not once per request
            ('https://claude.ai/api/mcp/auth_callback', 429, 1, 'REGISTERED', '_well_known_error_until'),
            # Connection says the well-known pair is not registered (missing, deactivated, not yet migrated): it is
            # asked once, not once per request, and the local limiter does not apply to this pair
            ('https://claude.ai/api/mcp/auth_callback', 404, 1, 'NOT_REGISTERED', '_well_known_not_registered_until'),
            # any other pair is never answered from memory, and the local limiter, not a pause, bounds its calls
            ('https://tool.example/cb', 429, 100, 'ERROR', None),
            ('https://tool.example/cb', 404, 100, 'NOT_REGISTERED', None),
        ],
    )
    async def test_failing_connection_is_not_called_once_per_request(
        self,
        monkeypatch: pytest.MonkeyPatch,
        redirect_uri: str,
        later_status: int,
        expected_calls: int,
        expected: str,
        pause: str | None,
    ):
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import ConnectionClientRegistry, _ClientRegistration

        status = 200
        calls = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal calls
            calls += 1
            return httpx.Response(status, json={}) if status == 200 else httpx.Response(status)

        monkeypatch.setattr(
            oauth_module,
            '_create_http_client',
            lambda **_kwargs: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        )
        registry = ConnectionClientRegistry('https://connection.example', validate_rate_limit=1000)
        assert await registry.check_registration('x', redirect_uri) is _ClientRegistration.REGISTERED

        # the cache entry expires and Connection starts answering with an error or "not registered" to every call
        registry._registration_cache.clear()
        status = later_status
        calls = 0
        for _ in range(100):
            assert await registry.check_registration('x', redirect_uri) is _ClientRegistration[expected]

        assert calls == expected_calls

        # after the pause Connection is asked again, and a recovered answer ends the pause for good
        if pause:
            getattr(registry, pause)[redirect_uri] -= oauth_module._WELL_KNOWN_ERROR_BACKOFF_SECONDS
            status = 200
            assert await registry.check_registration('x', redirect_uri) is _ClientRegistration.REGISTERED
            assert calls == expected_calls + 1
            assert redirect_uri not in getattr(registry, pause)

    @pytest.mark.asyncio
    async def test_a_deactivation_is_not_undone_by_a_later_connection_error(self, monkeypatch: pytest.MonkeyPatch):
        """200 -> cache expiry -> 404 -> 500: the definite 404 must clear the earlier success, so the error that
        follows fails closed instead of being answered from the stale REGISTERED for the rest of the grace period."""
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import ConnectionClientRegistry, _ClientRegistration

        status = 200

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(status, json={}) if status == 200 else httpx.Response(status)

        monkeypatch.setattr(
            oauth_module,
            '_create_http_client',
            lambda **_kwargs: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        )
        uri = 'https://claude.ai/api/mcp/auth_callback'
        registry = ConnectionClientRegistry('https://connection.example')
        assert await registry.check_registration('x', uri) is _ClientRegistration.REGISTERED

        registry._registration_cache.clear()  # the cache entry expires
        status = 404  # Connection says the client is deactivated
        assert await registry.check_registration('x', uri) is _ClientRegistration.NOT_REGISTERED
        assert uri not in registry._last_known_registered

        registry._well_known_not_registered_until.clear()  # the pause after the 404 is over
        status = 500  # and then it fails
        assert await registry.check_registration('x', uri) is _ClientRegistration.ERROR

    @pytest.mark.asyncio
    async def test_registry_reuses_one_pooled_client_and_recreates_it_after_aclose(
        self, monkeypatch: pytest.MonkeyPatch
    ):
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import ConnectionClientRegistry

        created: list[httpx.AsyncClient] = []

        def factory(**_kwargs) -> httpx.AsyncClient:
            client = httpx.AsyncClient(transport=httpx.MockTransport(lambda request: httpx.Response(404)))
            created.append(client)
            return client

        monkeypatch.setattr(oauth_module, '_create_http_client', factory)
        registry = ConnectionClientRegistry('https://connection.example')

        for i in range(3):
            await registry.check_registration('x', f'https://tool-{i}.example/cb')
        assert len(created) == 1  # one pooled client, not one per call

        await registry.aclose()
        assert created[0].is_closed
        await registry.check_registration('x', 'https://tool-3.example/cb')
        assert len(created) == 2  # a later call after shutdown starts a fresh client instead of failing

    @pytest.mark.asyncio
    async def test_check_client_registration_touches_cache_entry_on_hit(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        """A cache hit must refresh the entry's LRU position, not just a write -- otherwise a
        frequently-reused entry (e.g. Claude.ai's own pair) stays the oldest-inserted entry and is
        the first evicted once enough unrelated keys flood in, despite being the most valuable
        entry to keep (Copilot review finding)."""
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import ConnectionClientRegistry

        monkeypatch.setattr(oauth_module, '_MAX_CACHED_REGISTRATIONS', 2)

        def handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={})

        monkeypatch.setattr(
            oauth_module,
            '_create_http_client',
            lambda **_kwargs: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        )

        registry = ConnectionClientRegistry('https://oauth')
        await registry.check_registration('client-1', 'https://a.example/cb')
        await registry.check_registration('client-2', 'https://b.example/cb')
        # Touch client-1 again -- without touch-on-read this does nothing to its LRU position.
        await registry.check_registration('client-1', 'https://a.example/cb')
        # A third, unrelated key pushes the cache over capacity (2): the oldest-inserted entry
        # gets evicted. With touch-on-read, that's client-2 (never re-touched); without it, the
        # eviction order is purely insertion order and client-1 would be evicted instead.
        await registry.check_registration('client-3', 'https://c.example/cb')

        assert ('client-1', 'https://a.example/cb') in registry._registration_cache
        assert ('client-2', 'https://b.example/cb') not in registry._registration_cache

    @pytest.mark.asyncio
    async def test_check_client_registration_never_caches_error(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        """Caching a transient failure would prolong an outage instead of retrying it -- fail-closed
        must keep re-checking Connection on every call, not just the first. (The well-known pair is the one
        exception, pausing briefly after a failure; see test_failing_connection_is_not_called_once_per_request.)"""
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import _ClientRegistration

        call_count = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal call_count
            call_count += 1
            return httpx.Response(500)

        monkeypatch.setattr(
            oauth_module,
            '_create_http_client',
            lambda **_kwargs: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        )

        registry = oauth_provider._client_registry
        first = await registry.check_registration('mcp-tool', 'https://tool.example/cb')
        second = await registry.check_registration('mcp-tool', 'https://tool.example/cb')

        assert first is _ClientRegistration.ERROR
        assert second is _ClientRegistration.ERROR
        assert call_count == 2  # neither call was served from a cache

    @pytest.mark.asyncio
    async def test_check_client_registration_local_rate_limit_blocks_without_calling_connection(
        self, monkeypatch: pytest.MonkeyPatch
    ):
        """A caller that varies redirect_uri on every request always misses the registration
        cache (a fresh key each time), so the cache alone is not a defense against flooding
        Connection's shared, IP-keyed rate limit on /oauth/clients/validate (Copilot review
        finding). The local rate limiter must catch what the cache cannot: once its budget is
        spent, no further HTTP calls reach Connection at all, regardless of how the key varies."""
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import ConnectionClientRegistry, _ClientRegistration

        # Patched before construction: the limiter's budget is captured in __init__, not read
        # live from the module constant on every call.
        monkeypatch.setattr(oauth_module, '_VALIDATE_RATE_LIMIT_MAX_CALLS', 2)

        call_count = 0

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal call_count
            call_count += 1
            return httpx.Response(404)

        monkeypatch.setattr(
            oauth_module,
            '_create_http_client',
            lambda **_kwargs: httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        )

        registry = ConnectionClientRegistry('https://oauth')
        # Three distinct, never-cached (client_id, redirect_uri) pairs -- simulating an attacker
        # who varies the pair every time specifically to defeat the registration cache.
        first = await registry.check_registration('client-1', 'https://a.example/cb')
        second = await registry.check_registration('client-2', 'https://b.example/cb')
        third = await registry.check_registration('client-3', 'https://c.example/cb')

        assert first is _ClientRegistration.NOT_REGISTERED
        assert second is _ClientRegistration.NOT_REGISTERED
        assert third is _ClientRegistration.ERROR  # refused locally, not by Connection
        assert call_count == 2  # the 3rd check never reached the network

        # A well-known pair (claude.ai) is exempt from the exhausted local limiter -- once its own
        # cache entry has expired, it must still reach Connection instead of getting ERROR'd out
        # alongside the flooding traffic that spent the budget (Devin review finding, AI-2883).
        fourth = await registry.check_registration('claude-ai', 'https://claude.ai/api/mcp/auth_callback')
        assert fourth is _ClientRegistration.NOT_REGISTERED
        assert call_count == 3  # reached Connection despite the limiter being spent

    @staticmethod
    def _stub_exchanger(monkeypatch: pytest.MonkeyPatch, captured: dict[str, Any]) -> None:
        from keboola_mcp_server import oauth as oauth_module

        class _FakeExchanger:
            def __init__(self, **kwargs):
                captured['init_kwargs'] = kwargs

            async def exchange(self, *, oauth_access_token: str, **body: str | None):
                captured['oauth_access_token'] = oauth_access_token
                captured['body'] = body
                return {'accessToken': 'kbc_at_new', 'refreshToken': 'kbc_rt_new', 'expiresIn': 3600}

        monkeypatch.setattr(oauth_module, 'OAuthSessionExchanger', _FakeExchanger)

    @pytest.mark.asyncio
    async def test_exchange_authorization_code_exchanges_for_session(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        from keboola_mcp_server import oauth as oauth_module

        monkeypatch.setattr(oauth_module, 'deployed_sa_token_path', lambda: '/tmp/sa-token')
        captured: dict[str, Any] = {}
        self._stub_exchanger(monkeypatch, captured)
        # Two reachable projects: the consent screen already made this the user's deliberate choice
        # (whether "all projects" or a picked subset), so the session should still auto-confirm --
        # see test_exchange_authorization_code_auto_confirms_multiple_projects. Also proves
        # introspection failures here are non-fatal to login -- see
        # test_exchange_authorization_code_introspection_failure_is_non_fatal.
        monkeypatch.setattr(
            oauth_module,
            'introspect_token',
            mock.AsyncMock(
                return_value=Introspection(
                    user_id=1, user_email=None, user_name=None, projects=[_project(1), _project(2)]
                )
            ),
        )
        monkeypatch.setattr(
            oauth_module, 'exchange_scoped_token', mock.AsyncMock(side_effect=httpx.ConnectError('unreachable'))
        )
        refresh_expires_at = datetime.now(timezone.utc) + timedelta(days=30)
        fetch_refresh_expiry = mock.AsyncMock(return_value=refresh_expires_at)
        monkeypatch.setattr(oauth_module, 'fetch_refresh_expiry', fetch_refresh_expiry)

        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        auth_code = _ExtendedAuthorizationCode.model_validate(self.authorization_code())

        oauth_token = await oauth_provider.exchange_authorization_code(client, auth_code)

        assert captured['oauth_access_token'] == 'oauth-access-token'
        loaded = await oauth_provider.load_access_token(oauth_token.access_token)
        assert loaded is not None
        assert loaded.kbc_access_token == 'kbc_at_new'
        # The date Connection reports for the end of the session is stored with it.
        assert fetch_refresh_expiry.await_args.kwargs['access_token'] == 'kbc_at_new'
        assert loaded.kbc_refresh_expires_at == refresh_expires_at
        # The refresh token is carried on ProxyRefreshToken only, not duplicated onto the (more
        # frequently sent/handled) access token.
        assert not hasattr(loaded, 'kbc_refresh_token')
        loaded_refresh = await oauth_provider.load_refresh_token(client, oauth_token.refresh_token)
        assert loaded_refresh is not None
        assert loaded_refresh.kbc_refresh_token == 'kbc_rt_new'
        # Neither opaque token carries a client-visible expiry (oauth_session_persistence RFC): the
        # server refreshes the underlying Keboola credential transparently on lookup, so there's no
        # forced-relogin window tied to the (1h) Keboola access token's lifetime.
        assert loaded.expires_at is None
        assert loaded_refresh.expires_at is None
        # Still confirmed even though the scoped-token exchange itself failed (best-effort fallback).
        assert loaded.scope_confirmed is True
        assert loaded.scope_project_ids == [1, 2]
        assert loaded.scope_scoped_token is None

    @pytest.mark.parametrize('mode', ['log', 'enforce'])
    @pytest.mark.parametrize(
        ('code_resource', 'request_resources', 'outcome'),
        [
            # every client from before RFC 8707: no binding, accepted as before
            (None, [], 'ok'),
            # named at /authorize (what ChatGPT does), repeated or left out at /token
            ('https://mcp/mcp', [], 'ok'),
            ('https://mcp/mcp', ['https://mcp/mcp/'], 'ok'),
            # normalized: letter case, default port, trailing slash, the origin as well as /mcp
            ('HTTPS://MCP:443/mcp/', [], 'ok'),
            # named at /token only
            (None, ['https://mcp/'], 'ok'),
            # the origin at /authorize and /mcp at /token: two names of this server
            ('https://mcp', ['https://mcp/mcp'], 'ok'),
            # not this server: logged and let through in the `log` mode, invalid_target in `enforce`
            ('https://other.example/mcp', [], 'foreign'),
            (None, ['https://other.example/mcp'], 'foreign'),
            (None, ['https://mcp/mcp?x=1'], 'foreign'),
            (None, ['http://[::1'], 'foreign'),
            # RFC 8707 §2 invalid_target in both modes: another resource than the authorized one, or two of them
            ('https://mcp/mcp', ['https://other.example/mcp'], 'error'),
            (None, ['https://mcp/mcp', 'https://mcp/'], 'error'),
            # two different malformed values are not the same resource
            ('http://[::1', ['http://[::2'], 'error'),
        ],
    )
    def test_token_endpoint_binds_the_session_to_the_requested_resource(
        self,
        provider_with_binding,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        mode: str,
        code_resource: str | None,
        request_resources: list[str],
        outcome: str,
    ):
        from starlette.applications import Starlette
        from starlette.testclient import TestClient

        from keboola_mcp_server import oauth as oauth_module

        oauth_provider = provider_with_binding(mode)
        monkeypatch.setattr(oauth_module, 'deployed_sa_token_path', lambda: '/tmp/sa-token')
        captured: dict[str, Any] = {}
        self._stub_exchanger(monkeypatch, captured)
        monkeypatch.setattr(oauth_module, 'introspect_token', mock.AsyncMock(side_effect=httpx.ConnectError('down')))
        verifier = secrets.token_urlsafe(32)
        challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip('=')
        code = oauth_provider._encode(self.authorization_code(resource=code_resource, code_challenge=challenge))
        client = TestClient(Starlette(routes=oauth_provider.get_routes()))

        with caplog.at_level(logging.WARNING):
            response = client.post(
                '/token',
                data={
                    'grant_type': 'authorization_code',
                    'code': code,
                    'client_id': 'foo-client-id',
                    'redirect_uri': 'foo://bar',
                    'code_verifier': verifier,
                    'resource': request_resources,
                },
            )

        mismatch_lines = [r.message for r in caplog.records if 'Resource mismatch' in r.message]
        assert oauth_provider.resource_mismatches['token'] == len(mismatch_lines) == (outcome == 'foreign')
        refused = outcome == 'error' or (outcome == 'foreign' and mode == 'enforce')
        if refused:
            assert response.status_code == 400, response.text
            assert response.json()['error'] == 'invalid_target'
            assert 'oauth_access_token' not in captured  # refused before the exchange
            return
        assert response.status_code == 200, response.text
        if outcome == 'foreign':
            [line] = mismatch_lines
            assert f"mode={mode}" in line and 'received=' in line and "expected=['https://mcp'" in line
        session = asyncio.run(oauth_provider._session_store.get_by_access_token(response.json()['access_token']))
        assert session is not None
        assert session.resource == (code_resource or (request_resources[0] if request_resources else None))

    @pytest.mark.parametrize('mode', ['log', 'enforce'])
    @pytest.mark.parametrize(
        ('session_resource', 'request_resources', 'log_status', 'enforce_status'),
        [
            ('https://mcp/mcp', [], 200, 200),
            ('https://mcp/mcp', ['https://mcp/mcp'], 200, 200),
            # two names of this server
            ('https://mcp/mcp', ['https://mcp'], 200, 200),
            ('https://mcp/mcp', ['https://other.example/mcp'], 400, 400),
            # a session bound to a foreign resource (stored in the `log` mode): refused once enforced
            ('https://other.example/mcp', [], 200, 400),
            # a session from before DMD-2469 is not bound now
            (None, ['https://other.example/mcp'], 200, 200),
        ],
    )
    def test_refresh_keeps_the_resource_of_the_session(
        self,
        provider_with_binding,
        monkeypatch: pytest.MonkeyPatch,
        mode: str,
        session_resource: str | None,
        request_resources: list[str],
        log_status: int,
        enforce_status: int,
    ):
        oauth_provider = provider_with_binding(mode)
        expected_status = log_status if mode == 'log' else enforce_status
        from starlette.applications import Starlette
        from starlette.testclient import TestClient

        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.auth_login import TokenSet

        async def _fake_refresh_tokens(storage_api_url: str, *, refresh_token: str, transport=None):
            return TokenSet(access_token='kbc_at_new', refresh_token='kbc_rt_new', expires_at=time.time() + 3600)

        monkeypatch.setattr(oauth_module, 'refresh_tokens', _fake_refresh_tokens)
        _at, opaque_refresh_token, _session = asyncio.run(
            oauth_provider._session_store.create(
                client_id='foo-client-id',
                user_email=None,
                kbc_access_token='kbc_at_old',
                kbc_refresh_token='kbc_rt_old',
                kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
                resource=session_resource,
            )
        )
        client = TestClient(Starlette(routes=oauth_provider.get_routes()))

        response = client.post(
            '/token',
            data={
                'grant_type': 'refresh_token',
                'refresh_token': opaque_refresh_token,
                'client_id': 'foo-client-id',
                'resource': request_resources,
            },
        )

        assert response.status_code == expected_status, response.text
        if expected_status != 200:
            assert response.json()['error'] == 'invalid_target'
            return
        loaded = asyncio.run(oauth_provider.load_access_token(response.json()['access_token']))
        assert loaded is not None
        assert loaded.resource == session_resource

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('resource', 'drop_from_state', 'expected_code_resource'),
        [
            ('https://mcp/mcp', False, 'https://mcp/mcp'),
            (None, False, None),
            # a state minted before this release has no `resource` key
            ('https://mcp/mcp', True, None),
        ],
    )
    async def test_the_authorized_resource_reaches_the_code(
        self,
        oauth_provider: SimpleOAuthProvider,
        monkeypatch: pytest.MonkeyPatch,
        resource: str | None,
        drop_from_state: bool,
        expected_code_resource: str | None,
    ):
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import _ClientRegistration

        self._stub_client_registration(monkeypatch, _ClientRegistration.REGISTERED)
        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        params = AuthorizationParams(
            redirect_uri=AnyUrl('https://claude.ai/api/mcp/auth_callback'),
            redirect_uri_provided_explicitly=True,
            code_challenge='challenge',
            state='client-state',
            scopes=None,
            resource=resource,
        )
        state = parse_qs(urlparse(await oauth_provider.authorize(client, params)).query)['state'][0]
        if drop_from_state:
            state_data = oauth_provider._decode(state)
            del state_data['resource']
            state = oauth_provider._encode(state_data)
        token_response = {'access_token': 'league-at', 'refresh_token': 'league-rt', 'expires_in': 3600}
        transport = httpx.MockTransport(lambda _rq: httpx.Response(200, json=token_response))
        monkeypatch.setattr(oauth_module, '_create_http_client', lambda **_kw: httpx.AsyncClient(transport=transport))

        redirect = await oauth_provider.handle_oauth_callback('connection-code', state)

        code = parse_qs(urlparse(redirect).query)['code'][0]
        loaded = await oauth_provider.load_authorization_code(client, code)
        assert loaded is not None
        assert loaded.resource == expected_code_resource

    @pytest.mark.asyncio
    @pytest.mark.parametrize('mode', ['log', 'enforce'])
    async def test_authorize_refuses_another_resource_before_consent_only_when_enforced(
        self, provider_with_binding, monkeypatch: pytest.MonkeyPatch, mode: str
    ):
        oauth_provider = provider_with_binding(mode)
        from keboola_mcp_server.oauth import _ClientRegistration

        self._stub_client_registration(monkeypatch, _ClientRegistration.REGISTERED)
        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        params = AuthorizationParams(
            redirect_uri=AnyUrl('https://claude.ai/api/mcp/auth_callback'),
            redirect_uri_provided_explicitly=True,
            code_challenge='challenge',
            state='client-state',
            scopes=None,
            resource='https://mcp.eu-central-1.keboola.com/mcp',
        )

        url = await oauth_provider.authorize(client, params)

        assert oauth_provider.resource_mismatches['authorize'] == 1
        if mode == 'enforce':
            assert url.startswith(oauth_provider._mcp_callback_url)
            assert parse_qs(urlparse(url).query)['error'] == ['invalid_target']
        else:
            assert urlparse(url).path == '/oauth/consent'

    @pytest.mark.asyncio
    @pytest.mark.parametrize('mode', ['log', 'enforce'])
    async def test_mcp_logs_a_foreign_session_once_and_counts_every_request(
        self, provider_with_binding, caplog: pytest.LogCaptureFixture, mode: str
    ):
        oauth_provider = provider_with_binding(mode)
        access_token, _rt, _session = await oauth_provider._session_store.create(
            client_id='foo-client-id',
            user_email=None,
            kbc_access_token='kbc_at',
            kbc_refresh_token='kbc_rt',
            kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
            resource='https://other.example/mcp',
        )

        with caplog.at_level(logging.WARNING):
            loaded = [await oauth_provider.load_access_token(access_token) for _ in range(3)]

        assert [token is None for token in loaded] == [mode == 'enforce'] * 3
        assert oauth_provider.resource_mismatches['mcp'] == 3
        assert len([r for r in caplog.records if 'Resource mismatch' in r.message]) == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('oauth_projectless', 'expected_scopes'),
        [
            (True, ['claudai', 'projectless']),
            (False, ['claudai']),
        ],
    )
    async def test_exchange_authorization_code_persists_the_actual_granted_scope(
        self,
        oauth_provider: SimpleOAuthProvider,
        monkeypatch: pytest.MonkeyPatch,
        oauth_projectless: bool,
        expected_scopes: list[str],
    ):
        """load_access_token/load_refresh_token must advertise the scope THIS session's Connection
        grant actually had (carried via _ExtendedAuthorizationCode.oauth_projectless from
        authorize()'s state), not a fixed 'claudai projectless' for every session regardless --
        otherwise a Flow B (dynamically-approved) session could claim the unrestricted whole-stack
        grant that Connection specifically withheld from it (Copilot review finding)."""
        from keboola_mcp_server import oauth as oauth_module

        monkeypatch.setattr(oauth_module, 'deployed_sa_token_path', lambda: '/tmp/sa-token')
        captured: dict[str, Any] = {}
        self._stub_exchanger(monkeypatch, captured)
        monkeypatch.setattr(
            oauth_module, 'introspect_token', mock.AsyncMock(side_effect=httpx.ConnectError('unreachable'))
        )

        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        auth_code = _ExtendedAuthorizationCode.model_validate(
            self.authorization_code(oauth_projectless=oauth_projectless)
        )
        oauth_token = await oauth_provider.exchange_authorization_code(client, auth_code)

        loaded = await oauth_provider.load_access_token(oauth_token.access_token)
        assert loaded is not None
        assert loaded.scopes == expected_scopes
        loaded_refresh = await oauth_provider.load_refresh_token(client, oauth_token.refresh_token)
        assert loaded_refresh is not None
        assert loaded_refresh.scopes == expected_scopes

    @pytest.mark.asyncio
    async def test_exchange_authorization_code_auto_confirms_single_project(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        # No real scoping choice to make with only one reachable project -- see the "Security
        # hardening" RFC increment: mirrors the same auto-confirm the local `login` flow does.
        from keboola_mcp_server import oauth as oauth_module

        monkeypatch.setattr(oauth_module, 'deployed_sa_token_path', lambda: '/tmp/sa-token')
        captured: dict[str, Any] = {}
        self._stub_exchanger(monkeypatch, captured)
        monkeypatch.setattr(
            oauth_module,
            'introspect_token',
            mock.AsyncMock(
                return_value=Introspection(user_id=1, user_email=None, user_name=None, projects=[_project(42)])
            ),
        )
        monkeypatch.setattr(
            oauth_module,
            'exchange_scoped_token',
            mock.AsyncMock(
                return_value=ScopedToken(
                    access_token='kbc_at_scoped', expires_at=time.time() + 3600, project_ids=[42], read_only=False
                )
            ),
        )

        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        auth_code = _ExtendedAuthorizationCode.model_validate(self.authorization_code())
        oauth_token = await oauth_provider.exchange_authorization_code(client, auth_code)

        loaded = await oauth_provider.load_access_token(oauth_token.access_token)
        assert loaded is not None
        assert loaded.scope_confirmed is True
        assert loaded.scope_project_ids == [42]
        assert loaded.scope_read_only is False
        assert loaded.scope_scoped_token == 'kbc_at_scoped'

    @pytest.mark.asyncio
    async def test_exchange_authorization_code_auto_confirms_flow_b_pinned_session(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        """A dynamically-approved (Flow B, claudai-only, no projectless) client's session goes
        through exactly this same auto-confirm path, just with a `claudai`-only league token
        (Devin review finding, AI-2883: no test previously exercised this branch). Connection's own
        OAuthSubjectTokenResolver pins such a session to exactly one project
        (resolveLegacySubject -> ProjectScope::forProjects([...])), and its introspect endpoint
        returns exactly that frozen allow-list, never the admin's broader membership (verified
        against connection's TokenIntrospectProcessor) -- so introspection for a Flow B session
        always looks like this single-project happy path, never the multi-project one above."""
        from keboola_mcp_server import oauth as oauth_module

        monkeypatch.setattr(oauth_module, 'deployed_sa_token_path', lambda: '/tmp/sa-token')
        captured: dict[str, Any] = {}
        self._stub_exchanger(monkeypatch, captured)
        monkeypatch.setattr(
            oauth_module,
            'introspect_token',
            mock.AsyncMock(
                return_value=Introspection(user_id=1, user_email=None, user_name=None, projects=[_project(42)])
            ),
        )
        monkeypatch.setattr(
            oauth_module,
            'exchange_scoped_token',
            mock.AsyncMock(
                return_value=ScopedToken(
                    access_token='kbc_at_scoped', expires_at=time.time() + 3600, project_ids=[42], read_only=False
                )
            ),
        )

        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        auth_code = _ExtendedAuthorizationCode.model_validate(self.authorization_code(oauth_projectless=False))
        oauth_token = await oauth_provider.exchange_authorization_code(client, auth_code)

        loaded = await oauth_provider.load_access_token(oauth_token.access_token)
        assert loaded is not None
        assert loaded.scopes == ['claudai']
        assert loaded.scope_confirmed is True
        assert loaded.scope_project_ids == [42]
        assert loaded.scope_read_only is False
        assert loaded.scope_scoped_token == 'kbc_at_scoped'

    @pytest.mark.asyncio
    async def test_exchange_authorization_code_auto_confirms_multiple_projects(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        # The league consent screen already lets the user pick "all projects" or freeze access to a
        # specific subset -- either way that's the user's deliberate scoping choice, made before this
        # code path ever runs, so a session reaching more than one project must still auto-confirm
        # instead of making the agent ask the user again via set_project_scope.
        from keboola_mcp_server import oauth as oauth_module

        monkeypatch.setattr(oauth_module, 'deployed_sa_token_path', lambda: '/tmp/sa-token')
        captured: dict[str, Any] = {}
        self._stub_exchanger(monkeypatch, captured)
        monkeypatch.setattr(
            oauth_module,
            'introspect_token',
            mock.AsyncMock(
                return_value=Introspection(
                    user_id=1, user_email=None, user_name=None, projects=[_project(1), _project(2)]
                )
            ),
        )
        monkeypatch.setattr(
            oauth_module,
            'exchange_scoped_token',
            mock.AsyncMock(
                return_value=ScopedToken(
                    access_token='kbc_at_scoped', expires_at=time.time() + 3600, project_ids=[1, 2], read_only=False
                )
            ),
        )

        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        auth_code = _ExtendedAuthorizationCode.model_validate(self.authorization_code())
        oauth_token = await oauth_provider.exchange_authorization_code(client, auth_code)

        loaded = await oauth_provider.load_access_token(oauth_token.access_token)
        assert loaded is not None
        assert loaded.scope_confirmed is True
        assert loaded.scope_project_ids == [1, 2]
        assert loaded.scope_read_only is False
        assert loaded.scope_scoped_token == 'kbc_at_scoped'

    @pytest.mark.asyncio
    async def test_exchange_authorization_code_introspection_failure_is_non_fatal(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        # Login must still succeed even if the best-effort auto-confirm can't run at all.
        from keboola_mcp_server import oauth as oauth_module

        monkeypatch.setattr(oauth_module, 'deployed_sa_token_path', lambda: '/tmp/sa-token')
        captured: dict[str, Any] = {}
        self._stub_exchanger(monkeypatch, captured)
        monkeypatch.setattr(
            oauth_module, 'introspect_token', mock.AsyncMock(side_effect=httpx.ConnectError('unreachable'))
        )

        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        auth_code = _ExtendedAuthorizationCode.model_validate(self.authorization_code())
        oauth_token = await oauth_provider.exchange_authorization_code(client, auth_code)

        loaded = await oauth_provider.load_access_token(oauth_token.access_token)
        assert loaded is not None
        assert loaded.scope_confirmed is False

    @pytest.mark.asyncio
    async def test_exchange_authorization_code_maps_exchange_error(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        from keboola_mcp_server import oauth as oauth_module

        monkeypatch.setattr(oauth_module, 'deployed_sa_token_path', lambda: '/tmp/sa-token')

        class _FailingExchanger:
            def __init__(self, **kwargs):
                pass

            async def exchange(self, *, oauth_access_token: str, **_body: str | None):
                raise OAuthTokenExchangeError('rejected', status_code=int(HTTPStatus.FORBIDDEN))

        monkeypatch.setattr(oauth_module, 'OAuthSessionExchanger', _FailingExchanger)

        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        auth_code = _ExtendedAuthorizationCode.model_validate(self.authorization_code())

        # Raised as TokenError (not HTTPException): the mcp SDK's /token handler only recognizes
        # TokenError and turns it into a spec-compliant TokenErrorResponse body.
        with pytest.raises(TokenError) as exc:
            await oauth_provider.exchange_authorization_code(client, auth_code)
        assert exc.value.error == 'invalid_grant'

    @pytest.mark.asyncio
    async def test_exchange_authorization_code_missing_sa_token_path(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        from keboola_mcp_server import oauth as oauth_module

        monkeypatch.setattr(oauth_module, 'deployed_sa_token_path', lambda: None)

        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        auth_code = _ExtendedAuthorizationCode.model_validate(self.authorization_code())

        with pytest.raises(TokenError) as exc:
            await oauth_provider.exchange_authorization_code(client, auth_code)
        assert exc.value.error == 'invalid_request'

    @pytest.mark.asyncio
    async def test_exchange_refresh_token_calls_refresh_tokens_directly(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.auth_login import TokenSet

        captured: dict[str, Any] = {}

        async def _fake_refresh_tokens(storage_api_url: str, *, refresh_token: str, transport=None):
            captured['storage_api_url'] = storage_api_url
            captured['refresh_token'] = refresh_token
            return TokenSet(
                access_token='kbc_at_rotated', refresh_token='kbc_rt_rotated', expires_at=time.time() + 3600
            )

        monkeypatch.setattr(oauth_module, 'refresh_tokens', _fake_refresh_tokens)
        # If exchange_refresh_token ever called Connection's league OAuth server, this transport
        # would raise, proving the refresh is fully decoupled from it (RFC Decision §4).
        monkeypatch.setattr(
            oauth_module,
            '_create_http_client',
            lambda: (_ for _ in ()).throw(
                AssertionError('exchange_refresh_token must not call the league OAuth server')
            ),
        )

        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        _at, _rt, session = await oauth_provider._session_store.create(
            client_id='foo-client-id',
            user_email=None,
            kbc_access_token='kbc_at_old',
            kbc_refresh_token='kbc_rt_old',
            kbc_access_expires_at=datetime.now(timezone.utc),
        )
        refresh_token = ProxyRefreshToken(
            token='mcp_old',
            client_id='foo-client-id',
            scopes=['claudai', 'projectless'],
            expires_at=None,
            kbc_refresh_token='kbc_rt_old',
            session_id=session.id,
        )

        oauth_token = await oauth_provider.exchange_refresh_token(client, refresh_token, [])

        assert captured['refresh_token'] == 'kbc_rt_old'
        loaded = await oauth_provider.load_access_token(oauth_token.access_token)
        assert loaded is not None
        assert loaded.kbc_access_token == 'kbc_at_rotated'
        loaded_refresh = await oauth_provider.load_refresh_token(client, oauth_token.refresh_token)
        assert loaded_refresh is not None
        assert loaded_refresh.kbc_refresh_token == 'kbc_rt_rotated'

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('error', 'session_survives'),
        [
            (httpx.ConnectError('boom'), True),
            (_status_error(HTTPStatus.INTERNAL_SERVER_ERROR), True),
            (_status_error(HTTPStatus.UNAUTHORIZED), False),
        ],
    )
    async def test_exchange_refresh_token_failure_maps_to_token_error(
        self,
        oauth_provider: SimpleOAuthProvider,
        monkeypatch: pytest.MonkeyPatch,
        error: httpx.HTTPError,
        session_survives: bool,
    ):
        from keboola_mcp_server import oauth as oauth_module

        async def _failing_refresh_tokens(storage_api_url: str, *, refresh_token: str, transport=None):
            raise error

        monkeypatch.setattr(oauth_module, 'refresh_tokens', _failing_refresh_tokens)

        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        _at, _rt, session = await oauth_provider._session_store.create(
            client_id='foo-client-id',
            user_email=None,
            kbc_access_token='kbc_at_old',
            kbc_refresh_token='kbc_rt_old',
            kbc_access_expires_at=datetime.now(timezone.utc),
        )
        refresh_token = ProxyRefreshToken(
            token='mcp_old',
            client_id='foo-client-id',
            scopes=['claudai', 'projectless'],
            expires_at=None,
            kbc_refresh_token='kbc_rt_old',
            session_id=session.id,
        )

        # A failure talking to Connection must surface as a clean TokenError, not
        # propagate as a raw httpx error (which the mcp SDK's /token handler can't format).
        with pytest.raises(TokenError) as exc:
            await oauth_provider.exchange_refresh_token(client, refresh_token, [])
        assert exc.value.error == 'invalid_grant'
        # A 401 from Connection is final: the session is ended. Anything transient leaves it for a retry.
        assert (await oauth_provider._session_store.get_by_refresh_token(_rt) is not None) is session_survives
        # An ended session tells the user to reconnect; a transient failure must not say so.
        assert (RECONNECT_MESSAGE in (exc.value.error_description or '')) is (not session_survives)

    @pytest.mark.asyncio
    async def test_exchange_refresh_token_401_after_concurrent_rotation_completes_the_grant(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        # load_access_token may rotate the Keboola credentials while this grant is in flight, so Connection
        # rejects the older token with 401. The session is still valid: complete the grant with the stored
        # (fresh) credentials instead of forcing a new login.
        from keboola_mcp_server import oauth as oauth_module

        _at, opaque_refresh_token, session = await oauth_provider._session_store.create(
            client_id='foo-client-id',
            user_email=None,
            kbc_access_token='kbc_at_old',
            kbc_refresh_token='kbc_rt_old',
            kbc_access_expires_at=datetime.now(timezone.utc),
        )

        async def _refused_refresh_tokens(storage_api_url: str, *, refresh_token: str, transport=None):
            await oauth_provider._session_store.rotate_kbc_tokens(
                session.id,
                kbc_access_token='kbc_at_other',
                kbc_refresh_token='kbc_rt_other',
                kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
            )
            raise _status_error(HTTPStatus.UNAUTHORIZED)

        monkeypatch.setattr(oauth_module, 'refresh_tokens', _refused_refresh_tokens)

        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        loaded_refresh = await oauth_provider.load_refresh_token(client, opaque_refresh_token)
        assert loaded_refresh is not None

        oauth_token = await oauth_provider.exchange_refresh_token(client, loaded_refresh, [])

        # The concurrently rotated credentials are kept, and the client got a fresh opaque pair.
        loaded = await oauth_provider.load_access_token(oauth_token.access_token)
        assert loaded is not None
        assert loaded.kbc_access_token == 'kbc_at_other'
        assert await oauth_provider.load_refresh_token(client, opaque_refresh_token) is None

    @pytest.mark.asyncio
    async def test_load_access_token_refreshes_near_expiry_session_transparently(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ):
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.auth_login import TokenSet

        access_token, _rt, session = await oauth_provider._session_store.create(
            client_id='foo-client-id',
            user_email=None,
            kbc_access_token='kbc_at_stale',
            kbc_refresh_token='kbc_rt_stale',
            kbc_access_expires_at=datetime.now(timezone.utc),  # already at/past expiry
        )

        async def _fake_refresh_tokens(storage_api_url: str, *, refresh_token: str, transport=None):
            assert refresh_token == 'kbc_rt_stale'
            return TokenSet(access_token='kbc_at_fresh', refresh_token='kbc_rt_fresh', expires_at=time.time() + 3600)

        monkeypatch.setattr(oauth_module, 'refresh_tokens', _fake_refresh_tokens)

        with caplog.at_level(logging.INFO):
            loaded = await oauth_provider.load_access_token(access_token)

        assert loaded is not None
        assert loaded.kbc_access_token == 'kbc_at_fresh'
        # The refresh is persisted, not just returned once -- a second lookup sees it too.
        stored = await oauth_provider._session_store.get_by_access_token(access_token)
        assert stored is not None
        assert stored.kbc_access_token == 'kbc_at_fresh'
        assert stored.kbc_refresh_token == 'kbc_rt_fresh'
        # Observable in logs (session id only, no token values) -- previously silent on success.
        refresh_logs = [r for r in caplog.records if 'Lazily refreshed near-expiry' in r.message]
        assert len(refresh_logs) == 1
        assert session.id in refresh_logs[0].message
        assert 'kbc_at_fresh' not in refresh_logs[0].message
        assert 'kbc_rt_fresh' not in refresh_logs[0].message

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('preset', 'lookup', 'expected'),
        [
            (
                None,
                mock.AsyncMock(return_value=datetime(2027, 1, 20, tzinfo=timezone.utc)),
                datetime(2027, 1, 20, tzinfo=timezone.utc),
            ),
            (None, mock.AsyncMock(side_effect=httpx.ConnectError('boom')), None),
            (None, mock.AsyncMock(return_value=None), None),
            (
                datetime(2027, 1, 10, tzinfo=timezone.utc),
                mock.AsyncMock(return_value=datetime(2027, 1, 20, tzinfo=timezone.utc)),
                datetime(2027, 1, 10, tzinfo=timezone.utc),
            ),
        ],
        ids=['recorded', 'lookup_fails', 'session_not_listed', 'already_recorded_is_not_looked_up_again'],
    )
    async def test_load_access_token_records_a_missing_refresh_expiry_on_refresh(
        self,
        oauth_provider: SimpleOAuthProvider,
        monkeypatch: pytest.MonkeyPatch,
        preset: datetime | None,
        lookup: mock.AsyncMock,
        expected: datetime | None,
    ):
        # A session from before the date was stored gets it at its next refresh; a failing lookup never fails the
        # request. A session that already has the date never calls Connection for it again.
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.auth_login import TokenSet

        access_token, _rt, session = await oauth_provider._session_store.create(
            client_id='foo-client-id',
            user_email=None,
            kbc_access_token='kbc_at_stale',
            kbc_refresh_token='kbc_rt_stale',
            kbc_access_expires_at=datetime.now(timezone.utc),
        )
        if preset is not None:
            await oauth_provider._session_store.set_kbc_refresh_expires_at(session.id, preset)

        async def _fake_refresh_tokens(storage_api_url: str, *, refresh_token: str, transport=None):
            return TokenSet(access_token='kbc_at_fresh', refresh_token='kbc_rt_fresh', expires_at=time.time() + 3600)

        monkeypatch.setattr(oauth_module, 'refresh_tokens', _fake_refresh_tokens)
        monkeypatch.setattr(oauth_module, 'fetch_refresh_expiry', lookup)

        loaded = await oauth_provider.load_access_token(access_token)

        assert loaded is not None
        if preset is None:
            assert lookup.await_args.kwargs['access_token'] == 'kbc_at_fresh'
        else:
            lookup.assert_not_awaited()
        assert loaded.kbc_refresh_expires_at == expected
        stored = await oauth_provider._session_store.get_by_access_token(access_token)
        assert stored is not None
        assert stored.kbc_refresh_expires_at == expected

    @pytest.mark.asyncio
    async def test_with_the_notice_off_the_sessions_list_is_not_read(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        from keboola_mcp_server import oauth as oauth_module

        monkeypatch.setattr(oauth_provider, '_records_refresh_expiry', False)
        lookup = mock.AsyncMock()
        monkeypatch.setattr(oauth_module, 'fetch_refresh_expiry', lookup)

        assert await oauth_provider._record_refresh_expiry('session', 'kbc_at_new') is None
        lookup.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_load_access_token_without_a_refresh_does_not_look_up_the_refresh_expiry(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ):
        # The sessions list is audited by Connection: a live token whose date is still unknown must not trigger it on
        # the /mcp requests that need no refresh; only the hourly refresh looks it up.
        from keboola_mcp_server import oauth as oauth_module

        access_token, _rt, _session = await oauth_provider._session_store.create(
            client_id='foo-client-id',
            user_email=None,
            kbc_access_token='kbc_at_live',
            kbc_refresh_token='kbc_rt_live',
            kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
        )
        lookup = mock.AsyncMock(return_value=datetime(2027, 1, 20, tzinfo=timezone.utc))
        monkeypatch.setattr(oauth_module, 'fetch_refresh_expiry', lookup)

        for _ in range(3):
            loaded = await oauth_provider.load_access_token(access_token)
            assert loaded is not None
            assert loaded.kbc_refresh_expires_at is None

        lookup.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'error',
        [
            httpx.ConnectError('boom'),
            _status_error(HTTPStatus.INTERNAL_SERVER_ERROR),
        ],
    )
    async def test_load_access_token_tolerates_refresh_failure(
        self, oauth_provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch, error: httpx.HTTPError
    ):
        # A transient refresh failure (network, 5xx) must not break the current request nor end the
        # session -- the (soon-to-expire) credential already on the session may still work; the next
        # lookup retries the refresh.
        from keboola_mcp_server import oauth as oauth_module

        access_token, _rt, _session = await oauth_provider._session_store.create(
            client_id='foo-client-id',
            user_email=None,
            kbc_access_token='kbc_at_stale',
            kbc_refresh_token='kbc_rt_stale',
            kbc_access_expires_at=datetime.now(timezone.utc),
        )

        async def _failing_refresh_tokens(storage_api_url: str, *, refresh_token: str, transport=None):
            raise error

        monkeypatch.setattr(oauth_module, 'refresh_tokens', _failing_refresh_tokens)

        loaded = await oauth_provider.load_access_token(access_token)

        assert loaded is not None
        assert loaded.kbc_access_token == 'kbc_at_stale'  # unchanged, refresh failed but didn't raise

    @pytest.mark.asyncio
    @pytest.mark.parametrize('rotated_concurrently', [False, True])
    async def test_load_access_token_refresh_401_ends_session_unless_rotated_concurrently(
        self,
        oauth_provider: SimpleOAuthProvider,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        rotated_concurrently: bool,
    ):
        # Connection refusing the refresh token with a 401 is final (the session has a fixed lifetime):
        # the session is revoked so the client has to log in again. If another request rotated the
        # credentials in the meantime, that session is alive and must be used, not killed.
        from keboola_mcp_server import oauth as oauth_module

        access_token, _rt, session = await oauth_provider._session_store.create(
            client_id='foo-client-id',
            user_email=None,
            kbc_access_token='kbc_at_stale',
            kbc_refresh_token='kbc_rt_stale',
            kbc_access_expires_at=datetime.now(timezone.utc),
        )

        async def _refused_refresh_tokens(storage_api_url: str, *, refresh_token: str, transport=None):
            if rotated_concurrently:
                await oauth_provider._session_store.rotate_kbc_tokens(
                    session.id,
                    kbc_access_token='kbc_at_other',
                    kbc_refresh_token='kbc_rt_other',
                    kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
                )
            raise _status_error(HTTPStatus.UNAUTHORIZED)

        monkeypatch.setattr(oauth_module, 'refresh_tokens', _refused_refresh_tokens)

        with caplog.at_level(logging.WARNING):
            loaded = await oauth_provider.load_access_token(access_token)

        if rotated_concurrently:
            assert loaded is not None
            assert loaded.kbc_access_token == 'kbc_at_other'
            assert await oauth_provider._session_store.get_by_access_token(access_token) is not None
        else:
            assert loaded is None
            assert await oauth_provider._session_store.get_by_access_token(access_token) is None
            revoke_logs = [r for r in caplog.records if 'session revoked' in r.message]
            assert len(revoke_logs) == 1
            assert session.id in revoke_logs[0].message
            assert 'kbc_rt_stale' not in revoke_logs[0].message

    @pytest.mark.asyncio
    async def test_load_access_token_unknown_token_returns_none(self, oauth_provider: SimpleOAuthProvider) -> None:
        assert await oauth_provider.load_access_token('never-issued') is None

    @pytest.mark.asyncio
    async def test_revoke_token_invalidates_both_access_and_refresh_token(
        self, oauth_provider: SimpleOAuthProvider
    ) -> None:
        access_token, refresh_token, _session = await oauth_provider._session_store.create(
            client_id='foo-client-id',
            user_email=None,
            kbc_access_token='kbc_at_x',
            kbc_refresh_token='kbc_rt_x',
            kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
        )

        await oauth_provider.revoke_token(access_token)

        assert await oauth_provider.load_access_token(access_token) is None
        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
        assert await oauth_provider.load_refresh_token(client, refresh_token) is None

    @pytest.mark.asyncio
    async def test_revoke_token_unknown_token_is_a_noop(self, oauth_provider: SimpleOAuthProvider) -> None:
        await oauth_provider.revoke_token('never-issued')  # must not raise


class FakeRateLimitStore:
    """In-memory `RateLimitStore`: what the Postgres one does across replicas, for exercising the callers in isolation."""

    def __init__(self, *, fail: bool = False) -> None:
        self.counts: dict[str, int] = {}
        self.claims: dict[str, set[str]] = {}
        self.fail = fail
        self.closed = False

    async def hit(self, bucket: str, window_seconds: int) -> int:
        if self.fail:
            raise RuntimeError('database is down')
        self.counts[bucket] = self.counts.get(bucket, 0) + 1
        return self.counts[bucket]

    async def claim(self, prefix: str, key: str, window_seconds: int, max_keys: int) -> bool:
        if self.fail:
            raise RuntimeError('database is down')
        keys = self.claims.setdefault(prefix, set())
        if key in keys:
            return True
        if len(keys) >= max_keys:
            return False
        keys.add(key)
        return True

    async def close(self) -> None:
        self.closed = True


def _validate_transport(monkeypatch: pytest.MonkeyPatch) -> list[int]:
    """Connection answers 200 to every validate call; the list counts the calls that reached it."""
    from keboola_mcp_server import oauth as oauth_module

    calls: list[int] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(1)
        return httpx.Response(200, json={})

    monkeypatch.setattr(
        oauth_module, '_create_http_client', lambda **_kwargs: httpx.AsyncClient(transport=httpx.MockTransport(handler))
    )
    return calls


class TestSharedRateLimits:
    """AI-4005: the limits that must hold across every replica are counted in the shared store, and degrade to the
    per-process ones when it cannot answer."""

    @pytest.mark.asyncio
    async def test_validate_budget_is_shared_between_replicas_and_the_well_known_pair_is_exempt(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from keboola_mcp_server.oauth import ConnectionClientRegistry, _ClientRegistration

        calls = _validate_transport(monkeypatch)
        store = FakeRateLimitStore()
        replica_a = ConnectionClientRegistry(
            'https://connection.example', rate_limit_store=store, validate_fleet_limit=3
        )
        replica_b = ConnectionClientRegistry(
            'https://connection.example', rate_limit_store=store, validate_fleet_limit=3
        )

        results = [
            await replica_a.check_registration('x', 'https://one.example/cb'),
            await replica_a.check_registration('x', 'https://two.example/cb'),
            await replica_b.check_registration('x', 'https://three.example/cb'),
            await replica_b.check_registration('x', 'https://four.example/cb'),  # the fourth call of the fleet
        ]
        well_known = await replica_b.check_registration('claude-ai', 'https://claude.ai/api/mcp/auth_callback')

        assert results == [_ClientRegistration.REGISTERED] * 3 + [_ClientRegistration.ERROR]
        assert well_known is _ClientRegistration.REGISTERED  # exempt, as with the process limiter
        assert len(calls) == 4  # three distinct clients plus claude.ai; the fourth never reached Connection

    def test_the_fleet_budget_stays_under_connections_shared_ceiling(self) -> None:
        from keboola_mcp_server import oauth as oauth_module

        assert oauth_module._VALIDATE_FLEET_LIMIT_PER_MINUTE < oauth_module._CONNECTION_VALIDATE_LIMIT_PER_WINDOW

    @pytest.mark.asyncio
    async def test_validate_budget_falls_back_to_the_process_limiter_when_the_store_fails(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        from keboola_mcp_server.oauth import ConnectionClientRegistry, _ClientRegistration

        _validate_transport(monkeypatch)
        registry = ConnectionClientRegistry(
            'https://connection.example', validate_rate_limit=1, rate_limit_store=FakeRateLimitStore(fail=True)
        )

        first = await registry.check_registration('x', 'https://one.example/cb')
        second = await registry.check_registration('x', 'https://two.example/cb')

        assert (first, second) == (_ClientRegistration.REGISTERED, _ClientRegistration.ERROR)

    @pytest.mark.asyncio
    async def test_the_approval_cap_is_shared_between_replicas(self, monkeypatch: pytest.MonkeyPatch) -> None:
        """Two replicas with a cap of one: the second replica refuses a new client the first one has not seen, and still
        lets the client the first one sent to approval come back."""
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import _ClientRegistration

        async def not_registered(self, connection_client_id: str, redirect_uri: str):
            return _ClientRegistration.NOT_REGISTERED

        monkeypatch.setattr(oauth_module.ConnectionClientRegistry, 'check_registration', not_registered)
        store = FakeRateLimitStore()

        def replica() -> SimpleOAuthProvider:
            return SimpleOAuthProvider(
                storage_api_url='https://sapi',
                mcp_server_url='https://mcp',
                callback_endpoint='/callback',
                client_id='mcp-server-id',
                client_secret='mcp-server-secret',
                server_url='https://oauth',
                scope='scope',
                jwt_secret=JWT_KEY,
                session_store=FakeSessionStore(),
                dynamic_client_approval=True,
                approval_daily_limit=1,
                rate_limit_store=store,
                encryption_key=b'k' * 32,
            )

        async def outcome(provider: SimpleOAuthProvider, uri: str) -> str:
            client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='foo-client-id')
            params = AuthorizationParams(
                redirect_uri=AnyUrl(uri),
                redirect_uri_provided_explicitly=True,
                code_challenge='challenge',
                state='client-state',
                scopes=None,
            )
            url = urlparse(await provider.authorize(client, params))
            return 'approval' if url.path == '/oauth/authorize' else parse_qs(url.query)['error'][0]

        replica_a, replica_b = replica(), replica()

        assert await outcome(replica_a, 'https://one.example/cb') == 'approval'
        assert await outcome(replica_b, 'https://two.example/cb') == 'approval_limit_reached'
        assert await outcome(replica_b, 'https://one.example/cb') == 'approval'

    @pytest.mark.asyncio
    async def test_aclose_closes_the_store_and_the_middleware_needs_both_a_store_and_a_limit(self) -> None:
        store = FakeRateLimitStore()

        def provider(**extra: Any) -> SimpleOAuthProvider:
            return SimpleOAuthProvider(
                storage_api_url='https://sapi',
                mcp_server_url='https://mcp',
                callback_endpoint='/callback',
                client_id='mcp-server-id',
                client_secret='mcp-server-secret',
                server_url='https://oauth',
                scope='scope',
                jwt_secret=JWT_KEY,
                session_store=FakeSessionStore(),
                **extra,
            )

        assert provider().authorize_rate_limit_middleware() is None
        assert provider(rate_limit_store=store).authorize_rate_limit_middleware() is None  # no limit configured
        assert provider(authorize_rate_limit_per_ip=5).authorize_rate_limit_middleware() is None  # no store to count in
        configured = provider(rate_limit_store=store, authorize_rate_limit_per_ip=5)
        assert configured.authorize_rate_limit_middleware() is not None

        await configured.aclose()

        assert store.closed


@pytest.mark.parametrize(
    ('forwarded_for', 'hops', 'client', 'expected'),
    [
        ('1.1.1.1', 1, None, '1.1.1.1'),
        ('spoofed, 2.2.2.2', 1, ('9.9.9.9', 1), '2.2.2.2'),  # what the caller wrote before the proxy is never used
        ('a, 3.3.3.3, 4.4.4.4', 2, None, '3.3.3.3'),  # two trusted hops: the caller is the second entry from the end
        ('', 1, ('5.5.5.5', 1), '5.5.5.5'),  # no header: the connection's own peer
        ('1.1.1.1', 2, ('6.6.6.6', 1), '6.6.6.6'),  # fewer entries than hops: do not trust a header we cannot place
        ('not-an-address', 1, None, None),  # not pooled into a shared key
        ('', 1, None, None),
        (
            '2001:0db8:0:0:0:0:0:1',
            1,
            None,
            '2001:db8::/64',
        ),  # an IPv6 caller is its /64, so rotating inside it gains nothing
        ('2001:db8:0:0:aaaa:bbbb:cccc:dddd', 1, None, '2001:db8::/64'),
        ('::ffff:7.7.7.7', 1, None, '7.7.7.7'),  # an IPv4 caller reaching us over IPv6 is still that IPv4 address
    ],
)
def test_caller_address(forwarded_for: str, hops: int, client: tuple[str, int] | None, expected: str | None) -> None:
    from keboola_mcp_server.oauth import caller_address

    scope = {'type': 'http', 'headers': [(b'x-forwarded-for', forwarded_for.encode())] if forwarded_for else []}
    if client:
        scope['client'] = client

    assert caller_address(scope, hops) == expected


class TestAuthorizeRateLimitMiddleware:
    @staticmethod
    def _client(store: FakeRateLimitStore, limit: int = 2):
        from starlette.applications import Starlette
        from starlette.middleware import Middleware
        from starlette.responses import PlainTextResponse
        from starlette.routing import Route
        from starlette.testclient import TestClient

        from keboola_mcp_server.oauth import AuthorizeRateLimitMiddleware

        async def ok(request):
            return PlainTextResponse('ok')

        app = Starlette(
            routes=[Route('/authorize', ok), Route('/other', ok)],
            middleware=[Middleware(AuthorizeRateLimitMiddleware, store=store, limit_per_minute=limit, trusted_hops=1)],
        )
        return TestClient(app)

    def test_limits_one_address_and_keeps_the_others_apart(self) -> None:
        client = self._client(FakeRateLimitStore())

        statuses = [client.get('/authorize', headers={'X-Forwarded-For': '1.1.1.1'}).status_code for _ in range(3)]
        other = client.get('/authorize', headers={'X-Forwarded-For': '2.2.2.2'})
        limited = client.get('/authorize', headers={'X-Forwarded-For': '1.1.1.1'})

        assert statuses == [200, 200, 429]
        assert other.status_code == 200
        assert limited.status_code == 429
        assert limited.headers['retry-after'] == '60'
        assert limited.json()['error'] == 'temporarily_unavailable'

    def test_a_caller_cannot_dodge_the_limit_by_writing_the_header_itself(self) -> None:
        client = self._client(FakeRateLimitStore())

        statuses = [
            client.get('/authorize', headers={'X-Forwarded-For': f'spoof-{i}, 3.3.3.3'}).status_code for i in range(3)
        ]

        assert statuses == [200, 200, 429]  # the proxy-appended entry is the same every time

    def test_other_paths_are_not_counted(self) -> None:
        store = FakeRateLimitStore()
        client = self._client(store)

        assert [client.get('/other', headers={'X-Forwarded-For': '1.1.1.1'}).status_code for _ in range(5)] == [200] * 5
        assert store.counts == {}

    def test_a_caller_with_no_address_is_not_counted_instead_of_pooled(self) -> None:
        """No readable address (here: no header and a peer that is not an IP) must not mean one shared bucket that a single
        caller could fill for everybody else."""
        store = FakeRateLimitStore()
        client = self._client(store)

        assert [client.get('/authorize').status_code for _ in range(5)] == [200] * 5
        assert store.counts == {}

    def test_an_ipv6_caller_cannot_dodge_the_limit_by_rotating_inside_its_prefix(self) -> None:
        client = self._client(FakeRateLimitStore())

        statuses = [
            client.get('/authorize', headers={'X-Forwarded-For': f'2001:db8:0:0:{i:x}::1'}).status_code
            for i in range(3)
        ]

        assert statuses == [200, 200, 429]  # one /64, one counter

    def test_a_store_that_cannot_answer_lets_the_request_through(self) -> None:
        client = self._client(FakeRateLimitStore(fail=True))

        assert [client.get('/authorize', headers={'X-Forwarded-For': '1.1.1.1'}).status_code for _ in range(5)] == [
            200
        ] * 5


class TestAuthorizationServerMetadata:
    """The metadata documents advertise `none` first as a token endpoint auth method (AI-3797): this server's clients are
    public ones, and a client that picks its method from the document would otherwise register with a secret. They also
    advertise RFC 9207 issuer identification, and every authorization response to the client carries the same issuer
    (DMD-2468): ChatGPT uses its stable redirect URI only then, and compares the three values by exact string."""

    @pytest.fixture
    def provider(self) -> SimpleOAuthProvider:
        return SimpleOAuthProvider(
            storage_api_url='https://sapi',
            mcp_server_url='https://mcp.example',
            callback_endpoint='/oauth/callback',
            client_id='mcp-server-id',
            client_secret='mcp-server-secret',
            server_url='https://oauth.example',
            scope='scope',
            jwt_secret=JWT_KEY,
            session_store=FakeSessionStore(),
        )

    @pytest.fixture
    def client(self, provider: SimpleOAuthProvider):
        from starlette.applications import Starlette
        from starlette.testclient import TestClient

        return TestClient(Starlette(routes=provider.get_routes()))

    def test_public_clients_are_advertised_first(self, client) -> None:
        response = client.get('/.well-known/oauth-authorization-server')

        assert response.status_code == 200
        body = response.json()
        assert body['token_endpoint_auth_methods_supported'] == ['none', 'client_secret_post', 'client_secret_basic']
        assert int(response.headers['content-length']) == len(
            response.content
        )  # the patched body is what was announced
        assert body['code_challenge_methods_supported'] == ['S256']  # the rest of the document is untouched
        assert body['issuer'].rstrip('/') == 'https://mcp.example'
        assert body['authorization_response_iss_parameter_supported'] is True

    @staticmethod
    async def _consent_state(
        provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch, redirect_uri: str, registration: str
    ) -> str:
        """The state `authorize()` puts on the URL it sends the browser to (consent, or approval when not registered)."""
        from keboola_mcp_server.oauth import _ClientRegistration

        TestSimpleOAuthProvider._stub_client_registration(monkeypatch, _ClientRegistration[registration])
        params = AuthorizationParams(
            redirect_uri=AnyUrl(redirect_uri),
            redirect_uri_provided_explicitly=True,
            code_challenge='challenge',
            state='client-state',
            scopes=None,
        )
        client = _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='dcr-client-id')
        return parse_qs(urlparse(await provider.authorize(client, params)).query)['state'][0]

    @staticmethod
    async def _callback(provider: SimpleOAuthProvider, query: str):
        from starlette.requests import Request

        from keboola_mcp_server.config import Config, ServerRuntimeInfo
        from keboola_mcp_server.mcp import ServerState
        from keboola_mcp_server.server import CustomRoutes

        routes = CustomRoutes(
            server_state=ServerState(config=Config(), runtime_info=ServerRuntimeInfo(transport='streamable-http')),
            oauth_provider=provider,
        )
        return await routes.oauth_callback_handler(
            Request({'type': 'http', 'headers': [], 'query_string': query.encode()})
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'redirect_uri',
        [
            'https://claude.ai/api/mcp/auth_callback',
            'https://chatgpt.com/connector_platform_oauth_redirect',
            'https://www.cursor.com/agents/mcp/oauth/callback',
        ],
    )
    @pytest.mark.parametrize(
        ('response_kind', 'expected_params'),
        [
            ('success', {'code', 'state', 'code_challenge', 'iss'}),
            # the user clicked Deny on Connection's consent screen
            ('access_denied', {'error', 'state', 'iss'}),
        ],
    )
    async def test_every_authorization_response_carries_the_advertised_issuer(
        self,
        provider: SimpleOAuthProvider,
        client,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        redirect_uri: str,
        response_kind: str,
        expected_params: set[str],
    ) -> None:
        from keboola_mcp_server import oauth as oauth_module

        state = await self._consent_state(provider, monkeypatch, redirect_uri, 'REGISTERED')
        if response_kind == 'success':
            token_response = {'access_token': 'league-at', 'refresh_token': 'league-rt', 'expires_in': 3600}
            transport = httpx.MockTransport(lambda _rq: httpx.Response(200, json=token_response))
            monkeypatch.setattr(
                oauth_module, '_create_http_client', lambda **_kw: httpx.AsyncClient(transport=transport)
            )
            query = f'code=connection-code&state={state}'
        else:
            query = f'error=access_denied&error_description=The+user+denied+the+request&state={state}'

        monkeypatch.setattr(oauth_module, '_OAUTH_LOG_ALL', False)  # the gated _log_debug may log the tokens
        with caplog.at_level(logging.DEBUG, logger='keboola_mcp_server.oauth'):
            response = await self._callback(provider, query)

        assert response.status_code == 302
        location = urlparse(response.headers['location'])
        assert f'{location.scheme}://{location.netloc}{location.path}' == redirect_uri
        response_params = parse_qs(location.query)
        assert set(response_params) == expected_params
        assert response_params['state'] == ['client-state']
        if response_kind == 'access_denied':
            assert response_params['error'] == ['access_denied']
        else:
            # the code carries the Connection tokens, readable without the key
            code = response_params['code'][0]
            assert code not in caplog.text
            assert 'league-at' not in caplog.text
            assert 'league-rt' not in caplog.text
            # /token must accept what the callback issues (it refuses a JWT with a 'state' key)
            dcr_client = OAuthClientInformationFull(client_id='dcr-client-id', redirect_uris=[AnyUrl(redirect_uri)])
            loaded = await provider.load_authorization_code(dcr_client, code)
            assert loaded is not None
            assert str(loaded.redirect_uri) == redirect_uri
            assert loaded.code_challenge == 'challenge'

        issuer = response_params['iss'][0]
        assert issuer == provider.issuer
        assert client.get('/.well-known/oauth-authorization-server').json()['issuer'] == issuer
        assert client.get('/.well-known/oauth-protected-resource').json()['authorization_servers'] == [issuer]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('redirect_uri', 'registration', 'state_change'),
        [
            # not approved by anyone yet: sending the browser there would be an open redirect (authorize no longer
            # issues a pending state for this URI, but one signed earlier is still live)
            ('https://claude.ai/api/mcp/auth_callback', 'REGISTERED', 'pending'),
            # approved, but possibly by the very user who wants the redirect
            ('https://attacker.example/cb', 'REGISTERED', None),
            ('https://claude.ai/api/mcp/auth_callback', 'REGISTERED', 'expired'),
            ('https://claude.ai/api/mcp/auth_callback', 'REGISTERED', 'forged'),
            ('https://claude.ai/api/mcp/auth_callback', 'REGISTERED', 'garbage'),
            # a JWT signed with the same secret that is not a state; it would crash on the missing 'state' key
            ('https://claude.ai/api/mcp/auth_callback', 'REGISTERED', 'authorization_code'),
        ],
    )
    async def test_a_denial_is_relayed_only_for_a_live_flow_of_a_pre_registered_client(
        self,
        provider: SimpleOAuthProvider,
        monkeypatch: pytest.MonkeyPatch,
        redirect_uri: str,
        registration: str,
        state_change: str | None,
    ) -> None:
        """Anyone can mint a state and send the denial themselves, so the relay is a redirect anyone can trigger: it must
        stay limited to the redirect_uris Keboola vouches for. Every other denial keeps the generic page."""
        provider._dynamic_client_approval = True
        state = await self._consent_state(provider, monkeypatch, redirect_uri, registration)
        state = self._change_state(provider, state, state_change, redirect_uri)

        assert provider.access_denied_redirect(state) is None
        response = await self._callback(provider, f'error=access_denied&state={state}')
        assert response.status_code == 400
        assert response.headers['content-type'].startswith('text/html')
        assert 'location' not in response.headers

    @staticmethod
    def _authorization_code(provider: SimpleOAuthProvider, redirect_uri: str) -> str:
        """An MCP authorization code as far as it matters here: signed with the state's secret, with a live `expires_at`,
        the client's `redirect_uri` and the Connection tokens, but no `state`. The client sees it, so it can send it
        back."""
        return provider._encode(
            {
                'code': 'mcp_code',
                'client_id': 'dcr-client-id',
                'redirect_uri': redirect_uri,
                'redirect_uri_provided_explicitly': True,
                'expires_at': int(time.time() + 5 * 60),
                'scopes': [],
                'code_challenge': 'challenge',
                'oauth_access_token': {'token': 'league-at'},
                'oauth_refresh_token': {'token': 'league-rt'},
            }
        )

    @classmethod
    def _change_state(cls, provider: SimpleOAuthProvider, state: str, change: str | None, redirect_uri: str) -> str:
        if change == 'pending':
            return provider._encode({**provider._decode(state), 'pending': True})
        if change == 'expired':
            return provider._encode({**provider._decode(state), 'expires_at': time.time() - 1})
        if change == 'forged':
            return provider._encode(provider._decode(state), key='another-key')
        if change == 'garbage':
            return 'not-a-jwt'
        if change == 'authorization_code':
            return cls._authorization_code(provider, redirect_uri)
        return state

    @pytest.mark.asyncio
    @pytest.mark.parametrize('state_change', ['expired', 'forged', 'garbage', 'authorization_code'])
    async def test_the_callback_refuses_what_is_not_a_live_consent_state_before_the_token_exchange(
        self,
        provider: SimpleOAuthProvider,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
        state_change: str,
    ) -> None:
        """The callback half of the state check the denial shares: each of these is a 400, the Connection code is
        never exchanged, and the refused JWT is not logged (a JWS payload, an authorization code's tokens included, is
        readable without the key)."""
        from keboola_mcp_server import oauth as oauth_module

        redirect_uri = 'https://claude.ai/api/mcp/auth_callback'
        state = await self._consent_state(provider, monkeypatch, redirect_uri, 'REGISTERED')
        state = self._change_state(provider, state, state_change, redirect_uri)
        exchanges = []
        transport = httpx.MockTransport(lambda rq: exchanges.append(rq) or httpx.Response(500))
        monkeypatch.setattr(oauth_module, '_create_http_client', lambda **_kw: httpx.AsyncClient(transport=transport))

        monkeypatch.setattr(oauth_module, '_OAUTH_LOG_ALL', False)

        with caplog.at_level(logging.DEBUG, logger='keboola_mcp_server.oauth'), pytest.raises(HTTPException) as excinfo:
            await self._callback(provider, f'code=connection-code&state={state}')

        assert excinfo.value.status_code == 400
        assert exchanges == []
        assert state not in caplog.text
        assert 'league-at' not in caplog.text
        assert 'league-rt' not in caplog.text

    def test_a_preflight_answer_is_left_alone(self, client) -> None:
        response = client.options(
            '/.well-known/oauth-authorization-server',
            headers={'Origin': 'https://app.example', 'Access-Control-Request-Method': 'GET'},
        )

        assert response.status_code == 200
        assert response.headers['access-control-allow-origin'] == '*'


class TestRouterFlows:
    """DMD-2481: a flow the global router sends here (`via=router` and the router's resource) is the router's one logical
    authorization server: `iss` is the router's issuer, and the code and tokens carry this stack's key, so the router
    routes them back here. Every other flow is unchanged."""

    ROUTER_URL = 'https://mcp-router.example.com'
    OWN_URL = 'https://mcp.eu-central-1.keboola.com'

    @pytest.fixture
    def provider(self) -> SimpleOAuthProvider:
        return self._provider(router=True)

    def _provider(self, *, router: bool, resource_binding: str = 'log') -> SimpleOAuthProvider:
        return SimpleOAuthProvider(
            storage_api_url='https://connection.eu-central-1.keboola.com',
            mcp_server_url=self.OWN_URL,
            callback_endpoint='/oauth/callback',
            client_id='mcp-server-id',
            client_secret='mcp-server-secret',
            server_url='https://connection.eu-central-1.keboola.com',
            scope='scope',
            jwt_secret=JWT_KEY,
            session_store=FakeSessionStore(),
            stack_key='kbc-eu-central-1' if router else None,
            router_url=self.ROUTER_URL if router else None,
            resource_binding=resource_binding,
        )

    def _login(
        self, provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch, authorize_query: dict[str, str]
    ) -> tuple[Any, dict[str, list[str]]]:
        """/authorize, the Connection callback and nothing more: returns the test client and the redirect to the AI
        client's redirect_uri (or the error page), parsed."""
        from starlette.applications import Starlette
        from starlette.testclient import TestClient

        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import _ClientRegistration

        TestSimpleOAuthProvider._stub_client_registration(monkeypatch, _ClientRegistration.REGISTERED)
        TestSimpleOAuthProvider._stub_exchanger(monkeypatch, {})
        monkeypatch.setattr(oauth_module, 'deployed_sa_token_path', lambda: '/tmp/sa-token')
        monkeypatch.setattr(oauth_module, 'introspect_token', mock.AsyncMock(side_effect=httpx.ConnectError('down')))
        from keboola_mcp_server.auth_login import TokenSet

        async def _refresh_tokens(storage_api_url: str, *, refresh_token: str, transport=None) -> TokenSet:
            return TokenSet(access_token='kbc_at_2', refresh_token='kbc_rt_2', expires_at=time.time() + 3600)

        monkeypatch.setattr(oauth_module, 'refresh_tokens', _refresh_tokens)
        league = httpx.MockTransport(
            lambda _rq: httpx.Response(200, json={'access_token': 'la', 'refresh_token': 'lr', 'expires_in': 3600})
        )
        monkeypatch.setattr(oauth_module, '_create_http_client', lambda **_kw: httpx.AsyncClient(transport=league))

        client = TestClient(Starlette(routes=provider.get_routes()), base_url=self.OWN_URL, follow_redirects=False)
        consent = client.get('/authorize', params=authorize_query)
        assert consent.status_code == 302, consent.text
        location = urlparse(consent.headers['location'])
        query = parse_qs(location.query)
        if 'error' in query:
            return client, query
        redirect = asyncio.run(provider.handle_oauth_callback('connection-code', query['state'][0]))
        return client, parse_qs(urlparse(redirect).query)

    @staticmethod
    def _authorize_query(*, via: str | None, resource: str) -> dict[str, str]:
        verifier = 'v' * 43
        challenge = base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).decode().rstrip('=')
        query = {
            'response_type': 'code',
            'client_id': 'chatgpt-dcr-id',
            'redirect_uri': 'https://chatgpt.com/connector_platform_oauth_redirect',
            'code_challenge': challenge,
            'code_challenge_method': 'S256',
            'state': 'client-state',
            'resource': resource,
        }
        return query | ({'via': via} if via else {})

    @pytest.mark.parametrize(
        ('via', 'resource', 'router_flow'),
        [
            ('router', 'https://mcp-router.example.com/mcp', True),
            ('router', 'https://MCP-Router.example.com:443/mcp/', True),
            # a direct connection, as every connector today
            (None, 'https://mcp.eu-central-1.keboola.com/mcp', False),
            # `via=router` without the router's resource is ignored
            ('router', 'https://mcp.eu-central-1.keboola.com/mcp', False),
            ('somebody-else', 'https://mcp.eu-central-1.keboola.com/', False),
        ],
    )
    def test_both_branches_through_token_refresh_and_revoke(
        self,
        provider: SimpleOAuthProvider,
        monkeypatch: pytest.MonkeyPatch,
        via: str | None,
        resource: str,
        router_flow: bool,
    ) -> None:
        client, response = self._login(provider, monkeypatch, self._authorize_query(via=via, resource=resource))

        assert response['state'] == ['client-state']
        assert response['iss'] == ([provider._router_issuer] if router_flow else [provider.issuer])
        code = response['code'][0]
        assert code.startswith('kbc-eu-central-1.') is router_flow

        token = client.post(
            '/token',
            data={
                'grant_type': 'authorization_code',
                'code': code,
                'client_id': 'chatgpt-dcr-id',
                'redirect_uri': 'https://chatgpt.com/connector_platform_oauth_redirect',
                'code_verifier': 'v' * 43,
                'resource': resource,
            },
        )
        assert token.status_code == 200, token.text
        tokens = token.json()
        for name in ('access_token', 'refresh_token'):
            assert tokens[name].startswith('kbc-eu-central-1.') is router_flow
        loaded = asyncio.run(provider.load_access_token(tokens['access_token']))
        assert loaded is not None
        assert loaded.resource == resource
        # DMD-2482: a router session gets the directory tool profile, whatever spelling of the router it stored
        assert loaded.directory_profile is router_flow

        refreshed = client.post(
            '/token',
            data={
                'grant_type': 'refresh_token',
                'refresh_token': tokens['refresh_token'],
                'client_id': 'chatgpt-dcr-id',
            },
        )
        assert refreshed.status_code == 200, refreshed.text
        new_tokens = refreshed.json()
        assert new_tokens['access_token'].startswith('kbc-eu-central-1.') is router_flow
        assert asyncio.run(provider.load_access_token(tokens['access_token'])) is None  # rotated

        revoked = client.post('/revoke', data={'token': new_tokens['access_token'], 'client_id': 'chatgpt-dcr-id'})
        assert revoked.status_code == 200
        assert asyncio.run(provider.load_access_token(new_tokens['access_token'])) is None

    @pytest.mark.parametrize(
        ('router_configured', 'via'),
        [
            # the router's resource needs `via=router` ...
            (True, None),
            # ... and a server that takes router flows at all
            (False, 'router'),
        ],
    )
    @pytest.mark.parametrize('mode', ['log', 'enforce'])
    def test_the_router_resource_outside_a_router_flow_is_a_foreign_resource(
        self, monkeypatch: pytest.MonkeyPatch, router_configured: bool, via: str | None, mode: str
    ) -> None:
        """Outside a router flow the router's resource is just another resource than this server: refused when the
        binding is enforced, logged and let through (as a normal, unprefixed flow) in the `log` mode."""
        provider = self._provider(router=router_configured, resource_binding=mode)

        _client, response = self._login(
            provider, monkeypatch, self._authorize_query(via=via, resource='https://mcp-router.example.com/mcp')
        )

        assert provider.resource_mismatches['authorize'] == 1
        if mode == 'enforce':
            assert response['error'] == ['invalid_target']
        else:
            assert response['iss'] == [provider.issuer]
            assert not response['code'][0].startswith('kbc-eu-central-1.')

    def test_router_tokens_work_at_mcp_only_while_the_router_is_configured(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        provider = self._provider(router=True, resource_binding='enforce')
        _client, response = self._login(
            provider, monkeypatch, self._authorize_query(via='router', resource='https://mcp-router.example.com/mcp')
        )
        code = asyncio.run(provider.load_authorization_code(mock.Mock(client_id='chatgpt-dcr-id'), response['code'][0]))
        assert code is not None and code.router
        tokens = asyncio.run(
            provider.exchange_authorization_code(
                _OAuthClientInformationFull(redirect_uris=[AnyHttpUrl('http://foo')], client_id='chatgpt-dcr-id'), code
            )
        )
        unprefixed = tokens.access_token.removeprefix('kbc-eu-central-1.')

        # a router token also reaches its session directly at the regional URL: same session, nothing gained
        assert asyncio.run(provider.load_access_token(unprefixed)) is not None
        # another stack's prefix is not stripped: no such token exists here
        assert asyncio.run(provider.load_access_token(f'kbc-us-east-1.{unprefixed}')) is None
        provider._router_resource_keys = frozenset()  # the router taken out of this stack's configuration
        assert asyncio.run(provider.load_access_token(tokens.access_token)) is None

    def test_router_and_regional_code_derive_the_same_issuer_from_one_url(self) -> None:
        from starlette.testclient import TestClient

        from keboola_mcp_server.router.app import create_router_app
        from keboola_mcp_server.router.settings import RouterSettings
        from keboola_mcp_server.router.stacks import parse_stacks

        router_settings = RouterSettings(router_url=self.ROUTER_URL, stacks=parse_stacks(None))
        with TestClient(create_router_app(router_settings), base_url=self.ROUTER_URL) as router:
            metadata = router.get('/.well-known/oauth-authorization-server').json()
            prm = router.get('/.well-known/oauth-protected-resource').json()

        provider = self._provider(router=True)
        assert provider._router_issuer == router_settings.issuer == metadata['issuer']
        assert prm['authorization_servers'] == [provider._router_issuer]
        assert provider.is_router_resource(prm['resource'])

    @pytest.mark.parametrize(
        ('stack_key', 'router_url'),
        [
            ('kbc-eu-central-1', None),
            (None, 'https://mcp-router.example.com'),
            ('eu.aws', 'https://mcp-router.example.com'),
        ],
    )
    def test_router_settings_come_together(self, stack_key: str | None, router_url: str | None) -> None:
        with pytest.raises(ValueError):
            SimpleOAuthProvider(
                storage_api_url='https://sapi',
                mcp_server_url=self.OWN_URL,
                callback_endpoint='/oauth/callback',
                client_id='mcp-server-id',
                client_secret='mcp-server-secret',
                server_url='https://oauth',
                scope='scope',
                session_store=FakeSessionStore(),
                stack_key=stack_key,
                router_url=router_url,
            )

    def test_a_router_flow_keeps_its_issuer_and_prefix_through_denial_and_approval(
        self, provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The other two ways a router flow comes back: a Deny relayed to the client, and the approval of a client
        Connection did not know yet (Flow B), which continues into consent with the same state."""
        from keboola_mcp_server import oauth as oauth_module
        from keboola_mcp_server.oauth import _ClientRegistration

        league = httpx.MockTransport(
            lambda _rq: httpx.Response(200, json={'access_token': 'la', 'refresh_token': 'lr', 'expires_in': 3600})
        )
        monkeypatch.setattr(oauth_module, '_create_http_client', lambda **_kw: httpx.AsyncClient(transport=league))
        query = self._authorize_query(via='router', resource='https://mcp-router.example.com/mcp')
        _client, consent = self._login_until_connection(provider, monkeypatch, query, 'REGISTERED')
        denial = urlparse(provider.access_denied_redirect(consent['state'][0]))
        assert parse_qs(denial.query)['iss'] == [provider._router_issuer]

        # Flow B needs a client Keboola did not pre-register: a missing pre-registered one is refused (DMD-2478)
        provider._dynamic_client_approval = True
        query = query | {'redirect_uri': 'https://my.tool/oauth/callback'}
        _client, approval = self._login_until_connection(provider, monkeypatch, query, 'NOT_REGISTERED')
        TestSimpleOAuthProvider._stub_client_registration(monkeypatch, _ClientRegistration.REGISTERED)
        consent_url = asyncio.run(provider.handle_oauth_callback(None, approval['state'][0]))
        redirect = asyncio.run(
            provider.handle_oauth_callback('connection-code', parse_qs(urlparse(consent_url).query)['state'][0])
        )
        response = parse_qs(urlparse(redirect).query)
        assert response['iss'] == [provider._router_issuer]
        assert response['code'][0].startswith('kbc-eu-central-1.')

    def test_a_router_state_finished_without_router_settings_is_refused(
        self, provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """A rollout or rollback within the lifetime of a state: a replica without router settings must not hand out a
        code that nobody can route."""
        from keboola_mcp_server import oauth as oauth_module

        league = httpx.MockTransport(
            lambda _rq: httpx.Response(200, json={'access_token': 'la', 'refresh_token': 'lr', 'expires_in': 3600})
        )
        monkeypatch.setattr(oauth_module, '_create_http_client', lambda **_kw: httpx.AsyncClient(transport=league))
        query = self._authorize_query(via='router', resource='https://mcp-router.example.com/mcp')
        _client, consent = self._login_until_connection(provider, monkeypatch, query, 'REGISTERED')
        other_replica = self._provider(router=False)

        with pytest.raises(HTTPException) as exc:
            asyncio.run(other_replica.handle_oauth_callback('connection-code', consent['state'][0]))
        assert exc.value.status_code == 400

    def test_via_router_in_a_form_body_counts_too(
        self, provider: SimpleOAuthProvider, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        query = self._authorize_query(via='router', resource='https://mcp-router.example.com/mcp')
        _client, consent = self._login_until_connection(provider, monkeypatch, query, 'REGISTERED', post=True)

        assert provider._decode(consent['state'][0])['router'] is True

    def _login_until_connection(
        self,
        provider: SimpleOAuthProvider,
        monkeypatch: pytest.MonkeyPatch,
        query: dict[str, str],
        registration: str,
        *,
        post: bool = False,
    ) -> tuple[Any, dict[str, list[str]]]:
        from starlette.applications import Starlette
        from starlette.testclient import TestClient

        from keboola_mcp_server.oauth import _ClientRegistration

        TestSimpleOAuthProvider._stub_client_registration(monkeypatch, _ClientRegistration[registration])
        client = TestClient(Starlette(routes=provider.get_routes()), base_url=self.OWN_URL, follow_redirects=False)
        answer = client.post('/authorize', data=query) if post else client.get('/authorize', params=query)
        assert answer.status_code == 302, answer.text
        return client, parse_qs(urlparse(answer.headers['location']).query)

    @pytest.mark.parametrize(('client_id', 'revoked'), [('chatgpt-dcr-id', True), ('another-client', False)])
    def test_revoke_takes_a_public_client_and_only_its_own_tokens(
        self, monkeypatch: pytest.MonkeyPatch, client_id: str, revoked: bool
    ) -> None:
        """RFC 7009 from a public client: no `client_secret` at all, which the SDK's own handler refuses."""
        provider = self._provider(router=True)
        client, response = self._login(
            provider, monkeypatch, self._authorize_query(via='router', resource='https://mcp-router.example.com/mcp')
        )
        tokens = client.post(
            '/token',
            data={
                'grant_type': 'authorization_code',
                'code': response['code'][0],
                'client_id': 'chatgpt-dcr-id',
                'redirect_uri': 'https://chatgpt.com/connector_platform_oauth_redirect',
                'code_verifier': 'v' * 43,
            },
        ).json()

        answer = client.post('/revoke', data={'token': tokens['refresh_token'], 'client_id': client_id})

        assert answer.status_code == 200
        assert (asyncio.run(provider.load_access_token(tokens['access_token'])) is None) is revoked

    @pytest.mark.parametrize(
        ('minting_stack', 'redeeming_stack', 'expected_status'),
        [
            ('kbc-eu-central-1', 'kbc-eu-central-1', 200),
            # signed with the very same jwt_secret, still refused: the claim names another stack
            ('kbc-eu-central-1', 'kbc-us-east-1', 401),
            # a code minted before the stack had a key
            (None, 'kbc-eu-central-1', 401),
            # a server without a stack key refuses a code that has a claim, and takes its own codes as before
            ('kbc-eu-central-1', None, 401),
            (None, None, 200),
        ],
    )
    def test_a_code_minted_by_another_stack_is_refused_at_token(
        self,
        monkeypatch: pytest.MonkeyPatch,
        minting_stack: str | None,
        redeeming_stack: str | None,
        expected_status: int,
    ) -> None:
        from starlette.applications import Starlette
        from starlette.testclient import TestClient

        def provider(stack_key: str | None) -> SimpleOAuthProvider:
            return SimpleOAuthProvider(
                storage_api_url='https://connection.eu-central-1.keboola.com',
                mcp_server_url=self.OWN_URL,
                callback_endpoint='/oauth/callback',
                client_id='mcp-server-id',
                client_secret='mcp-server-secret',
                server_url='https://connection.eu-central-1.keboola.com',
                scope='scope',
                jwt_secret=JWT_KEY,  # the same secret on both
                session_store=FakeSessionStore(),
                stack_key=stack_key,
                router_url=self.ROUTER_URL if stack_key else None,
            )

        minting = provider(minting_stack)
        _client, response = self._login(
            minting, monkeypatch, self._authorize_query(via='router' if minting_stack else None, resource=self.OWN_URL)
        )
        code = response['code'][0].removeprefix(f'{minting_stack}.')
        redeeming = provider(redeeming_stack)
        client = TestClient(Starlette(routes=redeeming.get_routes()), base_url=self.OWN_URL)

        answer = client.post(
            '/token',
            data={
                'grant_type': 'authorization_code',
                'code': f'{redeeming_stack}.{code}' if redeeming_stack else code,
                'client_id': 'chatgpt-dcr-id',
                'redirect_uri': 'https://chatgpt.com/connector_platform_oauth_redirect',
                'code_verifier': 'v' * 43,
            },
        )

        assert answer.status_code == expected_status, answer.text
        if expected_status != 200:
            assert answer.json()['error'] == 'invalid_grant'
