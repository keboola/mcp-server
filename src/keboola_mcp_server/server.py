"""MCP server implementation for Keboola Connection."""

import dataclasses
import logging
import os
from collections.abc import AsyncIterator, Callable
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from datetime import datetime, timedelta, timezone
from typing import Literal, cast
from urllib.parse import urlparse

from fastmcp import FastMCP
from pydantic import AliasChoices, BaseModel, Field
from starlette.applications import Starlette
from starlette.exceptions import HTTPException
from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse, RedirectResponse, Response

from keboola_mcp_server.authorization import ToolAuthorizationMiddleware, ToolDeferralMiddleware
from keboola_mcp_server.config import (
    Config,
    ServerRuntimeInfo,
    Transport,
    get_env_storage_api_url,
    resolve_mcp_server_url,
)
from keboola_mcp_server.elicitation import UrlElicitationMiddleware
from keboola_mcp_server.errors import SanitizedLoggingMiddleware, ValidationErrorMiddleware
from keboola_mcp_server.mcp import (
    DEFAULT_SESSION_EXPIRY_WARNING_DAYS,
    DirectoryProfileMiddleware,
    KeboolaMcpServer,
    ServerState,
    SessionExpiryNoticeMiddleware,
    SessionStateMiddleware,
    ToolsFilteringMiddleware,
)
from keboola_mcp_server.multiproject import MultiProjectMiddleware
from keboola_mcp_server.oauth import SimpleOAuthProvider, UntrustedAuthorizeRedirectMiddleware
from keboola_mcp_server.preview import preview_config_diff
from keboola_mcp_server.prompts.add_prompts import add_keboola_prompts
from keboola_mcp_server.session_store.crypto import resolve_encryption_key
from keboola_mcp_server.session_store.kai_scope import PostgresKaiScopeStore
from keboola_mcp_server.session_store.rate_limit import PostgresRateLimitStore
from keboola_mcp_server.session_store.repository import PostgresSessionStore
from keboola_mcp_server.tools.components.tools import add_component_tools
from keboola_mcp_server.tools.data_apps import add_data_app_tools
from keboola_mcp_server.tools.doc import add_doc_tools
from keboola_mcp_server.tools.flow.tools import add_flow_tools
from keboola_mcp_server.tools.jobs import add_job_tools
from keboola_mcp_server.tools.merge_requests.tools import add_merge_request_tools
from keboola_mcp_server.tools.oauth import add_oauth_tools
from keboola_mcp_server.tools.project import add_project_tools
from keboola_mcp_server.tools.search import add_search_tools
from keboola_mcp_server.tools.semantic import add_semantic_tools
from keboola_mcp_server.tools.sql import add_sql_tools
from keboola_mcp_server.tools.storage import add_storage_tools
from keboola_mcp_server.tools.streams import add_stream_tools

LOG = logging.getLogger(__name__)


class StatusApiResp(BaseModel):
    status: str


class ServiceInfoApiResp(BaseModel):
    app_name: str = Field(
        default='KeboolaMcpServer',
        validation_alias=AliasChoices('appName', 'app_name', 'app-name'),
        serialization_alias='appName',
    )
    app_version: str = Field(
        validation_alias=AliasChoices('appVersion', 'app_version', 'app-version'), serialization_alias='appVersion'
    )
    server_version: str = Field(
        validation_alias=AliasChoices('serverVersion', 'server_version', 'server-version'),
        serialization_alias='serverVersion',
    )
    mcp_library_version: str = Field(
        validation_alias=AliasChoices('mcpLibraryVersion', 'mcp_library_version', 'mcp-library-version'),
        serialization_alias='mcpLibraryVersion',
    )
    fastmcp_library_version: str = Field(
        validation_alias=AliasChoices('fastmcpLibraryVersion', 'fastmcp_library_version', 'fastmcp-library-version'),
        serialization_alias='fastmcpLibraryVersion',
    )
    server_transport: Transport | None = Field(
        validation_alias=AliasChoices('serverTransport', 'server_transport', 'server-transport'),
        serialization_alias='serverTransport',
        default=None,
    )
    server_id: str = Field(
        validation_alias=AliasChoices('serverId', 'server_id', 'server-id'),
        serialization_alias='serverId',
    )


def _parse_positive_int(name: str, value: str | None) -> int | None:
    """A deployment setting that must be a positive integer, None when unset. A bad value stops startup rather than
    silently falling back to a limit nobody chose."""
    if value is None or value == '':
        return None
    try:
        number = int(value)
    except ValueError:
        number = 0
    if number < 1:
        raise ValueError(f'{name} must be a positive integer, got {value!r}')
    return number


def create_keboola_lifespan(
    server_state: ServerState,
    oauth_provider: SimpleOAuthProvider | None = None,
) -> Callable[[FastMCP[ServerState]], AbstractAsyncContextManager[ServerState]]:
    @asynccontextmanager
    async def keboola_lifespan(server: FastMCP) -> AsyncIterator[ServerState]:
        """
        Manage Keboola server lifecycle

        This method is called when the server starts, initializes the server state and returns it within a
        context manager. The lifespan state is accessible across the whole server as well as within the tools as
        `context.life_span`. When the server shuts down, it cleans up the server state.

        :param server: FastMCP server instance

        Usage:
        def tool(ctx: Context):
            ... = ctx.request_context.life_span.config # ctx.life_span is type of ServerState

        Ideas:
        - it could handle OAuth token, client access, Redis database connection for storing sessions, access
        to the Relational DB, etc.
        """
        try:
            yield server_state
        finally:
            await server_state.aclose()
            if oauth_provider is not None:
                await oauth_provider.aclose()

    return keboola_lifespan


class CustomRoutes:
    """Routes which are not part of the MCP protocol."""

    def __init__(self, server_state: ServerState, oauth_provider: SimpleOAuthProvider | None = None) -> None:
        self.server_state = server_state
        self.oauth_provider = oauth_provider

    async def get_status(self, _rq: Request) -> Response:
        """Checks the service is up and running."""
        resp = StatusApiResp(status='ok')
        return JSONResponse(resp.model_dump(by_alias=True))

    async def get_info(self, _rq: Request) -> Response:
        """Returns basic information about the service."""
        resp = ServiceInfoApiResp(
            app_version=self.server_state.runtime_info.app_version,
            server_version=self.server_state.runtime_info.server_version,
            mcp_library_version=self.server_state.runtime_info.mcp_library_version,
            fastmcp_library_version=self.server_state.runtime_info.fastmcp_library_version,
            server_transport=self.server_state.runtime_info.transport,
            server_id=self.server_state.runtime_info.server_id,
        )
        return JSONResponse(resp.model_dump(by_alias=True))

    async def oauth_callback_handler(self, request: Request) -> Response:
        """Handle the OAuth callback from Connection -- and this server's own same-origin error
        redirects from `SimpleOAuthProvider.authorize()`'s fail-closed branch (see its docstring):
        redirecting an error to the *caller-supplied* redirect_uri would be an open redirect now
        that it's no longer host-restricted, so that branch redirects here (this server's own
        origin) with `error`/`error_description` instead of `code`/`state`. The AI assistant that
        started this attempt gets no callback at all in that case and must time out and retry --
        same shape as a Deny on Connection's approval screen. A Deny on its consent screen does reach
        the client, see `SimpleOAuthProvider.access_denied_redirect`.
        """
        error = request.query_params.get('error')
        # Connection denied the authorization: tell the client, when the state proves it is a pre-registered one.
        if (
            error == 'access_denied'
            and self.oauth_provider
            and (state := request.query_params.get('state'))
            and (redirect_uri := self.oauth_provider.access_denied_redirect(state))
        ):
            LOG.info(
                f'Relaying access_denied to a pre-registered client: {urlparse(redirect_uri)._replace(query="").geturl()}'
            )
            return RedirectResponse(status_code=302, url=redirect_uri)
        if error:
            # strip control/bidi chars so a crafted query param can't forge log lines
            safe_error = ''.join(ch for ch in error if ch.isprintable())[:200]
            LOG.warning(f'OAuth authorize failed before reaching Connection: {safe_error}')
            # A human, not the MCP client, is looking at this response: the browser lands here
            # because SimpleOAuthProvider.authorize()'s fail-closed branch redirects its own
            # errors to this server's own origin instead of the caller's redirect_uri (see this
            # handler's docstring) -- the AI assistant that started the attempt gets no callback
            # at all and just times out. A bare JSON body reads as a broken page to that person;
            # a short HTML message tells them what happened and that retrying is the right move
            # (Devin review finding, AI-2883).
            #
            # `error_description` is deliberately NEVER rendered here, escaped or not: it's a
            # caller-controlled query param, and this is this server's own trusted origin. Anyone
            # can link `/oauth/callback?error=x&error_description=<arbitrary text>` and have that
            # text shown under a "Keboola login temporarily unavailable" heading here -- content
            # spoofing, not XSS (HTML-escaping alone doesn't stop that) (Vojtěch Biberle + Devin
            # review, AI-2883). `authorize()`'s own error branches only ever emit fixed
            # error_description strings, so a single fixed message loses nothing legitimate.
            #
            # A Deny on Connection's consent screen that is not relayed to the client (see above) lands
            # here too (error=access_denied); that is not an outage, so it gets its own fixed message.
            # Still never anything derived from the query string.
            if error == 'access_denied':
                title = message = 'Authorization was denied. You can close this window.'
            elif error == 'unregistered_client':
                title = message = (
                    'This application is not registered with Keboola. Ask your Keboola administrator to register it.'
                )
            elif error == 'pre_registered_client_missing':
                # No Keboola administrator can fix this one: the row comes from a Connection release.
                title = message = (
                    'This Keboola stack is not ready for this application yet. Please contact Keboola support.'
                )
            elif error == 'invalid_target':
                title = message = (
                    'The application asked for access to another server than this Keboola MCP server. '
                    'Check the MCP server URL configured in the application.'
                )
            elif error == 'approval_limit_reached':
                # The shared counter uses fixed UTC-day windows (see PostgresRateLimitStore.claim), so the budget
                # resets at the next 00:00 UTC. The page computes it itself, nothing comes from the query string.
                # ponytail: the process-local fallback (Postgres down) is a rolling window, so this can be off then.
                reset = (datetime.now(timezone.utc) + timedelta(days=1)).replace(
                    hour=0, minute=0, second=0, microsecond=0
                )
                title = 'Too many new applications today'
                message = (
                    'Too many new applications were registered with Keboola today. '
                    f'Please try again after {reset:%Y-%m-%d %H:%M} UTC.'
                )
            else:
                title = 'Keboola login temporarily unavailable'
                message = 'Keboola login temporarily unavailable. Please close this window and try connecting again.'
            return HTMLResponse(
                status_code=400,
                content=(
                    f'<!doctype html><html><head><meta charset="utf-8"><title>{title}</title></head><body>'
                    f'<p>{message}</p></body></html>'
                ),
            )

        code = request.query_params.get('code')
        state = request.query_params.get('state')

        # `code` may legitimately be absent right after a new client was approved on Connection
        # (the approval no longer issues one, AI-3995); handle_oauth_callback() enforces it for
        # every other state.
        if not state:
            raise HTTPException(400, 'Missing code or state parameter')

        try:
            assert self.oauth_provider  # this must have been set if we are handling OAuth callbacks
            redirect_uri = await self.oauth_provider.handle_oauth_callback(code, state)
            return RedirectResponse(status_code=302, url=redirect_uri)
        except HTTPException:
            raise
        except Exception as e:
            LOG.exception('Failed to handle OAuth callback')
            return JSONResponse(status_code=500, content={'message': f'Unexpected error: {e}'})

    def add_to_mcp(self, mcp: FastMCP) -> None:
        """Add custom routes to an MCP server.

        :param mcp: MCP server instance.
        """
        mcp.custom_route('/', methods=['GET'])(self.get_info)
        mcp.custom_route('/health-check', methods=['GET'])(self.get_status)
        mcp.custom_route('/preview/configuration', methods=['POST'])(preview_config_diff)
        if self.oauth_provider:
            mcp.custom_route('/oauth/callback', methods=['GET'])(self.oauth_callback_handler)

    def add_to_starlette(self, app: Starlette) -> None:
        """Add custom routes to a Starlette app.

        :param app: Starlette app instance.
        """
        app.state.server_state = self.server_state
        app.add_route('/', self.get_info, methods=['GET'])
        app.add_route('/health-check', self.get_status, methods=['GET'])
        app.add_route('/preview/configuration', preview_config_diff, methods=['POST'])
        if self.oauth_provider:
            app.add_route('/oauth/callback', self.oauth_callback_handler, methods=['GET'])
            for route in self.oauth_provider.get_routes():
                app.add_route(route.path, route.endpoint, methods=route.methods)
            # The provider's own get_middleware() only wraps the mounted /mcp app; these root-level
            # OAuth routes (incl. /authorize) live on the outer app and need the guard there too.
            app.add_middleware(
                UntrustedAuthorizeRedirectMiddleware, trusted_origins=self.oauth_provider.trusted_redirect_origins
            )
            if rate_limit := self.oauth_provider.authorize_rate_limit_middleware():
                app.add_middleware(rate_limit.cls, **rate_limit.kwargs)


def _resource_binding_mode(raw: str | None) -> Literal['log', 'enforce']:
    """`KBC_OAUTH_RESOURCE_BINDING`: `log` when unset; the provider refuses anything but `log` or `enforce`."""
    return cast(Literal['log', 'enforce'], (raw or 'log').strip().lower())


def _session_expiry_warning_days(raw: str | None) -> int:
    """`KBC_OAUTH_SESSION_EXPIRY_WARNING_DAYS`: the default when unset, 0 for no notice; anything else that is not a
    non-negative integer fails the start instead of silently turning the notice off."""
    if raw is None or not raw.strip():
        return DEFAULT_SESSION_EXPIRY_WARNING_DAYS
    try:
        days = int(raw.strip())
    except ValueError:
        days = -1
    if days < 0:
        raise ValueError(f'KBC_OAUTH_SESSION_EXPIRY_WARNING_DAYS must be a non-negative integer, got {raw!r}.')
    return days


def _switch(name: str, raw: str | None) -> bool:
    """A deployment switch: on for "true", "1" or "yes". Anything else leaves it off; a value which is none of those
    nor "false", "0" or "no" is logged.

    :param name: The environment variable, for the log.
    """
    value = (raw or '').strip().lower()
    if value in ('true', '1', 'yes'):
        return True
    if value not in ('', 'false', '0', 'no'):
        LOG.warning(f'{name} is not "true" or "false": {raw!r}. It stays off.')
    return False


def create_server(
    config: Config,
    *,
    runtime_info: ServerRuntimeInfo,
    custom_routes_handling: Literal['add', 'return'] | None = 'add',
) -> FastMCP | tuple[FastMCP, CustomRoutes]:
    """Create and configure the MCP server.

    :param config: Server configuration.
    :param runtime_info: Server runtime information holding the server versions, transport, etc.
    :param custom_routes_handling: Add custom routes (health check etc.) to the server. If 'add',
        the routes are added to the MCP server instance. If 'return', the routes are returned as a CustomRoutes
        instance. If None, no custom routes are added. The 'return' mode is a workaround for the 'http-compat'
        mode, where we need to add the custom routes to the parent app.
    :return: Configured FastMCP server instance.
    """
    config = config.replace_by(os.environ)

    hostname_suffix = os.environ.get('HOSTNAME_SUFFIX')
    # This is where the server's own stack is resolved, once: the '--api-url' CLI parameter (already
    # in `config`) wins over the environment. The resulting `config.storage_api_url` is the single
    # value that every "is this my stack?" check uses afterwards — the per-request Storage API URL
    # pinning and the Kubernetes ServiceAccount step-up alike (`ServerState.own_stack_storage_api_url`).
    if not config.storage_api_url and (env_storage_api_url := get_env_storage_api_url()):
        config = dataclasses.replace(config, storage_api_url=env_storage_api_url)

    if config.oauth_client_id and config.oauth_client_secret:
        # fall back to HOSTNAME_SUFFIX if no URLs are specified for the OAUth server or the MCP server itself
        if not config.oauth_server_url and hostname_suffix:
            config = dataclasses.replace(config, oauth_server_url=f'https://connection.{hostname_suffix}')
        if not config.mcp_server_url and (mcp_server_url := resolve_mcp_server_url(config)):
            config = dataclasses.replace(config, mcp_server_url=mcp_server_url)
        if not config.oauth_scope:
            config = dataclasses.replace(config, oauth_scope='email')

        # OAuth sessions (the real Keboola access/refresh tokens) live in Postgres, not in a
        # self-contained JWT (oauth_session_persistence RFC) -- revocation and server-managed
        # refresh both need a durable, deletable row. No silent in-memory fallback for this
        # production auth path: refuse to start rather than accept OAuth logins nothing can revoke.
        if not config.postgres_dsn:
            raise RuntimeError(
                'OAuth is configured (oauth_client_id/oauth_client_secret) but no Postgres DSN is set. '
                'Set MCP_DB_URL (or KBC_POSTGRES_DSN) so OAuth sessions can be stored.'
            )
        # Without an explicit key, resolve_encryption_key() falls back to a process-local one --
        # fine for local dev/tests, but in production it would silently make persisted sessions
        # undecryptable after every restart (same "refuse to start" reasoning as the DSN check above).
        if not config.session_encryption_key:
            raise RuntimeError(
                'OAuth is configured (oauth_client_id/oauth_client_secret) but no session encryption key is '
                'set. Set KBC_SESSION_ENCRYPTION_KEY so persisted OAuth sessions survive a process restart.'
            )
        encryption_key = resolve_encryption_key(config.session_encryption_key)
        session_store = PostgresSessionStore(config.postgres_dsn, encryption_key=encryption_key)

        oauth_provider = SimpleOAuthProvider(
            record_refresh_expiry=_session_expiry_warning_days(config.oauth_session_expiry_warning_days) > 0,
            storage_api_url=config.storage_api_url,
            client_id=config.oauth_client_id,
            client_secret=config.oauth_client_secret,
            server_url=config.oauth_server_url,
            scope=config.oauth_scope,
            # This URL must be reachable from the internet.
            mcp_server_url=config.mcp_server_url,
            # The path corresponds to oauth_callback_handler() set up below.
            callback_endpoint='/oauth/callback',
            jwt_secret=config.jwt_secret,
            session_store=session_store,
            validate_rate_limit=_parse_positive_int('oauth_validate_rate_limit', config.oauth_validate_rate_limit),
            dynamic_client_approval=config.oauth_dynamic_client_approval is True,
            approval_daily_limit=_parse_positive_int(
                'oauth_dynamic_client_approval_daily_limit', config.oauth_dynamic_client_approval_daily_limit
            ),
            # Counters shared by every replica (AI-4005), in the same Postgres as the sessions.
            rate_limit_store=PostgresRateLimitStore(config.postgres_dsn),
            validate_fleet_limit=_parse_positive_int(
                'oauth_validate_fleet_rate_limit', config.oauth_validate_fleet_rate_limit
            ),
            authorize_rate_limit_per_ip=_parse_positive_int(
                'oauth_authorize_rate_limit_per_ip', config.oauth_authorize_rate_limit_per_ip
            ),
            trusted_proxy_hops=_parse_positive_int('oauth_trusted_proxy_hops', config.oauth_trusted_proxy_hops) or 1,
            encryption_key=encryption_key,
            resource_binding=_resource_binding_mode(config.oauth_resource_binding),
            stack_key=config.stack_key,
            router_url=config.router_url,
        )
    else:
        oauth_provider = None
        session_store = None

    # Kai session-scope persistence (pat_token_support/RFC.md, increment 6) needs only a Postgres
    # DSN -- unlike OAuth sessions it stores no credential material, so no encryption key or
    # oauth_client_id/secret is required. Independent of whether OAuth is configured above.
    kai_scope_store = PostgresKaiScopeStore(config.postgres_dsn) if config.postgres_dsn else None

    # Initialize FastMCP server with system lifespan
    LOG.info(f'Creating server with config: {config}')
    server_state = ServerState(
        config=config,
        runtime_info=runtime_info,
        session_store=session_store,
        kai_scope_store=kai_scope_store,
        scope_enforcement=_switch('KBC_SCOPE_ENFORCEMENT', config.scope_enforcement),
        assertion_enabled=_switch('KEBOOLA_MCP_ASSERTION_ENABLED', config.keboola_mcp_assertion_enabled),
    )
    mcp = KeboolaMcpServer(
        name='Keboola MCP Server',
        instructions=(
            'This server supports multi-project mode for stack-wide Keboola programmatic tokens '
            '(kbc_at_/kbc_pat_). A session may already be pre-scoped -- e.g. the user chose specific '
            'projects at `login` time, or the token can only reach one project -- in which case data '
            'tools work immediately with no further action needed. Do NOT call "get_accessible_projects" '
            'or "set_project_scope" preemptively "just in case": just call the data tool you actually '
            'need. Only if a data tool call fails with an error asking you to confirm a project scope '
            '(this happens when the session truly has none yet): call "get_accessible_projects", show '
            'the user their projects, and ASK whether to work across ALL of them or a subset. Do not '
            'decide for them. Then call "set_project_scope" with their answer (no arguments = all '
            'projects, or the chosen project ids, optionally read_only=true). Both tools return a '
            '"scope_token" -- the server does not remember the scope between calls, so resend that value '
            'as the "scope_token" argument on every subsequent tool call in this conversation. After '
            'that, read-only tools return results per project. Never write to more than one project '
            'without explicit user confirmation — write operations target the active (first-scoped) '
            'project only. If instead the session uses a project-scoped Legacy Storage token, it is '
            'already bound to a single project: use the tools directly — "get_accessible_projects" / '
            '"set_project_scope" do not apply (they will report that no programmatic token is present). '
            'Note: outside the Storage API, some tools may need per-project token support not yet '
            'available on every stack; surface such errors plainly rather than retrying.'
        ),
        lifespan=create_keboola_lifespan(server_state, oauth_provider),
        auth=oauth_provider,
        middleware=[
            SanitizedLoggingMiddleware(log_level=logging.DEBUG),
            # Outside every middleware that builds or merges a result, so the notice lands on the final one.
            SessionExpiryNoticeMiddleware(_session_expiry_warning_days(config.oauth_session_expiry_warning_days)),
            # Ahead of SessionStateMiddleware: a plugin session's call to an excluded tool is refused before any
            # session state, token or project work. It reads only the request's authenticated user.
            DirectoryProfileMiddleware(),
            SessionStateMiddleware(),
            ToolAuthorizationMiddleware(),
            ToolDeferralMiddleware(),
            # Outside MultiProjectMiddleware: a single-project call's UrlActionRequiredError reaches it as is,
            # while a multi-project fan-out keeps per-project failures (incl. their links) as text notes.
            UrlElicitationMiddleware(),
            # MultiProjectMiddleware must wrap ToolsFilteringMiddleware (run first in this list =
            # outer), not the reverse: it swaps the active KeboolaClient per project during fan-out,
            # and ToolsFilteringMiddleware's per-project feature/role/branch checks must be
            # re-evaluated against each swapped client — not just once against the pre-fan-out client.
            MultiProjectMiddleware(),
            ToolsFilteringMiddleware(),
            ValidationErrorMiddleware(),
        ],
    )

    if custom_routes_handling:
        custom_routes = CustomRoutes(server_state=server_state, oauth_provider=oauth_provider)
        if custom_routes_handling == 'add':
            custom_routes.add_to_mcp(mcp)

    add_component_tools(mcp)
    add_data_app_tools(mcp)
    add_doc_tools(mcp)
    add_flow_tools(mcp)
    add_job_tools(mcp)
    add_merge_request_tools(mcp)
    add_oauth_tools(mcp)
    add_project_tools(mcp)
    add_search_tools(mcp)
    add_semantic_tools(mcp)
    add_sql_tools(mcp)
    add_storage_tools(mcp)
    add_stream_tools(mcp)
    add_keboola_prompts(mcp)

    if custom_routes_handling != 'return':
        return mcp
    else:
        return mcp, custom_routes
