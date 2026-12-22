import base64
import contextlib
import io
import logging
import sys
import time
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from starlette.testclient import TestClient

from keboola_mcp_server import auth_login
from keboola_mcp_server.auth_login import TokenSet
from keboola_mcp_server.cli import (
    _exception_handlers,
    _local_login_fallback,
    _run_gc_sessions,
    _run_login,
    _run_logout,
    _run_migrate,
    create_http_app,
    parse_args,
)
from keboola_mcp_server.config import Config
from keboola_mcp_server.session_store import DatabaseUnavailableError

STACK = 'https://connection.keboola.com'


@pytest.fixture
def creds_file(tmp_path, monkeypatch):
    path = tmp_path / 'creds' / 'credentials.json'
    monkeypatch.setattr(auth_login, '_CREDENTIALS_PATH', path)
    return path


class TestExceptionHandlers:
    """`DatabaseUnavailableError` raised *inside a route handler* on cli.py's own Starlette app
    (as opposed to during bearer-token verification in FastMCP's separately-mounted app -- see
    `TestDatabaseUnavailableMiddleware` in test_oauth.py for that case) must map to 503, via
    either registered path: the per-type `_exception_handlers` dict entry (ExceptionMiddleware,
    for errors raised inside routing) or the `Exception`-keyed catch-all (ServerErrorMiddleware,
    for errors escaping every other middleware, outermost)."""

    @staticmethod
    def _app(raise_exc: Exception):
        from starlette.applications import Starlette
        from starlette.routing import Route

        async def endpoint(request):
            raise raise_exc

        return Starlette(routes=[Route('/', endpoint)], exception_handlers=_exception_handlers)

    def test_database_unavailable_error_from_a_route_maps_to_503(self) -> None:
        from starlette.testclient import TestClient

        client = TestClient(
            self._app(DatabaseUnavailableError('Postgres is unavailable (OSError).')), raise_server_exceptions=False
        )

        response = client.get('/', headers={})

        assert response.status_code == 503
        assert 'DatabaseUnavailableError' in response.json()['message']

    def test_generic_exception_from_a_route_still_maps_to_500(self) -> None:
        from starlette.testclient import TestClient

        client = TestClient(self._app(RuntimeError('boom')), raise_server_exceptions=False)

        response = client.get('/')

        assert response.status_code == 500


def test_parse_args_migrate() -> None:
    args = parse_args(['migrate'])
    assert args.command == 'migrate'


def test_parse_args_gc_sessions() -> None:
    args = parse_args(['gc-sessions'])
    assert args.command == 'gc-sessions'


class TestLocalLoginFallback:
    """Both stdio and streamable-http go through this so a locally-run server picks up a prior
    `login`'s stored credentials instead of requiring --storage-token/KBC_STORAGE_TOKEN."""

    @pytest.mark.asyncio
    async def test_fills_in_token_from_login_store(self, monkeypatch) -> None:
        monkeypatch.setattr(auth_login, 'ensure_access_token', AsyncMock(return_value='kbc_at_x'))
        config = Config(storage_api_url=STACK)

        result = await _local_login_fallback(config, allow_interactive=False)

        assert result.storage_token == 'kbc_at_x'
        auth_login.ensure_access_token.assert_awaited_once_with(STACK, allow_interactive=False)

    @pytest.mark.asyncio
    async def test_noop_when_token_already_set(self, monkeypatch) -> None:
        ensure = AsyncMock()
        monkeypatch.setattr(auth_login, 'ensure_access_token', ensure)
        config = Config(storage_api_url=STACK, storage_token='kbc_at_already_set')

        result = await _local_login_fallback(config, allow_interactive=False)

        assert result is config
        ensure.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_noop_without_storage_api_url(self, monkeypatch) -> None:
        ensure = AsyncMock()
        monkeypatch.setattr(auth_login, 'ensure_access_token', ensure)
        config = Config()

        result = await _local_login_fallback(config, allow_interactive=False)

        assert result is config
        ensure.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_noop_when_oauth_configured(self, monkeypatch) -> None:
        # Deployed server: authenticates per-session via OAuth, not a locally stored token.
        ensure = AsyncMock()
        monkeypatch.setattr(auth_login, 'ensure_access_token', ensure)
        config = Config(storage_api_url=STACK, oauth_client_id='id', oauth_client_secret='secret')

        result = await _local_login_fallback(config, allow_interactive=False)

        assert result is config
        ensure.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_starts_without_a_token_when_no_stored_session(self, monkeypatch) -> None:
        # No credential is never a startup error, on any transport: streamable-http can still be
        # handed one per request via a header (regression: this used to crash the server subprocess
        # before it could even start listening), and both transports start in bootstrap mode, where
        # `create_project` can create a project and a session for it (agent_provisioning RFC).
        monkeypatch.setattr(
            auth_login, 'ensure_access_token', AsyncMock(side_effect=RuntimeError('no stored credentials'))
        )
        config = Config(storage_api_url=STACK)

        result = await _local_login_fallback(config, allow_interactive=False)

        assert result is config
        assert result.storage_token is None


class TestRunMigrate:
    @pytest.mark.asyncio
    async def test_requires_postgres_dsn(self, monkeypatch) -> None:
        monkeypatch.delenv('MCP_DB_URL', raising=False)
        monkeypatch.delenv('KBC_POSTGRES_DSN', raising=False)
        monkeypatch.delenv('KBC_MCP_DB_URL', raising=False)
        with pytest.raises(RuntimeError, match='Postgres DSN'):
            await _run_migrate()

    @pytest.mark.asyncio
    async def test_applies_migrations_and_closes_pool(self, monkeypatch, capsys) -> None:
        monkeypatch.setenv('MCP_DB_URL', 'postgresql://u:p@host/db')
        pool = MagicMock()
        pool.close = AsyncMock()
        with (
            patch('asyncpg.create_pool', AsyncMock(return_value=pool)) as create_pool,
            patch(
                'keboola_mcp_server.session_store.migrator.apply_migrations',
                AsyncMock(return_value=['0001_oauth_sessions.sql']),
            ),
            patch(
                'keboola_mcp_server.session_store.retention.ensure_partitions',
                AsyncMock(return_value={'created': ['oauth_sessions_2026_07'], 'dropped': []}),
            ),
        ):
            await _run_migrate()

        create_pool.assert_awaited_once_with('postgresql://u:p@host/db')
        pool.close.assert_awaited_once()
        out = capsys.readouterr().out
        assert '0001_oauth_sessions.sql' in out
        assert 'oauth_sessions_2026_07' in out

    @pytest.mark.asyncio
    async def test_no_pending_migrations_still_closes_pool(self, monkeypatch, capsys) -> None:
        monkeypatch.setenv('MCP_DB_URL', 'postgresql://u:p@host/db')
        pool = MagicMock()
        pool.close = AsyncMock()
        with (
            patch('asyncpg.create_pool', AsyncMock(return_value=pool)),
            patch('keboola_mcp_server.session_store.migrator.apply_migrations', AsyncMock(return_value=[])),
            patch(
                'keboola_mcp_server.session_store.retention.ensure_partitions',
                AsyncMock(return_value={'created': [], 'dropped': []}),
            ),
        ):
            await _run_migrate()

        pool.close.assert_awaited_once()
        assert 'up to date' in capsys.readouterr().out

    @pytest.mark.asyncio
    async def test_closes_pool_even_if_migration_fails(self, monkeypatch) -> None:
        monkeypatch.setenv('MCP_DB_URL', 'postgresql://u:p@host/db')
        pool = MagicMock()
        pool.close = AsyncMock()
        with (
            patch('asyncpg.create_pool', AsyncMock(return_value=pool)),
            patch(
                'keboola_mcp_server.session_store.migrator.apply_migrations',
                AsyncMock(side_effect=RuntimeError('boom')),
            ),
            pytest.raises(RuntimeError, match='boom'),
        ):
            await _run_migrate()

        pool.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_closes_pool_even_if_partition_ensure_fails(self, monkeypatch) -> None:
        monkeypatch.setenv('MCP_DB_URL', 'postgresql://u:p@host/db')
        pool = MagicMock()
        pool.close = AsyncMock()
        with (
            patch('asyncpg.create_pool', AsyncMock(return_value=pool)),
            patch('keboola_mcp_server.session_store.migrator.apply_migrations', AsyncMock(return_value=[])),
            patch(
                'keboola_mcp_server.session_store.retention.ensure_partitions',
                AsyncMock(side_effect=RuntimeError('boom')),
            ),
            pytest.raises(RuntimeError, match='boom'),
        ):
            await _run_migrate()

        pool.close.assert_awaited_once()


class TestRunGcSessions:
    @pytest.mark.asyncio
    async def test_requires_postgres_dsn(self, monkeypatch) -> None:
        monkeypatch.delenv('MCP_DB_URL', raising=False)
        monkeypatch.delenv('KBC_POSTGRES_DSN', raising=False)
        monkeypatch.delenv('KBC_MCP_DB_URL', raising=False)
        with pytest.raises(RuntimeError, match='Postgres DSN'):
            await _run_gc_sessions()

    @pytest.mark.asyncio
    async def test_reports_created_and_dropped_partitions_and_closes_pool(self, monkeypatch, capsys) -> None:
        monkeypatch.setenv('MCP_DB_URL', 'postgresql://u:p@host/db')
        pool = MagicMock()
        pool.close = AsyncMock()
        with (
            patch('asyncpg.create_pool', AsyncMock(return_value=pool)) as create_pool,
            patch(
                'keboola_mcp_server.session_store.retention.ensure_partitions',
                AsyncMock(return_value={'created': ['oauth_sessions_2026_09'], 'dropped': ['oauth_sessions_2026_06']}),
            ),
            patch('keboola_mcp_server.session_store.rate_limit.purge_expired', AsyncMock(return_value=7)),
        ):
            await _run_gc_sessions()

        create_pool.assert_awaited_once_with('postgresql://u:p@host/db')
        pool.close.assert_awaited_once()
        out = capsys.readouterr().out
        assert 'oauth_sessions_2026_09' in out
        assert 'oauth_sessions_2026_06' in out
        assert 'rate-limit counters removed: 7' in out

    @pytest.mark.asyncio
    async def test_reports_none_when_nothing_changed(self, monkeypatch, capsys) -> None:
        monkeypatch.setenv('MCP_DB_URL', 'postgresql://u:p@host/db')
        pool = MagicMock()
        pool.close = AsyncMock()
        with (
            patch('asyncpg.create_pool', AsyncMock(return_value=pool)),
            patch(
                'keboola_mcp_server.session_store.retention.ensure_partitions',
                AsyncMock(return_value={'created': [], 'dropped': []}),
            ),
            patch('keboola_mcp_server.session_store.rate_limit.purge_expired', AsyncMock(return_value=0)),
        ):
            await _run_gc_sessions()

        assert 'none' in capsys.readouterr().out

    @pytest.mark.asyncio
    async def test_closes_pool_even_if_it_fails(self, monkeypatch) -> None:
        monkeypatch.setenv('MCP_DB_URL', 'postgresql://u:p@host/db')
        pool = MagicMock()
        pool.close = AsyncMock()
        with (
            patch('asyncpg.create_pool', AsyncMock(return_value=pool)),
            patch(
                'keboola_mcp_server.session_store.retention.ensure_partitions',
                AsyncMock(side_effect=RuntimeError('boom')),
            ),
            pytest.raises(RuntimeError, match='boom'),
        ):
            await _run_gc_sessions()

        pool.close.assert_awaited_once()


def _introspection(project_ids: list[int]):
    from keboola_mcp_server.auth_login import Introspection, ProjectAccess

    return Introspection(
        user_id=1, user_email='m@k.com', user_name='M', projects=[ProjectAccess(id=p) for p in project_ids]
    )


def _seed_unscoped_session(access_token: str = 'kbc_at_x') -> None:
    """Simulates what `ensure_access_token`/`perform_login` normally persist -- a session with
    no project scope chosen yet -- so `_run_login` (mocked past the actual network calls) has
    something to `load_tokens` back."""
    auth_login.save_tokens(STACK, TokenSet(access_token, 'kbc_rt', expires_at=time.time() + 3600))


class TestRunLogin:
    """`login` scopes a session at login time (Security hardening RFC increment) -- never leaves
    a local session auto-leased to everything with only a prompt-text ask-first gate."""

    @pytest.mark.asyncio
    async def test_project_ids_flag_persists_scope_without_prompting(self, creds_file, monkeypatch) -> None:
        _seed_unscoped_session()
        monkeypatch.setattr(auth_login, 'ensure_access_token', AsyncMock(return_value='kbc_at_x'))
        with patch('builtins.input', side_effect=AssertionError('must not prompt when --project-ids is given')):
            await _run_login(STACK, project_ids_arg='18,83')

        tokens = auth_login.load_tokens(STACK)
        assert tokens.project_ids == [18, 83]
        assert tokens.read_only is False

    @pytest.mark.asyncio
    async def test_all_flag_introspects_and_scopes_to_everything(self, creds_file, monkeypatch) -> None:
        _seed_unscoped_session()
        monkeypatch.setattr(auth_login, 'ensure_access_token', AsyncMock(return_value='kbc_at_x'))
        monkeypatch.setattr(auth_login, 'introspect_token', AsyncMock(return_value=_introspection([18, 83, 95])))
        await _run_login(STACK, all_projects=True, read_only=True)

        tokens = auth_login.load_tokens(STACK)
        assert tokens.project_ids == [18, 83, 95]
        assert tokens.read_only is True

    @pytest.mark.asyncio
    async def test_interactive_prompt_scopes_selection(self, creds_file, monkeypatch) -> None:
        _seed_unscoped_session()
        monkeypatch.setattr(auth_login, 'ensure_access_token', AsyncMock(return_value='kbc_at_x'))
        monkeypatch.setattr(auth_login, 'introspect_token', AsyncMock(return_value=_introspection([18, 83, 95])))
        monkeypatch.setattr('sys.stdin.isatty', lambda: True)
        with patch('builtins.input', side_effect=['18,83', 'y']):
            await _run_login(STACK)

        tokens = auth_login.load_tokens(STACK)
        assert tokens.project_ids == [18, 83]
        assert tokens.read_only is True

    @pytest.mark.asyncio
    async def test_interactive_prompt_skips_project_question_with_only_one_project(
        self, creds_file, monkeypatch
    ) -> None:
        # No real choice to make with a single accessible project -- don't ask which project(s),
        # just auto-scope to it; still ask read-only.
        _seed_unscoped_session()
        monkeypatch.setattr(auth_login, 'ensure_access_token', AsyncMock(return_value='kbc_at_x'))
        monkeypatch.setattr(auth_login, 'introspect_token', AsyncMock(return_value=_introspection([18])))
        monkeypatch.setattr('sys.stdin.isatty', lambda: True)
        with patch('builtins.input', side_effect=['y']) as mocked_input:
            await _run_login(STACK)
        assert mocked_input.call_count == 1  # only the read-only question, not a project-choice one

        tokens = auth_login.load_tokens(STACK)
        assert tokens.project_ids == [18]
        assert tokens.read_only is True

    @pytest.mark.asyncio
    async def test_non_interactive_without_scope_raises(self, creds_file, monkeypatch) -> None:
        _seed_unscoped_session()
        monkeypatch.setattr(auth_login, 'ensure_access_token', AsyncMock(return_value='kbc_at_x'))
        monkeypatch.setattr('sys.stdin.isatty', lambda: False)
        with pytest.raises(RuntimeError, match='--project-ids'):
            await _run_login(STACK)

    @pytest.mark.asyncio
    async def test_plain_rerun_keeps_existing_persisted_scope(self, creds_file, monkeypatch) -> None:
        auth_login.save_tokens(
            STACK, TokenSet('kbc_at_old', 'kbc_rt', expires_at=time.time() + 3600, project_ids=[18], read_only=True)
        )
        monkeypatch.setattr(auth_login, 'ensure_access_token', AsyncMock(return_value='kbc_at_old'))
        with patch('builtins.input', side_effect=AssertionError('must not re-prompt on a plain re-run')):
            await _run_login(STACK)

        tokens = auth_login.load_tokens(STACK)
        assert tokens.project_ids == [18]
        assert tokens.read_only is True

    @pytest.mark.asyncio
    async def test_force_reruns_the_prompt_even_with_an_existing_scope(self, creds_file, monkeypatch) -> None:
        auth_login.save_tokens(
            STACK, TokenSet('kbc_at_old', 'kbc_rt', expires_at=time.time() + 3600, project_ids=[18], read_only=True)
        )
        monkeypatch.setattr(auth_login, 'forget_tokens', MagicMock(return_value=True))
        monkeypatch.setattr(
            auth_login,
            'perform_login',
            AsyncMock(return_value=TokenSet('kbc_at_new', 'kbc_rt_new', expires_at=time.time() + 3600)),
        )
        await _run_login(STACK, project_ids_arg='83', force=True)

        tokens = auth_login.load_tokens(STACK)
        assert tokens.project_ids == [83]

    @pytest.mark.asyncio
    async def test_pat_prompts_for_mfa_when_neither_given(self, creds_file, monkeypatch) -> None:
        _seed_unscoped_session()
        monkeypatch.setattr(auth_login, 'ensure_access_token', AsyncMock(return_value='kbc_at_x'))
        lease_pat = AsyncMock(return_value='kbc_pat_new')
        monkeypatch.setattr(auth_login, 'lease_pat', lease_pat)
        with patch('getpass.getpass', side_effect=['123456']):
            await _run_login(STACK, project_ids_arg='18,83', pat=True)

        lease_pat.assert_awaited_once()
        assert lease_pat.await_args.kwargs['totp_code'] == '123456'
        assert lease_pat.await_args.kwargs['recovery_code'] is None
        assert lease_pat.await_args.kwargs['project_ids'] == [18, 83]

    @pytest.mark.asyncio
    async def test_pat_explicit_totp_skips_prompt(self, creds_file, monkeypatch) -> None:
        _seed_unscoped_session()
        monkeypatch.setattr(auth_login, 'ensure_access_token', AsyncMock(return_value='kbc_at_x'))
        lease_pat = AsyncMock(return_value='kbc_pat_new')
        monkeypatch.setattr(auth_login, 'lease_pat', lease_pat)
        with patch('getpass.getpass', side_effect=AssertionError('must not prompt when --totp is given')):
            await _run_login(STACK, project_ids_arg='18,83', pat=True, totp='654321')

        assert lease_pat.await_args.kwargs['totp_code'] == '654321'


class TestRunLogout:
    @pytest.mark.asyncio
    async def test_forgets_only_the_given_profile(self, creds_file) -> None:
        auth_login.save_tokens(STACK, TokenSet('a', 'r', expires_at=time.time() + 3600), profile='desktop')
        auth_login.save_tokens(STACK, TokenSet('b', 'r', expires_at=time.time() + 3600), profile='terminal')

        await _run_logout(STACK, profile='desktop')

        assert auth_login.load_tokens(STACK, profile='desktop') is None
        assert auth_login.load_tokens(STACK, profile='terminal') is not None


@pytest.mark.parametrize(
    ('args', 'expected'),
    [
        (['--workspace-id', '123'], '123'),
        ([], None),
    ],
    ids=['workspace_id_set', 'workspace_id_defaults_to_none'],
)
def test_parse_args_workspace_id(args: list[str], expected: str | None) -> None:
    parsed = parse_args(args)
    assert parsed.workspace_id == expected


INITIALIZE_REQUEST = {
    'jsonrpc': '2.0',
    'id': 1,
    'method': 'initialize',
    'params': {'protocolVersion': '2025-06-18', 'capabilities': {}, 'clientInfo': {'name': 'test', 'version': '1'}},
}
STREAMABLE_HTTP_HEADERS = {'Accept': 'application/json, text/event-stream', 'Content-Type': 'application/json'}


def _http_client(config: Config, *, stateless_http: bool = True) -> TestClient:
    _, app = create_http_app(config, stateless_http=stateless_http)
    return TestClient(app)


class TestLegacySsePath:
    @pytest.mark.parametrize('path', ['/mcp', '/mcp/', '/sse', '/sse/'])
    @pytest.mark.parametrize('stateless_http', [True, False], ids=['stateless', 'stateful'])
    def test_initialize(self, path: str, stateless_http: bool) -> None:
        with _http_client(Config(storage_api_url=STACK), stateless_http=stateless_http) as client:
            response = client.post(path, json=INITIALIZE_REQUEST, headers=STREAMABLE_HTTP_HEADERS)

        assert response.status_code == 200
        assert '"protocolVersion":"2025-06-18"' in response.text
        assert ('mcp-session-id' in response.headers) is not stateless_http

    @pytest.mark.parametrize('path', ['/sse', '/sse/'])
    @pytest.mark.parametrize(
        ('mcp_server_url', 'env', 'expected_mcp_url'),
        [
            (None, {}, 'http://testserver/mcp'),
            ('https://mcp.keboola.com/', {}, 'https://mcp.keboola.com/mcp'),
            (None, {'HOSTNAME_SUFFIX': 'keboola.com'}, 'https://mcp.keboola.com/mcp'),
            (None, {'KBC_MCP_SERVER_URL': 'https://mcp.example.com'}, 'https://mcp.example.com/mcp'),
        ],
        ids=['request_url', 'public_url', 'hostname_suffix', 'environment_url'],
    )
    def test_legacy_sse_handshake_is_gone(
        self,
        path: str,
        mcp_server_url: str | None,
        env: dict[str, str],
        expected_mcp_url: str,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        for name in ('HOSTNAME_SUFFIX', 'KBC_MCP_SERVER_URL'):
            monkeypatch.delenv(name, raising=False)
        for name, value in env.items():
            monkeypatch.setenv(name, value)

        with _http_client(Config(storage_api_url=STACK, mcp_server_url=mcp_server_url)) as client:
            response = client.get(path, headers={'Accept': 'text/event-stream'})

        assert response.status_code == 410
        assert response.json()['error'] == 'sse_transport_removed'
        assert response.json()['mcp_url'] == expected_mcp_url
        assert expected_mcp_url in response.json()['message']

    @pytest.mark.parametrize(
        ('method', 'headers', 'expected_status'),
        [
            ('GET', {'Accept': 'text/event-stream', 'mcp-session-id': 'unknown'}, 404),
            ('GET', {'Accept': 'text/event-stream', 'mcp-protocol-version': '2025-06-18'}, 400),
            ('DELETE', {'mcp-session-id': 'unknown'}, 404),
        ],
        ids=['get_with_session', 'get_with_protocol_version', 'delete_with_session'],
    )
    def test_streamable_http_requests_are_forwarded(self, method: str, headers: dict[str, str], expected_status: int):
        with _http_client(Config(storage_api_url=STACK), stateless_http=False) as client:
            responses = [client.request(method, path, headers=headers) for path in ('/mcp', '/sse')]

        assert [r.status_code for r in responses] == [expected_status, expected_status]
        assert responses[0].json() == responses[1].json()

    @pytest.mark.parametrize('prefix', ['', '/mcp'])
    def test_oauth_metadata_names_one_issuer(self, prefix: str) -> None:
        """RFC 9207 (DMD-2468): ChatGPT compares the `iss` of an authorization response with the issuer it discovered,
        by exact string, so the authorization-server metadata and the PRM must name the very same one. RFC 9728
        (AI-4080, AI-4039): the PRM `resource` must be the MCP endpoint's URL, at the root, path-suffixed and mounted
        metadata URL alike."""
        config = Config(
            storage_api_url=STACK,
            oauth_client_id='client-id',
            oauth_client_secret='client-secret',
            oauth_server_url=STACK,
            mcp_server_url='https://mcp.keboola.com',
            postgres_dsn='postgresql://user:pass@localhost:1/db',
            session_encryption_key=base64.b64encode(b'0' * 32).decode(),
        )
        with _http_client(config) as client:
            metadata = client.get(f'{prefix}/.well-known/oauth-authorization-server').json()
            prms = [
                client.get(path).json()
                for path in (
                    '/.well-known/oauth-protected-resource',
                    '/.well-known/oauth-protected-resource/mcp',
                    '/mcp/.well-known/oauth-protected-resource',
                )
            ]

        assert metadata['issuer'] == 'https://mcp.keboola.com/'
        assert [p['resource'] for p in prms] == ['https://mcp.keboola.com/mcp'] * 3
        assert [p['authorization_servers'] for p in prms] == [[metadata['issuer']]] * 3
        assert metadata['authorization_response_iss_parameter_supported'] is True
        # DMD-2481: /revoke, which public clients call without a secret like /token
        assert metadata['revocation_endpoint'] == 'https://mcp.keboola.com/revoke'
        assert metadata['revocation_endpoint_auth_methods_supported'][0] == 'none'

    @pytest.mark.parametrize('mode', [None, 'log', 'enforce'])
    @pytest.mark.parametrize(
        ('session_resource', 'foreign'),
        [
            ('https://mcp.keboola.com/mcp', False),
            # normalized: scheme and host case, default port, trailing slash, the origin (the pre-AI-4080 PRM `resource`) and /mcp
            ('https://MCP.keboola.com:443/', False),
            ('HTTPS://Mcp.Keboola.com/mcp/', False),
            # minted for some other resource: logged in the `log` mode (the default), not replayed in `enforce`
            ('https://mcp.eu-central-1.keboola.com/mcp', True),
            # every session from before DMD-2469: accepted in both modes
            (None, False),
        ],
    )
    def test_mcp_refuses_a_token_bound_to_another_resource_only_when_enforced(
        self,
        session_resource: str | None,
        foreign: bool,
        mode: str | None,
        monkeypatch: pytest.MonkeyPatch,
        caplog: pytest.LogCaptureFixture,
    ) -> None:
        from datetime import datetime, timedelta, timezone

        from keboola_mcp_server.session_store.repository import OAuthSession, PostgresSessionStore

        session = OAuthSession(
            id='1',
            client_id='client',
            user_email=None,
            kbc_access_token='kbc_at_x',
            kbc_refresh_token='kbc_rt_x',
            kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
            scope_project_ids=None,
            scope_read_only=False,
            scope_confirmed=False,
            scope_scoped_token=None,
            scope_scoped_expires_at=None,
            oauth_projectless=True,
            resource=session_resource,
        )
        monkeypatch.setattr(PostgresSessionStore, 'get_by_access_token', AsyncMock(return_value=session))
        config = Config(
            storage_api_url=STACK,
            oauth_client_id='client-id',
            oauth_client_secret='client-secret',
            oauth_server_url=STACK,
            mcp_server_url='https://mcp.keboola.com',
            postgres_dsn='postgresql://user:pass@localhost:1/db',
            session_encryption_key=base64.b64encode(b'0' * 32).decode(),
            oauth_resource_binding=mode,
        )
        with caplog.at_level(logging.WARNING), _http_client(config) as client:
            response = client.post(
                '/mcp',
                json=INITIALIZE_REQUEST,
                headers={**STREAMABLE_HTTP_HEADERS, 'Authorization': 'Bearer opaque-token'},
            )

        assert response.status_code == (401 if foreign and mode == 'enforce' else 200), response.text
        mismatches = [r.message for r in caplog.records if 'Resource mismatch' in r.message]
        assert len(mismatches) == foreign
        if foreign:
            assert "received='https://mcp.eu-central-1.keboola.com/mcp'" in mismatches[0]
            assert 'https://mcp.keboola.com/mcp' in mismatches[0]  # expected

    def test_an_unknown_resource_binding_mode_stops_startup(self) -> None:
        with pytest.raises(ValueError, match='resource binding mode'):
            _http_client(
                Config(
                    storage_api_url=STACK,
                    oauth_client_id='client-id',
                    oauth_client_secret='client-secret',
                    oauth_server_url=STACK,
                    mcp_server_url='https://mcp.keboola.com',
                    postgres_dsn='postgresql://user:pass@localhost:1/db',
                    session_encryption_key=base64.b64encode(b'0' * 32).decode(),
                    oauth_resource_binding='strict',
                )
            )

    @pytest.mark.parametrize('path', ['/mcp', '/sse', '/sse/'])
    def test_oauth_challenge(self, path: str) -> None:
        config = Config(
            storage_api_url=STACK,
            oauth_client_id='client-id',
            oauth_client_secret='client-secret',
            oauth_server_url=STACK,
            mcp_server_url='https://mcp.keboola.com',
            postgres_dsn='postgresql://user:pass@localhost:1/db',
            session_encryption_key=base64.b64encode(b'0' * 32).decode(),
        )
        with _http_client(config) as client:
            response = client.post(path, json=INITIALIZE_REQUEST, headers=STREAMABLE_HTTP_HEADERS)

        assert response.status_code == 401
        assert response.headers['www-authenticate'] == (
            'Bearer resource_metadata="https://mcp.keboola.com/.well-known/oauth-protected-resource"'
        )


class TestTraceFlushOnShutdown:
    """The server's and the router's lifespans export the queued spans on shutdown, after their own teardown, because
    the SDK's atexit export never runs when uvicorn re-raises SIGTERM and the process dies by the signal."""

    @pytest.mark.parametrize('app', ['server', 'router'])
    @pytest.mark.parametrize(
        ('with_sdk', 'teardown_fails'),
        [(True, False), (True, True), (False, False)],
        ids=['sdk', 'sdk_teardown_fails', 'api_only'],
    )
    def test_lifespan_exports_queued_spans_after_teardown(
        self, app: str, with_sdk: bool, teardown_fails: bool, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import httpx
        from opentelemetry import trace
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor
        from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
        from opentelemetry.trace import NoOpTracerProvider

        from keboola_mcp_server import server as server_module
        from tests.router.helpers import router_client

        if not with_sdk:
            # Without `opentelemetry-instrument` the API's no-op provider has no `force_flush`; shutdown still works.
            monkeypatch.setattr(trace, 'get_tracer_provider', NoOpTracerProvider)
            client = _http_client(Config(storage_api_url=STACK)) if app == 'server' else router_client()
            with client:
                assert client.get('/health-check').status_code == 200
            return

        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        try:
            # The batch timer never fires within the test: a span reaches the exporter only through a flush.
            provider.add_span_processor(BatchSpanProcessor(exporter, schedule_delay_millis=3_600_000))
            monkeypatch.setattr(trace, 'get_tracer_provider', lambda: provider)
            tracer = provider.get_tracer(__name__)
            teardown_spans: list[int] = []

            def end_teardown_span() -> None:
                span = tracer.start_span('teardown')
                span.end()
                teardown_spans.append(span.get_span_context().span_id)
                if teardown_fails:
                    raise RuntimeError('teardown failed')

            # Spans ended during each app's own teardown: the server's Keboola lifespan, every one of the router's
            # upstream clients.
            if app == 'server':
                create_lifespan = server_module.create_keboola_lifespan

                def create_tracing_lifespan(*args, **kwargs):
                    lifespan = create_lifespan(*args, **kwargs)

                    @contextlib.asynccontextmanager
                    async def tracing_lifespan(mcp_server):
                        async with lifespan(mcp_server) as state:
                            yield state
                        end_teardown_span()

                    return tracing_lifespan

                monkeypatch.setattr(server_module, 'create_keboola_lifespan', create_tracing_lifespan)
                client = _http_client(Config(storage_api_url=STACK))
            else:
                aclose = httpx.AsyncClient.aclose

                async def tracing_aclose(self: httpx.AsyncClient) -> None:
                    await aclose(self)
                    end_teardown_span()

                monkeypatch.setattr(httpx.AsyncClient, 'aclose', tracing_aclose)
                client = router_client()

            with contextlib.ExitStack() as checks:
                if teardown_fails:
                    checks.enter_context(pytest.raises(RuntimeError, match='teardown failed'))
                with client:
                    with tracer.start_as_current_span('request'):
                        assert client.get('/health-check').status_code == 200
                    assert exporter.get_finished_spans() == ()

            exported = exporter.get_finished_spans()
            assert 'request' in [span.name for span in exported]
            assert teardown_spans
            assert set(teardown_spans) <= {span.get_span_context().span_id for span in exported}
        finally:
            provider.shutdown()


class TestDefaultLogging:
    """Without a log config file `--log-level` applies, also under `opentelemetry-instrument`, whose logging
    instrumentation has already given the root logger a handler: that handler is kept and no stderr handler is added;
    a root logger without handlers gets one on stderr."""

    @pytest.mark.parametrize('existing_handler', [True, False], ids=['handler_present', 'no_handler'])
    def test_log_level_applies(self, existing_handler: bool, monkeypatch: pytest.MonkeyPatch) -> None:
        from keboola_mcp_server.cli import configure_default_logging

        root = logging.getLogger()
        handler = logging.StreamHandler(io.StringIO())
        monkeypatch.setattr(root, 'handlers', [handler] if existing_handler else [])
        monkeypatch.setattr(root, 'level', logging.INFO)

        configure_default_logging('DEBUG')

        assert root.level == logging.DEBUG
        if existing_handler:
            assert root.handlers == [handler]
        else:
            assert len(root.handlers) == 1
            assert root.handlers[0].stream is sys.stderr


class TestDirectoryToolProfile:
    @pytest.mark.parametrize(
        ('session_resource', 'expect_profile'),
        [
            # created through the ChatGPT plugin (router flow, DMD-2481), in another spelling too
            ('https://mcp-router.example.com/mcp', True),
            ('https://MCP-Router.example.com/mcp/', True),
            # a direct connector (Claude.ai, a ChatGPT custom connector) and every session from before
            ('https://mcp.keboola.com/mcp', False),
            (None, False),
        ],
    )
    def test_router_sessions_get_the_directory_tool_profile(
        self, session_resource: str | None, expect_profile: bool, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """DMD-2482 through the production wiring: the bearer token's session decides the tool list, and a call to an
        excluded tool is refused before anything else runs."""
        import json
        from datetime import datetime, timedelta, timezone

        from keboola_mcp_server.mcp import DIRECTORY_TOOLS
        from keboola_mcp_server.session_store.repository import OAuthSession, PostgresSessionStore

        session = OAuthSession(
            id='1',
            client_id='client',
            user_email=None,
            kbc_access_token='kbc_at_x',
            kbc_refresh_token='kbc_rt_x',
            kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
            scope_project_ids=None,
            scope_read_only=False,
            scope_confirmed=False,
            scope_scoped_token=None,
            scope_scoped_expires_at=None,
            oauth_projectless=True,
            resource=session_resource,
        )
        monkeypatch.setattr(PostgresSessionStore, 'get_by_access_token', AsyncMock(return_value=session))
        config = Config(
            storage_api_url=STACK,
            oauth_client_id='client-id',
            oauth_client_secret='client-secret',
            oauth_server_url=STACK,
            mcp_server_url='https://mcp.keboola.com',
            postgres_dsn='postgresql://user:pass@localhost:1/db',
            session_encryption_key=base64.b64encode(b'0' * 32).decode(),
            stack_key='kbc-us-east-1',
            router_url='https://mcp-router.example.com',
        )
        headers = {**STREAMABLE_HTTP_HEADERS, 'Authorization': 'Bearer kbc-us-east-1.opaque'}

        def rpc(client: TestClient, method: str, params: dict) -> dict:
            response = client.post(
                '/mcp', json={'jsonrpc': '2.0', 'id': 1, 'method': method, 'params': params}, headers=headers
            )
            assert response.status_code == 200, response.text
            [data] = [line[len('data: ') :] for line in response.text.splitlines() if line.startswith('data: ')]
            return json.loads(data)['result']

        with _http_client(config) as client:
            names = {t['name'] for t in rpc(client, 'tools/list', {})['tools']}
            if expect_profile:
                call = rpc(client, 'tools/call', {'name': 'run_sync_action', 'arguments': {}})

        assert (names <= DIRECTORY_TOOLS) is expect_profile
        assert {'get_tables', 'query_data', 'get_accessible_projects'} <= names
        if expect_profile:
            assert call['isError'] is True
            assert 'not available in the Keboola plugin' in call['content'][0]['text']
