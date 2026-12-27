import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import asyncpg
import pytest
from fastmcp import Context
from mcp.server.auth.middleware.bearer_auth import AuthenticatedUser
from starlette.requests import Request

from keboola_mcp_server.config import Config, ServerRuntimeInfo
from keboola_mcp_server.mcp import ServerState, SessionStateMiddleware
from keboola_mcp_server.oauth import ProxyAccessToken
from tests.session_store.conftest import requires_postgres

pytestmark = [pytest.mark.asyncio, requires_postgres]


async def test_create_and_get_by_access_token(store) -> None:
    expires_at = datetime.now(timezone.utc) + timedelta(hours=1)
    access_token, refresh_token, session = await store.create(
        client_id='claude.ai',
        user_email='m@k.com',
        kbc_access_token='kbc_at_secret',
        kbc_refresh_token='kbc_rt_secret',
        kbc_access_expires_at=expires_at,
    )

    assert access_token
    assert refresh_token
    assert access_token != refresh_token
    assert session.client_id == 'claude.ai'
    assert session.kbc_access_token == 'kbc_at_secret'
    assert session.kbc_refresh_token == 'kbc_rt_secret'
    assert session.scope_confirmed is False
    assert session.scope_project_ids is None

    fetched = await store.get_by_access_token(access_token)
    assert fetched is not None
    assert fetched.id == session.id
    assert fetched.kbc_access_token == 'kbc_at_secret'


async def test_kbc_refresh_expires_at_is_unset_until_recorded_and_survives_a_rotation(store) -> None:
    access_token, _rt, session = await store.create(
        client_id='claude.ai',
        user_email=None,
        kbc_access_token='kbc_at_secret',
        kbc_refresh_token='kbc_rt_secret',
        kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )
    assert session.kbc_refresh_expires_at is None

    refresh_expires_at = datetime.now(timezone.utc) + timedelta(days=30)
    await store.set_kbc_refresh_expires_at(session.id, refresh_expires_at)
    await store.rotate_kbc_tokens(
        session.id,
        kbc_access_token='kbc_at_new',
        kbc_refresh_token='kbc_rt_new',
        kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )

    fetched = await store.get_by_access_token(access_token)
    assert fetched is not None
    assert fetched.kbc_refresh_expires_at == refresh_expires_at


async def test_get_by_access_token_unknown_returns_none(store) -> None:
    assert await store.get_by_access_token('does-not-exist') is None


async def test_create_defaults_oauth_projectless_to_true(store) -> None:
    """Pre-AI-2883 callers (and every row created before this column existed) get the historical
    whole-stack grant -- see the 0005 migration's backfill default."""
    _, _, session = await store.create(
        client_id='claude.ai',
        user_email=None,
        kbc_access_token='kbc_at_x',
        kbc_refresh_token='kbc_rt_x',
        kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )
    assert session.oauth_projectless is True


async def test_create_persists_oauth_projectless_false_for_flow_b(store) -> None:
    access_token, _, session = await store.create(
        client_id='some-dynamic-tool',
        user_email=None,
        kbc_access_token='kbc_at_y',
        kbc_refresh_token='kbc_rt_y',
        kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
        oauth_projectless=False,
    )
    assert session.oauth_projectless is False

    fetched = await store.get_by_access_token(access_token)
    assert fetched is not None
    assert fetched.oauth_projectless is False


@pytest.mark.parametrize('resource', [None, 'https://mcp.keboola.com/mcp'])
async def test_create_persists_the_resource(store, resource: str | None) -> None:
    """DMD-2469: the RFC 8707 resource the tokens were issued for; None for a client that named none."""
    access_token, refresh_token, session = await store.create(
        client_id='chatgpt',
        user_email=None,
        kbc_access_token='kbc_at_r',
        kbc_refresh_token='kbc_rt_r',
        kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
        resource=resource,
    )
    assert session.resource == resource
    assert (await store.get_by_access_token(access_token)).resource == resource
    assert (await store.get_by_refresh_token(refresh_token)).resource == resource


async def test_get_by_refresh_token(store) -> None:
    _, refresh_token, session = await store.create(
        client_id='claude.ai',
        user_email=None,
        kbc_access_token='kbc_at_x',
        kbc_refresh_token='kbc_rt_x',
        kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )
    fetched = await store.get_by_refresh_token(refresh_token)
    assert fetched is not None
    assert fetched.id == session.id


async def test_rotate_kbc_tokens_replaces_credentials(store) -> None:
    access_token, _, session = await store.create(
        client_id='claude.ai',
        user_email=None,
        kbc_access_token='kbc_at_old',
        kbc_refresh_token='kbc_rt_old',
        kbc_access_expires_at=datetime.now(timezone.utc) - timedelta(seconds=1),
    )
    new_expiry = datetime.now(timezone.utc) + timedelta(hours=1)
    await store.rotate_kbc_tokens(
        session.id, kbc_access_token='kbc_at_new', kbc_refresh_token='kbc_rt_new', kbc_access_expires_at=new_expiry
    )

    fetched = await store.get_by_access_token(access_token)
    assert fetched is not None
    assert fetched.kbc_access_token == 'kbc_at_new'
    assert fetched.kbc_refresh_token == 'kbc_rt_new'


async def test_update_scope_confirms_project_selection(store) -> None:
    access_token, _, session = await store.create(
        client_id='claude.ai',
        user_email=None,
        kbc_access_token='kbc_at_x',
        kbc_refresh_token='kbc_rt_x',
        kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )
    scoped_expiry = datetime.now(timezone.utc) + timedelta(minutes=30)
    await store.update_scope(
        session.id,
        project_ids=[18, 83],
        read_only=True,
        confirmed=True,
        scoped_token='kbc_pat_scoped',
        scoped_expires_at=scoped_expiry,
    )

    fetched = await store.get_by_access_token(access_token)
    assert fetched is not None
    assert fetched.scope_project_ids == [18, 83]
    assert fetched.scope_read_only is True
    assert fetched.scope_confirmed is True
    assert fetched.scope_scoped_token == 'kbc_pat_scoped'


async def test_update_scope_without_scoped_token(store) -> None:
    # The whole-stack fallback path (resolver exchange unavailable) confirms scope with no minted
    # token -- must not choke on a None scoped_token.
    access_token, _, session = await store.create(
        client_id='claude.ai',
        user_email=None,
        kbc_access_token='kbc_at_x',
        kbc_refresh_token='kbc_rt_x',
        kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )
    await store.update_scope(
        session.id, project_ids=[18], read_only=False, confirmed=True, scoped_token=None, scoped_expires_at=None
    )
    fetched = await store.get_by_access_token(access_token)
    assert fetched is not None
    assert fetched.scope_scoped_token is None


@pytest.mark.parametrize(
    ('confirmed_meanwhile', 'written'),
    [
        ({}, True),
        ({'read_only': True}, False),
        ({'project_ids': [18]}, False),
        ({'confirmed': False}, False),
    ],
)
async def test_update_scoped_token_keeps_a_scope_confirmed_meanwhile(store, confirmed_meanwhile, written) -> None:
    access_token, _, session = await store.create(
        client_id='claude.ai',
        user_email=None,
        kbc_access_token='kbc_at_x',
        kbc_refresh_token='kbc_rt_x',
        kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )
    read = {'project_ids': [18, 83], 'read_only': False, 'confirmed': True}
    current = {**read, **confirmed_meanwhile}
    await store.update_scope(session.id, **current, scoped_token='kbc_at_current', scoped_expires_at=None)

    await store.update_scoped_token(session.id, **read, scoped_token='kbc_at_reminted', scoped_expires_at=None)

    fetched = await store.get_by_access_token(access_token)
    assert fetched is not None
    assert fetched.scope_scoped_token == ('kbc_at_reminted' if written else 'kbc_at_current')
    assert fetched.scope_project_ids == current['project_ids']
    assert fetched.scope_read_only is current['read_only']
    assert fetched.scope_confirmed is current['confirmed']


async def test_revoke_makes_session_unreachable(store) -> None:
    access_token, refresh_token, session = await store.create(
        client_id='claude.ai',
        user_email=None,
        kbc_access_token='kbc_at_x',
        kbc_refresh_token='kbc_rt_x',
        kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )
    await store.revoke(session.id)

    assert await store.get_by_access_token(access_token) is None
    assert await store.get_by_refresh_token(refresh_token) is None


async def test_revoke_if_kbc_refresh_token_only_revokes_the_session_holding_that_token(store) -> None:
    access_token, _, session = await store.create(
        client_id='claude.ai',
        user_email=None,
        kbc_access_token='kbc_at_x',
        kbc_refresh_token='kbc_rt_x',
        kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )
    await store.rotate_kbc_tokens(
        session.id,
        kbc_access_token='kbc_at_y',
        kbc_refresh_token='kbc_rt_y',
        kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )

    # A caller still holding the pre-rotation token must not end the rotated session.
    assert await store.revoke_if_kbc_refresh_token(session.id, 'kbc_rt_x') is False
    assert await store.get_by_access_token(access_token) is not None

    assert await store.revoke_if_kbc_refresh_token(session.id, 'kbc_rt_y') is True
    assert await store.get_by_access_token(access_token) is None
    # Already revoked, and unknown, sessions report False.
    assert await store.revoke_if_kbc_refresh_token(session.id, 'kbc_rt_y') is False
    assert await store.revoke_if_kbc_refresh_token('00000000-0000-0000-0000-000000000000', 'kbc_rt_y') is False


async def test_credentials_are_encrypted_at_rest(store) -> None:
    # Read the raw row directly -- the plaintext secret must never appear in storage.
    _, _, session = await store.create(
        client_id='claude.ai',
        user_email=None,
        kbc_access_token='kbc_at_should_not_appear_in_plaintext',
        kbc_refresh_token='kbc_rt_x',
        kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )
    raw = await store._pool.fetchrow('SELECT kbc_access_token_enc FROM oauth_sessions WHERE id = $1', session.id)
    assert b'kbc_at_should_not_appear_in_plaintext' not in raw['kbc_access_token_enc']


async def test_a_revoke_inside_the_lock_is_committed(store) -> None:
    """The regression: `_refresh_locked` used to raise out of the `async with` right after calling
    `LockedSession.revoke`, so the UPDATE unwound through `conn.transaction().__aexit__` and rolled
    back -- the session logged "revoked" and then kept answering `get_by_id` forever, spending
    another refresh call on a dead token every request. Only a real transaction shows this; the
    mocked `lock_session` in `tests/test_provisioned_session.py` has none.
    """
    access_token, _, session = await store.create(
        client_id='claude.ai',
        user_email=None,
        kbc_access_token='kbc_at_x',
        kbc_refresh_token='kbc_rt_x',
        kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )

    async with store.lock_session(session.id) as locked:
        assert locked.session is not None
        await locked.revoke()

    assert await store.get_by_id(session.id) is None
    assert await store.get_by_access_token(access_token) is None


async def test_a_rotation_inside_the_lock_is_committed(store) -> None:
    """The same commit guarantee for the write the happy path makes -- losing it would spend the
    refresh token for nothing."""
    _, _, session = await store.create(
        client_id='claude.ai',
        user_email=None,
        kbc_access_token='kbc_at_old',
        kbc_refresh_token='kbc_rt_old',
        kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )
    expires_at = datetime.now(timezone.utc) + timedelta(hours=2)

    async with store.lock_session(session.id) as locked:
        await locked.rotate_kbc_tokens(
            kbc_access_token='kbc_at_new', kbc_refresh_token='kbc_rt_new', kbc_access_expires_at=expires_at
        )

    stored = await store.get_by_id(session.id)
    assert stored is not None
    assert stored.kbc_access_token == 'kbc_at_new'
    assert stored.kbc_refresh_token == 'kbc_rt_new'


async def test_a_failed_write_inside_the_lock_leaves_the_row_untouched(store) -> None:
    """Why `_RotationWriteFailed` has to unwind rather than return: the failed statement poisons
    the surrounding transaction, so nothing written in it can be committed afterwards and the
    rotation has to be retried on a fresh connection."""
    _, _, session = await store.create(
        client_id='claude.ai',
        user_email=None,
        kbc_access_token='kbc_at_old',
        kbc_refresh_token='kbc_rt_old',
        kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )

    with pytest.raises(asyncpg.PostgresError):
        async with store.lock_session(session.id) as locked:
            await locked.rotate_kbc_tokens(
                kbc_access_token='kbc_at_new',
                kbc_refresh_token='kbc_rt_new',
                kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=2),
            )
            await locked._conn.execute('SELECT * FROM a_table_that_does_not_exist')

    stored = await store.get_by_id(session.id)
    assert stored is not None
    assert stored.kbc_access_token == 'kbc_at_old'

    # ... and the retry on a fresh connection, which is what `_persist_outside_lock` does, works.
    await store.rotate_kbc_tokens(
        session.id,
        kbc_access_token='kbc_at_new',
        kbc_refresh_token='kbc_rt_new',
        kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=2),
    )
    stored = await store.get_by_id(session.id)
    assert stored is not None
    assert stored.kbc_access_token == 'kbc_at_new'


@pytest.mark.parametrize(
    ('confirmed_meanwhile', 'expected_token'),
    [
        (None, 'kbc_at_reminted'),
        ({'project_ids': [18, 83], 'read_only': True}, 'kbc_at_current'),
        ({'project_ids': [18], 'read_only': False}, 'kbc_at_current'),
    ],
)
async def test_remint_of_an_expiring_token_keeps_a_scope_confirmed_meanwhile(
    store, monkeypatch, confirmed_meanwhile, expected_token
) -> None:
    """A request reads the scope, then re-mints its expiring token. The user confirms another scope before the
    request stores the new token."""
    monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
    expired = datetime.now(timezone.utc) - timedelta(seconds=1)
    access_token, _, session = await store.create(
        client_id='claude.ai',
        user_email=None,
        kbc_access_token='kbc_at_x',
        kbc_refresh_token='kbc_rt_x',
        kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )
    await store.update_scope(
        session.id,
        project_ids=[18, 83],
        read_only=False,
        confirmed=True,
        scoped_token='kbc_at_stale',
        scoped_expires_at=expired,
    )
    proxy_token = ProxyAccessToken(
        token=access_token,
        client_id='claude.ai',
        scopes=['claudai'],
        expires_at=int(time.time() + 3600),
        kbc_access_token='kbc_at_x',
        session_id=session.id,
        scope_project_ids=[18, 83],
        scope_confirmed=True,
        scope_scoped_token='kbc_at_stale',
        scope_scoped_expires_at=expired,
    )
    http_rq = Request({'type': 'http', 'headers': [], 'user': AuthenticatedUser(proxy_token)})

    async def _exchange_scoped_token(*_, **__):
        if confirmed_meanwhile is not None:
            await store.update_scope(
                session.id,
                **confirmed_meanwhile,
                confirmed=True,
                scoped_token='kbc_at_current',
                scoped_expires_at=None,
            )
        return SimpleNamespace(access_token='kbc_at_reminted', expires_at=time.time() + 3600, read_only=False)

    monkeypatch.setattr('keboola_mcp_server.mcp.get_http_request_or_none', lambda: http_rq)
    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', _exchange_scoped_token)
    monkeypatch.setattr(SessionStateMiddleware, 'create_session_state', AsyncMock(return_value={}))
    ctx = MagicMock(spec=Context)
    ctx.session = SimpleNamespace(state={})
    ctx.request_context.lifespan_context = ServerState(
        config=Config(storage_api_url='https://connection.test.keboola.com'),
        runtime_info=ServerRuntimeInfo(transport='http-compat/streamable-http'),
        session_store=store,
    )
    context = SimpleNamespace(message=SimpleNamespace(arguments={}), method='tools/call', fastmcp_context=ctx)

    await SessionStateMiddleware().on_request(context, AsyncMock())

    fetched = await store.get_by_access_token(access_token)
    assert fetched is not None
    assert fetched.scope_scoped_token == expected_token
    expected = confirmed_meanwhile or {'project_ids': [18, 83], 'read_only': False}
    assert (fetched.scope_project_ids, fetched.scope_read_only) == (expected['project_ids'], expected['read_only'])


_EXPIRY = datetime(2030, 1, 1, 12, 0, 0, 123456, tzinfo=timezone.utc)


@pytest.mark.parametrize(
    ('previous_project_ids', 'read_only', 'confirmed', 'previous_expires_at', 'changed'),
    [
        ([18, 83], True, True, _EXPIRY, True),
        ([18, 90], True, True, _EXPIRY, False),
        ([18, 83], False, True, _EXPIRY, False),
        ([18, 83], True, False, _EXPIRY, False),
        ([18, 83], True, True, _EXPIRY + timedelta(microseconds=1), False),
        ([18, 83], True, True, None, False),
    ],
    ids=['held', 'other_projects', 'other_read_only', 'other_confirmed', 'other_token', 'no_token'],
)
async def test_narrow_scope_writes_only_over_the_scope_it_narrows(
    store, previous_project_ids, read_only, confirmed, previous_expires_at, changed
) -> None:
    access_token, _, session = await store.create(
        client_id='claude.ai',
        user_email=None,
        kbc_access_token='kbc_at_x',
        kbc_refresh_token='kbc_rt_x',
        kbc_access_expires_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )
    await store.update_scope(
        session.id,
        project_ids=[18, 83],
        read_only=True,
        confirmed=True,
        scoped_token='kbc_at_old',
        scoped_expires_at=_EXPIRY,
    )

    result = await store.narrow_scope(
        session.id,
        previous_project_ids=previous_project_ids,
        previous_expires_at=previous_expires_at,
        project_ids=[83],
        read_only=read_only,
        confirmed=confirmed,
        scoped_token='kbc_at_narrowed',
        scoped_expires_at=None,
    )

    fetched = await store.get_by_access_token(access_token)
    assert fetched is not None
    assert result is changed
    expected = ([83], 'kbc_at_narrowed') if changed else ([18, 83], 'kbc_at_old')
    assert (fetched.scope_project_ids, fetched.scope_scoped_token) == expected
    assert fetched.scope_narrowed is changed

    # A new confirmation clears the mark.
    await store.update_scope(
        session.id, project_ids=[83], read_only=True, confirmed=True, scoped_token=None, scoped_expires_at=None
    )
    chosen = await store.get_by_access_token(access_token)
    assert chosen is not None
    assert chosen.scope_narrowed is False
