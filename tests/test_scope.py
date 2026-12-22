"""Unit tests for `scope.choose_queue_family_credential` -- the ONE place that chooses the
credential for the jobs-queue/AI-service/sync-actions targets (DMD-3510 security-review
follow-up, artifact a-9208a2a28042). Every caller (on_request, the multiproject swap path, the
preview route) delegates here, so the read-only bound is chosen once and cannot drift between
call sites: a read-only scope never yields the writable parent."""

from unittest.mock import AsyncMock

import pytest

from keboola_mcp_server.auth_login import ScopedToken
from keboola_mcp_server.scope import (
    READ_ONLY_SCOPE_UNBOUNDED_REFUSAL,
    SessionScope,
    choose_queue_family_credential,
)

PARENT = 'kbc_at_parent'
SCOPED = 'kbc_at_scoped_readonly'
MINTED = 'kbc_at_minted_readonly'
URL = 'https://connection.test.keboola.com'


def _minted_token() -> ScopedToken:
    return ScopedToken(access_token=MINTED, expires_at=9_999_999_999.0, project_ids=[42], read_only=True)


def _mock_mint(monkeypatch: pytest.MonkeyPatch, result) -> AsyncMock:
    """Overrides the conftest's fail-fast mint patch with a controllable mock."""
    mock = AsyncMock()
    if isinstance(result, Exception):
        mock.side_effect = result
    else:
        mock.return_value = result
    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', mock)
    return mock


class TestChooseQueueFamilyCredential:
    @pytest.mark.asyncio
    async def test_no_scope_gives_no_override(self) -> None:
        choice = await choose_queue_family_credential(None, parent_token=PARENT, storage_api_url=URL)

        assert choice.credential is None
        assert choice.refusal is None
        assert choice.scope is None

    @pytest.mark.asyncio
    async def test_non_programmatic_parent_keeps_the_present_path(self, monkeypatch) -> None:
        # A legacy Storage token is not a kbc_at_/kbc_pat_ parent: no override, whatever the scope.
        mint = _mock_mint(monkeypatch, _minted_token())
        scope = SessionScope(project_ids=[42], read_only=True, confirmed=True)

        choice = await choose_queue_family_credential(scope, parent_token='sapi_token_456', storage_api_url=URL)

        assert choice.credential is None
        assert choice.refusal is None
        mint.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_switched_off_deployed_path_keeps_todays_exchange(self, monkeypatch) -> None:
        # Class B of the freeze rules: with the pass-on switch off on a deployed server the choice
        # comes back empty and the auth-bridge exchange path stays exactly as today -- even for a
        # read-only scope without a token (that path sends a resolved legacy token, not the parent).
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        monkeypatch.delenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', raising=False)
        mint = _mock_mint(monkeypatch, _minted_token())
        scope = SessionScope(project_ids=[42], read_only=True, confirmed=True)

        choice = await choose_queue_family_credential(scope, parent_token=PARENT, storage_api_url=URL)

        assert choice.credential is None
        assert choice.refusal is None
        mint.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_scoped_token_is_chosen_for_a_read_only_scope(self, monkeypatch) -> None:
        monkeypatch.setenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', 'true')
        mint = _mock_mint(monkeypatch, _minted_token())
        scope = SessionScope(project_ids=[42], read_only=True, scoped_token=SCOPED, confirmed=True)

        choice = await choose_queue_family_credential(scope, parent_token=PARENT, storage_api_url=URL)

        assert choice.credential == SCOPED
        assert choice.refusal is None
        mint.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_scoped_token_is_chosen_for_a_writable_scope_too(self, monkeypatch) -> None:
        # Review finding 5 (low): a writable scope narrowed to some projects sends the narrowed
        # token to the three targets as well, never the whole-stack parent when a narrower one exists.
        monkeypatch.setenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', 'true')
        scope = SessionScope(project_ids=[42], read_only=False, scoped_token='kbc_at_scoped_writable', confirmed=True)

        choice = await choose_queue_family_credential(scope, parent_token=PARENT, storage_api_url=URL)

        assert choice.credential == 'kbc_at_scoped_writable'
        assert choice.refusal is None

    @pytest.mark.asyncio
    async def test_writable_scope_without_token_gives_no_override(self, monkeypatch) -> None:
        monkeypatch.setenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', 'true')
        mint = _mock_mint(monkeypatch, _minted_token())
        scope = SessionScope(project_ids=[42], read_only=False, confirmed=True)

        choice = await choose_queue_family_credential(scope, parent_token=PARENT, storage_api_url=URL)

        assert choice.credential is None
        assert choice.refusal is None
        mint.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_read_only_scope_without_token_mints_one(self, monkeypatch) -> None:
        # The obtain-first rule: a read-only scope without a scoped token first mints a read-only
        # scoped token from the parent, and that minted token -- never the parent -- is chosen.
        monkeypatch.setenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', 'true')
        mint = _mock_mint(monkeypatch, _minted_token())
        scope = SessionScope(project_ids=[42], read_only=True, confirmed=True)

        choice = await choose_queue_family_credential(scope, parent_token=PARENT, storage_api_url=URL)

        assert choice.credential == MINTED
        assert choice.refusal is None
        assert choice.scope is not None
        assert choice.scope.scoped_token == MINTED
        assert choice.scope.scoped_expires_at is not None
        assert choice.scope.read_only is True
        mint.assert_awaited_once_with(
            URL,
            subject_token=PARENT,
            project_ids=[42],
            read_only=True,
        )

    @pytest.mark.asyncio
    async def test_read_only_scope_without_token_refuses_when_the_mint_fails(self, monkeypatch) -> None:
        # The never-fall-back rule: when the mint fails the targets get NO credential and a clear
        # refusal -- the writable parent is never chosen as a fall back.
        monkeypatch.setenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', 'true')
        _mock_mint(monkeypatch, RuntimeError('exchange unavailable'))
        scope = SessionScope(project_ids=[42], read_only=True, confirmed=True)

        choice = await choose_queue_family_credential(scope, parent_token=PARENT, storage_api_url=URL)

        assert choice.credential is None
        assert choice.refusal == READ_ONLY_SCOPE_UNBOUNDED_REFUSAL
        assert choice.scope is None
        assert PARENT not in choice.refusal

    @pytest.mark.asyncio
    async def test_read_only_scope_without_token_refuses_without_minting_when_not_allowed(self, monkeypatch) -> None:
        # allow_mint=False (the multiproject swap path, /list requests): no auth round-trip is
        # added; the refusal is chosen instead of the parent.
        monkeypatch.setenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', 'true')
        mint = _mock_mint(monkeypatch, _minted_token())
        scope = SessionScope(project_ids=[42], read_only=True, confirmed=True)

        choice = await choose_queue_family_credential(scope, parent_token=PARENT, storage_api_url=URL, allow_mint=False)

        assert choice.credential is None
        assert choice.refusal == READ_ONLY_SCOPE_UNBOUNDED_REFUSAL
        mint.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_local_server_bound_applies_with_the_switch_off(self, monkeypatch) -> None:
        # A local server (no Kubernetes ServiceAccount token) never exchanges, so its bearer
        # fallback is a path that sends a credential -- the read-only bound applies there with
        # the switch off too.
        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        monkeypatch.delenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', raising=False)
        mint = _mock_mint(monkeypatch, _minted_token())
        scope = SessionScope(project_ids=[42], read_only=True, confirmed=True)

        choice = await choose_queue_family_credential(scope, parent_token=PARENT, storage_api_url=URL, allow_mint=False)

        assert choice.credential is None
        assert choice.refusal == READ_ONLY_SCOPE_UNBOUNDED_REFUSAL
        mint.assert_not_awaited()
