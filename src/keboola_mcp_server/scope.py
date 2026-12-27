"""In-conversation multi-project scope (PSGO-261 increment 2): the ``SessionScope`` model, its
``scope_token`` round-trip, and the associated session-state keys.

Split out of ``mcp.py`` so that module can stay focused on the middleware/server wiring itself
(``mcp.py``'s ``SessionStateMiddleware``/``MultiProjectMiddleware`` both depend on this).
"""

import asyncio
import base64
import dataclasses
import functools
import gzip
import hashlib
import json
import logging
import time
import weakref
from collections.abc import Awaitable, Callable
from datetime import datetime, timezone
from http import HTTPStatus
from typing import TYPE_CHECKING, Annotated, cast

import httpx
from fastmcp.exceptions import ToolError
from pydantic import Field

from keboola_mcp_server.auth_login import (
    ScopedToken,
    exchange_scoped_token,
    introspect_token,
    list_pat_projects,
)
from keboola_mcp_server.clients.assertion import AssertionBroker, AssertionGrant
from keboola_mcp_server.clients.auth_bridge import (
    is_personal_access_token,
    is_programmatic_token,
    strip_bearer,
)
from keboola_mcp_server.config import Config, deployed_sa_token_path
from keboola_mcp_server.scope_renewal import NoProjectLeftError, Renewal, ScopeRenewals
from keboola_mcp_server.session_store.crypto import decrypt, encrypt, resolve_encryption_key

if TYPE_CHECKING:
    from keboola_mcp_server.session_store.repository import SessionStore

LOG = logging.getLogger(__name__)

SCOPE_KEY = 'project_scope'

# Declared on every write/modify/delete tool; consumed by MultiProjectMiddleware.on_call_tool to
# pick which scoped project the call targets (see multiproject.py's write branch). Optional only
# when the scope resolves the target unambiguously (a single scoped project).
PROJECT_ID_ARG = 'project_id'
ProjectIdArg = Annotated[
    str | None,
    Field(
        description=(
            'Target Keboola project id for this write. Required when the session is scoped to 2+ '
            'projects; optional (defaults to the single scoped project) otherwise.'
        )
    ),
]

# The OAuth session's DB row id (see session_store.repository.OAuthSession), stashed on
# ctx.session.state so set_project_scope can persist a newly-confirmed scope back to Postgres
# instead of only returning a scope_token. Absent for non-OAuth (PAT/header-token) sessions, which
# have no session row to persist against -- those keep relying on scope_token.
OAUTH_SESSION_ID_KEY = 'oauth_session_id'

# Set on the session state when the scope of this request was read from the Kai scope store.
KAI_STORED_SCOPE_KEY = 'kai_stored_scope'

# Set on the session state, to the reason, when the request may run read tools only.
WRITES_REFUSED_KEY = 'writes_refused'

# Per-call argument that carries the confirmed multi-project scope forward (consumed and stripped
# by SessionStateMiddleware.on_request). See SessionScope.to_token/from_token: under the server's
# default stateless-HTTP transport a fresh, empty session is built for every request (the mcp
# 2026-07-28 RC formalizes this across the spec, dropping Mcp-Session-Id/session pinning entirely),
# so nothing survives in ctx.session.state between one tool call and the next -- on one replica or
# many, even within a single process. A scope set via "set_project_scope" only persists if the
# caller resends the token it returned.
SCOPE_TOKEN_ARG = 'scope_token'


def resolve_scope_key(config: Config) -> bytes:
    """The AES-256 key used to encrypt/decrypt ``scope_token`` -- the same
    ``KBC_SESSION_ENCRYPTION_KEY`` OAuth sessions already encrypt their stored credentials with
    (shared across replicas when configured, otherwise a process-local fallback -- see
    ``session_store.crypto.resolve_encryption_key``). ``scope_token`` may carry a live
    ``scoped_token`` bearer credential, so it needs the same at-rest protection OAuth sessions
    get, not just a signature -- see the "Security hardening" RFC increment.
    """
    return resolve_encryption_key(config.session_encryption_key)


def resolve_scope_binding_aad(storage_token: str | None) -> bytes | None:
    """Binds a `scope_token` to the caller's own presented Storage token on the deployed server,
    so a token minted while serving one caller's request fails authentication if replayed by a
    different caller who obtained the ciphertext some other way (a leaked transcript, client-side
    logs) but doesn't hold the matching bearer credential -- see the "Security hardening" RFC
    increment. Encryption alone (`SessionScope.to_token`) only stops a passive eavesdropper from
    reading the embedded live `scoped_token`; it does nothing to stop this replay, which needs no
    key at all, only the opaque string itself.

    A no-op (returns None) on a local server: a `login` session already grants the whole stack to
    its single local user, so there is no cross-caller boundary to enforce, and the caller's own
    presented token there is not a stable value to bind to (it may itself get narrowed to a scoped
    token between calls -- see `SessionStateMiddleware._resolve_local_tokens`).
    """
    if not deployed_sa_token_path() or not storage_token:
        return None
    # Normalize a `Bearer `-prefixed inbound token so the seal side (KeboolaClient.bearer_token,
    # always stripped) and the unseal side (config.storage_token, stripped on most but not
    # necessarily every inbound path) can never drift on the scheme alone.
    return hashlib.sha256(strip_bearer(storage_token).encode('utf-8')).digest()


class KaiScopeUnreadable(ToolError):
    """A conversation may hold a confirmed scope that cannot be read back: the lookup failed, or the scope
    names a project the token no longer reaches.

    Raised rather than treated as "no scope", which would run the call with the writable credential although
    the user may have confirmed a read-only scope. A `ToolError`, so the reason reaches the caller also when it
    is raised in a middleware."""

    def __init__(self) -> None:
        super().__init__(
            'The project scope of this conversation could not be read, so nothing was run. Retry; if it keeps '
            'failing, call "get_accessible_projects" and then "set_project_scope" again (with read_only=true if '
            'the scope was read-only).'
        )


class KaiUserUnknown(Exception):
    """A personal access token whose person cannot be resolved, so a stored read-only scope of the
    conversation cannot be ruled out."""


PAT_WRITES_REFUSAL = (
    'This conversation is called with a personal access token and the server cannot tell whether a read-only '
    'scope was confirmed in it, so write tools are refused. Read tools work. To run write tools, call with a '
    'session sign-in instead of a personal access token.'
)


class ScopeTokenUnreadable(ValueError):
    """A ``scope_token`` was sent but could not be decrypted under any binding this request can
    offer.

    Raised rather than silently treated as "no scope": the caller believes it is working inside the
    scope that token names, and the fallbacks below it (the persisted OAuth scope, the auto-leased
    default) resolve to a *different* project -- so a write tool would quietly run against the
    caller's own project instead of the one they think they are in. For a provisioned project the
    handle is the only pointer that exists, so losing it silently also strands an unclaimed project
    (see the remote_agent_provisioning RFC).
    """


def resolve_provisioned_binding_aad(oauth_session_id: str | None) -> bytes | None:
    """Binds a provisioned project's handle to the OAuth session it was minted for.

    Deliberately *not* `resolve_scope_binding_aad`: that binds to the caller's current Keboola
    access token, which the deployed server rotates roughly hourly (`load_access_token`), while this
    handle has to stay readable for as long as the project is unclaimed -- the ~2 h of PAYG credits
    the feature exists to give an agent. Binding to the rotating credential makes the handle
    undecryptable at the first rotation, which silently strands the project and tempts the agent
    into provisioning a second one. The OAuth session id is stable for the session's whole life and
    is just as unavailable to a different caller, so it binds exactly as tightly.

    A no-op (returns None) on a local server, and for a caller with no OAuth session at all -- the
    newcomer this feature exists for holds no credential to bind to. See `resolve_scope_binding_aad`
    for why a local server needs no binding.

    Unlike that function this does not hash, because here hashing would protect nothing. AAD is
    never transmitted (`crypto.encrypt`): it is bound into the auth tag and must be re-supplied by
    whoever decrypts, so the value never leaves the server and a digest of it is exactly as
    guessable as the id itself -- which is not a secret in the first place. The security is the AES
    key, not the label. `resolve_scope_binding_aad` hashes because its input *is* a live credential
    and keeping that out of a second buffer is worth something; an opaque session id is not.
    """
    if not deployed_sa_token_path() or not oauth_session_id:
        return None
    # The prefix domain-separates this from any other binding, so the two can never collide on a
    # value that happens to appear in both roles.
    return f'oauth-session:{oauth_session_id}'.encode()


@dataclasses.dataclass(frozen=True)
class SessionScope:
    """In-conversation multi-project scope (PSGO-261 increment 2).

    Persisted on the session across the per-request state rebuild. ``project_ids`` is the
    user-selected set; ``scoped_token`` is the child access token minted by /v1/auth/pat/exchange
    and narrowed to those projects (re-minted from the parent when near expiry).
    """

    project_ids: list[int]
    read_only: bool = False
    scoped_token: str | None = None
    scoped_expires_at: float | None = None
    confirmed: bool = False
    """True once the user has explicitly chosen a scope via ``set_project_scope``. The default
    auto-leased scope is unconfirmed, which gates data tools until the user decides."""
    narrowed: bool = False
    """True once a lost membership has dropped projects. A write then names its project until the scope is chosen
    again."""
    provisioned_session_id: str | None = None
    """The session-store row holding the credentials of a project provisioned by ``create_project``
    on a server with no local credential file (the deployed one) -- see the remote_agent_provisioning
    RFC.

    Only the row id travels in the ``scope_token``, never the Keboola tokens themselves: those stay
    encrypted in Postgres, are refreshed server-side, and are revoked outright when the human claims
    the project. So the worst a leaked ``scope_token`` yields is a handle that the claim (or an
    explicit revoke) has already turned into nothing -- unlike ``scoped_token`` above, which is a
    live credential and the reason this whole value is encrypted rather than signed."""

    @property
    def active_project_id(self) -> int | None:
        return self.project_ids[0] if self.project_ids else None

    def storage_bearer(self, parent_token: str) -> str:
        """The Bearer a per-project client sends to Storage and the other Connection services.

        The scoped token when there is one (a read-only scope's token is read-only, so Connection
        enforces it too), otherwise the parent.
        """
        return self.scoped_token or parent_token

    def bridge_subject(self, parent_token: str) -> str | None:
        """The credential the auth-bridge resolves a project's Storage token from, or None to use the Bearer.

        A read-only scope resolves through the writable parent: the bridge never receives a
        read-only credential, and read-only is enforced by the read-only clients of this server.
        """
        return parent_token if self.read_only else None

    @property
    def has_usable_token(self) -> bool:
        """Whether the scope holds a scoped token which is not expired or about to."""
        return self.scoped_token is not None and not self.is_near_expiry

    @property
    def is_near_expiry(self) -> bool:
        if self.scoped_expires_at is None:
            return False
        return time.time() >= (self.scoped_expires_at - 60)

    def to_token(self, key: bytes, *, aad: bytes | None = None) -> str:
        """Encrypts this scope into the opaque ``scope_token`` a caller resends on later calls.

        AES-GCM (authenticated encryption), not a bare signature: this may carry a live
        ``scoped_token`` bearer credential, which must not be recoverable by anyone without the
        key -- unlike a JWS, whose payload is trivially base64+gunzip-recoverable regardless of
        whether the signature itself can be forged. See the "Security hardening" RFC increment.

        ``aad``, typically ``resolve_scope_binding_aad(caller's storage token)``, additionally
        binds the ciphertext to the caller it was minted for -- pass the *same* value to
        ``from_token`` or decryption fails. Without it, encryption alone stops eavesdropping but
        not replay by a different caller who obtains the opaque string some other way.
        """
        plaintext = gzip.compress(json.dumps(dataclasses.asdict(self)).encode('utf-8'))
        return base64.urlsafe_b64encode(encrypt(plaintext, key, aad)).decode('ascii').rstrip('=')

    @classmethod
    def from_token(cls, token: str, key: bytes, *, aad: bytes | None = None) -> 'SessionScope':
        """Inverse of ``to_token``. Raises on a missing/invalid/tampered/wrong-key/wrong-aad
        token -- callers should treat any exception as "no scope" rather than fail the request.
        """
        padded = token + '=' * (-len(token) % 4)
        plaintext = decrypt(base64.urlsafe_b64decode(padded), key, aad)
        data = json.loads(gzip.decompress(plaintext).decode('utf-8'))
        # Ignore any unknown keys rather than raising -- forward-compat if a future field is added
        # to SessionScope after this token was minted.
        known_fields = {f.name for f in dataclasses.fields(cls)}
        return cls(**{k: v for k, v in data.items() if k in known_fields})


READ_ONLY_TOKEN_LIMIT_REFUSAL = (
    'Connection refused to issue a read-only token for this read-only conversation: the limit of newly issued '
    'tokens for your user is reached. Nothing was run. Wait up to 15 minutes and retry.'
)
# A token this close to its expiry is minted again.
_TOKEN_EXPIRY_MARGIN_SECONDS = 60
# The oldest token is dropped above this; a token of a personal access token can live as long as its parent.
_MAX_CACHED_TOKENS = 10_000


@dataclasses.dataclass(eq=False)
class _Mint:
    """What the calls minting for one cache key share while any of them is running."""

    lock: asyncio.Lock = dataclasses.field(default_factory=asyncio.Lock)
    failures: int = 0
    failure: tuple[frozenset[int], Exception] | None = None
    """The projects of the last failed mint and what it raised."""


class ReadOnlyTokenCache:
    """The read-only tokens of Kai conversations, whose stored scope keeps none. Connection limits how many
    tokens a person may be issued, so one is reused for its lifetime.

    A token is found only by the same stack, conversation and caller credential (hence the same person, and no
    wider credential than the one that minted it), and only for the projects it was minted for. Held in the
    memory of one process; no writable token is ever held.
    """

    def __init__(self) -> None:
        self._tokens: dict[tuple[str, str, bytes], ScopedToken] = {}
        self._mints: weakref.WeakValueDictionary[tuple[str, str, bytes], _Mint] = weakref.WeakValueDictionary()

    @staticmethod
    def key(storage_api_url: str, conversation_id: str, parent_token: str) -> tuple[str, str, bytes]:
        return storage_api_url, conversation_id, hashlib.sha256(strip_bearer(parent_token).encode('utf-8')).digest()

    async def get_or_mint(
        self, key: tuple[str, str, bytes], project_ids: list[int], mint: Callable[[], Awaitable[ScopedToken]]
    ) -> ScopedToken:
        """The held token of `key` for exactly `project_ids`, or a new one from `mint`. Concurrent calls of one
        key mint once, and those waiting for a mint that fails get its failure."""
        state = self._mints.get(key)
        if state is None:
            state = self._mints[key] = _Mint()
        failures_before = state.failures
        async with state.lock:
            token = self._tokens.get(key)
            if token is not None and set(token.project_ids) == set(project_ids) and self._is_fresh(token):
                return token
            projects = frozenset(project_ids)
            # A mint that failed while this call waited answers it too; a later one tries again.
            if state.failures != failures_before and state.failure is not None and state.failure[0] == projects:
                raise state.failure[1]
            try:
                token = await mint()
            except Exception as e:
                state.failures += 1
                state.failure = projects, e
                raise
            if token.read_only and self._is_fresh(token):
                self._prune()
                self._tokens[key] = token
            return token

    def discard(self, key: tuple[str, str, bytes], access_token: str | None = None) -> None:
        """Forgets the token of `key`; with `access_token` only while it is still that one."""
        token = self._tokens.get(key)
        if token is not None and (access_token is None or token.access_token == access_token):
            del self._tokens[key]

    @staticmethod
    def _is_fresh(token: ScopedToken) -> bool:
        return time.time() < token.expires_at - _TOKEN_EXPIRY_MARGIN_SECONDS

    def _prune(self) -> None:
        for key in [k for k, t in self._tokens.items() if not self._is_fresh(t)]:
            del self._tokens[key]
        while len(self._tokens) >= _MAX_CACHED_TOKENS:
            del self._tokens[next(iter(self._tokens))]


# Sent nowhere: what a client of an unbounded read-only session fails with.
READ_ONLY_SCOPE_UNBOUNDED_REFUSAL = (
    'This session is read-only but holds no read-only scoped token, and one could not be obtained from the '
    'parent credential. The writable parent credential is not used instead. Re-confirm the scope with '
    'set_project_scope, or sign in again.'
)


def note_refused_mint(broker: AssertionBroker, error: Exception) -> None:
    """Keeps why this request got no read-only token, when that is worth telling the caller."""
    if isinstance(error, httpx.HTTPStatusError) and error.response.status_code == HTTPStatus.TOO_MANY_REQUESTS:
        broker.read_only_refusal = READ_ONLY_TOKEN_LIMIT_REFUSAL


async def renew_scoped_token(
    renewals: ScopeRenewals,
    storage_api_url: str,
    *,
    credential: str,
    project_ids: list[int],
    read_only: bool,
    mint: Callable[[list[int]], Awaitable[ScopedToken]] | None = None,
) -> Renewal:
    """A scoped token for `project_ids`, or for those left, minted from `credential`. See `ScopeRenewals.renew`.

    :param mint: Replaces the plain token exchange, for a caller which reuses tokens."""

    def _exchange(ids: list[int]) -> Awaitable[ScopedToken]:
        return exchange_scoped_token(storage_api_url, subject_token=credential, project_ids=ids, read_only=read_only)

    return await renewals.renew(
        renewals.key(storage_api_url, credential, project_ids, read_only),
        project_ids,
        mint=mint or _exchange,
        introspect=lambda: (list_pat_projects if is_personal_access_token(credential) else introspect_token)(
            storage_api_url, subject_token=credential
        ),
        personal_token=is_personal_access_token(credential),
        read_only=read_only,
    )


def with_renewed_token(scope: SessionScope, renewal: Renewal) -> SessionScope:
    """The scope with the renewed token, narrowed to its projects when some were lost. A writable token is not kept
    for a read-only scope: the parent narrowed per request is used instead, behind clients that refuse writes."""
    if renewal.narrowed:
        scope = dataclasses.replace(scope, project_ids=list(renewal.project_ids), narrowed=True)
    minted = renewal.token
    if scope.read_only and not minted.read_only:
        return dataclasses.replace(scope, scoped_token=None, scoped_expires_at=None)
    return dataclasses.replace(scope, scoped_token=minted.access_token, scoped_expires_at=minted.expires_at)


async def ensure_read_only_token(
    scope: SessionScope | None,
    *,
    parent_token: str,
    storage_api_url: str,
    broker: AssertionBroker | None = None,
    cache: ReadOnlyTokenCache | None = None,
    conversation_id: str | None = None,
    renewals: ScopeRenewals | None = None,
) -> SessionScope | None:
    """``scope`` with a read-only scoped token when it is read-only and holds none (a scope restored from a
    store that keeps no token, or an earlier failed exchange). Returned unchanged when the mint fails;
    `exchange_grant` then refuses it, naming the reason when `broker` was given one.

    With `cache` and `conversation_id` the token is reused by later requests of the conversation, until it
    nears expiry, the scope changes or `broker` finds it refused.

    With `renewals`, a project the person has lost is dropped from the returned scope.

    :raises NoProjectLeftError: With `renewals`, none of the projects of the scope is left."""
    key = None
    if cache is not None and conversation_id:
        key = cache.key(storage_api_url, conversation_id, parent_token)
    if scope is None:
        return scope
    if not scope.read_only:
        if key is not None:
            cache.discard(key)
        return scope
    if scope.has_usable_token or not is_programmatic_token(parent_token):
        return scope

    subject_token = strip_bearer(parent_token)

    def _exchange(project_ids: list[int]) -> Awaitable[ScopedToken]:
        return exchange_scoped_token(
            storage_api_url, subject_token=subject_token, project_ids=project_ids, read_only=True
        )

    async def _mint(project_ids: list[int]) -> ScopedToken:
        if key is None:
            return await _exchange(project_ids)
        return await cache.get_or_mint(key, project_ids, functools.partial(_exchange, project_ids))

    left = None
    try:
        if renewals is None:
            minted = await _mint(scope.project_ids)
        else:
            renewal = await renew_scoped_token(
                renewals,
                storage_api_url,
                credential=subject_token,
                project_ids=scope.project_ids,
                read_only=True,
                mint=_mint,
            )
            minted = renewal.token
            if renewal.narrowed:
                # In the order of the scope; a cached token may have been minted for another order.
                left = renewal.project_ids
    except NoProjectLeftError:
        raise
    except Exception as e:
        LOG.warning(f'Could not mint a read-only scoped token for a read-only scope: {e}', exc_info=True)
        if broker is not None:
            note_refused_mint(broker, e)
        return scope
    if not minted.read_only:
        LOG.warning('Asked for a read-only scoped token and got a writable one; not using it.')
        return scope
    if key is not None and broker is not None:
        broker.on_expired(minted.access_token, functools.partial(cache.discard, key, minted.access_token))
    if left is not None:
        scope = dataclasses.replace(scope, project_ids=left, narrowed=True)
    return dataclasses.replace(scope, scoped_token=minted.access_token, scoped_expires_at=minted.expires_at)


def exchange_grant(broker: AssertionBroker, scope: SessionScope | None, *, parent_token: str) -> AssertionGrant:
    """THE one place that chooses which credential is exchanged for an assertion: the scoped token while the
    scope holds an unexpired one, never the writable parent of a read-only scope, the caller's credential
    otherwise."""
    if scope is not None and scope.has_usable_token:
        return AssertionGrant(broker, credential=strip_bearer(cast(str, scope.scoped_token)))
    if scope is not None and scope.read_only:
        return AssertionGrant(broker, refusal=broker.read_only_refusal or READ_ONLY_SCOPE_UNBOUNDED_REFUSAL)
    return AssertionGrant(broker, credential=strip_bearer(parent_token))


async def persist_scope(session_store: 'SessionStore', session_id: str, scope: SessionScope) -> None:
    """Writes the whole of ``scope`` onto the OAuth session row ``session_id``: a confirmation by
    ``set_project_scope``."""
    await session_store.update_scope(
        session_id,
        project_ids=scope.project_ids,
        read_only=scope.read_only,
        confirmed=scope.confirmed,
        scoped_token=scope.scoped_token,
        scoped_expires_at=(
            datetime.fromtimestamp(scope.scoped_expires_at, tz=timezone.utc)
            if scope.scoped_expires_at is not None
            else None
        ),
    )


async def persist_scoped_token(session_store: 'SessionStore', session_id: str, scope: SessionScope) -> None:
    """Writes a re-minted ``scoped_token`` onto the OAuth session row, only while the row still holds the scope
    the token was minted for. A scope confirmed meanwhile is kept."""
    await session_store.update_scoped_token(
        session_id,
        project_ids=scope.project_ids,
        read_only=scope.read_only,
        confirmed=scope.confirmed,
        scoped_token=scope.scoped_token,
        scoped_expires_at=(
            datetime.fromtimestamp(scope.scoped_expires_at, tz=timezone.utc)
            if scope.scoped_expires_at is not None
            else None
        ),
    )


async def persist_narrowed_scope(
    session_store: 'SessionStore',
    session_id: str,
    scope: SessionScope,
    *,
    previous_project_ids: list[int],
    previous_expires_at: datetime | None,
) -> bool:
    """Writes a scope narrowed to the projects the person still has, with its token, onto the OAuth session row,
    only while the row still holds `previous_project_ids` with the token expiring at `previous_expires_at`.

    :return: True if this call changed the row.
    """
    return await session_store.narrow_scope(
        session_id,
        previous_project_ids=previous_project_ids,
        previous_expires_at=previous_expires_at,
        project_ids=scope.project_ids,
        read_only=scope.read_only,
        confirmed=scope.confirmed,
        scoped_token=scope.scoped_token,
        scoped_expires_at=(
            datetime.fromtimestamp(scope.scoped_expires_at, tz=timezone.utc)
            if scope.scoped_expires_at is not None
            else None
        ),
    )
