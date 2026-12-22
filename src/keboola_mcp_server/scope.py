"""In-conversation multi-project scope (PSGO-261 increment 2): the ``SessionScope`` model, its
``scope_token`` round-trip, and the associated session-state keys.

Split out of ``mcp.py`` so that module can stay focused on the middleware/server wiring itself
(``mcp.py``'s ``SessionStateMiddleware``/``MultiProjectMiddleware`` both depend on this).
"""

import base64
import dataclasses
import gzip
import hashlib
import json
import logging
import time
from datetime import datetime, timezone
from typing import TYPE_CHECKING, Annotated

from pydantic import Field

from keboola_mcp_server.auth_login import exchange_scoped_token
from keboola_mcp_server.clients.auth_bridge import is_programmatic_token, strip_bearer
from keboola_mcp_server.config import Config, deployed_sa_token_path, pass_on_bearer_enabled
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
        With the pass-on switch on (DMD-3510) no exchange runs at all, so this value is never sent
        anywhere -- the queue-family targets get `storage_bearer()` instead, the credential that
        bounds the session.
        """
        return parent_token if self.read_only else None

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


# The clear error the three queue-family targets fail with when a read-only scope cannot be
# bounded (DMD-3510 review follow-up). Never contains credential material.
READ_ONLY_SCOPE_UNBOUNDED_REFUSAL = (
    'This session is read-only but holds no read-only scoped token, and one could not be obtained '
    'from the parent credential. Refusing the call to jobs-queue, AI-service and sync-actions '
    'rather than sending the writable parent credential. Re-confirm the scope with '
    'set_project_scope, or sign in again.'
)


@dataclasses.dataclass(frozen=True)
class QueueFamilyChoice:
    """The outcome of the single queue-family credential choice for one request (DMD-3510).

    ``credential`` is what the jobs-queue/AI-service/sync-actions clients send; ``refusal`` is set
    when they must get no credential at all (any call through them fails with that clear error);
    ``scope`` carries the scope updated with a freshly minted scoped token, when one was obtained.
    """

    credential: str | None = None
    refusal: str | None = None
    scope: SessionScope | None = None


async def choose_queue_family_credential(
    scope: SessionScope | None,
    *,
    parent_token: str,
    storage_api_url: str,
    allow_mint: bool = True,
) -> QueueFamilyChoice:
    """THE one place that chooses the credential for the jobs-queue/AI-service/sync-actions
    targets (DMD-3510 and its security-review follow-up). Every caller -- the base session client
    in ``on_request``, the fanned-out per-project clients in ``multiproject.py``, the preview
    route -- delegates here, so the bound is chosen once and cannot drift between call sites.

    The rules, in order:

    * No scope, or a parent that is not a ``kbc_at_``/``kbc_pat_`` token: no override -- those
      credential kinds keep the present path.
    * The bearer path is not the active one (switch off on a deployed server): no override --
      the auth-bridge exchange path stays exactly as today.
    * The scope carries a scoped token: that token, for read-only and writable scopes alike (the
      narrowed credential, never the whole-stack parent when a narrower one exists).
    * A writable scope without a token: no override -- the parent, as today.
    * A read-only scope without a scoped token NEVER yields the writable parent: first obtain
      (mint) a read-only scoped token from the parent; when that fails -- or minting is not
      allowed on this request (``allow_mint=False``, e.g. capability-discovery /list requests
      that must add no auth round-trips) -- the targets get no credential and any call through
      them fails with ``READ_ONLY_SCOPE_UNBOUNDED_REFUSAL``.
    """
    if scope is None or not is_programmatic_token(parent_token):
        return QueueFamilyChoice()
    if not (pass_on_bearer_enabled() or not deployed_sa_token_path()):
        return QueueFamilyChoice()
    if scope.scoped_token:
        return QueueFamilyChoice(credential=scope.scoped_token)
    if not scope.read_only:
        return QueueFamilyChoice()
    if not allow_mint:
        return QueueFamilyChoice(refusal=READ_ONLY_SCOPE_UNBOUNDED_REFUSAL)
    try:
        minted = await exchange_scoped_token(
            storage_api_url,
            subject_token=strip_bearer(parent_token),
            project_ids=scope.project_ids,
            read_only=True,
        )
    except Exception as e:
        # No token material in the log or the refusal: the parent stays out of both.
        LOG.warning(f'Could not mint a read-only scoped token for a read-only scope: {e}', exc_info=True)
        return QueueFamilyChoice(refusal=READ_ONLY_SCOPE_UNBOUNDED_REFUSAL)
    return QueueFamilyChoice(
        credential=minted.access_token,
        scope=dataclasses.replace(scope, scoped_token=minted.access_token, scoped_expires_at=minted.expires_at),
    )


async def persist_scope(session_store: 'SessionStore', session_id: str, scope: SessionScope) -> None:
    """Writes ``scope`` onto the OAuth session row ``session_id`` -- shared by ``set_project_scope``
    (a fresh confirmation) and ``SessionStateMiddleware.on_request`` (a near-expiry re-mint), so both
    persist a refreshed ``scoped_token`` the same way."""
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
