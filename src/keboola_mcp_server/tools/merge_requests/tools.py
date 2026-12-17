"""Merge-request tools: the Keboola Branches 2.0 (non-SOX) promotion flow for a development branch.

Read and review-state tools work from any session. `create_merge_request` runs only from a development-branch
session (the branch is its implicit argument; the middleware denies it on production, see
`ToolsFilteringMiddleware.authorize_tool_call`). Request review, merge, conflicts and resolve act on the session
branch's merge request when the id is omitted, and on an explicit `merge_request_id` from a production session too:
kbc-ui blocks Kai in a branch whose merge request is `in_review` / `approved`, which is exactly when those steps are
needed, so the production chat is the way to finish. A session on another development branch never acts on a
foreign branch's merge request; it hands the user off (branch name + UI link, or the production route).
"""

import asyncio
import logging
import re
import time
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass
from functools import cached_property
from typing import Annotated, Any

import httpx
from fastmcp import Context
from fastmcp.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import Field, ValidationError

from keboola_mcp_server.authorization import get_authorization_config
from keboola_mcp_server.clients.base import NEVER_SENT_ERRORS, JsonDict
from keboola_mcp_server.clients.client import BranchNotFoundError, KeboolaClient
from keboola_mcp_server.errors import tool_errors
from keboola_mcp_server.links import Link, ProjectLinksManager
from keboola_mcp_server.mcp import (
    TOKEN_INFO_VAR,
    KeboolaMcpServer,
    ToonCompactFunctionTool,
    process_concurrently,
    unwrap_results,
)
from keboola_mcp_server.scope import ProjectIdArg
from keboola_mcp_server.tools.constants import MERGE_REQUEST_BRANCH_ONLY_MESSAGE, MERGE_REQUEST_TOOLS_TAG
from keboola_mcp_server.tools.merge_requests.conflicts import (
    build_config_conflict,
    compose_resolution,
    diff_warnings,
)
from keboola_mcp_server.tools.merge_requests.http_errors import error_body
from keboola_mcp_server.tools.merge_requests.models import (
    ActivityEvent,
    AutoMergeStrategy,
    ChangedConfig,
    ConfigConflict,
    ConflictRef,
    MergeRequest,
    MergeRequestConflictsOutput,
    MergeRequestDetail,
    MergeRequestsDetailOutput,
    MergeRequestsListOutput,
    MergeRequestStateFilter,
    MergeResult,
    ResolveConflictResult,
    ResolvedConfiguration,
    StorageChanges,
    TakeMode,
)
from keboola_mcp_server.tools.merge_requests.status import (
    TERMINAL_STATES,
    LastRefusal,
    SessionContext,
    build_next_step,
    build_status,
    derive_state,
    same_id,
)
from keboola_mcp_server.tools.merge_requests.storage_changes import (
    UNEXPECTED_RESPONSE_REASON,
    parse_storage_changes,
    storage_changes_from_error,
    storage_changes_unavailable,
)
from keboola_mcp_server.utils import next_poll_interval

LOG = logging.getLogger(__name__)

# The raw states in which the source branch exists and is not locked; only then are its storage changes read.
_STORAGE_CHANGES_STATES: frozenset[str] = frozenset({'development', 'in_review', 'approved'})

MERGE_CONFLICT_CODE = 'storage.mergeRequests.validation'
MERGE_NOT_READY_CODE = 'storage.mergeRequests.notReadyToMerge'
# The backend's duplicate-MR message: 'There is already a merge request (123) created from branch "456"'
# (`InvalidBranchException::createMergeRequestExists`); it carries no dedicated `code`.
_DUPLICATE_MR_RE = re.compile(r'already a merge request \((\d+)\)')
# Storage job statuses after which the job never changes again (same set as workspace.py's poller).
STORAGE_JOB_TERMINAL_STATUSES = frozenset({'success', 'error', 'warning', 'terminated', 'cancelled', 'canceled'})
MERGE_JOB_TIMEOUT_SEC = 600.0

ROLE_DENIED_MESSAGE = (
    'Your project role may not permit this merge-request action (a project admin with role "admin" or "share" can '
    'do it), or the merge request is no longer open.'
)
STATE_TRANSITION_DENIED_MESSAGE = (
    'The merge request is not in a state that allows this action. Read its status with get_merge_requests and '
    'follow allowed_actions / next_step.'
)


def add_merge_request_tools(mcp: KeboolaMcpServer) -> None:
    """Add merge-request tools to the MCP server."""
    read_only = ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False)
    # Repo convention: creating a new object is not destructive; replacing or deleting existing content is.
    # `resolve_merge_request_conflict` rebases (replaces) a configuration version and can delete it.
    # Only `update_merge_request` is idempotent (it sets absolute values); the state transitions and the merge
    # are events, and a client must not retry them as if they were.
    destructive = ToolAnnotations(readOnlyHint=False, destructiveHint=True, idempotentHint=False, openWorldHint=False)
    set_fields = ToolAnnotations(readOnlyHint=False, destructiveHint=True, idempotentHint=True, openWorldHint=False)
    write = ToolAnnotations(readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=False)
    for fn, annotations in (
        (get_merge_requests, read_only),
        (create_merge_request, write),
        (update_merge_request, set_fields),
        (request_merge_request_review, write),
        (approve_merge_request, write),
        (request_merge_request_changes, write),
        (merge_merge_request, destructive),
        (get_merge_request_conflicts, read_only),
        (resolve_merge_request_conflict, destructive),
    ):
        mcp.add_tool(ToonCompactFunctionTool.from_function(fn, annotations=annotations, tags={MERGE_REQUEST_TOOLS_TAG}))
    LOG.info('Merge-request tools added to the MCP server.')


# ---- shared plumbing --------------------------------------------------------------------------------------


@dataclass
class _MrContext:
    """Everything a merge-request tool needs besides the MR itself, loaded once per call."""

    client: KeboolaClient
    token_info: Mapping[str, Any]
    branches: list[JsonDict]
    links: ProjectLinksManager
    header_read_only: bool = False  # the `X-Read-Only-Mode` header gate (ToolAuthorizationMiddleware)

    @property
    def admin_id(self) -> Any:
        admin = self.token_info.get('admin')
        return admin.get('id') if isinstance(admin, Mapping) else None

    @property
    def can_write(self) -> bool:
        """
        Whether a write recommended by `next_step` could actually be performed by this session. Mirrors the
        `ToolsFilteringMiddleware` role rules plus the read-only gates (`X-Read-Only-Mode`, read-only client).
        `X-Allowed-Tools` / `X-Disallowed-Tools` are not modelled here.
        """
        if self.header_read_only or getattr(self.client, 'readonly', False) is True:
            return False
        admin = self.token_info.get('admin')
        role = str(admin.get('role') or '').lower() if isinstance(admin, Mapping) else ''
        if role == 'readonly':
            return False
        return role in ('admin', 'share') or bool(self.client.bearer_token)

    @cached_property
    def branch_names(self) -> dict[str, str]:
        return {str(b['id']): str(b.get('name') or b['id']) for b in self.branches if 'id' in b}

    @property
    def default_branch(self) -> JsonDict:
        for branch in self.branches:
            if branch.get('isDefault'):
                return branch
        raise ToolError('The project has no default branch; cannot resolve the merge target.')

    @property
    def session_branch(self) -> JsonDict | None:
        """The session's development branch, or None on the production branch."""
        if self.client.branch_id is None:
            return None
        for branch in self.branches:
            if same_id(branch.get('id'), self.client.branch_id):
                return branch
        raise ToolError(
            f'The session branch (id {self.client.branch_id}) no longer exists; it was probably merged and is being '
            'deleted. Tell the user to open a session on the production branch to continue.'
        )

    def session(self, mr: Mapping[str, Any]) -> SessionContext:
        branch_from_id = (mr.get('branches') or {}).get('branchFromId')
        on_mr_branch = self.client.branch_id is not None and same_id(branch_from_id, self.client.branch_id)
        return SessionContext(
            on_mr_branch=on_mr_branch, can_write=self.can_write, on_production=self.client.branch_id is None
        )

    def branch_from_name(self, mr: Mapping[str, Any]) -> str | None:
        branch_from_id = (mr.get('branches') or {}).get('branchFromId')
        return self.branch_names.get(str(branch_from_id)) if branch_from_id is not None else None

    def mr_links(self, mr: Mapping[str, Any]) -> list[Link]:
        branch_from_id = (mr.get('branches') or {}).get('branchFromId')
        if branch_from_id is None:
            return []
        return [self.links.get_merge_request_link(branch_from_id, str(mr.get('title') or ''))]

    def branch_url(self, mr: Mapping[str, Any]) -> str | None:
        """The UI page of the MR on its source branch, for the handoff texts (None once the branch is gone)."""
        links = self.mr_links(mr)
        return links[0].url if links else None

    @property
    def project_url(self) -> str:
        return self.links.get_project_detail_link().url

    def status_kwargs(self, mr: Mapping[str, Any]) -> dict[str, Any]:
        """The session- and navigation-related arguments every `build_status` call takes."""
        return {
            'admin_id': self.admin_id,
            'session': self.session(mr),
            'branch_from_name': self.branch_from_name(mr),
            'branch_url': self.branch_url(mr),
            'project_url': self.project_url,
        }

    async def branch_client(self, mr: Mapping[str, Any]) -> KeboolaClient:
        """
        A client scoped to the MR's source branch for the branch-scoped `/diff` and `/rebase` endpoints. On the
        MR's own branch it is the session client; from production it is built on `branchFromId` (one branch-detail
        call), so the conflict flow works from a production session with an explicit `merge_request_id`.
        """
        branch_from_id = (mr.get('branches') or {}).get('branchFromId')
        if branch_from_id is None:
            raise ToolError(
                f'Merge request {mr.get("id")} is already {derive_state(mr)} and its source branch is gone; there '
                'are no conflicts to work on.'
            )
        try:
            return await self.client.with_branch_id(str(branch_from_id))
        except BranchNotFoundError as exc:
            name = self.branch_from_name(mr)
            where = f"Branch '{name}' (id {branch_from_id})" if name else f'Branch {branch_from_id}'
            raise ToolError(
                f'{where} of merge request {mr.get("id")} no longer exists (a development branch is deleted after '
                'its merge request is merged); there is nothing to resolve. Check get_merge_requests.'
            ) from exc


async def _load(ctx: Context) -> _MrContext:
    client = KeboolaClient.from_state(ctx.session.state)
    token_info = TOKEN_INFO_VAR.get(None)
    if not isinstance(token_info, Mapping):
        # Not called through ToolsFilteringMiddleware (which verifies the token for this call).
        token_info = await client.storage_client.verify_token()
    branches = await client.storage_client.branches_list()
    owner = token_info.get('owner')
    project_id = str(owner.get('id')) if isinstance(owner, Mapping) else await client.storage_client.project_id()
    # Project-level links (no session-branch prefix): a merge request lives on its own source branch.
    links = ProjectLinksManager(base_url=client.storage_api_url, project_id=project_id, branch_id=None)
    _, _, header_read_only = get_authorization_config()
    return _MrContext(
        client=client, token_info=token_info, branches=branches, links=links, header_read_only=header_read_only
    )


def _error_message(exc: httpx.HTTPStatusError) -> str:
    body = error_body(exc)
    return str(body.get('error') or body.get('message') or exc)


@asynccontextmanager
async def _mapped_write_errors() -> AsyncIterator[None]:
    """
    Every MR write maps the backend's 403 (role) and 422 (state machine) onto one clear message carrying the
    backend's text; other statuses pass through unchanged.
    """
    try:
        yield
    except httpx.HTTPStatusError as exc:
        status = exc.response.status_code
        if status in (403, 422):
            body = error_body(exc)
            error = body.get('error') or body.get('message')
            detail = f'The backend refused it: {error} ' if error else ''
            if status == 403:
                raise ToolError(f'{detail}{ROLE_DENIED_MESSAGE}') from exc
            # 422 "The marking does not enable the transition": the action is not allowed from the merge
            # request's current state (e.g. approving an already approved one).
            raise ToolError(f'{detail}{STATE_TRANSITION_DENIED_MESSAGE}') from exc
        raise


def _parse_conflicts(raw: Any) -> list[ConflictRef]:
    if not isinstance(raw, list):
        return []
    return [ConflictRef.from_api(item) for item in raw if isinstance(item, Mapping)]


def _build_detail(
    c: _MrContext,
    mr: Mapping[str, Any],
    *,
    conflicts: Sequence[ConflictRef] | None,
    with_activity_log: bool,
    storage_changes: StorageChanges | None = None,
) -> MergeRequestDetail:
    summary = MergeRequest.from_api(mr, branch_names=c.branch_names, links=c.mr_links(mr))
    activity_log = mr.get('activityLog')
    return MergeRequestDetail(
        **summary.model_dump(),
        status=build_status(mr, conflicts=conflicts, storage_changes=storage_changes, **c.status_kwargs(mr)),
        changed_configurations=ChangedConfig.list_from_change_log(mr.get('changeLog')),
        activity_log=(
            [ActivityEvent.from_api(e) for e in activity_log if isinstance(e, Mapping)]
            if with_activity_log and isinstance(activity_log, list)
            else None
        ),
    )


async def _live_conflicts(c: _MrContext, mr: Mapping[str, Any]) -> list[ConflictRef]:
    """
    The merge request's live conflict list; `[]` once it is published or canceled. The backend's `/conflicts`
    endpoint compares the source branch with production, and a merged branch no longer exists (the call fails
    with 500), so a terminal merge request is never asked for conflicts.
    """
    if mr.get('state') in TERMINAL_STATES:
        return []
    return _parse_conflicts(await c.client.storage_client.merge_request_conflicts(mr['id']))


async def _live_storage_changes(c: _MrContext, mr: Mapping[str, Any]) -> StorageChanges | None:
    """
    The storage changes of the MR's source branch, read only while the branch exists and is not locked (the open
    states). Never fails the status: a project without branched storage, where the comparison does not apply, an
    older stack (404), a missing permission (403), a network error or a 2xx answer that is not JSON is reported as
    unavailable with the reason.
    """
    branch_from_id = (mr.get('branches') or {}).get('branchFromId')
    if mr.get('state') not in _STORAGE_CHANGES_STATES or branch_from_id is None:
        return None
    try:
        raw = await c.client.storage_client.branch_table_changes(branch_from_id)
    except httpx.HTTPError as exc:
        LOG.info(f'Storage changes of branch {branch_from_id} are unavailable: {exc}')
        return storage_changes_from_error(exc)
    except ValueError as exc:  # a 2xx answer that is not JSON (a proxy page, an empty 204 body)
        LOG.info(f'Storage changes of branch {branch_from_id} returned no JSON: {exc}')
        return storage_changes_unavailable(UNEXPECTED_RESPONSE_REASON)
    return parse_storage_changes(raw)


async def _detail_with_live_inputs(
    c: _MrContext, mr: Mapping[str, Any], *, with_activity_log: bool = False
) -> MergeRequestDetail:
    """The detail with the live conflicts and the branch's storage changes, read concurrently."""
    conflicts, storage_changes = await asyncio.gather(_live_conflicts(c, mr), _live_storage_changes(c, mr))
    return _build_detail(
        c, mr, conflicts=conflicts, storage_changes=storage_changes, with_activity_log=with_activity_log
    )


def _open_branch_mrs(rows: Sequence[Mapping[str, Any]], branch_id: Any) -> list[JsonDict]:
    """The non-terminal MRs of a branch, newest first (a canceled MR keeps its `branchFromId` while the branch lives)."""
    matches = [
        r
        for r in rows
        if same_id((r.get('branches') or {}).get('branchFromId'), branch_id) and r.get('state') not in TERMINAL_STATES
    ]
    return sorted(matches, key=lambda r: int(r.get('id') or 0), reverse=True)  # type: ignore[return-value]


def _describe_open_mrs(c: _MrContext, rows: Sequence[Mapping[str, Any]]) -> str:
    """`24 'Add reporting' (branch 'reporting', approved); 26 ...` — the candidates a production caller must choose from."""
    parts = []
    for r in sorted(rows, key=lambda r: int(r.get('id') or 0), reverse=True):
        if r.get('state') in TERMINAL_STATES:
            continue
        name = c.branch_from_name(r)
        branch = f"branch '{name}'" if name else 'branch deleted'
        parts.append(f"{r.get('id')} '{r.get('title') or ''}' ({branch}, {derive_state(r)})")
    return '; '.join(parts)


async def _resolve_branch_mr(c: _MrContext, merge_request_id: int | None) -> JsonDict:
    """
    The MR-id convention: with the id omitted, the session branch's open MR (a production session must pass the
    id — the candidates are listed, never auto-picked); with the id given, any MR from a production session, and
    only the session branch's own MR from a development-branch session — a chat never acts on another branch.
    """
    if c.client.branch_id is None:
        if merge_request_id is None:
            rows = await c.client.storage_client.merge_requests_list()
            candidates = _describe_open_mrs(c, rows)
            if not candidates:
                raise ToolError(
                    'This chat is on the production branch and the project has no open merge request. A merge request '
                    'is created from inside a development branch: tell the user to open a chat on the branch to create one.'
                )
            raise ToolError(
                f'This chat is on the production branch: pass merge_request_id. Open merge requests: {candidates}. '
                'If the request matches more than one, ask the user which one (by title or branch); never guess.'
            )
        mr = await c.client.storage_client.merge_request_detail(merge_request_id)
        if (mr.get('branches') or {}).get('branchFromId') is None:
            raise ToolError(_merged_and_gone(merge_request_id, mr))
        return mr
    if merge_request_id is None:
        rows = await c.client.storage_client.merge_requests_list()
        matches = _open_branch_mrs(rows, c.client.branch_id)
        if not matches:
            c.session_branch  # noqa: B018 -- raises the production handoff when the branch is gone (merged)
            if any(
                same_id((r.get('branches') or {}).get('branchFromId'), c.client.branch_id)
                and r.get('state') == 'published'
                for r in rows
            ):
                # The deletion window: the branch is still listed but its MR is already published.
                raise ToolError(
                    "The current development branch's merge request is already merged and the branch is being "
                    f'deleted. Tell the user to continue in production ({c.project_url}); include the link.'
                )
            raise ToolError(
                'The current development branch has no open merge request. Create one with create_merge_request, '
                "or, if you meant another branch's merge request, pass merge_request_id from a production chat."
            )
        return matches[0]
    mr = await c.client.storage_client.merge_request_detail(merge_request_id)
    branch_from_id = (mr.get('branches') or {}).get('branchFromId')
    if branch_from_id is None:
        raise ToolError(_merged_and_gone(merge_request_id, mr))
    if not same_id(branch_from_id, c.client.branch_id):
        name = c.branch_from_name(mr)
        where = f"branch '{name}' (id {branch_from_id})" if name else f'branch id {branch_from_id}'
        url = c.branch_url(mr)
        link = f' ({url})' if url else ''
        raise ToolError(
            f"Merge request {merge_request_id} ('{mr.get('title') or ''}') belongs to {where}, not to this chat's "
            f'branch. Tell the user to open a chat on that branch{link} or in production and ask again there with '
            f'merge_request_id={merge_request_id}; include the link.'
        )
    return mr


def _merged_and_gone(merge_request_id: int, mr: Mapping[str, Any]) -> str:
    return (
        f'Merge request {merge_request_id} is already {derive_state(mr)} (state {mr.get("state")}) and its source '
        'branch is gone; there is nothing to do on it.'
    )


def _validate_auto_merge(strategy: str | None, at: str | None) -> None:
    if strategy == 'scheduled' and not at:
        raise ToolError("auto_merge='scheduled' requires auto_merge_at (ISO-8601 date-time).")
    if at is not None and strategy != 'scheduled':
        raise ToolError("auto_merge_at is only meaningful with auto_merge='scheduled'.")


async def _await_storage_job(client: KeboolaClient, job_id: str) -> tuple[JsonDict | None, str | None]:
    """
    Polls a Storage job until a terminal status. Returns `(job, None)` when it finished, `(None, None)` on
    timeout and `(None, reason)` when polling itself failed (network / 5xx). In the last two cases the job
    keeps running: the merge is irreversible once started, so the caller must never report it as failed.
    """
    started = time.monotonic()
    while True:
        try:
            job = await client.storage_client.job_detail(job_id)
        except httpx.HTTPError as exc:
            LOG.warning(f'Lost contact with Storage job {job_id} while awaiting the merge: {exc!r}')
            return None, f'{type(exc).__name__}: {exc}'
        if str(job.get('status') or '') in STORAGE_JOB_TERMINAL_STATUSES:
            return job, None
        elapsed = time.monotonic() - started
        if elapsed >= MERGE_JOB_TIMEOUT_SEC:
            return None, None
        await asyncio.sleep(min(next_poll_interval(elapsed), MERGE_JOB_TIMEOUT_SEC - elapsed))


def _validate_resolved(resolved: Mapping[str, Any]) -> ResolvedConfiguration:
    """Strict validation of a caller-authored body: all five keys, non-empty name, a real boolean is_disabled."""
    try:
        return ResolvedConfiguration.model_validate(dict(resolved))
    except ValidationError as exc:
        problems = '; '.join(f"{'.'.join(str(p) for p in e['loc']) or 'body'}: {e['msg']}" for e in exc.errors())
        raise ToolError(
            'The resolved configuration must spell out the full replaced content (a rebase REPLACES the version): '
            f'{problems}. Required keys: name, description (may be null), is_disabled (boolean), configuration, rows.'
        ) from exc


# Fields Connection will serialize under DMD-1988; a locally overridden `state` must not be contradicted by them.
_SERVER_DERIVED_KEYS = ('derivedState', 'mergeBlockers', 'allowedActions', 'viewer')


def _with_state(mr: Mapping[str, Any], state: str) -> dict[str, Any]:
    """The MR payload with `state` overridden and any server-derived status fields dropped."""
    return {k: v for k, v in mr.items() if k not in _SERVER_DERIVED_KEYS} | {'state': state}


def _job_error_message(job: Mapping[str, Any]) -> str:
    error = job.get('error')
    if isinstance(error, Mapping) and error.get('message'):
        return str(error['message'])
    if error:
        return str(error)
    return f"The merge job ended with status '{job.get('status')}'."


# ---- Read / diagnosis — any session, any role ------------------------------------------------------------


@tool_errors()
async def get_merge_requests(
    ctx: Context,
    merge_request_ids: Annotated[
        Sequence[int],
        Field(description='Merge request ids to get the full detail of. Leave empty to list all merge requests.'),
    ] = (),
    state: Annotated[
        MergeRequestStateFilter | None,
        Field(
            description=(
                'List mode only: keep merge requests whose state or derived state equals this value '
                "(e.g. 'in_development', 'approved', 'rejected', 'merged'). Ignored when ids are given."
            )
        ),
    ] = None,
    project_id: ProjectIdArg = None,
) -> MergeRequestsListOutput | MergeRequestsDetailOutput:
    """
    Lists the project's merge requests, or returns the full detail of the given ones.

    A merge request promotes a development branch's configuration changes into production. Works from any
    session (production or branch).

    Without ids: summaries of all merge requests (title, state, who created it, reviewers, source branch).
    With ids: per merge request the status block (`derived_state`, `merge_blockers`, `mergeable`,
    `allowed_actions`, `viewer`, live `conflicts`, `storage_changes`, and `next_step` — the single recommended
    next action), the changed configurations and the review history. Follow `next_step` verbatim when guiding the
    user.

    `storage_changes` lists the source branch's tables compared with production (new, modified, deleted in the
    branch, removed in production) with `warnings` to relay before a merge: a table removed in production will not
    be found by the merged configurations, and a merge does not delete a table deleted in the branch. It never
    blocks the merge; `available: false` with `unavailable_reason` when it could not be read.

    Usage:
    - "Is there anything to merge?" → list (optionally with `state`), then get the candidates' detail and read
      `merge_blockers` / `next_step`.
    - "What is in merge request 42?" → detail of [42]; narrate `changed_configurations` and `activity_log`.
    """
    c = await _load(ctx)
    if merge_request_ids:

        async def _one(mr_id: int) -> MergeRequestDetail:
            mr = await c.client.storage_client.merge_request_detail(mr_id, include_activity_log=True)
            return await _detail_with_live_inputs(c, mr, with_activity_log=True)

        results = await process_concurrently(list(dict.fromkeys(merge_request_ids)), _one)
        return MergeRequestsDetailOutput(merge_requests=unwrap_results(results, 'Failed to get merge requests'))

    rows = await c.client.storage_client.merge_requests_list()
    merge_requests = [MergeRequest.from_api(r, branch_names=c.branch_names, links=c.mr_links(r)) for r in rows]
    if state is not None:
        wanted = state.lower()
        merge_requests = [m for m in merge_requests if wanted in (m.state.lower(), m.derived_state.lower())]
    return MergeRequestsListOutput(merge_requests=merge_requests, links=[c.links.get_project_detail_link()])


# ---- Review-state actions — any session, admin/share/OAuth -----------------------------------------------


@tool_errors()
async def approve_merge_request(
    ctx: Context,
    merge_request_id: Annotated[int, Field(description='The merge request id.')],
    project_id: ProjectIdArg = None,
) -> MergeRequestDetail:
    """
    Approves a merge request as a reviewer.

    Valid only while the merge request is `in_review` (the backend rejects it otherwise) and never for its
    creator. Projects with the default of 0 required approvals never enter `in_review`, so this is needed only
    when the project requires approvals. Works from any session. Returns the merge request with its status;
    follow `next_step`.
    """
    c = await _load(ctx)
    async with _mapped_write_errors():
        mr = await c.client.storage_client.merge_request_approve(merge_request_id)
    return await _detail_with_live_inputs(c, mr)


@tool_errors()
async def request_merge_request_changes(
    ctx: Context,
    merge_request_id: Annotated[int, Field(description='The merge request id.')],
    reason: Annotated[
        str | None, Field(description='Why changes are needed; recorded in the review history for the author.')
    ] = None,
    project_id: ProjectIdArg = None,
) -> MergeRequestDetail:
    """
    Sends a merge request back to its author for changes (a reviewer's "reject").

    The merge request returns to `development` and loses its approvals; it is NOT closed — the author fixes the
    branch and merges (or requests a review) again. Works from any session. Returns the merge request with its
    status; follow `next_step`.
    """
    c = await _load(ctx)
    async with _mapped_write_errors():
        mr = await c.client.storage_client.merge_request_request_changes(merge_request_id, reason=reason)
    return await _detail_with_live_inputs(c, mr)


@tool_errors()
async def update_merge_request(
    ctx: Context,
    merge_request_id: Annotated[int, Field(description='The merge request id.')],
    title: Annotated[str | None, Field(description='New title. Omit to keep the current one.')] = None,
    description: Annotated[
        str | None, Field(description='New description. Omit to keep the current one; an empty string clears it.')
    ] = None,
    reviewer_ids: Annotated[
        Sequence[int] | None,
        Field(description='New complete list of reviewer user ids. Omit to keep the current one.'),
    ] = None,
    auto_merge: Annotated[
        AutoMergeStrategy | None,
        Field(
            description=(
                "'none' turns auto-merge OFF (the only way to disarm it). 'immediately' and 'scheduled' ARM it: "
                'the backend merges on its own once the merge request is approved (at auto_merge_at for '
                "'scheduled'). Omit to keep the current setting."
            )
        ),
    ] = None,
    auto_merge_at: Annotated[
        str | None,
        Field(
            description=(
                "When a 'scheduled' auto-merge runs: ISO-8601 date-time with a timezone offset "
                "(e.g. 2026-10-01T18:00:00+02:00), in the future. To reschedule, pass BOTH auto_merge='scheduled' "
                'and auto_merge_at; a time alone is rejected.'
            )
        ),
    ] = None,
    project_id: ProjectIdArg = None,
) -> MergeRequestDetail:
    """
    Updates a merge request's title, description, reviewers or auto-merge setting. Omitted fields are kept.

    Use it to disarm auto-merge (`auto_merge='none'`) or to change reviewers. Arming auto-merge
    (`'immediately'` / `'scheduled'`) makes the backend merge without a further confirmation — confirm with
    the user first. Not allowed once the merge request is merged or canceled. Works from any session.
    Returns the merge request with its status; follow `next_step`.
    """
    # The backend applies auto-merge settings only when a strategy is sent; a lone `auto_merge_at` would be silently
    # ignored while the tool reported success, so the pairing is enforced here (as the kbagent CLI does).
    _validate_auto_merge(auto_merge, auto_merge_at)
    payload: JsonDict = {}
    if title is not None:
        payload['title'] = title
    if description is not None:
        payload['description'] = description
    if reviewer_ids is not None:
        payload['reviewerIds'] = list(reviewer_ids)
    if auto_merge is not None:
        payload['autoMergeStrategy'] = auto_merge
    if auto_merge_at is not None:
        payload['autoMergeAt'] = auto_merge_at
    if not payload:
        raise ToolError(
            'Nothing to update: pass at least one of title, description, reviewer_ids, auto_merge, auto_merge_at.'
        )

    c = await _load(ctx)
    async with _mapped_write_errors():
        mr = await c.client.storage_client.merge_request_update(merge_request_id, payload)
    # The update response carries no changeLog; the detail does (changed_configurations).
    mr = await c.client.storage_client.merge_request_detail(mr['id'])
    return await _detail_with_live_inputs(c, mr)


# ---- Author / promotion — development-branch session only ------------------------------------------------


@tool_errors()
async def create_merge_request(
    ctx: Context,
    title: Annotated[str, Field(description='A short title describing the change.')],
    description: Annotated[str | None, Field(description='An optional longer description for the reviewers.')] = None,
    reviewer_ids: Annotated[Sequence[int], Field(description='User ids of the reviewers to request. Optional.')] = (),
    auto_merge: Annotated[
        AutoMergeStrategy,
        Field(
            description=(
                "'none' (default) = the user merges explicitly. 'immediately' / 'scheduled' ARM auto-merge: the "
                'backend merges on its own once approvals suffice (at auto_merge_at for scheduled). Confirm with the '
                'user before arming.'
            )
        ),
    ] = 'none',
    auto_merge_at: Annotated[
        str | None,
        Field(
            description=(
                'ISO-8601 date-time with a timezone offset (e.g. 2026-10-01T18:00:00+02:00), in the future; required '
                "if and only if auto_merge='scheduled'."
            )
        ),
    ] = None,
) -> MergeRequestDetail:
    """
    Creates a merge request for the CURRENT development branch into production.

    Available only from a development-branch chat: the source branch is the chat's branch and the target is
    production — there are no branch parameters. On production, tell the user to open a chat on the development
    branch and ask again there. A branch can have only one open merge request.

    On a project with the default of 0 required approvals the happy path is two calls:
    create_merge_request → merge_merge_request (no review step). Returns the merge request with its status;
    follow `next_step`.
    """
    _validate_auto_merge(auto_merge, auto_merge_at)
    c = await _load(ctx)
    session_branch = c.session_branch
    if session_branch is None:
        raise ToolError(MERGE_REQUEST_BRANCH_ONLY_MESSAGE)
    duplicate_of: int | None = None
    duplicate_exc: httpx.HTTPStatusError | None = None
    async with _mapped_write_errors():
        try:
            mr = await c.client.storage_client.merge_request_create(
                branch_from_id=session_branch['id'],
                branch_into_id=c.default_branch['id'],
                title=title,
                description=description,
                reviewer_ids=reviewer_ids,
                auto_merge_strategy=auto_merge,
                auto_merge_at=auto_merge_at,
            )
        except httpx.HTTPStatusError as exc:
            match = _DUPLICATE_MR_RE.search(_error_message(exc)) if exc.response.status_code < 500 else None
            if match is None:
                raise
            duplicate_of, duplicate_exc = int(match.group(1)), exc
        else:
            # The create response carries no changeLog; the detail does (changed_configurations).
            mr = await c.client.storage_client.merge_request_detail(mr['id'])
    if duplicate_of is not None:
        # Outside the except block so a failure of this lookup does not hide the backend's original error.
        assert duplicate_exc is not None
        try:
            detail = await _detail_with_live_inputs(c, await c.client.storage_client.merge_request_detail(duplicate_of))
        except Exception:
            raise ToolError(_error_message(duplicate_exc)) from duplicate_exc
        raise ToolError(
            f"Branch '{session_branch.get('name')}' already has merge request {detail.id} "
            f"('{detail.title}', state {detail.derived_state}); a branch can have only one. "
            f'Next step: {detail.status.next_step}'
        ) from duplicate_exc
    return await _detail_with_live_inputs(c, mr)


@tool_errors()
async def request_merge_request_review(
    ctx: Context,
    merge_request_id: Annotated[
        int | None,
        Field(description="The merge request id. Omit to use the current branch's merge request."),
    ] = None,
) -> MergeRequestDetail:
    """
    Sends a merge request for review (author action).

    From a development-branch chat it works on that branch's merge request (merge_request_id optional); from a
    production chat pass merge_request_id. Rarely needed: merge_merge_request already skips the
    review when the project requires no approvals, so call this only when a merge was refused as "not ready"
    or when the project requires approvals. The merge request moves to `in_review` (or straight to `approved`
    when 0 approvals are required). Returns the merge request with its status; follow `next_step`.
    """
    c = await _load(ctx)
    mr = await _resolve_branch_mr(c, merge_request_id)
    async with _mapped_write_errors():
        updated = await c.client.storage_client.merge_request_request_review(mr['id'])
    return await _detail_with_live_inputs(c, updated)


def _refused_merge(
    c: _MrContext,
    mr: Mapping[str, Any],
    *,
    refusal: LastRefusal,
    message: str,
    conflicts: list[ConflictRef] | None,
) -> MergeResult:
    status = build_status(mr, conflicts=conflicts, last_refusal=refusal, refusal_message=message, **c.status_kwargs(mr))
    return MergeResult(
        merge_request_id=int(mr['id']),
        merged=False,
        state=status.state,
        job_id=None,
        refusal=refusal,
        refusal_message=message,
        conflicts=conflicts,
        status=status,
        source_branch_deleting=False,
        warnings=[],
        next_step=status.next_step,
        links=c.mr_links(mr),
    )


def _merge_running(
    c: _MrContext, mr: Mapping[str, Any], *, session: SessionContext, branch_name: str | None, warning: str
) -> MergeResult:
    """The result for a merge that is running (the re-read MR is `in_merge`): not a refusal, never merge again."""
    status = build_status(
        mr,
        conflicts=None,
        admin_id=c.admin_id,
        session=session,
        branch_from_name=branch_name,
        branch_url=c.branch_url(mr),
        project_url=c.project_url,
    )
    return MergeResult(
        merge_request_id=int(mr['id']),
        merged=False,
        state='in_merge',
        job_id=None,
        refusal=None,
        refusal_message=None,
        conflicts=None,
        status=status,
        source_branch_deleting=False,
        warnings=[warning],
        next_step=status.next_step,
        links=c.mr_links(mr),
    )


def _merge_succeeded(
    c: _MrContext,
    mr: Mapping[str, Any],
    *,
    session: SessionContext,
    branch_name: str | None,
    job_id: str | None,
    warnings: list[str],
) -> MergeResult:
    """The result for a finished merge; `mr` is the payload read before the merge (its viewer and branch)."""
    viewer = build_status(mr, conflicts=None, admin_id=c.admin_id, session=session, branch_from_name=branch_name).viewer
    return MergeResult(
        merge_request_id=int(mr['id']),
        merged=True,
        state='published',
        job_id=job_id,
        refusal=None,
        refusal_message=None,
        conflicts=None,
        status=None,
        source_branch_deleting=True,
        warnings=warnings,
        next_step=build_next_step(
            state='published',
            derived_state='merged',
            merge_blockers=['state'],
            conflicts=None,
            allowed_actions=[],
            viewer=viewer,
            pending=[],
            session=session,
            branch_from_name=branch_name,
            merge_request_id=int(mr['id']),
            project_url=c.project_url,
        ),
        # The branch page is about to vanish with the branch; the production project is where the user continues.
        links=[c.links.get_project_detail_link()],
    )


async def _reread_after_merge_call(
    c: _MrContext, mr_id: int, *, failure: str, cause: BaseException | None = None
) -> JsonDict:
    """
    Re-reads the MR after a merge call that may have started the merge. A failed re-read is reported as "may have
    started" (chained to `cause`, the merge call's own error, when given), never as a bare transport error.
    """
    try:
        return await c.client.storage_client.merge_request_detail(mr_id)
    except httpx.HTTPError as exc:
        raise ToolError(
            f'{failure} and merge request {mr_id} could not be re-read ({type(exc).__name__}: {exc}); the merge may '
            'have started. Check get_merge_requests before merging again and do not edit the branch meanwhile.'
        ) from (cause if cause is not None else exc)


@tool_errors()
async def merge_merge_request(
    ctx: Context,
    merge_request_id: Annotated[
        int | None,
        Field(description="The merge request id. Omit to use the current branch's merge request."),
    ] = None,
) -> MergeResult:
    """
    Merges a merge request into production and waits for the merge to finish.

    From a development-branch chat it merges that branch's merge request (merge_request_id optional); from a
    production chat pass merge_request_id (use this route when Kai is unavailable on the branch because its merge
    request is in review or approved). A chat on another development branch cannot merge it. IRREVERSIBLE: on
    success the changes are in production and the source branch (with everything else on it: buckets, tables,
    workspaces) is deleted by a background job — confirm with the user first. Works directly from `development`
    when the project requires no approvals. The call waits for the merge job and can block for up to 10 minutes;
    if it returns `state='in_merge'` the merge is still running — check again with get_merge_requests, never
    merge again.

    When the backend refuses, nothing changes and the result explains why: `refusal='conflicts'` lists the
    conflicting configurations (resolve them with get_merge_request_conflicts / resolve_merge_request_conflict,
    then merge again); `refusal='not_ready'` means missing approvals, a merge lock or a wrong state. After a
    success from the branch's own chat that chat is pinned to a deleted branch: follow `next_step` and give the
    user the production link.
    """
    c = await _load(ctx)
    mr = await _resolve_branch_mr(c, merge_request_id)  # `branchFromId` captured before the merge (nulled later)
    mr_id = int(mr['id'])
    session = c.session(mr)
    branch_name = c.branch_from_name(mr)

    # The 409 is diagnosed inside the except block; any follow-up request runs after it so its failure cannot
    # replace the backend's refusal as the reported error.
    refusal: LastRefusal | None = None
    message = ''
    conflicts: list[ConflictRef] | None = None
    # A failure after the request was sent (read/write error, 5xx): the merge may have started, so the outcome is
    # read back from the MR instead of being reported as a bare error (the PUT is never retried).
    unconfirmed: httpx.HTTPError | None = None
    async with _mapped_write_errors():
        try:
            job = await c.client.storage_client.merge_request_merge(mr_id)
        except NEVER_SENT_ERRORS:
            raise  # the request was never sent: nothing started
        except httpx.TransportError as exc:
            unconfirmed = exc
        except httpx.HTTPStatusError as exc:
            if exc.response.status_code >= 500:
                unconfirmed = exc
            elif exc.response.status_code != 409:
                raise
            else:
                body = error_body(exc)
                code = body.get('code')
                message = str(body.get('error') or body.get('message') or exc)
                if code == MERGE_NOT_READY_CODE:
                    refusal = 'not_ready'
                elif code == MERGE_CONFLICT_CODE or code is None:
                    refusal = 'conflicts'
                    params = body.get('params')
                    conflicts = _parse_conflicts(params.get('errors') if isinstance(params, Mapping) else None)
                else:
                    raise
    if unconfirmed is not None:
        error = f'{type(unconfirmed).__name__}: {unconfirmed}'
        current = await _reread_after_merge_call(
            c, mr_id, failure=f'The merge call failed ({error})', cause=unconfirmed
        )
        state = current.get('state')
        if state == 'in_merge':
            return _merge_running(
                c,
                current,
                session=session,
                branch_name=branch_name,
                warning=f'The merge call failed ({error}), but the merge request is in_merge: the merge is running.',
            )
        if state == 'published':
            return _merge_succeeded(
                c,
                mr,
                session=session,
                branch_name=branch_name,
                job_id=None,
                warnings=[f'The merge call failed ({error}), but the merge request is already merged.'],
            )
        raise ToolError(
            f"The merge call failed ({error}) and merge request {mr_id} is in state '{state}'; it could not be "
            'confirmed whether the merge started. Check get_merge_requests before merging again and do not edit '
            'the branch meanwhile.'
        ) from unconfirmed
    if refusal == 'conflicts' and not conflicts:
        # No usable `params.errors` (older stack, proxy body): consult the live list. Empty → the 409 was not a
        # conflict after all; report it as "not ready" rather than sending the agent to an empty conflict list.
        conflicts = _parse_conflicts(await c.client.storage_client.merge_request_conflicts(mr_id))
        if not conflicts:
            refusal, conflicts = 'not_ready', None
    if refusal == 'not_ready':
        # "Not ready" may mean a merge is already running (an earlier attempt that timed out client-side, or the
        # auto-merge scheduler): re-read the MR and report the running merge instead of a refusal.
        current = await _reread_after_merge_call(
            c, mr_id, failure=f'The backend refused the merge as not ready ({message})'
        )
        if current.get('state') == 'in_merge':
            return _merge_running(
                c,
                current,
                session=session,
                branch_name=branch_name,
                warning=f'A merge is already running for this merge request; the backend said: {message}',
            )
    if refusal is not None:
        return _refused_merge(c, mr, refusal=refusal, message=message, conflicts=conflicts)

    job_id = str(job['id'])
    final, poll_error = await _await_storage_job(c.client, job_id)
    if final is None:
        in_merge = _with_state(mr, 'in_merge')
        status = build_status(
            in_merge,
            conflicts=None,
            admin_id=c.admin_id,
            session=session,
            branch_from_name=branch_name,
            branch_url=c.branch_url(mr),
            project_url=c.project_url,
        )
        return MergeResult(
            merge_request_id=mr_id,
            merged=False,
            state='in_merge',
            job_id=job_id,
            refusal=None,
            refusal_message=None,
            conflicts=None,
            status=status,
            source_branch_deleting=False,
            warnings=[
                f'Lost contact with the merge job {job_id}: {poll_error}. The merge itself was not interrupted.'
                if poll_error
                else f'The merge job {job_id} is still running after {int(MERGE_JOB_TIMEOUT_SEC)} s.'
            ],
            next_step=(
                f'The merge is probably still running (Storage job {job_id}); check its state with get_merge_requests '
                'in a moment, do not merge again and do not edit the branch meanwhile.'
            ),
            links=c.mr_links(mr),
        )
    if str(final.get('status')) == 'success':
        return _merge_succeeded(c, mr, session=session, branch_name=branch_name, job_id=job_id, warnings=[])
    error = _job_error_message(final)
    try:
        after = await c.client.storage_client.merge_request_detail(mr_id)
    except httpx.HTTPError as exc:
        LOG.warning(f'Could not re-read merge request {mr_id} after the failed merge job {job_id}: {exc!r}')
        after = _with_state(mr, 'approved')  # the backend rolls a failed merge back to `approved`
    if after.get('state') == 'published':
        # The job did not report success, but the merge request is merged: report what happened, not the job status.
        return _merge_succeeded(
            c,
            mr,
            session=session,
            branch_name=branch_name,
            job_id=job_id,
            warnings=[f'The merge job reported a failure ({error}), but the merge request is merged.'],
        )
    status = build_status(
        after,
        conflicts=None,
        admin_id=c.admin_id,
        session=session,
        branch_from_name=branch_name,
        branch_url=c.branch_url(mr),
        project_url=c.project_url,
    )
    return MergeResult(
        merge_request_id=mr_id,
        merged=False,
        state=status.state,
        job_id=job_id,
        refusal=None,
        refusal_message=error,
        conflicts=None,
        status=status,
        source_branch_deleting=False,
        warnings=[],
        next_step=f'The merge job failed ({error}); the merge request is now in `{status.state}`. {status.next_step}',
        links=c.mr_links(mr),
    )


# ---- Conflict resolution — development-branch session only -----------------------------------------------


@tool_errors()
async def get_merge_request_conflicts(
    ctx: Context,
    merge_request_id: Annotated[
        int | None,
        Field(description="The merge request id. Omit to use the current branch's merge request."),
    ] = None,
) -> MergeRequestConflictsOutput:
    """
    Shows what blocks a merge request from merging: each conflicting configuration with its three-way diff and a
    per-path classification.

    From a development-branch chat it works on that branch's merge request (merge_request_id optional); from a
    production chat pass merge_request_id (use this route when Kai is unavailable on the branch because its merge
    request is in review or approved). A chat on another development branch cannot use it. A configuration
    conflicts when it changed both on the branch and in production since the branch was created. For each one you
    get `base` / `ours` (branch) / `theirs` (production), `changes` (each path tagged `changed_by`
    ours|theirs|both), `conflicting_paths` (both sides changed differently — the actual conflict) and
    `suggested_take` when one side is a safe pick. Walk the user through them one by one and resolve each with
    resolve_merge_request_conflict. Follow `status.next_step`.
    """
    c = await _load(ctx)
    mr = await _resolve_branch_mr(c, merge_request_id)
    mr_id = int(mr['id'])
    raw_refs, storage_changes = await asyncio.gather(
        c.client.storage_client.merge_request_conflicts(mr_id), _live_storage_changes(c, mr)
    )
    refs = _parse_conflicts(raw_refs)
    branch_client = await c.branch_client(mr) if refs else c.client  # /diff is branch-scoped

    async def _one(ref: ConflictRef) -> ConfigConflict:
        diff = await branch_client.storage_client.configuration_diff(ref.component_id, ref.configuration_id)
        return build_config_conflict(ref, diff)

    conflicts = unwrap_results(await process_concurrently(refs, _one), 'Failed to load configuration diffs')
    status = build_status(mr, conflicts=refs, storage_changes=storage_changes, **c.status_kwargs(mr))
    return MergeRequestConflictsOutput(merge_request_id=mr_id, conflicts=conflicts, status=status)


@tool_errors()
async def resolve_merge_request_conflict(
    ctx: Context,
    component_id: Annotated[str, Field(description='The component id of the conflicting configuration.')],
    configuration_id: Annotated[str, Field(description='The configuration id.')],
    take: Annotated[
        TakeMode | None,
        Field(
            description=(
                "'ours' keeps the branch version, 'theirs' takes the production version, 'delete' deletes the "
                "configuration. Taking one side DISCARDS the other side's changes. Pass exactly one of take / resolved."
            )
        ),
    ] = None,
    resolved: Annotated[
        dict[str, Any] | None,
        Field(
            description=(
                'The manually merged content when neither side alone is right, as an object with ALL of these keys: '
                '"name" (non-empty string), "description" (string or null), "is_disabled" (boolean), '
                '"configuration" (object) and "rows" (array of row objects, complete) — the rebase replaces the whole '
                'version, so nothing may be omitted.'
            )
        ),
    ] = None,
    change_description: Annotated[
        str | None, Field(description="The new version's change description (any mode; ignored for 'delete').")
    ] = None,
    merge_request_id: Annotated[
        int | None,
        Field(description="The merge request id. Omit to use the current branch's merge request."),
    ] = None,
) -> ResolveConflictResult:
    """
    Resolves ONE conflicting configuration of a merge request by re-anchoring the branch configuration onto the
    current production version with the chosen content.

    From a development-branch chat it works on that branch's merge request (merge_request_id optional); from a
    production chat pass merge_request_id — the resolution is written to the merge request's source branch. A chat
    on another development branch cannot use it. Call get_merge_request_conflicts first, then for each
    conflict have the user choose: `take='ours'` / `'theirs'` / `'delete'`, or pass `resolved` with the
    hand-merged content. Taking one side discards the other side's changes and the rebase REPLACES the branch
    version (with 'delete' it deletes the configuration) — say so. The configuration must be in the merge
    request's live conflict set. `remaining_conflicts` tells you whether to continue the loop; approvals survive
    the resolution. Follow `status.next_step`.
    """
    if (take is None) == (resolved is None):
        raise ToolError("Pass exactly one of take='ours'|'theirs'|'delete' or a resolved configuration.")
    custom = _validate_resolved(resolved) if resolved is not None else None  # strict, before any network call

    c = await _load(ctx)
    mr = await _resolve_branch_mr(c, merge_request_id)
    mr_id = int(mr['id'])

    live = _parse_conflicts(await c.client.storage_client.merge_request_conflicts(mr_id))
    if not any(r.component_id == component_id and r.configuration_id == str(configuration_id) for r in live):
        raise ToolError(
            f"{component_id}/{configuration_id} is not in merge request {mr_id}'s conflict set; nothing to resolve. "
            'Call get_merge_request_conflicts for the current set.'
        )

    branch_client = await c.branch_client(mr)  # /diff and /rebase are branch-scoped
    diff = await branch_client.storage_client.configuration_diff(component_id, configuration_id)
    theirs = diff.get('theirs')
    onto_version = theirs.get('version') if isinstance(theirs, Mapping) else None
    if onto_version is None:
        raise ToolError(
            f'The diff of {component_id}/{configuration_id} has no production (theirs) side; cannot determine the '
            'version to rebase onto.'
        )

    warnings = list(diff_warnings(diff))
    body, mode = compose_resolution(take, custom, diff)

    if body:
        if change_description is not None:
            body['changeDescription'] = change_description
    elif change_description is not None:
        warnings.append(
            'change_description ignored: the delete resolution cannot carry one; the backend records its default '
            'message.'
        )

    async with _mapped_write_errors():
        await branch_client.storage_client.configuration_rebase(
            component_id, configuration_id, version=int(onto_version), diff=body
        )

    raw_remaining, storage_changes = await asyncio.gather(
        c.client.storage_client.merge_request_conflicts(mr_id), _live_storage_changes(c, mr)
    )
    remaining = _parse_conflicts(raw_remaining)
    status = build_status(
        mr,
        conflicts=remaining,
        remaining_conflicts=remaining,
        storage_changes=storage_changes,
        **c.status_kwargs(mr),
    )
    return ResolveConflictResult(
        component_id=component_id,
        configuration_id=str(configuration_id),
        resolved=True,
        mode=mode,  # type: ignore[arg-type]
        rebased_onto_version=int(onto_version),
        remaining_conflicts=remaining,
        status=status,
        warnings=warnings,
    )
