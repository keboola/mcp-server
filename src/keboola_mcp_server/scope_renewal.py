"""Renewing the scoped token of a confirmed scope after the person lost one of its projects.

Connection mints a scoped token for all the projects asked for or for none. When it refuses because one of them is no
longer the person's, the token is minted for the confirmed projects which are left. The scope never gains a project.
"""

import asyncio
import collections
import contextvars
import dataclasses
import hashlib
import logging
import time
from collections.abc import Awaitable, Callable
from http import HTTPStatus

import httpx
from fastmcp.exceptions import ToolError

from keboola_mcp_server.auth_login import Introspection, ScopedToken

LOG = logging.getLogger(__name__)

# The code Connection gives a 403 of the token exchange for a project the person is not a member of.
PROJECT_ACCESS_LOST_CODE = 'auth.pat.insufficientProjectAccess'

# How long a renewal which ended without a token is not tried again.
_RETRY_AFTER_SECONDS = 300
# A token is not handed out this close to its expiry, as in `SessionScope.is_near_expiry`.
_EXPIRY_MARGIN_SECONDS = 60
# Bounds the memory of this process; the oldest entries go first.
_MAX_ENTRIES = 1000


def reachable_project_ids(introspection: Introspection) -> list[int]:
    """The projects the person can use. A session limited to chosen projects lists also the ones the person lost,
    without a name."""
    return [project.id for project in introspection.projects if project.name is not None]


class NoProjectLeftError(ToolError):
    """None of the projects of the confirmed scope can be reached."""

    def __init__(self, project_ids: list[int], *, personal_token: bool = False) -> None:
        # The scope tools cannot list the projects of a personal access token, so its holder names them.
        advice = (
            'Call "set_project_scope" with the ids of other projects you can access (project_ids).'
            if personal_token
            else 'Call "get_accessible_projects" and "set_project_scope" to choose other projects. If none are '
            'listed, reconnect or sign in again.'
        )
        super().__init__(
            f'Your access to every project of the confirmed scope has ended (project ids {project_ids}), so nothing '
            f'was sent. {advice}'
        )


class ProjectAccessRefusedError(Exception):
    """Connection refuses the renewal for a lost project, and the scope could not be narrowed."""


@dataclasses.dataclass(frozen=True)
class Renewal:
    """A scoped token; its `project_ids` are the projects it was minted for."""

    token: ScopedToken
    narrowed: bool = False


@dataclasses.dataclass(frozen=True)
class _Outcome:
    """What a refused renewal ended with: a token for fewer projects, no project left, or nothing to do."""

    until: float
    token: ScopedToken | None = None
    lost: list[int] | None = None


def _is_project_access_lost(error: httpx.HTTPStatusError) -> bool:
    if error.response.status_code != HTTPStatus.FORBIDDEN:
        return False
    try:
        body = error.response.json()
    except ValueError:
        return False
    return isinstance(body, dict) and body.get('code') == PROJECT_ACCESS_LOST_CODE


class ScopeRenewals:
    """Remembers how refused renewals ended, so that each request does not try again. Entries are kept per
    credential, projects and read-only flag, in this process only."""

    def __init__(self) -> None:
        self._outcomes: collections.OrderedDict[str, _Outcome] = collections.OrderedDict()
        self._locks: collections.OrderedDict[str, asyncio.Lock] = collections.OrderedDict()
        self._announced: collections.OrderedDict[str, None] = collections.OrderedDict()

    @staticmethod
    def key(storage_api_url: str, credential: str, project_ids: list[int], read_only: bool) -> str:
        parts = '\n'.join([storage_api_url, credential, ','.join(map(str, project_ids)), str(read_only)])
        return hashlib.sha256(parts.encode()).hexdigest()

    @staticmethod
    def _bound(entries: collections.OrderedDict) -> None:
        while len(entries) > _MAX_ENTRIES:
            entries.popitem(last=False)

    def first_announcement(self, key: str) -> bool:
        """True once per key, for callers whose scope the server cannot rewrite."""
        if key in self._announced:
            return False
        self._announced[key] = None
        self._bound(self._announced)
        return True

    async def renew(
        self,
        key: str,
        project_ids: list[int],
        *,
        mint: Callable[[list[int]], Awaitable[ScopedToken]],
        introspect: Callable[[], Awaitable[Introspection]],
        personal_token: bool = False,
    ) -> Renewal:
        """Mints a token for `project_ids`, or for those left when Connection refuses a lost one.

        :raises NoProjectLeftError: None of them is left.
        :raises ProjectAccessRefusedError: The refusal stands and the projects could not be narrowed.
        :raises Exception: Whatever else the mint raises, unchanged.
        """
        lock = self._locks.setdefault(key, asyncio.Lock())
        self._bound(self._locks)
        async with lock:
            if (outcome := self._outcomes.get(key)) is not None and time.time() < outcome.until:
                return self._replay(outcome, personal_token)
            try:
                token = await mint(project_ids)
            except httpx.HTTPStatusError as e:
                if not _is_project_access_lost(e):
                    raise
                outcome = await self._narrow(project_ids, mint=mint, introspect=introspect)
                self._outcomes[key] = outcome
                self._bound(self._outcomes)
                return self._replay(outcome, personal_token)
            self._outcomes.pop(key, None)
            self._announced.pop(key, None)
            return Renewal(token)

    @staticmethod
    def _replay(outcome: _Outcome, personal_token: bool) -> Renewal:
        if outcome.token is not None:
            return Renewal(outcome.token, narrowed=True)
        if outcome.lost is not None:
            raise NoProjectLeftError(outcome.lost, personal_token=personal_token)
        raise ProjectAccessRefusedError('Connection refused a project of the scope, and it could not be narrowed.')

    async def _narrow(
        self,
        project_ids: list[int],
        *,
        mint: Callable[[list[int]], Awaitable[ScopedToken]],
        introspect: Callable[[], Awaitable[Introspection]],
    ) -> _Outcome:
        retry_at = time.time() + _RETRY_AFTER_SECONDS
        try:
            reachable = set(reachable_project_ids(await introspect()))
        except httpx.HTTPStatusError as e:
            if e.response.status_code != HTTPStatus.FORBIDDEN:
                raise
            # Connection does not let this credential list its projects.
            LOG.warning('A project of the scope is lost, and this credential cannot list the ones which are left.')
            return _Outcome(until=retry_at)
        # In the confirmed order: the first one is the active project.
        left = [project_id for project_id in project_ids if project_id in reachable]
        if not left:
            return _Outcome(until=retry_at, lost=list(project_ids))
        if left == project_ids:
            return _Outcome(until=retry_at)
        try:
            token = await mint(left)
        except httpx.HTTPStatusError as e:
            if not _is_project_access_lost(e):
                raise
            return _Outcome(until=retry_at)
        LOG.info(f'Narrowed a project scope from {project_ids} to {left} after a lost membership.')
        return _Outcome(until=token.expires_at - _EXPIRY_MARGIN_SECONDS, token=token)


def lost_projects_notice(lost: list[int], left: list[int]) -> str:
    return (
        f'Notice: your access to project(s) {lost} has ended, so they were dropped from the confirmed project scope. '
        f'The scope is now {left}. To work with a dropped project once you have access again, choose it with '
        '"set_project_scope".'
    )


# The notices of the tool call being handled. The middleware which appends them sets the list, the one which finds
# them out fills it.
PENDING_NOTICES: contextvars.ContextVar[list[str] | None] = contextvars.ContextVar('pending_notices', default=None)
