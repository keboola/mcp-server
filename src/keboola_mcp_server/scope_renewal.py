"""Renewing the scoped token of a confirmed scope after the person lost one of its projects.

Connection mints a scoped token for all the projects asked for or for none. When it refuses because one of them is no
longer the person's, the token is minted for the confirmed projects which are left. The scope never gains a project.
"""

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

# How long the outcome of a refused renewal is remembered.
_REMEMBER_SECONDS = 300
# Bounds the memory of this process; the oldest entries go first.
_MAX_ENTRIES = 1000


def reachable_project_ids(introspection: Introspection) -> list[int]:
    """The projects the person can use. A session limited to chosen projects lists also the ones the person lost,
    without a name."""
    return [project.id for project in introspection.projects if project.name is not None]


class NoProjectLeftError(ToolError):
    """None of the projects of the confirmed scope can be reached."""

    def __init__(self, project_ids: list[int], *, personal_token: bool = False, read_only: bool = False) -> None:
        read_only_advice = ' with read_only=true, or the session becomes writable' if read_only else ''
        # The scope tools cannot list the projects of a personal access token, so its holder names them.
        advice = (
            f'Call "set_project_scope" with the ids of other projects you can access (project_ids){read_only_advice}.'
            if personal_token
            else f'Call "get_accessible_projects" and "set_project_scope" to choose other projects{read_only_advice}. '
            'If none are listed, reconnect or sign in again.'
        )
        super().__init__(
            f'Your access to every project of the confirmed scope has ended (project ids {project_ids}), so nothing '
            f'was sent. {advice}'
        )


class ProjectAccessRefusedError(Exception):
    """Connection refuses the renewal for a lost project, and the scope could not be narrowed."""


@dataclasses.dataclass(frozen=True)
class Renewal:
    """A scoped token and the projects it was asked for, in the confirmed order."""

    token: ScopedToken
    project_ids: list[int]
    narrowed: bool = False


@dataclasses.dataclass(frozen=True)
class _Outcome:
    """Which projects a refused renewal found left. An empty list: none. None: the scope cannot be narrowed."""

    until: float
    left: list[int] | None


# Stack URL, hash of the credential, projects, read-only flag.
RenewalKey = tuple[str, str, tuple[int, ...], bool]


def _is_project_access_lost(error: httpx.HTTPStatusError) -> bool:
    if error.response.status_code != HTTPStatus.FORBIDDEN:
        return False
    try:
        body = error.response.json()
    except ValueError:
        return False
    return isinstance(body, dict) and body.get('code') == PROJECT_ACCESS_LOST_CODE


class ScopeRenewals:
    """Remembers for a while which projects a refused renewal found left, so that each request does not ask again.
    No token is held. Entries are kept per credential, projects and read-only flag, in this process only."""

    def __init__(self) -> None:
        self._outcomes: collections.OrderedDict[RenewalKey, _Outcome] = collections.OrderedDict()
        self._announced: collections.OrderedDict[RenewalKey, None] = collections.OrderedDict()
        # How many times a scope was chosen; a renewal which spans a choice remembers nothing.
        self._choices = 0

    @staticmethod
    def key(storage_api_url: str, credential: str, project_ids: list[int], read_only: bool) -> RenewalKey:
        return storage_api_url, hashlib.sha256(credential.encode()).hexdigest(), tuple(project_ids), read_only

    @staticmethod
    def _bound(entries: collections.OrderedDict) -> None:
        while len(entries) > _MAX_ENTRIES:
            entries.popitem(last=False)

    def forget(self, project_ids: list[int]) -> None:
        """Drops what is remembered about these projects, for every credential: a person has chosen them again."""
        self._choices += 1
        chosen = set(project_ids)
        for entries in (self._outcomes, self._announced):
            for key in [key for key in entries if set(key[2]) == chosen]:
                del entries[key]

    def first_announcement(self, key: RenewalKey) -> bool:
        """True once per key, for callers whose scope the server cannot rewrite."""
        if key in self._announced:
            return False
        self._announced[key] = None
        self._bound(self._announced)
        return True

    async def renew(
        self,
        key: RenewalKey,
        project_ids: list[int],
        *,
        mint: Callable[[list[int]], Awaitable[ScopedToken]],
        introspect: Callable[[], Awaitable[Introspection]],
        personal_token: bool = False,
        read_only: bool = False,
    ) -> Renewal:
        """Mints a token for `project_ids`, or for those left when Connection refuses a lost one.

        Calls do not wait for each other, so a slow or failing Connection costs each of them one attempt.

        :raises NoProjectLeftError: None of them is left.
        :raises ProjectAccessRefusedError: The refusal stands and the projects could not be narrowed.
        :raises Exception: Whatever else the mint raises, unchanged.
        """
        choices = self._choices
        if (outcome := self._outcomes.get(key)) is not None and time.time() < outcome.until:
            if outcome.left is None:
                raise self._refused()
            if not outcome.left:
                raise NoProjectLeftError(project_ids, personal_token=personal_token, read_only=read_only)
            try:
                return Renewal(await mint(outcome.left), list(outcome.left), narrowed=True)
            except httpx.HTTPStatusError as e:
                if not _is_project_access_lost(e):
                    raise
                # Another project is lost by now.
                self._outcomes.pop(key, None)
        try:
            token = await mint(project_ids)
        except httpx.HTTPStatusError as e:
            if not _is_project_access_lost(e):
                raise
        else:
            self._outcomes.pop(key, None)
            self._announced.pop(key, None)
            return Renewal(token, list(project_ids))

        try:
            reachable = set(reachable_project_ids(await introspect()))
        except httpx.HTTPStatusError as e:
            if e.response.status_code != HTTPStatus.FORBIDDEN:
                raise
            # Connection does not let this credential list its projects.
            LOG.warning('A project of the scope is lost, and this credential cannot list the ones which are left.')
            self._remember(key, None, choices)
            raise self._refused()
        # In the confirmed order: the first one is the active project.
        left = [project_id for project_id in project_ids if project_id in reachable]
        if not left:
            self._remember(key, [], choices)
            raise NoProjectLeftError(project_ids, personal_token=personal_token, read_only=read_only)
        # With nothing dropped this asks once more, as a membership may be back since the refusal.
        try:
            token = await mint(left)
        except httpx.HTTPStatusError as e:
            if not _is_project_access_lost(e):
                raise
            self._remember(key, None, choices)
            raise self._refused() from e
        if left == project_ids:
            return Renewal(token, left)
        self._remember(key, left, choices)
        LOG.info(f'Narrowed a project scope from {project_ids} to {left} after a lost membership.')
        return Renewal(token, left, narrowed=True)

    def _remember(self, key: RenewalKey, left: list[int] | None, choices: int) -> None:
        # What was found out before a choice says nothing about the scope chosen.
        if choices != self._choices:
            return
        self._outcomes[key] = _Outcome(until=time.time() + _REMEMBER_SECONDS, left=left)
        self._bound(self._outcomes)

    @staticmethod
    def _refused() -> ProjectAccessRefusedError:
        return ProjectAccessRefusedError('Connection refused a project of the scope, and it could not be narrowed.')


def lost_projects_notice(lost: list[int], left: list[int], *, read_only: bool = False) -> str:
    read_only_advice = ' and read_only=true, or the session becomes writable' if read_only else ''
    return (
        f'Notice: your access to project(s) {lost} has ended, so they were dropped from the confirmed project scope. '
        f'The scope is now {left}. To work with a dropped project once you have access again, choose it with '
        f'"set_project_scope"{read_only_advice}.'
    )


# The notices of the tool call being handled. The middleware which appends them sets the list, the one which finds
# them out fills it.
PENDING_NOTICES: contextvars.ContextVar[list[str] | None] = contextvars.ContextVar('pending_notices', default=None)
