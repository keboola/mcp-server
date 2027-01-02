"""
The SQL workspace of a person who holds custom roles only.

Such a person never reads the whole Storage. Their workspace is their own, and it reads exactly the tables which are
declared as direct-grant input mapping of its configuration, so queries name the tables of Storage buckets directly.
Connection checks the export of every declared table; this module only keeps the declaration and the workspace in step.
"""

import asyncio
import logging
import math
import os
import time
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from httpx import HTTPStatusError

from keboola_mcp_server.clients.base import InvalidArgumentError
from keboola_mcp_server.clients.client import KeboolaClient

LOG = logging.getLogger(__name__)

TABLE_CAP_ENV = 'KBC_CUSTOM_ROLE_TABLE_CAP'
DEFAULT_TABLE_CAP = 500
CHECK_INTERVAL_ENV = 'KBC_CUSTOM_ROLE_CHECK_INTERVAL_SEC'
DEFAULT_CHECK_INTERVAL_SEC = 600
# The most tables of linked and registered external buckets Connection grants to one BigQuery workspace.
_BIGQUERY_LINKED_TABLE_LIMIT = 260
_FAILED_JOB = ('error', 'terminated', 'cancelled', 'canceled')
_NOT_SYNCHRONISED = (
    'SQL tools are not available to custom roles here: this Keboola stack did not synchronise the tables of the '
    'workspace, the query was not run.'
)
_CONFIGURATION_ID_PREFIX = 'mcp-user-'
# The group of the tables of the production branch which the detailed list of a development branch does not hold.
_PRODUCTION_GROUP = 'production'
_RESET_SCOPE = 'Call query_data with `data_scope` [] to read every table again.'
# Snowflake: the workspace has no login of its own, Query Service is given credentials by Connection.
_LOGIN_TYPES = {'snowflake': 'none', 'bigquery': 'default'}
_REQUIRED_RIGHTS = (
    'create and update configurations of the component "{component}", create a workspace and get its credentials, '
    'and list and export the tables you want to query'
)


@dataclass(frozen=True)
class Person:
    admin_id: int
    backend: str
    byodb: bool
    features: frozenset[str] = frozenset()


def person_of(token_info: Mapping[str, Any]) -> Person | None:
    """The person behind a custom-role token; None for a member with a built-in role and for any other token."""
    owner = token_info.get('adminOwner')
    if token_info.get('isCustomRoleToken') is not True or token_info.get('admin') or not isinstance(owner, Mapping):
        return None
    admin_id = owner.get('id')
    if not isinstance(admin_id, int):
        return None
    return Person(
        admin_id=admin_id,
        backend=str(token_info.get('owner', {}).get('defaultBackend')),
        byodb=bool(token_info.get('isBYODB')),
        features=frozenset(token_info.get('owner', {}).get('features') or []),
    )


def _positive_setting(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None:
        return default
    if not raw.isdigit() or int(raw) < 1:
        raise ValueError(f'{name} must be a positive integer, got {raw!r}.')
    return int(raw)


def table_cap() -> int:
    return _positive_setting(TABLE_CAP_ENV, DEFAULT_TABLE_CAP)


def check_interval_sec() -> int:
    """How long a check of the tables stands before every table is asked about again."""
    return _positive_setting(CHECK_INTERVAL_ENV, DEFAULT_CHECK_INTERVAL_SEC)


def _is_fresh(checked_at: Any) -> bool:
    """Only a time within the interval before now counts, anything else is too old."""
    if isinstance(checked_at, bool) or not isinstance(checked_at, (int, float)):
        return False
    return 0 <= time.time() - checked_at < check_interval_sec()


def _stored(value: Any) -> set[str]:
    return {item for item in value if isinstance(item, str)} if isinstance(value, list) else set()


def _as_dict(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _selection_of(parameters: Any) -> list[str] | None:
    """The remembered selection; None when the parameters cannot be read, which has them written anew."""
    if not isinstance(parameters, dict):
        return None
    selection = parameters.get('selection', [])
    if not isinstance(selection, list) or not all(isinstance(item, str) for item in selection):
        return None
    return selection


def classify(table: Mapping[str, Any], person: Person) -> str | None:
    """
    What the table list says about the direct grant of a table: 'no' when Connection cannot grant it, 'maybe' when
    the list does not decide it, None otherwise.

    'maybe' is an alias shared from another project: whether that project can grant it is not listed.
    """
    bucket = table.get('bucket') or {}
    backend = bucket.get('backend')
    if backend != person.backend:
        return 'no'

    linked = bool(bucket.get('isLinkedBucket'))
    registered = bool(bucket.get('hasExternalSchema'))
    external = registered or (linked and bool((bucket.get('sourceBucket') or {}).get('hasExternalSchema')))
    bigquery = backend == 'bigquery'
    own_external = registered and not linked and not bucket.get('isSnowflakeSharedDatabase')
    if external and not bigquery and not own_external:
        return 'no'
    if not linked and not external and bucket.get('isReadOnly'):
        return 'no'

    # every table of a linked bucket is listed as an alias, what matters there is its source
    alias = bool((table.get('sourceTable') or {}).get('isAlias') if linked else table.get('isAlias'))
    if bigquery and (linked or external) and (alias or table.get('tableType') == 'view'):
        return 'no'
    if alias and linked:
        return 'maybe'
    if alias and f'{backend}-persisted-alias-views' not in person.features:
        return 'no'
    return None


def _bucket_of(table_id: str) -> str:
    return table_id.rsplit('.', 1)[0]


def _declared(configuration: Mapping[str, Any]) -> list[str]:
    tables = _as_dict(_as_dict(_as_dict(configuration).get('storage')).get('input')).get('tables')
    if not isinstance(tables, list):
        return []
    return sorted(str(table['source']) for table in tables if isinstance(table, dict) and 'source' in table)


def _mapping(table_ids: Sequence[str], selection: Sequence[str], **check: Any) -> dict[str, Any]:
    return {
        'storage': {
            'input': {
                'tables': [
                    {'source': table_id, 'destination': table_id, 'load_strategy': 'direct-grant'}
                    for table_id in table_ids
                ]
            }
        },
        'parameters': {'selection': list(selection), **check},
    }


def _names(table_ids: Sequence[str]) -> str:
    shown = ', '.join(table_ids[:50])
    return shown if len(table_ids) <= 50 else f'{shown} and {len(table_ids) - 50} more'


@dataclass
class _LeftOut:
    """The listed tables the workspace does not read, by the reason."""

    refused: set[str] = field(default_factory=set)
    unavailable: set[str] = field(default_factory=set)
    failed: set[str] = field(default_factory=set)
    # why the job of this check failed, never stored: the configuration can be edited and is not quoted back
    failure: str | None = None

    @classmethod
    def stored(cls, parameters: Mapping[str, Any], listed: Sequence[str]) -> '_LeftOut':
        return cls(*(_stored(parameters.get(name)) & set(listed) for name in ('refused', 'unavailable', 'failed')))

    def all(self) -> set[str]:
        return self.refused | self.unavailable | self.failed


@dataclass
class _Grants:
    """One synchronisation of a workspace: what it is to read and when it was last asked about."""

    workspace_id: int
    listed: Sequence[str]
    selection: Sequence[str]
    left_out: _LeftOut
    checked_at: float = 0

    def wanted(self) -> list[str]:
        left_out = self.left_out.all()
        return [t for t in self.listed if t not in left_out]


class CustomRoleWorkspace:
    """Finds, creates and synchronises the workspace of one person in one branch, for the lifetime of a session."""

    def __init__(
        self,
        client: KeboolaClient,
        person: Person,
        component_id: str,
        *,
        poll_interval_sec: float = 2.0,
        timeout_sec: float = 300.0,
    ) -> None:
        self._client = client
        self._person = person
        self._component_id = component_id
        self._poll_interval = poll_interval_sec
        self._timeout = timeout_sec
        self._configuration_id = f'{_CONFIGURATION_ID_PREFIX}{person.admin_id}'
        self._synced_version: int | None = None
        self._checked_at: float | None = None
        self._notes: list[str] = []
        self._tables_left_out = False

    @property
    def notes(self) -> list[str]:
        """What the person is to be told about the tables which the workspace does not read."""
        if not self._tables_left_out or self._checked_at is None:
            return list(self._notes)
        return [*self._notes, self._retry_note(self._checked_at)]

    @staticmethod
    def _retry_note(checked_at: float) -> str:
        minutes = max(1, math.ceil((checked_at + check_interval_sec() - time.time()) / 60))
        return f'The tables left out are tried again after {minutes} minutes.'

    async def ensure(self, selection: Sequence[str] | None = None) -> Mapping[str, Any]:
        """
        Returns the Storage API description of the person's workspace, with the grants matching their tables.

        :param selection: IDs of buckets or tables to use instead of everything the person may read. It is remembered,
            an empty sequence forgets it.
        """
        if self._person.byodb:
            raise InvalidArgumentError('SQL tools are not available to custom roles in a project with its own backend.')
        if self._person.backend not in _LOGIN_TYPES:
            raise ValueError(f'Unexpected default backend: {self._person.backend}')

        if selection is None and self._synced_version is not None and _is_fresh(self._checked_at):
            workspace = await self._own_workspace()
            # Somebody else's synchronisation moves the workspace to another version: then it is synchronised again.
            if workspace and workspace.get('configurationVersion') == self._synced_version:
                return workspace

        try:
            return await self._synchronise(selection)
        except HTTPStatusError as e:
            if e.response.status_code != 403:
                raise
            rights = _REQUIRED_RIGHTS.format(component=self._component_id)
            raise InvalidArgumentError(
                f'SQL tools are not available: your custom role does not allow what they need. Ask an administrator '
                f'for a role which can {rights}.'
            ) from e

    async def _synchronise(self, selection: Sequence[str] | None) -> Mapping[str, Any]:
        configuration = await self._configuration()
        content = _as_dict(configuration.get('configuration'))
        parameters = content.get('parameters', {})
        stored_selection = _selection_of(parameters)
        parameters = _as_dict(parameters)
        if selection is None:
            selection = stored_selection or []
        selection = list(selection)
        listed = await self._tables(selection)
        workspace = await self._own_workspace()

        checked_at = parameters.get('checkedAt')
        if (
            workspace
            and _is_fresh(checked_at)
            and selection == stored_selection
            and workspace.get('configurationVersion') == configuration.get('version')
        ):
            # the stored lists only take tables away, and only until the next check
            left_out = _LeftOut.stored(parameters, listed)
            wanted = [t for t in listed if t not in left_out.all()]
            if _declared(content) == wanted:
                return self._report(workspace, checked_at, wanted, selection, left_out)

        unavailable, uncertain = await self._classify(listed)
        self._check_cap([t for t in listed if t not in unavailable])
        if workspace is None:
            if _declared(content):
                # A declared table the person lost would refuse the workspace, so it is created with none.
                configuration, _ = await self._update(_mapping([], selection))
            workspace = await self._create_workspace(configuration['version'])

        left_out = _LeftOut(unavailable=unavailable)
        grants = _Grants(workspace['id'], listed, selection, left_out)
        if failure := await self._grant(grants, uncertain):
            await self._grant_by_group(grants, uncertain, failure)

        synchronised = await self._own_workspace(workspace['id'])
        if synchronised is None:
            raise ValueError('The workspace is gone, the query was not run.')
        return self._report(synchronised, grants.checked_at, grants.wanted(), selection, left_out)

    async def _grant(self, grants: '_Grants', uncertain: Mapping[str, str]) -> str | None:
        """
        Writes the tables which are not left out and waits for their grants, leaving out what the update refuses.

        :return: None when the workspace reads them, the reason when the grants could not be applied
        """
        # Every round leaves fewer tables than the one before, so the loop ends.
        while True:
            wanted = grants.wanted()
            # a new value every time: content which differs makes a version, and a new version is decided anew
            # rounded down, a time in the future would count as too old
            grants.checked_at = int(time.time() * 1_000_000) / 1_000_000
            content = _mapping(
                wanted,
                grants.selection,
                checkedAt=grants.checked_at,
                refused=sorted(grants.left_out.refused),
                unavailable=sorted(grants.left_out.unavailable),
                failed=sorted(grants.left_out.failed),
            )
            try:
                configuration, job_id = await self._update(content, workspace_id=grants.workspace_id)
            except HTTPStatusError as e:
                if named := self._refused_tables(e, wanted):
                    grants.left_out.refused |= named
                    continue
                # a refusal which names nothing may be about a table of which the list did not say
                if e.response.status_code == 403 and uncertain.keys() & set(wanted):
                    return str(e)
                raise
            return await self._wait_for_version(grants.workspace_id, configuration['version'], job_id, wanted)

    async def _grant_by_group(self, grants: '_Grants', uncertain: Mapping[str, str], failure: str) -> None:
        """
        Applies the grants again after a failure: first without the tables of which the list did not say, then with
        them, one source project at a time, so that one of them does not keep the others out.
        """
        doubtful = uncertain.keys() & set(grants.wanted())
        if not doubtful:
            raise ValueError(f'The tables of the workspace could not be synchronised, the query was not run: {failure}')
        LOG.warning(f'Grants of {self._configuration_id} failed, trying by source project: {failure}')

        groups: dict[str, set[str]] = {}
        for table_id in doubtful:
            groups.setdefault(uncertain[table_id], set()).add(table_id)
        left_out = grants.left_out
        left_out.failed |= doubtful
        left_out.failure = failure
        await self._grant_certain(grants, uncertain)
        if len(groups) == 1:
            self._leave_out_group(left_out, *next(iter(groups.items())))
            return

        last_failed = False
        for group, table_ids in sorted(groups.items()):
            left_out.failed -= table_ids
            reason = await self._grant(grants, uncertain)
            last_failed = reason is not None
            if last_failed:
                left_out.failure = reason
                self._leave_out_group(left_out, group, table_ids)
        if last_failed:
            # the configuration still declares the tables which failed
            await self._grant_certain(grants, uncertain)

    @staticmethod
    def _leave_out_group(left_out: '_LeftOut', group: str, table_ids: set[str]) -> None:
        """
        Files a group whose grants could not be applied. Tables of the production branch cannot be granted to the
        workspace of a development branch, the others may succeed at the next check.
        """
        left_out.failed -= table_ids
        target = left_out.unavailable if group == _PRODUCTION_GROUP else left_out.failed
        target |= table_ids - left_out.refused

    async def _grant_certain(self, grants: '_Grants', uncertain: Mapping[str, str]) -> None:
        """Applies a set which has to succeed."""
        if failure := await self._grant(grants, uncertain):
            raise ValueError(f'The tables of the workspace could not be synchronised, the query was not run: {failure}')

    def _report(
        self,
        workspace: Mapping[str, Any],
        checked_at: float,
        wanted: Sequence[str],
        selection: Sequence[str],
        left_out: '_LeftOut',
    ) -> Mapping[str, Any]:
        """Remembers the check and what the person is to be told; refuses a workspace which reads nothing."""
        notes = []
        if selection:
            # only what names a table or a bucket which is there, the rest of the stored text is not repeated
            known = {*wanted, *left_out.all()}
            known |= {_bucket_of(t) for t in known}
            named = [item for item in selection if item in known]
            notes.append(f'Only these are read, as named in `data_scope`: {_names(named)}. {_RESET_SCOPE}')
        for reason, table_ids in (
            ('your role does not allow their export', left_out.refused),
            ('the workspace of a custom role cannot read them', left_out.unavailable),
            ('they could not be added now', left_out.failed),
        ):
            if table_ids:
                notes.append(f'These tables are left out, {reason}: {_names(sorted(table_ids))}.')
        if left_out.failed and left_out.failure:
            notes.append(f'The synchronisation said: {left_out.failure.splitlines()[0][:200].rstrip(".")}.')
        tables_left_out = bool(left_out.all())
        if not wanted:
            # a role without the right to list tables is answered with an empty list, not with a refusal
            reason = (
                ' '.join([*notes, self._retry_note(checked_at)])
                if tables_left_out
                else f'You see no table. Your custom role has to be able to list and export the tables you want to '
                f'query (component "{self._component_id}").'
            )
            raise InvalidArgumentError(f'No table is left to query. {reason}')
        self._synced_version = workspace.get('configurationVersion')
        self._checked_at = checked_at
        self._notes = notes
        self._tables_left_out = tables_left_out
        LOG.info(f'Workspace {workspace["id"]} of {self._configuration_id} reads {len(wanted)} tables.')
        return workspace

    async def _tables(self, selection: Sequence[str]) -> list[str]:
        listed = await self._client.storage_client.table_list()
        ids = sorted(str(table['id']) for table in listed)
        if selection:
            chosen = set(selection)
            ids = [t for t in ids if t in chosen or _bucket_of(t) in chosen]
            if not ids:
                raise InvalidArgumentError(
                    f'No table you can see matches the selection: {", ".join(selection)}. {_RESET_SCOPE}'
                )
        return ids

    async def _classify(self, listed: Sequence[str]) -> tuple[set[str], dict[str, str]]:
        """
        The listed tables which cannot be granted, and those of which the list does not say, each with its group:
        the tables which can be expected to fail together.
        """
        details = {str(t['id']): t for t in await self._client.storage_client.table_list_with_buckets()}
        unavailable: set[str] = set()
        uncertain: dict[str, str] = {}
        linked: list[str] = []
        for table_id in listed:
            # A table of the production branch is not in the detailed list of a development branch: nothing says
            # whether the workspace of the branch can be granted it.
            if (table := details.get(table_id)) is None:
                uncertain[table_id] = _PRODUCTION_GROUP
                continue
            verdict = classify(table, self._person)
            if verdict == 'no':
                unavailable.add(table_id)
                continue
            if verdict == 'maybe':
                project = _as_dict(_as_dict(table.get('sourceTable')).get('project')).get('id')
                uncertain[table_id] = f'project {project}'
            bucket = table.get('bucket') or {}
            if self._person.backend == 'bigquery' and (bucket.get('isLinkedBucket') or bucket.get('hasExternalSchema')):
                linked.append(table_id)
        unavailable.update(linked[_BIGQUERY_LINKED_TABLE_LIMIT:])
        return unavailable, uncertain

    def _check_cap(self, ids: Sequence[str]) -> None:
        cap = table_cap()
        if len(ids) > cap:
            buckets = Counter(_bucket_of(t) for t in ids)
            overview = ', '.join(f'{bucket} ({count})' for bucket, count in buckets.most_common(30))
            raise InvalidArgumentError(
                f'A workspace of a custom role reads at most {cap} tables and this one would read {len(ids)}. '
                f'Call query_data again with `data_scope` naming the buckets or tables you need. '
                f'Buckets and their table counts: {overview}'
            )

    async def _configuration(self) -> Mapping[str, Any]:
        storage = self._client.storage_client
        try:
            return await storage.configuration_detail(self._component_id, self._configuration_id)
        except HTTPStatusError as e:
            if e.response.status_code != 404:
                raise
        try:
            return await self._client.writable_storage_client.configuration_create(
                component_id=self._component_id,
                name=f'mcp-workspace-{self._person.admin_id}',
                description='Auto-created by MCP server: the workspace of one person and the tables it reads.',
                configuration=_mapping([], []),
                configuration_id=self._configuration_id,
            )
        except HTTPStatusError as refusal:
            if refusal.response.status_code == 403:
                raise
            # another request of the same person may have created it meanwhile
            try:
                return await storage.configuration_detail(self._component_id, self._configuration_id)
            except HTTPStatusError:
                raise refusal

    async def _update(
        self, content: dict[str, Any], *, workspace_id: int | None = None
    ) -> tuple[Mapping[str, Any], str | None]:
        """The updated configuration and, with a workspace named, the ID of the job which applies the grants."""
        return await self._client.writable_storage_client.configuration_update_with_job(
            component_id=self._component_id,
            configuration_id=self._configuration_id,
            configuration=content,
            change_description='Tables of the workspace',
            workspace_id=workspace_id,
        )

    async def _own_workspace(self, workspace_id: int | None = None) -> Mapping[str, Any] | None:
        workspaces = await self._client.storage_client.workspace_list_for_config(
            self._component_id, self._configuration_id
        )
        # Two first requests can each create a workspace, every request then takes the oldest one.
        for workspace in sorted(workspaces, key=lambda w: w['id']):
            # A role may show the workspaces of other people, so the creator is compared. A deactivated workspace
            # does not run queries. Without a configuration version a synchronisation has nothing to compare with.
            if (
                workspace.get('readOnlyStorageAccess') is False
                and (workspace.get('actor') or {}).get('adminId') == self._person.admin_id
                and workspace.get('state') != 'deactivated'
                and workspace.get('configurationVersion') is not None
                and workspace_id in (None, workspace.get('id'))
            ):
                return workspace
        return None

    async def _create_workspace(self, configuration_version: int) -> Mapping[str, Any]:
        """Creates the workspace pinned to the version, so that a later synchronisation revokes what has left it."""
        storage = self._client.writable_storage_client
        job = await storage.workspace_create_for_config(
            component_id=self._component_id,
            config_id=self._configuration_id,
            login_type=_LOGIN_TYPES[self._person.backend],
            backend=self._person.backend,
            async_run=True,
            read_only_storage_access=False,
            configuration_version=configuration_version,
        )
        deadline = time.monotonic() + self._timeout
        while True:
            detail = await self._client.storage_client.job_detail(job['id'])
            if detail['status'] == 'success':
                break
            if detail['status'] in ('error', 'terminated', 'cancelled', 'canceled') or time.monotonic() > deadline:
                raise ValueError(f'Failed to initialize Keboola Workspace: job {job["id"]} is {detail["status"]}.')
            await asyncio.sleep(self._poll_interval)

        if workspace := await self._own_workspace():
            return workspace
        raise ValueError('Failed to initialize Keboola Workspace: the new workspace is not listed as yours.')

    async def _wait_for_version(
        self, workspace_id: int, version: int, job_id: str | None, wanted: Sequence[str]
    ) -> str | None:
        """
        Waits for the job which applies the grants, which moves the workspace to the version only when it succeeds.

        :return: None when the workspace reads the wanted tables, the reason of the job when it failed
        """
        deadline = time.monotonic() + self._timeout
        while True:
            # the job is read first: one which has succeeded has moved the workspace by then
            job = await self._client.storage_client.job_detail(job_id) if job_id else None
            workspace = await self._own_workspace(workspace_id)
            current = workspace.get('configurationVersion') if workspace else None
            if current == version:
                return None
            if current is not None and current > version:
                latest = await self._configuration()
                if latest.get('version') == current:
                    if set(wanted) <= set(_declared(latest.get('configuration') or {})):
                        return None
                    raise InvalidArgumentError(
                        'Another request changed the tables of your workspace meanwhile, run the query again.'
                    )
            elif job is None or job['status'] == 'success':
                raise ValueError(_NOT_SYNCHRONISED)
            if job and job['status'] in _FAILED_JOB:
                return str((job.get('error') or {}).get('message') or f'job {job_id} is {job["status"]}')
            if time.monotonic() > deadline:
                raise ValueError('The tables of the workspace were not synchronised in time, the query was not run.')
            await asyncio.sleep(self._poll_interval)

    @staticmethod
    def _refused_tables(error: HTTPStatusError, sent: Sequence[str]) -> set[str]:
        if error.response.status_code != 403:
            return set()
        try:
            tables = error.response.json()['params']['tables']
        except (ValueError, KeyError, TypeError):
            return set()
        return set(tables) & set(sent)
