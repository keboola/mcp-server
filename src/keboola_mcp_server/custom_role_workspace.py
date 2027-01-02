"""
The SQL workspace of a person who holds custom roles only.

Such a person never reads the whole Storage. Their workspace is their own, and it reads exactly the tables which are
declared as direct-grant input mapping of its configuration, so queries name the tables of Storage buckets directly.
Connection checks the export of every declared table; this module only keeps the declaration and the workspace in step.
"""

import asyncio
import logging
import os
import time
from collections import Counter
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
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
    tables = (configuration.get('storage') or {}).get('input', {}).get('tables') or []
    return sorted(str(table['source']) for table in tables)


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

    @property
    def notes(self) -> list[str]:
        """What the person is to be told about the tables which were left out."""
        return list(self._notes)

    async def ensure(self, selection: Sequence[str] | None = None) -> Mapping[str, Any]:
        """
        Returns the Storage API description of the person's workspace, with the grants matching their tables.

        :param selection: IDs of buckets or tables to use instead of everything the person may read. It is remembered.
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
        content = configuration.get('configuration') or {}
        parameters = content.get('parameters') or {}
        stored_selection = parameters.get('selection') or []
        if selection is None:
            selection = stored_selection
        listed = await self._tables(selection)
        workspace = await self._own_workspace()

        checked_at = parameters.get('checkedAt')
        if (
            workspace
            and _is_fresh(checked_at)
            and list(selection) == list(stored_selection)
            and workspace.get('configurationVersion') == configuration.get('version')
        ):
            # the stored lists only take tables away, and only until the next check
            refused = _stored(parameters.get('refused')) & set(listed)
            unavailable = _stored(parameters.get('unavailable')) & set(listed)
            wanted = [t for t in listed if t not in refused | unavailable]
            if _declared(content) == wanted:
                return self._report(workspace, checked_at, wanted, refused, unavailable)

        unavailable, uncertain = await self._classify(listed)
        self._check_cap([t for t in listed if t not in unavailable])
        if workspace is None:
            if _declared(content):
                # A declared table the person lost would refuse the workspace, so it is created with none.
                configuration, _ = await self._update(_mapping([], selection))
            workspace = await self._create_workspace(configuration['version'])

        refused = set()
        # Every round leaves fewer tables than the one before, so the loop ends.
        while True:
            wanted = [t for t in listed if t not in refused | unavailable]
            doubtful = uncertain & set(wanted)
            # a new value every time: content which differs makes a version, and a new version is decided anew
            # rounded down, a time in the future would count as too old
            checked_at = int(time.time() * 1_000_000) / 1_000_000
            content = _mapping(
                wanted, selection, checkedAt=checked_at, refused=sorted(refused), unavailable=sorted(unavailable)
            )
            try:
                configuration, job_id = await self._update(content, workspace_id=workspace['id'])
            except HTTPStatusError as e:
                if named := self._refused_tables(e, wanted):
                    refused |= named
                elif e.response.status_code == 403 and doubtful:
                    unavailable |= doubtful
                else:
                    raise
                continue

            failure = await self._wait_for_version(workspace['id'], configuration['version'], job_id, wanted)
            if failure is None:
                break
            if not doubtful:
                raise ValueError(
                    f'The tables of the workspace could not be synchronised, the query was not run: {failure}'
                )
            unavailable |= doubtful

        synchronised = await self._own_workspace(workspace['id'])
        if synchronised is None:
            raise ValueError('The workspace is gone, the query was not run.')
        return self._report(synchronised, checked_at, wanted, refused, unavailable)

    def _report(
        self,
        workspace: Mapping[str, Any],
        checked_at: float,
        wanted: Sequence[str],
        refused: set[str],
        unavailable: set[str],
    ) -> Mapping[str, Any]:
        """Remembers the check and what the person is to be told; refuses a workspace which reads nothing."""
        notes = []
        if refused:
            notes.append(f'These tables are left out, your role does not allow their export: {_names(sorted(refused))}')
        if unavailable:
            notes.append(
                f'These tables are left out, the workspace of a custom role cannot read them: '
                f'{_names(sorted(unavailable))}'
            )
        if not wanted:
            # a role without the right to list tables is answered with an empty list, not with a refusal
            reason = ' '.join(notes) or (
                f'You see no table. Your custom role has to be able to list and export the tables you want to query '
                f'(component "{self._component_id}").'
            )
            raise InvalidArgumentError(f'No table is left to query. {reason}')
        self._synced_version = workspace.get('configurationVersion')
        self._checked_at = checked_at
        self._notes = notes
        LOG.info(f'Workspace {workspace["id"]} of {self._configuration_id} reads {len(wanted)} tables.')
        return workspace

    async def _tables(self, selection: Sequence[str]) -> list[str]:
        listed = await self._client.storage_client.table_list()
        ids = sorted(str(table['id']) for table in listed)
        if selection:
            chosen = set(selection)
            ids = [t for t in ids if t in chosen or _bucket_of(t) in chosen]
            if not ids:
                raise InvalidArgumentError(f'No table you can see matches the selection: {", ".join(selection)}')
        return ids

    async def _classify(self, listed: Sequence[str]) -> tuple[set[str], set[str]]:
        """The listed tables which cannot be granted, and those of which the list does not say."""
        details = {str(t['id']): t for t in await self._client.storage_client.table_list_with_buckets()}
        unavailable: set[str] = set()
        uncertain: set[str] = set()
        linked: list[str] = []
        for table_id in listed:
            # A table of the production branch is not in the detailed list of a development branch: nothing says
            # whether the workspace of the branch can be granted it.
            if (table := details.get(table_id)) is None:
                uncertain.add(table_id)
                continue
            verdict = classify(table, self._person)
            if verdict == 'no':
                unavailable.add(table_id)
                continue
            if verdict == 'maybe':
                uncertain.add(table_id)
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
