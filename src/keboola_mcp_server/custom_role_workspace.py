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
_CONFIGURATION_ID_PREFIX = 'mcp-user-'
# Snowflake: the workspace has no login of its own, Query Service is given credentials by Connection.
_LOGIN_TYPES = {'snowflake': 'none', 'bigquery': 'default'}
_REQUIRED_RIGHTS = (
    'create and update configurations of the component "{component}", create a workspace and get its credentials, '
    'and export the tables you want to query'
)


@dataclass(frozen=True)
class Person:
    admin_id: int
    backend: str
    byodb: bool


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
    )


def table_cap() -> int:
    raw = os.environ.get(TABLE_CAP_ENV)
    if raw is None:
        return DEFAULT_TABLE_CAP
    if not raw.isdigit() or int(raw) < 1:
        raise ValueError(f'{TABLE_CAP_ENV} must be a positive integer, got {raw!r}.')
    return int(raw)


def _bucket_of(table_id: str) -> str:
    return table_id.rsplit('.', 1)[0]


def _declared(configuration: Mapping[str, Any]) -> list[str]:
    tables = (configuration.get('storage') or {}).get('input', {}).get('tables') or []
    return sorted(str(table['source']) for table in tables)


def _mapping(table_ids: Sequence[str], selection: Sequence[str]) -> dict[str, Any]:
    return {
        'storage': {
            'input': {
                'tables': [
                    {'source': table_id, 'destination': table_id, 'load_strategy': 'direct-grant'}
                    for table_id in table_ids
                ]
            }
        },
        'parameters': {'selection': list(selection)},
    }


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
        self._refused: set[str] = set()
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

        if selection is None and self._synced_version is not None:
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
        if selection is None:
            selection = (content.get('parameters') or {}).get('selection') or []
        tables = await self._tables(selection)

        workspace = await self._own_workspace()
        if workspace is None:
            if _declared(content):
                # A declared table the person lost would refuse the workspace, so it is created with none.
                configuration = await self._update(_mapping([], selection))
            workspace = await self._create_workspace(configuration['version'])

        wanted = [t for t in tables if t not in self._refused]
        in_step = _declared(configuration.get('configuration') or {}) == wanted and workspace.get(
            'configurationVersion'
        ) == configuration.get('version')
        if not in_step:
            try:
                configuration = await self._update(_mapping(wanted, selection), workspace_id=workspace['id'])
            except HTTPStatusError as e:
                refused = self._refused_tables(e, wanted)
                if not refused:
                    raise
                self._refused.update(refused)
                wanted = [t for t in wanted if t not in refused]
                configuration = await self._update(_mapping(wanted, selection), workspace_id=workspace['id'])
            workspace = await self._wait_for_version(configuration['version'])

        self._synced_version = workspace.get('configurationVersion')
        self._notes = (
            [f'These tables are left out, your role does not allow their export: {", ".join(sorted(self._refused))}']
            if self._refused
            else []
        )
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

        cap = table_cap()
        if len(ids) > cap:
            buckets = Counter(_bucket_of(t) for t in ids)
            overview = ', '.join(f'{bucket} ({count})' for bucket, count in buckets.most_common(30))
            raise InvalidArgumentError(
                f'A workspace of a custom role reads at most {cap} tables and this one would read {len(ids)}. '
                f'Call query_data again with `data_scope` naming the buckets or tables you need. '
                f'Buckets and their table counts: {overview}'
            )
        return ids

    async def _configuration(self) -> Mapping[str, Any]:
        storage = self._client.storage_client
        try:
            return await storage.configuration_detail(self._component_id, self._configuration_id)
        except HTTPStatusError as e:
            if e.response.status_code != 404:
                raise
        return await self._client.writable_storage_client.configuration_create(
            component_id=self._component_id,
            name=f'mcp-workspace-{self._person.admin_id}',
            description='Auto-created by MCP server: the workspace of one person and the tables it reads.',
            configuration=_mapping([], []),
            configuration_id=self._configuration_id,
        )

    async def _update(self, content: dict[str, Any], *, workspace_id: int | None = None) -> Mapping[str, Any]:
        return await self._client.writable_storage_client.configuration_update(
            component_id=self._component_id,
            configuration_id=self._configuration_id,
            configuration=content,
            change_description='Tables of the workspace',
            workspace_id=workspace_id,
        )

    async def _own_workspace(self) -> Mapping[str, Any] | None:
        workspaces = await self._client.storage_client.workspace_list_for_config(
            self._component_id, self._configuration_id
        )
        for workspace in workspaces:
            # A role may show the workspaces of other people, so the creator is compared. A deactivated workspace
            # does not run queries.
            if (
                workspace.get('readOnlyStorageAccess') is False
                and (workspace.get('actor') or {}).get('adminId') == self._person.admin_id
                and workspace.get('state') != 'deactivated'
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

    async def _wait_for_version(self, version: int) -> Mapping[str, Any]:
        """The grants are applied by a job, which moves the workspace to the version only when it succeeds."""
        deadline = time.monotonic() + self._timeout
        while True:
            workspace = await self._own_workspace()
            if workspace and workspace.get('configurationVersion') == version:
                return workspace
            if time.monotonic() > deadline:
                raise ValueError('The tables of the workspace could not be synchronised, the query was not run.')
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
