from typing import Any
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

from keboola_mcp_server.clients.base import InvalidArgumentError
from keboola_mcp_server.clients.client import KeboolaClient
from keboola_mcp_server.custom_role_workspace import TABLE_CAP_ENV, CustomRoleWorkspace, Person, person_of
from keboola_mcp_server.workspace import WorkspaceManager

COMPONENT = 'keboola.mcp-server-tool'
CONFIG = 'mcp-user-7'
SNOWFLAKE = Person(admin_id=7, backend='snowflake', byodb=False)
CUSTOM_TOKEN = {
    'isCustomRoleToken': True,
    'adminOwner': {'id': 7},
    'owner': {'defaultBackend': 'snowflake'},
}


def status_error(status: int, body: dict[str, Any] | None = None) -> httpx.HTTPStatusError:
    request = httpx.Request('PUT', 'https://connection.example.com')
    response = httpx.Response(status, json=body or {}, request=request)
    return httpx.HTTPStatusError(f'HTTP {status}', request=request, response=response)


class FakeStorage:
    """The part of Storage API the workspace handling talks to, with one configuration and its workspaces."""

    def __init__(self, tables: list[str], *, refused: set[str] | None = None) -> None:
        self.tables = tables
        self.refused = refused or set()
        self.configuration: dict[str, Any] | None = None
        self.workspaces: list[dict[str, Any]] = []
        self.sent: list[list[str]] = []
        self.created_with: dict[str, Any] = {}

    async def table_list(self) -> list[dict[str, Any]]:
        return [{'id': table} for table in self.tables]

    async def configuration_detail(self, component_id: str, configuration_id: str) -> dict[str, Any]:
        if self.configuration is None:
            raise status_error(404)
        return self.configuration

    async def configuration_create(self, **kwargs: Any) -> dict[str, Any]:
        assert kwargs['configuration_id'] == CONFIG
        self.configuration = {'id': CONFIG, 'version': 1, 'configuration': kwargs['configuration']}
        return self.configuration

    async def configuration_update(self, **kwargs: Any) -> dict[str, Any]:
        assert self.configuration is not None
        sources = [t['source'] for t in kwargs['configuration']['storage']['input']['tables']]
        if kwargs['workspace_id'] is not None:
            self.sent.append(sources)
            if refused := [t for t in sources if t in self.refused]:
                raise status_error(403, {'params': {'tables': refused}})
        version = self.configuration['version'] + 1
        self.configuration = {'id': CONFIG, 'version': version, 'configuration': kwargs['configuration']}
        for workspace in self.workspaces:
            if workspace['id'] == kwargs['workspace_id']:
                workspace['configurationVersion'] = version
        return self.configuration

    async def workspace_list_for_config(self, component_id: str, config_id: str) -> list[dict[str, Any]]:
        return [dict(workspace) for workspace in self.workspaces]

    async def workspace_create_for_config(self, **kwargs: Any) -> dict[str, Any]:
        assert self.configuration is not None
        self.created_with = kwargs
        self.workspaces.append(workspace(100, admin_id=7, version=self.configuration['version']))
        return {'id': 1}

    async def job_detail(self, job_id: int) -> dict[str, Any]:
        return {'status': 'success'}


def workspace(workspace_id: int, *, admin_id: int, version: int, read_only: bool = False) -> dict[str, Any]:
    return {
        'id': workspace_id,
        'configurationVersion': version,
        'readOnlyStorageAccess': read_only,
        'actor': {'adminId': admin_id},
        'state': 'active',
        'connection': {'backend': 'snowflake', 'schema': 'WORKSPACE_1'},
    }


def custom_workspace(storage: FakeStorage, person: Person = SNOWFLAKE) -> CustomRoleWorkspace:
    client = Mock(spec=KeboolaClient)
    client.storage_client = storage
    client.writable_storage_client = storage
    return CustomRoleWorkspace(client, person, COMPONENT, poll_interval_sec=0, timeout_sec=0)


@pytest.mark.parametrize(
    ('token_info', 'admin_id'),
    [
        (CUSTOM_TOKEN, 7),
        ({'admin': {'id': 7, 'role': 'readOnly'}, 'adminOwner': {'id': 7}, 'isCustomRoleToken': False}, None),
        ({'isCustomRoleToken': False, 'canManageBuckets': False}, None),
        ({'isCustomRoleToken': True}, None),
    ],
)
def test_person_of_is_a_custom_only_person(token_info: dict[str, Any], admin_id: int | None) -> None:
    person = person_of(token_info)
    assert (person.admin_id if person else None) == admin_id


@pytest.mark.asyncio
async def test_own_workspace_without_read_only_access_reads_the_listed_tables() -> None:
    storage = FakeStorage(['in.c-a.one', 'in.c-b.two'])
    # a shared workspace and the workspace of another person are visible and must not be taken
    storage.workspaces = [
        workspace(1, admin_id=7, version=1, read_only=True),
        workspace(2, admin_id=8, version=1),
    ]

    found = await custom_workspace(storage).ensure()

    assert found['id'] == 100
    assert storage.created_with['read_only_storage_access'] is False
    assert storage.created_with['login_type'] == 'none'
    assert storage.created_with['configuration_version'] == 1
    assert storage.sent == [['in.c-a.one', 'in.c-b.two']]


@pytest.mark.asyncio
async def test_refused_tables_are_left_out_and_named() -> None:
    storage = FakeStorage(['in.c-a.one', 'in.c-b.two'], refused={'in.c-b.two'})
    custom = custom_workspace(storage)

    await custom.ensure()

    assert storage.sent == [['in.c-a.one', 'in.c-b.two'], ['in.c-a.one']]
    assert 'in.c-b.two' in custom.notes[0]


@pytest.mark.asyncio
async def test_a_workspace_moved_by_someone_else_is_synchronised_again() -> None:
    storage = FakeStorage(['in.c-a.one'])
    custom = custom_workspace(storage)
    await custom.ensure()
    await custom.ensure()
    assert len(storage.sent) == 1

    storage.workspaces[0]['configurationVersion'] = 99
    await custom.ensure()

    assert len(storage.sent) == 2


@pytest.mark.asyncio
async def test_a_table_which_is_gone_leaves_the_mapping() -> None:
    storage = FakeStorage(['in.c-a.one', 'in.c-b.two'])
    await custom_workspace(storage).ensure()
    storage.tables = []

    await custom_workspace(storage).ensure()

    assert storage.sent[-1] == []


@pytest.mark.asyncio
async def test_above_the_cap_the_person_names_what_to_use_and_it_is_remembered(monkeypatch) -> None:
    monkeypatch.setenv(TABLE_CAP_ENV, '1')
    storage = FakeStorage(['in.c-a.one', 'in.c-b.two'])

    with pytest.raises(InvalidArgumentError, match='data_scope'):
        await custom_workspace(storage).ensure()
    assert storage.workspaces == []

    await custom_workspace(storage).ensure(['in.c-b'])
    await custom_workspace(storage).ensure()

    assert storage.sent[-1] == ['in.c-b.two']
    assert all(sent == ['in.c-b.two'] for sent in storage.sent)


@pytest.mark.asyncio
async def test_missing_rights_are_named() -> None:
    storage = FakeStorage([])
    storage.configuration_create = AsyncMock(side_effect=status_error(403))

    with pytest.raises(InvalidArgumentError, match='create and update configurations'):
        await custom_workspace(storage).ensure()


@pytest.mark.asyncio
async def test_data_apps_are_refused_and_dialect_needs_no_workspace() -> None:
    client = Mock(spec=KeboolaClient)
    client.has_feature = AsyncMock(return_value=False)
    client.storage_client = AsyncMock()
    client.storage_client.verify_token.return_value = CUSTOM_TOKEN
    manager = WorkspaceManager(client)

    assert await manager.get_sql_dialect() == 'Snowflake'
    with pytest.raises(InvalidArgumentError, match='Data apps'):
        await manager.get_data_app_workspace_id()
    client.storage_client.configuration_create.assert_not_called()
