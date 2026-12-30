from unittest.mock import AsyncMock, Mock

import pytest

from keboola_mcp_server.clients.client import KeboolaClient
from keboola_mcp_server.workspace import WorkspaceManager


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('creation', 'job'),
    [
        ({'detail': 'response-marker'}, None),
        ({'id': '42', 'detail': 'response-marker'}, None),
        ({'id': 42}, {'status': 'success'}),
        ({'id': 42}, {'status': 'success', 'results': []}),
        ({'id': 42}, {'status': 'success', 'results': {}}),
        ({'id': 42}, {'status': 'success', 'results': {'id': '123'}}),
    ],
)
async def test_workspace_creation_rejects_malformed_job_responses(creation: dict, job: dict | None) -> None:
    client = Mock(spec=KeboolaClient)
    client.branch_id = None
    storage = AsyncMock()
    client.storage_client = client.writable_storage_client = storage
    storage.verify_token.return_value = {'owner': {'defaultBackend': 'snowflake'}}
    storage.configuration_create.return_value = {'id': 'cfg-1', 'name': 'test'}
    storage.workspace_create_for_config.return_value = creation
    storage.job_detail.return_value = {**job, 'detail': 'response-marker'} if job else None

    with pytest.raises(ValueError, match='(?i)job|workspace') as exc_info:
        await WorkspaceManager(client)._create_ws()

    assert 'response-marker' not in str(exc_info.value)
    if job is None:
        storage.job_detail.assert_not_awaited()
    else:
        storage.job_detail.assert_awaited_once_with(42)
    storage.workspace_detail.assert_not_awaited()
