import copy
import dataclasses
from collections.abc import Generator
from typing import Any, cast
from unittest.mock import AsyncMock

import pytest
import pytest_asyncio
from fastmcp import FastMCP
from starlette.applications import Starlette
from starlette.testclient import TestClient

from keboola_mcp_server import cli
from keboola_mcp_server.auth_login import ScopedToken
from keboola_mcp_server.clients.client import KeboolaClient
from keboola_mcp_server.config import Config, ServerRuntimeInfo
from keboola_mcp_server.mcp import ServerState, SessionStateMiddleware, is_read_only_tool, is_semantic_tool
from keboola_mcp_server.preview import preview_config_diff
from keboola_mcp_server.scope import SessionScope
from keboola_mcp_server.server import create_server
from keboola_mcp_server.tools.components.utils import get_nested, set_nested_value


@pytest_asyncio.fixture
async def starlette_app() -> Starlette:
    """Create a Starlette app with the preview endpoint."""
    config = Config(
        storage_token='test-token',
        storage_api_url='https://connection.test.keboola.com',
        workspace_schema='test-workspace',
    )
    server_state = ServerState(config=config, runtime_info=ServerRuntimeInfo(transport='stdio'))
    mcp_server = create_server(config, runtime_info=server_state.runtime_info)
    assert isinstance(mcp_server, FastMCP)

    app = Starlette(exception_handlers=cli._exception_handlers)
    app.state.server_state = server_state
    _tools = await mcp_server.list_tools(run_middleware=False)
    app.state.mcp_tools_input_schema = {tool.name: tool.parameters for tool in _tools}
    app.state.mcp_read_only_tools = {tool.name for tool in _tools if is_read_only_tool(tool)}
    app.state.mcp_semantic_tools = {tool.name for tool in _tools if is_semantic_tool(tool)}

    app.add_route('/preview/configuration', preview_config_diff, methods=['POST'])

    return app


def _configure_preview_auth(mock_client, mocker, *, role='admin', features=(), bearer_token=None, branch_id=None):
    """Configure the auth signals the preview endpoint reads for ToolsFilteringMiddleware-parity gating.

    Defaults to an admin SAPI token on the main/production branch, which clears the project-feature /
    token-role / branch gates for ordinary write tools.
    """
    mock_client.bearer_token = bearer_token
    mock_client.branch_id = branch_id
    mock_client.storage_client.verify_token = mocker.AsyncMock(
        return_value={'owner': {'features': list(features)}, 'admin': {'role': role}}
    )


@pytest.fixture
def test_client(starlette_app: Starlette) -> Generator[TestClient, None, None]:
    """Create a test client for the Starlette app."""
    with TestClient(starlette_app) as client:
        yield client


class TestPreviewConfigDiff:
    """Tests for the POST /preview/configuration endpoint."""

    @pytest.mark.parametrize(
        ('headers', 'expected_status', 'message_fragment'),
        [
            # No authorization headers -> allowed (reaches the mutator path).
            ({}, 200, None),
            # Tool explicitly allowed.
            ({'X-Allowed-Tools': 'update_config,get_tables'}, 200, None),
            # Tool not in the allow-list -> denied.
            ({'X-Allowed-Tools': 'get_tables,get_buckets'}, 403, 'not authorized'),
            # Tool explicitly disallowed -> denied.
            ({'X-Disallowed-Tools': 'update_config'}, 403, 'not authorized'),
            # Read-only mode denies a mutator preview.
            ({'X-Read-Only-Mode': 'true'}, 403, 'not authorized'),
            # A strict workspace scope denies every preview, with or without a valid pin.
            (
                {'X-Workspace-Scope': 'strict', 'X-Workspace-Id': '123'},
                403,
                'not available in a strict workspace scope',
            ),
            ({'X-Workspace-Scope': 'strict'}, 403, 'requires a workspace pin'),
        ],
    )
    def test_preview_tool_authorization(
        self, test_client: TestClient, mocker, headers, expected_status, message_fragment
    ):
        """The preview endpoint enforces the same tool-authorization headers as the MCP middleware."""
        from keboola_mcp_server.clients.storage import ComponentAPIResponse

        async def mock_fetch_component(**kwargs):
            return ComponentAPIResponse.model_validate(
                {
                    'id': 'keboola.ex-test',
                    'name': 'Test Extractor',
                    'type': 'extractor',
                    'configurationSchema': {},
                    'component_flags': [],
                }
            )

        mocker.patch(
            'keboola_mcp_server.tools.components.tools.fetch_component',
            side_effect=mock_fetch_component,
        )
        mock_client = mocker.AsyncMock(KeboolaClient)
        _configure_preview_auth(mock_client, mocker)  # admin/main default; overridden below where needed

        async def mock_config_detail(**kwargs):
            return {'id': 'config-123', 'name': 'C', 'configuration': {'parameters': {}}}

        mock_client.storage_client.configuration_detail = mocker.AsyncMock(side_effect=mock_config_detail)
        mocker.patch('keboola_mcp_server.preview.KeboolaClient.from_state', return_value=mock_client)

        request_payload = {
            'toolName': 'update_config',
            'toolParams': {
                'component_id': 'keboola.ex-test',
                'configuration_id': 'config-123',
                'change_description': 'Test change',
            },
        }

        if 'X-Workspace-Scope' in headers:
            # A strict scope is used on the multi-tenant server, which takes the pin from the request;
            # the fixture's server-side `workspace_schema` would discard it.
            server_state = test_client.app.state.server_state
            test_client.app.state.server_state = dataclasses.replace(
                server_state, config=dataclasses.replace(server_state.config, workspace_schema=None)
            )

        response = test_client.post('/preview/configuration', json=request_payload, headers=headers)
        assert response.status_code == expected_status
        if message_fragment:
            assert message_fragment in response.json()['message']

    @pytest.mark.parametrize(
        ('tool_name', 'role', 'branch_id', 'expected_fragment'),
        [
            # Read-only token role cannot drive a write tool's preview.
            ('update_config', 'readOnly', None, 'read-only operations'),
            # Data app tools are gated to the main/production branch.
            ('modify_streamlit_data_app', 'admin', 'dev-123', 'main production branch'),
            # update_flow is not available to admin/OAuth tokens (they use modify_flow).
            ('update_flow', 'admin', None, 'admin/OAuth'),
            # Merge-request tools need the branches-merge-requests project feature (the preview mock has none).
            ('create_merge_request', 'admin', None, 'branches-merge-requests'),
        ],
    )
    def test_preview_project_role_branch_authorization(
        self, test_client: TestClient, mocker, tool_name, role, branch_id, expected_fragment
    ):
        """The preview endpoint mirrors ToolsFilteringMiddleware: token-role, feature and branch gating.

        The denial happens before the mutator path runs, so no component/config mocks are needed.
        """
        mock_client = mocker.AsyncMock(KeboolaClient)
        _configure_preview_auth(mock_client, mocker)  # admin/main default; overridden below where needed
        _configure_preview_auth(mock_client, mocker, role=role, branch_id=branch_id)
        mocker.patch('keboola_mcp_server.preview.KeboolaClient.from_state', return_value=mock_client)

        response = test_client.post(
            '/preview/configuration',
            json={'toolName': tool_name, 'toolParams': {'configuration_id': 'cfg-1'}},
        )
        assert response.status_code == 403
        assert expected_fragment in response.json()['message']

    def test_preview_pins_storage_api_url_to_own_stack(self, test_client: TestClient, mocker):
        """
        A request may not steer this endpoint to another Keboola stack.

        This is a raw Starlette route outside the FastMCP middleware chain, so the pin applied by
        `SessionStateMiddleware.apply_request_config()` is what binds it to the server's own stack.
        """
        # Spy on the real constructor: the endpoint builds its own session state, and the URL that
        # the client is built with is the URL that the request is actually served from.
        constructor = mocker.spy(KeboolaClient, '__init__')
        mock_client = mocker.AsyncMock(KeboolaClient)
        # A read-only token denies the preview after the session state (and its client) is built,
        # which keeps this test free of the mutator-path mocks.
        _configure_preview_auth(mock_client, mocker, role='readOnly')
        mocker.patch('keboola_mcp_server.preview.KeboolaClient.from_state', return_value=mock_client)

        response = test_client.post(
            '/preview/configuration',
            json={'toolName': 'update_config', 'toolParams': {'configuration_id': 'cfg-1'}},
            headers={'X-Storage-Api-Url': 'https://connection.attacker.example'},
        )

        assert response.status_code == 403
        constructor.assert_called_once()
        kwargs = constructor.call_args.kwargs
        assert kwargs['storage_api_url'] == 'https://connection.test.keboola.com'
        # The client is also told which stack is the server's own one, so that the Kubernetes
        # step-up header cannot follow a request to a foreign stack.
        assert kwargs['own_stack_storage_api_url'] == 'https://connection.test.keboola.com'

    def test_preview_update_config_success(self, test_client: TestClient, mocker):
        """Test successful preview of update_config tool."""
        # Mock the storage client's configuration_detail method
        original_config_data = {
            'id': 'config-123',
            'name': 'Original Config Name',
            'description': 'Original description',
            'configuration': {
                'parameters': {
                    'foo': 'bar',
                    'baz': 42,
                }
            },
        }

        # Mock fetch_component to return a ComponentAPIResponse
        from keboola_mcp_server.clients.storage import ComponentAPIResponse

        async def mock_fetch_component(**kwargs):
            return ComponentAPIResponse.model_validate(
                {
                    'id': 'keboola.ex-test',
                    'name': 'Test Extractor',
                    'type': 'extractor',
                    'configurationSchema': {},
                    'component_flags': [],
                }
            )

        mocker.patch(
            'keboola_mcp_server.tools.components.tools.fetch_component',
            side_effect=mock_fetch_component,
        )

        # Mock the KeboolaClient.from_state to return a mocked client
        mock_client = mocker.AsyncMock(KeboolaClient)
        _configure_preview_auth(mock_client, mocker)  # admin/main default; overridden below where needed

        # Properly mock async method
        async def mock_config_detail(**kwargs):
            return copy.deepcopy(original_config_data)

        mock_client.storage_client.configuration_detail = mocker.AsyncMock(side_effect=mock_config_detail)

        mocker.patch('keboola_mcp_server.preview.KeboolaClient.from_state', return_value=mock_client)

        # Request payload
        request_payload = {
            'toolName': 'update_config',
            'toolParams': {
                'component_id': 'keboola.ex-test',
                'configuration_id': 'config-123',
                'change_description': 'Test change',
                'name': 'Updated Config Name',
                'description': 'Updated description',
                'parameter_updates': [
                    {'op': 'set', 'path': 'foo', 'value': 'updated_bar'},
                    {'op': 'set', 'path': 'new_param', 'value': 'new_value'},
                ],
            },
        }

        # Make the request
        response = test_client.post('/preview/configuration', json=request_payload)

        # Assertions
        assert response.status_code == 200
        result = response.json()

        # Check response structure
        assert 'coordinates' in result
        assert 'originalConfig' in result
        assert 'updatedConfig' in result
        assert 'isValid' in result

        # Check coordinates
        assert result['coordinates']['componentId'] == 'keboola.ex-test'
        assert result['coordinates']['configurationId'] == 'config-123'
        assert 'configurationRowId' not in result['coordinates']

        # Check that isValid is True
        assert result['isValid'] is True
        assert 'validationErrors' not in result

        # Check original config
        assert result['originalConfig']['id'] == 'config-123'
        assert result['originalConfig']['name'] == 'Original Config Name'
        assert result['originalConfig']['description'] == 'Original description'
        assert result['originalConfig']['configuration']['parameters']['foo'] == 'bar'
        assert result['originalConfig']['configuration']['parameters']['baz'] == 42

        # Check updated config
        assert result['updatedConfig']['id'] == 'config-123'
        assert result['updatedConfig']['name'] == 'Updated Config Name'
        assert result['updatedConfig']['description'] == 'Updated description'
        assert result['updatedConfig']['configuration']['parameters']['foo'] == 'updated_bar'
        assert result['updatedConfig']['configuration']['parameters']['new_param'] == 'new_value'
        assert result['updatedConfig']['configuration']['parameters']['baz'] == 42
        assert result['updatedConfig']['changeDescription'] == 'Test change'

    def test_preview_update_config_validation_error(self, test_client: TestClient, mocker):
        """Test preview with validation error."""
        # Mock the storage client to raise a validation error
        mock_client = mocker.AsyncMock(KeboolaClient)
        _configure_preview_auth(mock_client, mocker)  # admin/main default; overridden below where needed

        # Properly mock async method that raises an error
        async def mock_config_detail(**kwargs):
            raise ValueError('Invalid configuration ID')

        mock_client.storage_client.configuration_detail = mocker.AsyncMock(side_effect=mock_config_detail)

        mocker.patch('keboola_mcp_server.preview.KeboolaClient.from_state', return_value=mock_client)

        # Request payload
        request_payload = {
            'toolName': 'update_config',
            'toolParams': {
                'component_id': 'keboola.ex-test',
                'configuration_id': 'invalid-config',
                'change_description': 'Test change',
            },
        }

        # Make the request
        response = test_client.post('/preview/configuration', json=request_payload)

        # Assertions
        assert response.status_code == 200
        result = response.json()

        # Check that isValid is False
        assert result['isValid'] is False
        assert 'validationErrors' in result
        assert len(result['validationErrors']) > 0
        assert 'Invalid configuration ID' in result['validationErrors'][0]

        # Check that empty configs are in the response (required by KAI backend)
        assert result['originalConfig'] == {}
        assert result['updatedConfig'] == {}

    def test_preview_invalid_tool_name(self, test_client: TestClient, mocker):
        """Test preview with invalid tool name."""
        mock_client = mocker.AsyncMock(KeboolaClient)
        _configure_preview_auth(mock_client, mocker)  # admin/main default; overridden below where needed
        mocker.patch('keboola_mcp_server.preview.KeboolaClient.from_state', return_value=mock_client)

        # Request payload with invalid tool name
        request_payload = {
            'toolName': 'invalid_tool',
            'toolParams': {
                'component_id': 'keboola.ex-test',
                'configuration_id': 'config-123',
            },
        }

        # Make the request
        response = test_client.post('/preview/configuration', json=request_payload)

        assert response.status_code == 400

    def test_preview_update_config_only_required_params(self, test_client: TestClient, mocker):
        """Test preview with only required parameters."""
        from keboola_mcp_server.clients.storage import ComponentAPIResponse

        original_config_data = {
            'id': 'config-123',
            'name': 'Original Config',
            'description': 'Original description',
            'configuration': {'parameters': {'foo': 'bar'}},
        }

        # Mock fetch_component
        async def mock_fetch_component(**kwargs):
            return ComponentAPIResponse.model_validate(
                {
                    'id': 'keboola.ex-test',
                    'name': 'Test Extractor',
                    'type': 'extractor',
                    'configurationSchema': {},
                    'component_flags': [],
                }
            )

        mocker.patch(
            'keboola_mcp_server.tools.components.tools.fetch_component',
            side_effect=mock_fetch_component,
        )

        mock_client = mocker.AsyncMock(KeboolaClient)
        _configure_preview_auth(mock_client, mocker)  # admin/main default; overridden below where needed

        # Properly mock async method
        async def mock_config_detail(**kwargs):
            return copy.deepcopy(original_config_data)

        mock_client.storage_client.configuration_detail = mocker.AsyncMock(side_effect=mock_config_detail)

        mocker.patch('keboola_mcp_server.preview.KeboolaClient.from_state', return_value=mock_client)

        # Request payload with minimal params
        request_payload = {
            'toolName': 'update_config',
            'toolParams': {
                'component_id': 'keboola.ex-test',
                'configuration_id': 'config-123',
                'change_description': 'Test change',
            },
        }

        # Make the request
        response = test_client.post('/preview/configuration', json=request_payload)

        # Assertions
        assert response.status_code == 200
        result = response.json()

        assert result['isValid'] is True
        # Name and description should remain unchanged
        assert result['updatedConfig']['name'] == 'Original Config'
        assert result['updatedConfig']['description'] == 'Original description'
        # Configuration should remain the same
        assert result['updatedConfig']['configuration']['parameters']['foo'] == 'bar'

    def test_preview_update_config_row_success(self, test_client: TestClient, mocker):
        """Test successful preview of update_config_row tool."""
        from keboola_mcp_server.clients.storage import ComponentAPIResponse

        # Mock the configuration row data
        original_row_data = {
            'id': 'row-456',
            'name': 'Original Row Name',
            'description': 'Original row description',
            'configuration': {
                'parameters': {
                    'foo': 'bar',
                    'baz': 42,
                }
            },
        }

        # Mock fetch_component
        async def mock_fetch_component(**kwargs):
            return ComponentAPIResponse.model_validate(
                {
                    'id': 'keboola.ex-test',
                    'name': 'Test Extractor',
                    'type': 'extractor',
                    'configurationSchema': {},
                    'component_flags': [],
                }
            )

        mocker.patch(
            'keboola_mcp_server.tools.components.tools.fetch_component',
            side_effect=mock_fetch_component,
        )

        # Mock the KeboolaClient
        mock_client = mocker.AsyncMock(KeboolaClient)
        _configure_preview_auth(mock_client, mocker)  # admin/main default; overridden below where needed

        # Mock async method for configuration row detail
        async def mock_row_detail(**kwargs):
            return copy.deepcopy(original_row_data)

        mock_client.storage_client.configuration_row_detail = mocker.AsyncMock(side_effect=mock_row_detail)

        mocker.patch('keboola_mcp_server.preview.KeboolaClient.from_state', return_value=mock_client)

        # Request payload
        request_payload = {
            'toolName': 'update_config_row',
            'toolParams': {
                'component_id': 'keboola.ex-test',
                'configuration_id': 'config-123',
                'configuration_row_id': 'row-456',
                'change_description': 'Test row change',
                'name': 'Updated Row Name',
                'description': 'Updated row description',
                'parameter_updates': [
                    {'op': 'set', 'path': 'foo', 'value': 'updated_bar'},
                ],
            },
        }

        # Make the request
        response = test_client.post('/preview/configuration', json=request_payload)

        # Assertions
        assert response.status_code == 200
        result = response.json()

        # Check response structure
        assert result['isValid'] is True
        assert result['coordinates']['componentId'] == 'keboola.ex-test'
        assert result['coordinates']['configurationId'] == 'config-123'
        assert result['coordinates']['configurationRowId'] == 'row-456'

        # Check updated config
        assert result['updatedConfig']['name'] == 'Updated Row Name'
        assert result['updatedConfig']['description'] == 'Updated row description'
        assert result['updatedConfig']['configuration']['parameters']['foo'] == 'updated_bar'

    def test_preview_update_sql_transformation_success(self, test_client: TestClient, mocker):
        """Test successful preview of update_sql_transformation tool."""
        from keboola_mcp_server.clients.storage import ComponentAPIResponse

        # Mock the transformation configuration data
        original_config_data = {
            'id': 'config-123',
            'name': 'Original Transformation',
            'description': 'Original transformation description',
            'folder': 'Old Folder',
            'configuration': {
                'parameters': {
                    'blocks': [
                        {
                            'name': 'Block 1',
                            'codes': [{'name': 'Code 1', 'script': ['SELECT * FROM table1;']}],
                        }
                    ],
                },
                'storage': {
                    'input': {'tables': []},
                    'output': {'tables': []},
                },
            },
        }

        # Mock fetch_component for transformation
        async def mock_fetch_component(**kwargs):
            return ComponentAPIResponse.model_validate(
                {
                    'id': 'keboola.snowflake-transformation',
                    'name': 'Snowflake Transformation',
                    'type': 'transformation',
                    'configurationSchema': {},
                    'component_flags': [],
                }
            )

        mocker.patch(
            'keboola_mcp_server.tools.components.tools.fetch_component',
            side_effect=mock_fetch_component,
        )

        # Mock the KeboolaClient
        mock_client = mocker.AsyncMock(KeboolaClient)
        _configure_preview_auth(mock_client, mocker)  # admin/main default; overridden below where needed

        async def mock_config_detail(**kwargs):
            return copy.deepcopy(original_config_data)

        mock_client.storage_client.configuration_detail = mocker.AsyncMock(side_effect=mock_config_detail)

        mocker.patch('keboola_mcp_server.preview.KeboolaClient.from_state', return_value=mock_client)

        # Mock WorkspaceManager
        mock_workspace_manager = mocker.AsyncMock()
        mock_workspace_manager.get_data_app_sql_dialect = mocker.AsyncMock(return_value='snowflake')

        mocker.patch(
            'keboola_mcp_server.preview.WorkspaceManager.from_state',
            return_value=mock_workspace_manager,
        )

        # Request payload
        request_payload = {
            'toolName': 'update_sql_transformation',
            'toolParams': {
                'configuration_id': 'config-123',
                'change_description': 'Update transformation',
                'folder': 'My Folder',
                'parameter_updates': [
                    {
                        'op': 'add_block',
                        'block': {'name': 'Updated Block', 'codes': [{'name': 'Updated Code', 'script': 'SELECT 1'}]},
                        'position': 'end',
                    },
                ],
            },
        }

        # Make the request
        response = test_client.post('/preview/configuration', json=request_payload)

        # Assertions
        assert response.status_code == 200
        result = response.json()

        # Check response structure
        assert result['isValid'] is True
        assert result['coordinates']['componentId'] == 'keboola.snowflake-transformation'
        assert result['coordinates']['configurationId'] == 'config-123'

        # Check that configuration was updated
        assert result['updatedConfig']['configuration']['parameters']['blocks'][-1]['name'] == 'Updated Block'

        # Check that folder diff is injected into originalConfig/updatedConfig
        assert result['originalConfig']['folder'] == 'Old Folder'
        assert result['updatedConfig']['folder'] == 'My Folder'

    @pytest.mark.parametrize(
        'tool_name', ['update_config', 'update_sql_transformation', 'modify_flow', 'modify_streamlit_data_app']
    )
    @pytest.mark.parametrize(
        ('folder_field', 'requested_folder', 'expected_folders'),
        [
            pytest.param({'folder': 'Old'}, '  New  ', ('Old', 'New'), id='old_to_new'),
            pytest.param({'folder': None}, 'New', ('', 'New'), id='none_to_new'),
            pytest.param({'folder': 'Same'}, '  Same  ', None, id='unchanged_after_strip'),
            pytest.param({}, 'New', None, id='stack_without_folder_field'),
        ],
    )
    def test_preview_folder(
        self,
        test_client: TestClient,
        mocker,
        tool_name: str,
        folder_field: dict,
        requested_folder: str,
        expected_folders: tuple[str, str] | None,
    ):
        """The folder change is previewed from the configuration `folder` field on every folder-aware tool."""
        from keboola_mcp_server.clients.storage import ComponentAPIResponse
        from keboola_mcp_server.tools.data_apps import DataApp

        component_id = {
            'update_config': 'keboola.ex-test',
            'update_sql_transformation': 'keboola.snowflake-transformation',
        }.get(tool_name, 'keboola.ex-test')
        mocker.patch(
            'keboola_mcp_server.tools.components.tools.fetch_component',
            side_effect=lambda **_: ComponentAPIResponse.model_validate(
                {'id': component_id, 'name': 'C', 'type': 'transformation', 'configurationSchema': {}}
            ),
        )
        configuration = {
            'update_config': {'parameters': {}},
            'update_sql_transformation': {
                'parameters': {'blocks': [{'name': 'B', 'codes': [{'name': 'C', 'script': ['SELECT 1;']}]}]},
                'storage': {},
            },
            'modify_flow': {
                'phases': [{'id': 'phase1', 'name': 'Phase 1', 'next': [{'id': 't1', 'name': 'End', 'goto': None}]}],
                'tasks': [
                    {
                        'id': 'task1',
                        'name': 'Task 1',
                        'phase': 'phase1',
                        'enabled': True,
                        'task': {'type': 'job', 'componentId': 'keboola.ex-test', 'configId': 'cfg-1', 'mode': 'run'},
                    }
                ],
            },
        }.get(tool_name, {})
        config_detail = {'id': 'cfg-1', 'name': 'C', 'description': 'D', 'configuration': configuration, **folder_field}

        mock_client = mocker.AsyncMock(KeboolaClient)
        _configure_preview_auth(mock_client, mocker)
        mock_client.storage_client.configuration_detail = mocker.AsyncMock(
            side_effect=lambda **_: copy.deepcopy(config_detail)
        )
        mock_client.storage_client.project_id = mocker.AsyncMock(return_value='project-1')
        mock_client.encryption_client.encrypt = mocker.AsyncMock(side_effect=lambda config, **_: config)
        mocker.patch('keboola_mcp_server.preview.KeboolaClient.from_state', return_value=mock_client)
        mocker.patch(
            'keboola_mcp_server.tools.flow.scheduler.list_schedules_for_config', new=mocker.AsyncMock(return_value=[])
        )
        mock_workspace_manager = mocker.AsyncMock()
        mock_workspace_manager.get_data_app_workspace_id = mocker.AsyncMock(return_value=123)
        mock_workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value=456)
        mock_workspace_manager.get_data_app_sql_dialect = mocker.AsyncMock(return_value='snowflake')
        mocker.patch('keboola_mcp_server.preview.WorkspaceManager.from_state', return_value=mock_workspace_manager)
        data_app = DataApp(
            name='C',
            component_id='keboola.data-apps',
            configuration_id='cfg-1',
            data_app_id='app-1',
            project_id='project-1',
            branch_id='456',
            config_version='1',
            state='stopped',
            type='streamlit',
            folder=folder_field.get('folder') or '',
            configuration={'parameters': {'dataApp': {'slug': 'c', 'secrets': {}}}, 'authorization': {}},
        )
        data_app._has_folder_field = 'folder' in folder_field
        mocker.patch('keboola_mcp_server.tools.data_apps._fetch_data_app', new=mocker.AsyncMock(return_value=data_app))

        tool_params = {'configuration_id': 'cfg-1', 'change_description': 'Move', 'folder': requested_folder}
        tool_params |= {
            'update_config': {'component_id': component_id},
            'modify_flow': {'flow_type': 'keboola.flow'},
            'modify_streamlit_data_app': {
                'name': 'C',
                'description': 'D',
                'source_code': 'print(1)',
                'packages': [],
                'authentication_type': 'default',
            },
        }.get(tool_name, {})

        response = test_client.post('/preview/configuration', json={'toolName': tool_name, 'toolParams': tool_params})

        assert response.status_code == 200
        result = response.json()
        assert result['isValid'] is True, result
        if expected_folders is None:
            assert result['updatedConfig'].get('folder') == result['originalConfig'].get('folder')
        else:
            assert (result['originalConfig']['folder'], result['updatedConfig']['folder']) == expected_folders

    def test_preview_update_flow_success(self, test_client: TestClient, mocker):
        """Test successful preview of update_flow tool."""
        # Mock the flow configuration data
        original_config_data = {
            'id': 'flow-123',
            'name': 'Original Flow',
            'description': 'Original flow description',
            'configuration': {
                'phases': [
                    {
                        'id': 'phase1',
                        'name': 'Simple Phase',
                        'description': 'A simple conditional flow phase',
                        'next': [{'id': 'transition1', 'name': 'Simple Transition', 'goto': None}],
                    },
                ],
                'tasks': [
                    {
                        'id': 'task1',
                        'name': 'Simple Task',
                        'phase': 'phase1',
                        'enabled': True,
                        'task': {
                            'componentId': 'keboola.ex-test',
                            'type': 'notification',
                            'recipients': [{'channel': 'email', 'address': 'admin@company.com'}],
                            'title': 'Simple Notification',
                            'message': 'This is a simple notification task',
                        },
                    },
                ],
            },
        }

        # Mock the KeboolaClient
        mock_client = mocker.AsyncMock(KeboolaClient)
        _configure_preview_auth(mock_client, mocker)  # admin/main default; overridden below where needed

        async def mock_config_detail(**kwargs):
            return copy.deepcopy(original_config_data)

        mock_client.storage_client.configuration_detail = mocker.AsyncMock(side_effect=mock_config_detail)
        # update_flow is the flow tool exposed to non-admin/non-OAuth tokens, so preview it as one.
        _configure_preview_auth(mock_client, mocker, role='')

        mocker.patch('keboola_mcp_server.preview.KeboolaClient.from_state', return_value=mock_client)

        # Request payload
        request_payload = {
            'toolName': 'update_flow',
            'toolParams': {
                'flow_type': 'keboola.orchestrator',
                'configuration_id': 'flow-123',
                'change_description': 'Update flow',
                'name': 'Updated Flow',
                'description': 'Updated flow description',
            },
        }

        # Make the request
        response = test_client.post('/preview/configuration', json=request_payload)

        # Assertions
        assert response.status_code == 200
        result = response.json()

        # Check response structure
        assert result['isValid'] is True
        assert result['coordinates']['componentId'] == 'keboola.orchestrator'
        assert result['coordinates']['configurationId'] == 'flow-123'

        # Check updated config
        assert result['updatedConfig']['name'] == 'Updated Flow'
        assert result['updatedConfig']['description'] == 'Updated flow description'

    @pytest.mark.parametrize(
        ('existing_schedule_dicts', 'schedules_request', 'expected_original', 'expected_updated'),
        [
            pytest.param(
                # add: no existing schedulers → new one appears only in updated
                [],
                [{'action': 'add', 'cronTab': '0 8 * * 1,2,3,4,5', 'timezone': 'Europe/Prague', 'state': 'enabled'}],
                [],
                [{'scheduleId': None, 'cronTab': '0 8 * * 1,2,3,4,5', 'timezone': 'Europe/Prague', 'state': 'enabled'}],
                id='add',
            ),
            pytest.param(
                # update: existing scheduler's cron changes; original must keep old value
                [{'schedule_id': 'sched-1', 'cron_tab': '0 8 * * 1,2,3,4,5', 'timezone': 'UTC', 'state': 'enabled'}],
                [{'action': 'update', 'scheduleId': 'sched-1', 'cronTab': '0 10 * * 1,2,3,4,5'}],
                [{'scheduleId': 'sched-1', 'cronTab': '0 8 * * 1,2,3,4,5', 'timezone': 'UTC', 'state': 'enabled'}],
                [{'scheduleId': 'sched-1', 'cronTab': '0 10 * * 1,2,3,4,5', 'timezone': 'UTC', 'state': 'enabled'}],
                id='update',
            ),
            pytest.param(
                # remove: existing scheduler disappears in updated; original must still have it
                [{'schedule_id': 'sched-1', 'cron_tab': '0 8 * * 1,2,3,4,5', 'timezone': 'UTC', 'state': 'enabled'}],
                [{'action': 'remove', 'scheduleId': 'sched-1'}],
                [{'scheduleId': 'sched-1', 'cronTab': '0 8 * * 1,2,3,4,5', 'timezone': 'UTC', 'state': 'enabled'}],
                [],
                id='remove',
            ),
            pytest.param(
                # multiple actions in one request: update one, remove another, add a new one
                [
                    {'schedule_id': 'sched-1', 'cron_tab': '0 8 * * 1,2,3,4,5', 'timezone': 'UTC', 'state': 'enabled'},
                    {
                        'schedule_id': 'sched-2',
                        'cron_tab': '0 20 * * 1,2,3,4,5',
                        'timezone': 'UTC',
                        'state': 'disabled',
                    },
                ],
                [
                    {'action': 'update', 'scheduleId': 'sched-1', 'state': 'disabled'},
                    {'action': 'remove', 'scheduleId': 'sched-2'},
                    {'action': 'add', 'cronTab': '0 6 * * 1', 'timezone': 'US/Eastern', 'state': 'enabled'},
                ],
                [
                    {'scheduleId': 'sched-1', 'cronTab': '0 8 * * 1,2,3,4,5', 'timezone': 'UTC', 'state': 'enabled'},
                    {'scheduleId': 'sched-2', 'cronTab': '0 20 * * 1,2,3,4,5', 'timezone': 'UTC', 'state': 'disabled'},
                ],
                [
                    {'scheduleId': 'sched-1', 'cronTab': '0 8 * * 1,2,3,4,5', 'timezone': 'UTC', 'state': 'disabled'},
                    {'scheduleId': None, 'cronTab': '0 6 * * 1', 'timezone': 'US/Eastern', 'state': 'enabled'},
                ],
                id='multiple_actions',
            ),
        ],
    )
    def test_preview_modify_flow_with_schedules_success(
        self,
        test_client: TestClient,
        mocker,
        existing_schedule_dicts: list[dict],
        schedules_request: list[dict],
        expected_original: list[dict],
        expected_updated: list[dict],
    ):
        """Test that preview returns the correct scheduler diff for add/update/remove actions."""
        from keboola_mcp_server.tools.flow.scheduler_model import ScheduleDetail

        original_config_data = {
            'id': 'flow-123',
            'name': 'My Flow',
            'description': 'A test flow',
            'configuration': {
                'phases': [
                    {
                        'id': 'phase1',
                        'name': 'Phase 1',
                        'next': [{'id': 't1', 'name': 'End', 'goto': None}],
                    }
                ],
                'tasks': [
                    {
                        'id': 'task1',
                        'name': 'Task 1',
                        'phase': 'phase1',
                        'enabled': True,
                        'task': {'type': 'job', 'componentId': 'keboola.ex-test', 'configId': 'cfg-1', 'mode': 'run'},
                    }
                ],
            },
        }

        mock_client = mocker.AsyncMock(KeboolaClient)
        _configure_preview_auth(mock_client, mocker)  # admin/main default; overridden below where needed
        mock_client.storage_client.configuration_detail = mocker.AsyncMock(
            side_effect=lambda **_: copy.deepcopy(original_config_data)
        )
        # modify_flow is the flow tool exposed to admin/OAuth tokens, so preview it as an admin.
        _configure_preview_auth(mock_client, mocker, role='admin')
        mocker.patch('keboola_mcp_server.preview.KeboolaClient.from_state', return_value=mock_client)

        existing_schedules = [
            ScheduleDetail.model_construct(
                schedule_id=s['schedule_id'],
                cron_tab=s['cron_tab'],
                timezone=s['timezone'],
                state=s['state'],
                target_executions=[],
            )
            for s in existing_schedule_dicts
        ]
        mocker.patch(
            'keboola_mcp_server.tools.flow.scheduler.list_schedules_for_config',
            new=mocker.AsyncMock(return_value=existing_schedules),
        )

        response = test_client.post(
            '/preview/configuration',
            json={
                'toolName': 'modify_flow',
                'toolParams': {
                    'flow_type': 'keboola.flow',
                    'configuration_id': 'flow-123',
                    'change_description': 'Update schedules',
                    'schedules': schedules_request,
                },
            },
        )

        assert response.status_code == 200
        result = response.json()
        assert result['isValid'] is True
        assert result['coordinates']['componentId'] == 'keboola.flow'
        assert result['coordinates']['configurationId'] == 'flow-123'
        # Scheduler diff: original must reflect the state before, updated must reflect the state after
        assert result['originalConfig']['schedulers'] == expected_original
        assert result['updatedConfig']['schedulers'] == expected_updated

    @pytest.mark.parametrize(
        ('existing_schedule_dicts', 'schedules_request', 'expected_error_fragment'),
        [
            pytest.param(
                [],
                [{'action': 'remove', 'scheduleId': 'sched-missing'}],
                'sched-missing',
                id='remove_nonexistent',
            ),
            pytest.param(
                [],
                [{'action': 'update', 'scheduleId': 'sched-missing', 'cronTab': '0 8 * * 1,2,3,4,5'}],
                'sched-missing',
                id='update_nonexistent',
            ),
            pytest.param(
                [],
                [{'action': 'add', 'cronTab': 'not-a-cron', 'state': 'enabled'}],
                'Invalid cron tab',
                id='add_invalid_cron',
            ),
        ],
    )
    def test_preview_modify_flow_with_schedules_errors(
        self,
        test_client: TestClient,
        mocker,
        existing_schedule_dicts: list[dict],
        schedules_request: list[dict],
        expected_error_fragment: str,
    ):
        """Test that scheduler validation errors are surfaced as isValid=False responses."""
        from keboola_mcp_server.tools.flow.scheduler_model import ScheduleDetail

        original_config_data = {
            'id': 'flow-123',
            'name': 'My Flow',
            'description': 'A test flow',
            'configuration': {
                'phases': [
                    {
                        'id': 'phase1',
                        'name': 'Phase 1',
                        'next': [{'id': 't1', 'name': 'End', 'goto': None}],
                    }
                ],
                'tasks': [
                    {
                        'id': 'task1',
                        'name': 'Task 1',
                        'phase': 'phase1',
                        'enabled': True,
                        'task': {'type': 'job', 'componentId': 'keboola.ex-test', 'configId': 'cfg-1', 'mode': 'run'},
                    }
                ],
            },
        }

        mock_client = mocker.AsyncMock(KeboolaClient)
        _configure_preview_auth(mock_client, mocker)  # admin/main default; overridden below where needed
        mock_client.storage_client.configuration_detail = mocker.AsyncMock(
            side_effect=lambda **_: copy.deepcopy(original_config_data)
        )
        # modify_flow is the flow tool exposed to admin/OAuth tokens, so preview it as an admin.
        _configure_preview_auth(mock_client, mocker, role='admin')
        mocker.patch('keboola_mcp_server.preview.KeboolaClient.from_state', return_value=mock_client)

        existing_schedules = [
            ScheduleDetail.model_construct(
                schedule_id=s['schedule_id'],
                cron_tab=s['cron_tab'],
                timezone=s['timezone'],
                state=s['state'],
                target_executions=[],
            )
            for s in existing_schedule_dicts
        ]
        mocker.patch(
            'keboola_mcp_server.tools.flow.scheduler.list_schedules_for_config',
            new=mocker.AsyncMock(return_value=existing_schedules),
        )

        response = test_client.post(
            '/preview/configuration',
            json={
                'toolName': 'modify_flow',
                'toolParams': {
                    'flow_type': 'keboola.flow',
                    'configuration_id': 'flow-123',
                    'change_description': 'Update schedules',
                    'schedules': schedules_request,
                },
            },
        )

        assert response.status_code == 200
        result = response.json()
        assert result['isValid'] is False
        assert expected_error_fragment in str(result.get('validationErrors', ''))

    @pytest.mark.parametrize(
        ('auth_params', 'expected_slug', 'expected_authorization', 'expected_error'),
        [
            pytest.param({'authentication_type': 'default'}, 'updated-data-app', {}, None, id='default_auth'),
            pytest.param(
                {'authentication_type': 'default', 'secrets': {'API_KEY': 'plain-value-xyz', 'FOO': None}},
                'updated-data-app',
                {},
                None,
                id='custom_secrets',
            ),
            pytest.param(
                {
                    'authentication_type': 'oidc',
                    'oidc': {'client_id': 'my-client', 'issuer_url': 'https://login.example.com'},
                },
                # an OIDC app keeps its slug, because the callback URL at the identity provider contains it
                'old-slug',
                {
                    'app_proxy': {
                        'auth_providers': [
                            {
                                'id': 'oidc-1',
                                'type': 'oidc',
                                'client_id': 'my-client',
                                'issuer_url': 'https://login.example.com',
                            }
                        ],
                        'auth_rules': [{'type': 'pathPrefix', 'value': '/', 'auth_required': True, 'auth': ['oidc-1']}],
                    }
                },
                None,
                id='oidc_auth',
            ),
            pytest.param(
                {
                    'authentication_type': 'basic-auth',
                    'oidc': {'client_id': 'my-client', 'issuer_url': 'https://login.example.com'},
                },
                None,
                None,
                "The `oidc` settings are only used with authentication_type='oidc'",
                id='oidc_with_basic_auth_rejected',
            ),
        ],
    )
    def test_preview_modify_streamlit_data_app_success(
        self,
        test_client: TestClient,
        mocker,
        auth_params: dict[str, Any],
        expected_slug: str | None,
        expected_authorization: dict[str, Any] | None,
        expected_error: str | None,
    ):
        """Test the preview of modify_streamlit_data_app tool."""
        from keboola_mcp_server.clients.client import DATA_APP_COMPONENT_ID

        # Mock the data app configuration data
        original_config_data = {
            'id': 'app-123',
            'name': 'Original Data App',
            'description': 'Original data app description',
            'configuration': {
                'parameters': {
                    'dataApp': {
                        'slug': 'old-slug',
                        'secrets': {'FOO': 'old', 'KEEP': 'x'},
                    },
                    'script': ['old'],
                    'packages': ['numpy'],
                },
                'authorization': {},
            },
        }

        # Mock the KeboolaClient
        mock_client = mocker.AsyncMock(KeboolaClient)
        _configure_preview_auth(mock_client, mocker)  # admin/main default; overridden below where needed
        mock_client.legacy_storage_token = 'test-token'
        mock_client.storage_api_url = 'https://connection.test.keboola.com'

        async def mock_config_detail(**kwargs):
            return copy.deepcopy(original_config_data)

        async def mock_encrypt(config, **kwargs):
            secrets = config['parameters']['dataApp']['secrets']
            for key in secrets:
                if key.startswith('#'):
                    secrets[key] = 'KBC::ProjectSecure::cipher'
            return config

        mock_client.storage_client.configuration_detail = mocker.AsyncMock(side_effect=mock_config_detail)
        mock_client.storage_client.project_id = mocker.AsyncMock(return_value='test-project')
        mock_client.encryption_client.encrypt = mocker.AsyncMock(side_effect=mock_encrypt)
        # Data app tools are allowed only on the main/production branch (branch_id=None).
        _configure_preview_auth(mock_client, mocker, role='admin', branch_id=None)

        mocker.patch('keboola_mcp_server.preview.KeboolaClient.from_state', return_value=mock_client)

        # Mock WorkspaceManager
        mock_workspace_manager = mocker.AsyncMock()
        mock_workspace_manager.get_data_app_workspace_id = mocker.AsyncMock(return_value=123)
        mock_workspace_manager.get_data_app_branch_id = mocker.AsyncMock(return_value=456)
        mock_workspace_manager.get_data_app_sql_dialect = mocker.AsyncMock(return_value='snowflake')

        mocker.patch(
            'keboola_mcp_server.preview.WorkspaceManager.from_state',
            return_value=mock_workspace_manager,
        )

        # Mock _fetch_data_app function
        from keboola_mcp_server.tools.data_apps import DataApp

        mock_data_app = DataApp(
            name='Original Data App',
            description='Original data app description',
            component_id='keboola.data-apps',
            configuration_id='app-123',
            data_app_id='data-app-123',
            project_id='project-123',
            branch_id='456',
            config_version='1',
            state='running',
            type='streamlit',
            configuration={
                'parameters': {
                    'dataApp': {
                        'slug': 'old-slug',
                        'secrets': {'FOO': 'old', 'KEEP': 'x'},
                    },
                    'script': ['old'],
                    'packages': ['numpy'],
                },
                'authorization': {},
                'storage': {},
            },
        )

        async def mock_fetch_data_app(client, **kwargs):
            return mock_data_app

        mocker.patch(
            'keboola_mcp_server.tools.data_apps._fetch_data_app',
            side_effect=mock_fetch_data_app,
        )

        # Request payload
        request_payload = {
            'toolName': 'modify_streamlit_data_app',
            'toolParams': {
                'configuration_id': 'app-123',
                'change_description': 'Update data app',
                'name': 'Updated Data App',
                'description': 'Updated data app description',
                'source_code': 'print("Hello World")',
                'packages': ['streamlit', 'pandas'],
                **auth_params,
            },
        }

        # Make the request
        response = test_client.post('/preview/configuration', json=request_payload)

        # Assertions
        assert response.status_code == 200
        result = response.json()
        if expected_error:
            assert result['isValid'] is False
            assert expected_error in str(result['validationErrors'])
            return

        # Check response structure
        assert result['isValid'] is True
        assert result['coordinates']['componentId'] == DATA_APP_COMPONENT_ID
        assert result['coordinates']['configurationId'] == 'app-123'

        # Check original config
        assert result['originalConfig'] == mock_data_app.model_dump()

        assert 'plain-value-xyz' not in response.text
        expected_secrets = {'FOO': 'old', 'KEEP': 'x', 'BRANCH_ID': '456', 'WORKSPACE_ID': '123'}
        if 'secrets' in auth_params:
            expected_secrets = {
                'KEEP': 'x',
                'BRANCH_ID': '456',
                'WORKSPACE_ID': '123',
                '#API_KEY': 'KBC::ProjectSecure::cipher',
            }

        # Check updated config
        updated_config_no_script = copy.deepcopy(result['updatedConfig'])
        set_nested_value(updated_config_no_script, 'configuration.parameters.script', [])
        assert updated_config_no_script == {
            **mock_data_app.model_dump(),
            'changeDescription': 'Update data app',
            'name': 'Updated Data App',
            'description': 'Updated data app description',
            'configuration': {
                'parameters': {
                    'dataApp': {
                        'slug': expected_slug,
                        'secrets': expected_secrets,
                    },
                    'script': [],
                    'packages': ['httpx', 'pandas', 'streamlit'],
                },
                'authorization': expected_authorization,
                # The empty `storage: {}` from the original config is pruned on re-save so it is
                # never persisted as `[]` (which breaks the Writable Tables editor, AI-3135).
            },
        }
        # check the script
        actual_script = get_nested(result['updatedConfig'], 'configuration.parameters.script')
        assert isinstance(actual_script, list)
        assert len(actual_script) == 1
        assert cast(str, actual_script[0]).endswith('print("Hello World")')

    def test_preview_validation_missing_required_param(self, test_client: TestClient, mocker):
        """Test validation error for missing required parameter."""
        mock_client = mocker.AsyncMock(KeboolaClient)
        _configure_preview_auth(mock_client, mocker)
        mocker.patch('keboola_mcp_server.preview.KeboolaClient.from_state', return_value=mock_client)
        # Request missing required 'configuration_id'
        request_payload = {
            'toolName': 'update_config',
            'toolParams': {
                'component_id': 'keboola.ex-test',
                # 'configuration_id': missing!
                'change_description': 'Test',
            },
        }

        # Make the request
        response = test_client.post('/preview/configuration', json=request_payload)

        # Assertions
        assert response.status_code == 200
        result = response.json()
        print(result)
        assert result['isValid'] is False
        assert 'validationErrors' in result
        assert 'configuration_id' in str(result['validationErrors'])

        # Check that empty configs are in the response (required by KAI backend)
        assert result['originalConfig'] == {}
        assert result['updatedConfig'] == {}

    def test_preview_validation_invalid_param_type(self, test_client: TestClient, mocker):
        """Test validation error for invalid parameter type.

        Note: Type validation errors at the API level return 400 Bad Request
        rather than 200 with validation errors, as they represent malformed requests.
        """
        mock_client = mocker.AsyncMock(KeboolaClient)
        _configure_preview_auth(mock_client, mocker)
        mocker.patch('keboola_mcp_server.preview.KeboolaClient.from_state', return_value=mock_client)
        request_payload = {
            'toolName': 'update_config',
            'toolParams': {
                'component_id': 'keboola.ex-test',
                'configuration_id': 'config-123',
                'change_description': 'Test change',
                'name': 'Updated Config Name',
                'description': 'Updated description',
                'parameter_updates': [
                    {'op': 'set', 'path': 'foo', 'value': 'updated_bar'},
                    {'op': 'foo', 'path': 'new_param', 'value': 'new_value'},  # Invalid op
                ],
            },
        }

        # Make the request
        response = test_client.post('/preview/configuration', json=request_payload)
        print(response.json())

        assert response.status_code == 200
        result = response.json()
        assert result['isValid'] is False
        assert 'validationErrors' in result
        # index 1 is the invalid entry (op="foo") in the parameter_updates list
        assert "field: '1'" in str(result['validationErrors'])

        # Check that empty configs are in the response (required by KAI backend)
        assert result['originalConfig'] == {}
        assert result['updatedConfig'] == {}

    def test_preview_validation_passes_for_valid_params(self, test_client: TestClient, mocker):
        """Test that validation passes for valid parameters and processing continues."""
        from keboola_mcp_server.clients.storage import ComponentAPIResponse

        original_config_data = {
            'id': 'config-123',
            'name': 'Original Config',
            'description': 'Original description',
            'configuration': {'parameters': {'foo': 'bar'}},
        }

        # Mock fetch_component
        async def mock_fetch_component(**kwargs):
            return ComponentAPIResponse.model_validate(
                {
                    'id': 'keboola.ex-test',
                    'name': 'Test Extractor',
                    'type': 'extractor',
                    'configurationSchema': {},
                    'component_flags': [],
                }
            )

        mocker.patch(
            'keboola_mcp_server.tools.components.tools.fetch_component',
            side_effect=mock_fetch_component,
        )

        # Mock the KeboolaClient
        mock_client = mocker.AsyncMock(KeboolaClient)
        _configure_preview_auth(mock_client, mocker)  # admin/main default; overridden below where needed

        async def mock_config_detail(**kwargs):
            return copy.deepcopy(original_config_data)

        mock_client.storage_client.configuration_detail = mocker.AsyncMock(side_effect=mock_config_detail)

        mocker.patch('keboola_mcp_server.preview.KeboolaClient.from_state', return_value=mock_client)

        # Request payload with valid params (should pass validation)
        request_payload = {
            'toolName': 'update_config',
            'toolParams': {
                'component_id': 'keboola.ex-test',
                'configuration_id': 'config-123',
                'change_description': 'Test change',
            },
        }

        # Make the request
        response = test_client.post('/preview/configuration', json=request_payload)

        # Assertions
        assert response.status_code == 200
        result = response.json()
        # Validation passed, so processing continued and isValid should be True
        assert result['isValid'] is True
        assert 'validationErrors' not in result
        # Config should be returned
        assert 'originalConfig' in result
        assert 'updatedConfig' in result


@pytest_asyncio.fixture
async def programmatic_starlette_app() -> Starlette:
    """The preview app with a programmatic (kbc_at_) session token -- the credential kind the
    read-only bound applies to (DMD-3510 security-review follow-up)."""
    config = Config(
        storage_token='kbc_at_parent',
        storage_api_url='https://connection.test.keboola.com',
        workspace_schema='test-workspace',
    )
    server_state = ServerState(config=config, runtime_info=ServerRuntimeInfo(transport='stdio'))
    mcp_server = create_server(config, runtime_info=server_state.runtime_info)
    assert isinstance(mcp_server, FastMCP)

    app = Starlette(exception_handlers=cli._exception_handlers)
    app.state.server_state = server_state
    _tools = await mcp_server.list_tools(run_middleware=False)
    app.state.mcp_tools_input_schema = {tool.name: tool.parameters for tool in _tools}
    app.state.mcp_read_only_tools = {tool.name for tool in _tools if is_read_only_tool(tool)}
    app.state.mcp_semantic_tools = {tool.name for tool in _tools if is_semantic_tool(tool)}

    app.add_route('/preview/configuration', preview_config_diff, methods=['POST'])

    return app


@pytest.fixture
def programmatic_test_client(programmatic_starlette_app: Starlette) -> Generator[TestClient, None, None]:
    with TestClient(programmatic_starlette_app) as client:
        yield client


class TestPreviewReadOnlyScopeBound:
    """DMD-3510 security-review follow-up (artifact a-9208a2a28042, finding 2): the preview route
    sits outside the MCP middleware chain, so it resolves the session's persisted scope itself and
    applies the same read-only bound as on_request -- the queue-family targets (ai-service above
    all) get the credential that bounds the session, never the writable parent."""

    def test_read_only_scope_without_token_refused_when_the_mint_fails(
        self, programmatic_test_client: TestClient, monkeypatch, mocker
    ) -> None:
        # Deployed server, pass-on switch on (the review's scenario); the persisted scope is
        # read-only and carries no scoped token, and the mint fails (the conftest's fail-fast
        # patch). The preview call is refused with the clear error BEFORE any client is built --
        # the writable parent goes nowhere.
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        monkeypatch.setenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', 'true')
        scope = SessionScope(project_ids=[42], read_only=True, confirmed=True)
        mocker.patch.object(SessionStateMiddleware, 'read_persisted_scope', AsyncMock(return_value=scope))
        create_session_state = mocker.patch.object(SessionStateMiddleware, 'create_session_state', AsyncMock())

        response = programmatic_test_client.post(
            '/preview/configuration',
            json={
                'toolName': 'update_config',
                'toolParams': {
                    'component_id': 'keboola.ex-test',
                    'configuration_id': 'config-123',
                    'change_description': 'Test change',
                },
            },
        )

        assert response.status_code == 403
        assert 'read-only' in response.json()['message']
        assert 'kbc_at_parent' not in response.text
        create_session_state.assert_not_awaited()

    def test_read_only_scope_without_token_passes_the_minted_credential(
        self, programmatic_test_client: TestClient, monkeypatch, mocker
    ) -> None:
        # The obtain-first half of the bound on the preview route: when the mint succeeds, the
        # freshly minted read-only scoped token -- never the writable parent -- is threaded into
        # the session state the preview clients are built from.
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        monkeypatch.setenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', 'true')
        monkeypatch.setattr(
            'keboola_mcp_server.scope.exchange_scoped_token',
            AsyncMock(
                return_value=ScopedToken(
                    access_token='kbc_at_minted_readonly',
                    expires_at=9_999_999_999.0,
                    project_ids=[42],
                    read_only=True,
                )
            ),
        )
        scope = SessionScope(project_ids=[42], read_only=True, confirmed=True)
        mocker.patch.object(SessionStateMiddleware, 'read_persisted_scope', AsyncMock(return_value=scope))

        captured_kwargs: dict = {}
        original_create_session_state = SessionStateMiddleware.create_session_state

        async def capturing_create_session_state(config, runtime_info, readonly=None, **kwargs):
            captured_kwargs.update(kwargs)
            return await original_create_session_state(config, runtime_info, readonly=readonly, **kwargs)

        mocker.patch.object(SessionStateMiddleware, 'create_session_state', side_effect=capturing_create_session_state)

        from keboola_mcp_server.clients.storage import ComponentAPIResponse

        async def mock_fetch_component(**kwargs):
            return ComponentAPIResponse.model_validate(
                {
                    'id': 'keboola.ex-test',
                    'name': 'Test Extractor',
                    'type': 'extractor',
                    'configurationSchema': {},
                    'component_flags': [],
                }
            )

        mocker.patch(
            'keboola_mcp_server.tools.components.tools.fetch_component',
            side_effect=mock_fetch_component,
        )
        mock_client = mocker.AsyncMock(KeboolaClient)
        _configure_preview_auth(mock_client, mocker)

        async def mock_config_detail(**kwargs):
            return {'id': 'config-123', 'name': 'C', 'configuration': {'parameters': {}}}

        mock_client.storage_client.configuration_detail = mocker.AsyncMock(side_effect=mock_config_detail)
        mocker.patch('keboola_mcp_server.preview.KeboolaClient.from_state', return_value=mock_client)

        response = programmatic_test_client.post(
            '/preview/configuration',
            json={
                'toolName': 'update_config',
                'toolParams': {
                    'component_id': 'keboola.ex-test',
                    'configuration_id': 'config-123',
                    'change_description': 'Test change',
                },
            },
        )

        assert response.status_code == 200
        assert captured_kwargs.get('queue_family_credential') == 'kbc_at_minted_readonly'
        assert captured_kwargs.get('queue_family_credential') != 'kbc_at_parent'
