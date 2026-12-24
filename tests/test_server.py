import asyncio
import base64
import json
import subprocess
import tempfile
from dataclasses import asdict
from datetime import timedelta
from pathlib import Path
from typing import Annotated, Any
from unittest.mock import MagicMock

import httpx
import pytest
from fastmcp import Client, Context, FastMCP
from fastmcp.client import StreamableHttpTransport
from fastmcp.exceptions import ToolError
from fastmcp.tools import FunctionTool
from mcp.types import TextContent
from pydantic import Field
from starlette.applications import Starlette
from starlette.exceptions import HTTPException
from starlette.requests import Request

from keboola_mcp_server import auth_login, cli
from keboola_mcp_server.clients.client import KeboolaClient
from keboola_mcp_server.config import Config, ServerRuntimeInfo
from keboola_mcp_server.mcp import (
    DEFAULT_SESSION_EXPIRY_WARNING_DAYS,
    SESSION_EXPIRED_MESSAGE,
    ServerState,
    SessionExpiryNoticeMiddleware,
    SessionStateMiddleware,
    _SerializingFunctionTool,
    is_read_only_tool,
)
from keboola_mcp_server.oauth import SimpleOAuthProvider
from keboola_mcp_server.server import CustomRoutes, create_server
from keboola_mcp_server.tools.components.tools import COMPONENT_TOOLS_TAG
from keboola_mcp_server.tools.constants import (
    CONFIG_DIFF_PREVIEW_TAG,
    MERGE_REQUEST_BRANCH_ONLY_TOOLS,
    MERGE_REQUEST_SESSION_BOUND_TOOLS,
    MERGE_REQUEST_TOOL_NAMES,
    MERGE_REQUEST_TOOLS_TAG,
)
from keboola_mcp_server.tools.data_apps import DATA_APP_TOOLS_TAG
from keboola_mcp_server.tools.doc import DOC_TOOLS_TAG
from keboola_mcp_server.tools.flow.tools import FLOW_TOOLS_TAG
from keboola_mcp_server.tools.jobs import JOB_TOOLS_TAG
from keboola_mcp_server.tools.oauth import OAUTH_TOOLS_TAG
from keboola_mcp_server.tools.project import PROJECT_TOOLS_TAG
from keboola_mcp_server.tools.search import SEARCH_TOOLS_TAG
from keboola_mcp_server.tools.semantic import SEMANTIC_TOOLS_TAG
from keboola_mcp_server.tools.sql import SQL_TOOLS_TAG
from keboola_mcp_server.tools.storage.tools import STORAGE_TOOLS_TAG
from keboola_mcp_server.tools.streams import STREAM_TOOLS_TAG
from keboola_mcp_server.workspace import WorkspaceManager


class TestServer:
    def test_create_server_fails_loudly_on_malformed_env_workspace_id(self, monkeypatch) -> None:
        """`create_server()` merges `os.environ` into the config via `Config.replace_by()`
        (KBC_WORKSPACE_ID is trusted operator input, not an untrusted per-request header) -- a
        malformed value here must crash startup, the same way a malformed `--workspace-id` CLI
        flag already does, instead of silently starting the server unpinned."""
        monkeypatch.setenv('KBC_WORKSPACE_ID', 'not-a-valid-id')
        with pytest.raises(ValueError, match='Invalid workspace_id'):
            create_server(Config(), runtime_info=ServerRuntimeInfo(transport='stdio'))

    @pytest.mark.asyncio
    async def test_list_tools(self):
        server = create_server(Config(), runtime_info=ServerRuntimeInfo(transport='stdio'))
        assert isinstance(server, FastMCP)
        tools = await server.list_tools(run_middleware=False)
        assert sorted(tool.name for tool in tools) == [
            'add_config_row',
            'approve_merge_request',
            'change_data_app_git_repository',
            'check_data_app_git_repository',
            'create_conditional_flow',
            'create_config',
            'create_flow',
            'create_merge_request',
            'create_oauth_url',
            'create_project',
            'create_python_js_data_app_draft',
            'create_python_js_data_app_git_credential',
            'create_sql_transformation',
            'create_stream',
            'delete_python_js_data_app_draft',
            'deploy_data_app',
            'docs_query',
            'find_component_id',
            'get_accessible_projects',
            'get_buckets',
            'get_components',
            'get_config_examples',
            'get_configs',
            'get_data_app_preview_link',
            'get_data_apps',
            'get_flow_examples',
            'get_flow_schema',
            'get_flows',
            'get_jobs',
            'get_merge_request_conflicts',
            'get_merge_requests',
            'get_project_info',
            'get_semantic_context',
            'get_semantic_schema',
            'get_shared_buckets',
            'get_streams',
            'get_tables',
            'link_shared_bucket',
            'merge_merge_request',
            'modify_flow',
            'modify_python_js_data_app',
            'modify_streamlit_data_app',
            'query_data',
            'request_merge_request_changes',
            'request_merge_request_review',
            'resolve_merge_request_conflict',
            'run_job',
            'run_sync_action',
            'search',
            'search_semantic_context',
            'set_project_scope',
            'update_config',
            'update_config_row',
            'update_descriptions',
            'update_flow',
            'update_merge_request',
            'update_project_description',
            'update_sql_transformation',
            'update_table_clustering',
            'validate_semantic_query',
        ]

    @pytest.mark.asyncio
    async def test_merge_request_name_sets_match_the_tagged_tools(self):
        """The gating in authorize_tool_call keys on name sets; they must equal the tools tagged merge-request."""
        server = create_server(Config(), runtime_info=ServerRuntimeInfo(transport='stdio'))
        tools = await server.list_tools(run_middleware=False)
        tagged = {t.name for t in tools if MERGE_REQUEST_TOOLS_TAG in (t.tags or set())}

        assert tagged == MERGE_REQUEST_TOOL_NAMES
        assert MERGE_REQUEST_BRANCH_ONLY_TOOLS < MERGE_REQUEST_SESSION_BOUND_TOOLS < MERGE_REQUEST_TOOL_NAMES
        for tool in tools:
            if tool.name in MERGE_REQUEST_BRANCH_ONLY_TOOLS:
                assert 'development-branch chat' in (tool.description or ''), tool.name
            if tool.name in MERGE_REQUEST_SESSION_BOUND_TOOLS:
                # Bound to the session's branch context: a cross-project target can never carry a branch, so no
                # project_id (the multi-project middleware targets the active project with them).
                assert 'project_id' not in (tool.parameters.get('properties') or {}), tool.name

    @pytest.mark.asyncio
    async def test_tools_have_descriptions(self):
        server = create_server(Config(), runtime_info=ServerRuntimeInfo(transport='stdio'))
        assert isinstance(server, FastMCP)
        tools = await server.list_tools(run_middleware=False)

        missing_descriptions: list[str] = []
        for tool in tools:
            if not tool.description:
                missing_descriptions.append(tool.name)

        missing_descriptions.sort()
        assert not missing_descriptions, f'These tools have no description: {missing_descriptions}'

    @pytest.mark.asyncio
    async def test_tools_have_serializer(self):
        server = create_server(Config(), runtime_info=ServerRuntimeInfo(transport='stdio'))
        assert isinstance(server, FastMCP)
        tools = await server.list_tools(run_middleware=False)

        missing_serializer = sorted(tool.name for tool in tools if not isinstance(tool, _SerializingFunctionTool))
        assert not missing_serializer, f'These tools have no serializer: {missing_serializer}'

    @pytest.mark.asyncio
    async def test_tools_input_schema(self):
        server = create_server(Config(), runtime_info=ServerRuntimeInfo(transport='stdio'))
        assert isinstance(server, FastMCP)
        tools = await server.list_tools(run_middleware=False)

        missing_properties: list[str] = []
        missing_type: list[str] = []
        missing_default: list[str] = []
        for tool in tools:
            properties = tool.parameters['properties']
            if not properties:
                missing_properties.append(tool.name)
                continue

            required = tool.parameters.get('required') or []
            for prop_name, prop_def in properties.items():
                if all(
                    [
                        'type' not in prop_def,
                        ('anyOf' not in prop_def or any('type' not in t for t in prop_def['anyOf'])),
                    ]
                ):
                    missing_type.append(f'{tool.name}.{prop_name}')
                if prop_name not in required and 'default' not in prop_def:
                    missing_default.append(f'{tool.name}.{prop_name}')

        missing_properties.sort()
        assert missing_properties == []
        missing_type.sort()
        assert not missing_type, f'These tool params have no "type" info: {missing_type}'
        missing_default.sort()
        assert not missing_default, f'These tool params are optional, but have no default value: {missing_default}'


@pytest.mark.asyncio
async def test_own_stack_from_cli_parameter_only(tmp_path, monkeypatch):
    """
    A server started with '--api-url' and no environment variables must recognize that stack as its
    own in both places where the check is made: the per-request Storage API URL is pinned to it, and
    the Kubernetes ServiceAccount step-up header is attached for it.

    Regression test: the step-up check used to read the process environment on its own, so it saw no
    stack at all here and stopped attaching the header for the whole life of the process.
    """
    monkeypatch.delenv('KBC_STORAGE_API_URL', raising=False)
    monkeypatch.delenv('HOSTNAME_SUFFIX', raising=False)
    token_file = tmp_path / 'token'
    token_file.write_text('sa-jwt')

    # This is what cli.run_server() builds from the command line.
    parsed_args = cli.parse_args(['--transport', 'streamable-http', '--api-url', 'https://connection.keboola.com'])
    config = Config(storage_api_url=parsed_args.api_url, storage_token='user-token', workspace_schema='WORKSPACE_1234')
    created = create_server(
        config,
        runtime_info=ServerRuntimeInfo(transport='http-compat/streamable-http'),
        custom_routes_handling='return',
    )
    assert isinstance(created, tuple)
    server_state = created[1].server_state
    assert server_state.own_stack_storage_api_url == 'https://connection.keboola.com'

    # A request asking for another stack is served from the server's own stack ...
    http_rq = MagicMock(spec=Request)
    http_rq.headers = {'X-Storage-Api-Url': 'https://connection.attacker.example'}
    http_rq.scope = {}
    request_config = SessionStateMiddleware.apply_request_config(
        http_rq, server_state.config, own_stack_storage_api_url=server_state.own_stack_storage_api_url
    )
    assert request_config.storage_api_url == 'https://connection.keboola.com'

    # ... and the step-up header is attached, because that stack is ours.
    state = await SessionStateMiddleware.create_session_state(
        request_config, server_state.runtime_info, own_stack_storage_api_url=server_state.own_stack_storage_api_url
    )
    stepped = KeboolaClient.from_state(state).step_up_storage_client(str(token_file))
    assert stepped.raw_client.headers['X-Kubernetes-Authorization'] == 'Bearer sa-jwt'


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('config', 'envs'),
    [
        (  # config params in Config class
            Config(
                storage_token='SAPI_1234',
                storage_api_url='http://connection.test.keboola.com',
                workspace_schema='WORKSPACE_1234',
            ),
            {},
        ),
        (  # config params in the OS environment
            Config(),
            {
                'KBC_STORAGE_TOKEN': 'SAPI_1234',
                'KBC_STORAGE_API_URL': 'http://connection.test.keboola.com',
                'KBC_WORKSPACE_SCHEMA': 'WORKSPACE_1234',
            },
        ),
        (  # config params mixed up in both the Config class and the OS environment
            Config(storage_api_url='http://connection.test.keboola.com'),
            {'KBC_STORAGE_TOKEN': 'SAPI_1234', 'KBC_WORKSPACE_SCHEMA': 'WORKSPACE_1234'},
        ),
        (  # the OS environment overrides the initial Config class
            Config(
                storage_token='foo-bar',
                storage_api_url='http://connection.test.keboola.com',
                workspace_schema='xyz_123',
            ),
            {'KBC_STORAGE_TOKEN': 'SAPI_1234', 'KBC_WORKSPACE_SCHEMA': 'WORKSPACE_1234'},
        ),
        # TODO: Also test values obtained from an HTTP request.
    ],
)
async def test_with_session_state(config: Config, envs: dict[str, Any], mocker):
    expected_param_description = 'Parameter 1 description'

    async def assessed_function(
        ctx: Context, param: Annotated[str, Field(description=expected_param_description)]
    ) -> str:
        """custom text"""
        assert hasattr(ctx.session, 'state')

        keboola_client = KeboolaClient.from_state(ctx.session.state)
        assert keboola_client is not None
        assert keboola_client.legacy_storage_token == 'SAPI_1234'

        workspace_manager = WorkspaceManager.from_state(ctx.session.state)
        assert workspace_manager is not None
        assert workspace_manager._workspace_schema == 'WORKSPACE_1234'

        return param

    # mock the environment variables
    os_mock = mocker.patch('keboola_mcp_server.server.os')
    os_mock.environ = envs

    mocker.patch(
        'keboola_mcp_server.clients.client.AsyncStorageClient.verify_token',
        return_value={
            'owner': {'features': ['global-search', 'waii-integration', 'hide-conditional-flows']},
            'admin': {'role': 'admin'},
        },
    )

    # create MCP server with the initial Config
    mcp = create_server(config, runtime_info=ServerRuntimeInfo(transport='stdio'))
    assert isinstance(mcp, FastMCP)
    tools_count = len(await mcp.list_tools(run_middleware=False))
    mcp.add_tool(FunctionTool.from_function(assessed_function, name='assessed-function'))

    # running the server as stdio transport through client
    async with Client(mcp) as client:
        tools = await client.list_tools()
        # plus the one we've added in this test minus two filtered tools
        # create_flow() and update_flow(), four semantic tools (feature not enabled in mock)
        # and nine merge-request tools (the 'branches-merge-requests' feature is not enabled in mock)
        assert len(tools) == tools_count + 1 - 2 - 4 - 9
        assert tools[-1].name == 'assessed-function'
        assert tools[-1].description == 'custom text'
        # check if the input_schema contains the expected param description
        assert expected_param_description in str(tools[-1].input_schema)
        result = await client.call_tool('assessed-function', {'param': 'value'})
        assert isinstance(result.content[0], TextContent)
        assert result.content[0].text == 'value'


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('admin_info', 'expected_included', 'expected_excluded'),
    [
        ({'role': 'admin'}, 'modify_flow', 'update_flow'),
        ({'role': None}, 'update_flow', 'modify_flow'),
        ({}, 'update_flow', 'modify_flow'),
    ],
)
async def test_with_session_state_admin_role_tools(mocker, admin_info, expected_included, expected_excluded):

    os_mock = mocker.patch('keboola_mcp_server.server.os')
    os_mock.environ = {
        'KBC_STORAGE_TOKEN': 'SAPI_1234',
        'KBC_STORAGE_API_URL': 'http://connection.test.keboola.com',
        'KBC_WORKSPACE_SCHEMA': 'WORKSPACE_1234',
    }

    mocker.patch(
        'keboola_mcp_server.clients.client.AsyncStorageClient.verify_token',
        return_value={
            'owner': {'features': ['global-search', 'waii-integration', 'hide-conditional-flows']},
            'admin': admin_info,
        },
    )

    mcp = create_server(Config(), runtime_info=ServerRuntimeInfo(transport='stdio'))
    assert isinstance(mcp, FastMCP)

    async with Client(mcp) as client:
        tools = await client.list_tools()
        tool_names = {tool.name for tool in tools}
        assert expected_included in tool_names
        assert expected_excluded not in tool_names


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('branch_id', 'failing_call'),
    [
        (None, 'verify_token'),  # ToolsFilteringMiddleware
        ('123', 'dev_branch_detail'),  # session setup, before any tool middleware
    ],
)
async def test_expired_token_is_an_error_result_not_internal_server_error(mocker, branch_id, failing_call):
    os_mock = mocker.patch('keboola_mcp_server.server.os')
    os_mock.environ = {
        'KBC_STORAGE_TOKEN': 'SAPI_1234',
        'KBC_STORAGE_API_URL': 'http://connection.test.keboola.com',
    } | ({'KBC_BRANCH_ID': branch_id} if branch_id else {})
    mocker.patch(
        'keboola_mcp_server.clients.client.AsyncStorageClient.verify_token',
        return_value={'owner': {'features': []}, 'admin': {'role': 'admin'}},
    )
    mocker.patch(
        'keboola_mcp_server.clients.client.AsyncStorageClient.dev_branch_detail',
        return_value={'id': branch_id, 'isDefault': False},
    )

    mcp = create_server(Config(), runtime_info=ServerRuntimeInfo(transport='stdio'))
    async with Client(mcp) as client:
        # The token expires once the session is connected.
        mocker.patch(
            f'keboola_mcp_server.clients.client.AsyncStorageClient.{failing_call}',
            side_effect=httpx.HTTPStatusError(
                "Client error '401 Unauthorized'", request=MagicMock(), response=MagicMock(status_code=401, text='')
            ),
        )
        result = await client.call_tool_mcp('get_buckets', {})

    assert result.is_error is True
    assert isinstance(result.content[0], TextContent)
    assert result.content[0].text.startswith(SESSION_EXPIRED_MESSAGE)
    assert '401 Unauthorized' in result.content[0].text


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('headers', 'expected_deferred'),
    [
        (None, set()),
        ({}, set()),
        ({'X-Deferred-Tools': ''}, set()),
        ({'X-Deferred-Tools': '  ,  ,  '}, set()),
        ({'X-Deferred-Tools': 'unknown_tool'}, set()),
        ({'X-Deferred-Tools': ' run_sync_action , get_jobs, unknown_tool, '}, {'run_sync_action', 'get_jobs'}),
    ],
    ids=['no_request', 'no_header', 'empty', 'whitespace_only', 'unknown_only', 'listed_with_unknown'],
)
async def test_deferred_tools_header_sets_always_load_meta(mocker, headers, expected_deferred):
    """X-Deferred-Tools lists the named tools with `_meta["anthropic/alwaysLoad"] = false` and keeps other meta."""
    mocker.patch('keboola_mcp_server.server.os').environ = {}
    http_rq = None
    if headers is not None:
        http_rq = Request({'type': 'http', 'headers': [(k.lower().encode(), v.encode()) for k, v in headers.items()]})
    mocker.patch('keboola_mcp_server.authorization.get_http_request_or_none', return_value=http_rq)

    mcp = create_server(Config(), runtime_info=ServerRuntimeInfo(transport='stdio'))
    async with Client(mcp) as client:
        tools = (await client.list_tools_mcp()).tools

    assert {'run_sync_action', 'get_jobs'} <= {t.name for t in tools}
    for tool in tools:
        wire = tool.model_dump(by_alias=True, mode='json', exclude_none=True)
        assert wire['_meta']['fastmcp']['tags']
        if tool.name in expected_deferred:
            assert wire['_meta']['anthropic/alwaysLoad'] is False
        else:
            assert 'anthropic/alwaysLoad' not in wire['_meta']


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('os_environ_params', 'expected_params'),
    [
        # no params in os.environ, tokens as in the config
        ({}, {'storage_token': 'test-storage-token', 'workspace_schema': 'test-workspace-schema'}),
        # params in os.environ, tokens configured from os.environ, missing from the config
        (
            {'storage_token': 'test-storage-token-2'},
            {'storage_token': 'test-storage-token-2', 'workspace_schema': 'test-workspace-schema'},
        ),
    ],
)
async def test_keboola_injection_and_lifespan(
    mocker, os_environ_params: dict[str, str], expected_params: dict[str, str]
):
    """
    Test that the KeboolaClient and WorkspaceManager are injected into the context and that the lifespan of the client
    is managed by the server.
    Test that the ServerState is properly initialized and that the client and workspace are properly disposed of.
    """
    cfg_dict = {
        'storage_token': 'test-storage-token',
        'workspace_schema': 'test-workspace-schema',
        'storage_api_url': 'https://connection.keboola.com',
        'transport': 'stdio',
    }
    config = Config.from_dict(cfg_dict)

    mocker.patch('keboola_mcp_server.server.os.environ', os_environ_params)
    mocker.patch(
        'keboola_mcp_server.clients.client.AsyncStorageClient.verify_token',
        return_value={'owner': {'features': ['global-search', 'waii-integration', 'conditional-flows']}},
    )

    server = create_server(config, runtime_info=ServerRuntimeInfo(transport='stdio'))
    assert isinstance(server, FastMCP)

    async def assessed_function(ctx: Context, param: str) -> str:
        assert hasattr(ctx.session, 'state')
        client = KeboolaClient.from_state(ctx.session.state)
        assert isinstance(client, KeboolaClient)
        workspace = WorkspaceManager.from_state(ctx.session.state)
        assert isinstance(workspace, WorkspaceManager)

        # check that the server state config contains the initial params + the environment params
        server_state = ServerState.from_context(ctx)
        assert asdict(server_state.config) == asdict(config) | os_environ_params

        assert client.legacy_storage_token == expected_params['storage_token']
        assert workspace._workspace_schema == expected_params['workspace_schema']

        return param

    server.add_tool(FunctionTool.from_function(assessed_function, name='assessed_function'))

    async with Client(server) as client:
        result = await client.call_tool('assessed_function', {'param': 'value'})
        assert isinstance(result.content[0], TextContent)
        assert result.content[0].text == 'value'


# (tool_name, readOnlyHint, destructiveHint, idempotentHint, openWorldHint, tags) for every registered tool.
# Every tool must be listed here, so a new tool cannot be registered without an explicit classification.
TOOL_ANNOTATIONS = [
    # components
    ('get_components', True, False, True, False, {COMPONENT_TOOLS_TAG}),
    ('get_configs', True, False, True, False, {COMPONENT_TOOLS_TAG}),
    ('get_config_examples', True, False, True, False, {COMPONENT_TOOLS_TAG}),
    ('create_config', False, False, False, False, {COMPONENT_TOOLS_TAG}),
    ('update_config', False, True, False, False, {COMPONENT_TOOLS_TAG, CONFIG_DIFF_PREVIEW_TAG}),
    ('add_config_row', False, False, False, False, {COMPONENT_TOOLS_TAG}),
    ('update_config_row', False, True, False, False, {COMPONENT_TOOLS_TAG, CONFIG_DIFF_PREVIEW_TAG}),
    ('run_sync_action', False, True, False, True, {COMPONENT_TOOLS_TAG}),
    ('create_sql_transformation', False, False, False, False, {COMPONENT_TOOLS_TAG}),
    ('update_sql_transformation', False, True, False, False, {COMPONENT_TOOLS_TAG, CONFIG_DIFF_PREVIEW_TAG}),
    # storage
    ('get_buckets', True, False, True, False, {STORAGE_TOOLS_TAG}),
    ('get_tables', True, False, True, False, {STORAGE_TOOLS_TAG}),
    ('update_descriptions', False, True, True, False, {STORAGE_TOOLS_TAG}),
    ('update_table_clustering', False, True, True, False, {STORAGE_TOOLS_TAG}),
    ('get_shared_buckets', True, False, True, False, {STORAGE_TOOLS_TAG}),
    ('link_shared_bucket', False, False, False, False, {STORAGE_TOOLS_TAG}),
    # streams
    ('get_streams', True, False, True, False, {STREAM_TOOLS_TAG}),
    ('create_stream', False, False, False, False, {STREAM_TOOLS_TAG}),
    # flows
    ('create_flow', False, False, False, False, {FLOW_TOOLS_TAG}),
    ('create_conditional_flow', False, False, False, False, {FLOW_TOOLS_TAG}),
    ('get_flows', True, False, True, False, {FLOW_TOOLS_TAG}),
    ('update_flow', False, True, True, False, {FLOW_TOOLS_TAG, CONFIG_DIFF_PREVIEW_TAG}),
    ('modify_flow', False, True, False, False, {FLOW_TOOLS_TAG, CONFIG_DIFF_PREVIEW_TAG}),
    ('get_flow_examples', True, False, True, False, {FLOW_TOOLS_TAG}),
    ('get_flow_schema', True, False, True, False, {FLOW_TOOLS_TAG}),
    # sql
    ('query_data', True, False, True, False, {SQL_TOOLS_TAG}),
    # jobs
    ('get_jobs', True, False, True, False, {JOB_TOOLS_TAG}),
    ('run_job', False, True, False, True, {JOB_TOOLS_TAG}),
    # merge requests
    ('get_merge_requests', True, False, True, False, {MERGE_REQUEST_TOOLS_TAG}),
    ('create_merge_request', False, False, False, False, {MERGE_REQUEST_TOOLS_TAG}),
    ('update_merge_request', False, True, True, False, {MERGE_REQUEST_TOOLS_TAG}),
    ('request_merge_request_review', False, False, False, False, {MERGE_REQUEST_TOOLS_TAG}),
    ('approve_merge_request', False, False, False, False, {MERGE_REQUEST_TOOLS_TAG}),
    ('request_merge_request_changes', False, False, False, False, {MERGE_REQUEST_TOOLS_TAG}),
    ('merge_merge_request', False, True, False, False, {MERGE_REQUEST_TOOLS_TAG}),
    ('get_merge_request_conflicts', True, False, True, False, {MERGE_REQUEST_TOOLS_TAG}),
    ('resolve_merge_request_conflict', False, True, False, False, {MERGE_REQUEST_TOOLS_TAG}),
    # project/doc/search
    ('get_project_info', True, False, True, False, {PROJECT_TOOLS_TAG}),
    ('get_accessible_projects', True, False, True, False, {PROJECT_TOOLS_TAG}),
    ('set_project_scope', True, False, True, False, {PROJECT_TOOLS_TAG}),
    ('create_project', False, False, False, False, {PROJECT_TOOLS_TAG}),
    ('update_project_description', False, True, True, False, {PROJECT_TOOLS_TAG}),
    ('docs_query', True, False, True, False, {DOC_TOOLS_TAG}),
    ('find_component_id', True, False, True, False, {SEARCH_TOOLS_TAG}),
    ('search', True, False, True, False, {SEARCH_TOOLS_TAG}),
    # semantic
    ('search_semantic_context', True, False, True, False, {SEMANTIC_TOOLS_TAG}),
    ('get_semantic_context', True, False, True, False, {SEMANTIC_TOOLS_TAG}),
    ('get_semantic_schema', True, False, True, False, {SEMANTIC_TOOLS_TAG}),
    ('validate_semantic_query', True, False, True, False, {SEMANTIC_TOOLS_TAG}),
    # oauth
    ('create_oauth_url', False, False, False, True, {OAUTH_TOOLS_TAG}),
    # data apps
    ('modify_streamlit_data_app', False, True, False, False, {DATA_APP_TOOLS_TAG, CONFIG_DIFF_PREVIEW_TAG}),
    ('modify_python_js_data_app', False, True, False, False, {DATA_APP_TOOLS_TAG}),
    ('change_data_app_git_repository', False, True, True, True, {DATA_APP_TOOLS_TAG}),
    ('check_data_app_git_repository', True, False, True, True, {DATA_APP_TOOLS_TAG}),
    ('create_python_js_data_app_draft', False, False, False, False, {DATA_APP_TOOLS_TAG}),
    ('create_python_js_data_app_git_credential', False, False, False, False, {DATA_APP_TOOLS_TAG}),
    ('delete_python_js_data_app_draft', False, True, False, False, {DATA_APP_TOOLS_TAG}),
    ('get_data_apps', True, False, True, False, {DATA_APP_TOOLS_TAG}),
    ('deploy_data_app', False, True, False, True, {DATA_APP_TOOLS_TAG}),
    ('get_data_app_preview_link', True, False, True, False, {DATA_APP_TOOLS_TAG}),
]

# The tools a `readonly` token role sees (filtered by readOnlyHint); changing this set changes that role's access.
READ_ONLY_TOOLS = {
    'check_data_app_git_repository',
    'docs_query',
    'find_component_id',
    'get_accessible_projects',
    'get_buckets',
    'get_components',
    'get_config_examples',
    'get_configs',
    'get_data_app_preview_link',
    'get_data_apps',
    'get_flow_examples',
    'get_flow_schema',
    'get_flows',
    'get_jobs',
    'get_merge_request_conflicts',
    'get_merge_requests',
    'get_project_info',
    'get_semantic_context',
    'get_semantic_schema',
    'get_shared_buckets',
    'get_streams',
    'get_tables',
    'query_data',
    'search',
    'search_semantic_context',
    'set_project_scope',
    'validate_semantic_query',
}


@pytest.mark.asyncio
async def test_tool_annotations_and_tags():
    """
    Test that every registered tool publishes a title, tags and all four annotation hints, and is classified
    in TOOL_ANNOTATIONS.
    """
    server = create_server(Config(), runtime_info=ServerRuntimeInfo(transport='stdio'))
    assert isinstance(server, FastMCP)
    tools = await server.list_tools(run_middleware=False)
    for tool in tools:
        published = tool.to_mcp_tool().model_dump(by_alias=True, exclude_none=True)
        assert published.get('title'), f'{tool.name} has no published title'
        assert len(published['name']) <= 64, f'{tool.name} exceeds the directory name limit'
        assert tool.tags is not None, f'{tool.name} has no tags'
        annotations = published.get('annotations') or {}
        for hint in ('readOnlyHint', 'destructiveHint', 'idempotentHint', 'openWorldHint'):
            assert isinstance(annotations.get(hint), bool), f'{tool.name} does not publish {hint}'

    assert sorted(t.name for t in tools) == sorted(row[0] for row in TOOL_ANNOTATIONS)
    assert {t.name for t in tools if is_read_only_tool(t)} == READ_ONLY_TOOLS


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('tool_name', 'expected_readonly', 'expected_destructive', 'expected_idempotent', 'expected_open_world', 'tags'),
    TOOL_ANNOTATIONS,
)
async def test_tool_annotations_tags_values(
    tool_name: str,
    expected_readonly: bool,
    expected_destructive: bool,
    expected_idempotent: bool,
    expected_open_world: bool,
    tags: set[str],
) -> None:
    """
    Test that the tool annotations are having the expected values.
    """
    server = create_server(Config(), runtime_info=ServerRuntimeInfo(transport='stdio'))
    assert isinstance(server, FastMCP)
    tools = {t.name: t for t in await server.list_tools(run_middleware=False)}

    # check tool registration
    assert tool_name in tools, f'Missing tool registered: {tool_name}'

    # check annotations
    tool = tools[tool_name]
    assert tool.annotations is not None, f'{tool_name} has no annotations'
    assert tool.annotations.read_only_hint is expected_readonly, f'{tool_name}.read_only_hint mismatch'
    assert tool.annotations.destructive_hint is expected_destructive, f'{tool_name}.destructive_hint mismatch'
    assert tool.annotations.idempotent_hint is expected_idempotent, f'{tool_name}.idempotent_hint mismatch'
    assert tool.annotations.open_world_hint is expected_open_world, f'{tool_name}.open_world_hint mismatch'

    # check tags
    assert tool.tags == tags, f'{tool_name} tags mismatch'


@pytest.mark.asyncio
async def test_json_logging():
    with tempfile.TemporaryDirectory() as tmp_dir:
        log_config_file = Path(__file__).parent.parent / 'logging-json.conf'
        assert log_config_file.is_file(), f'No logging config file found at {log_config_file.absolute()}'

        tmp_log_config_file = Path(tmp_dir) / 'logging-json.conf'
        tmp_log_config_file.write_text(log_config_file.read_text().replace('level=INFO', 'level=DEBUG'))

        # start the MCP server process with json logging
        p = subprocess.Popen(
            [
                'python',
                '-m',
                'keboola_mcp_server',
                '--transport',
                'streamable-http',
                '--api-url',
                'http://connection.test.keboola.com',
                '--storage-token',
                'foo',
                '--log-config',
                tmp_log_config_file.absolute(),
            ],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

        # Read output streams in background to prevent buffer blocking
        stdout_lines = []
        stderr_lines = []

        async def read_stream(stream, lines_list):
            """Read from stream in a non-blocking way"""
            loop = asyncio.get_event_loop()
            while True:
                line = await loop.run_in_executor(None, stream.readline)
                if not line:
                    break
                lines_list.append(line)

        stdout_task = asyncio.create_task(read_stream(p.stdout, stdout_lines))
        stderr_task = asyncio.create_task(read_stream(p.stderr, stderr_lines))

        try:
            # Poll until the server is ready (up to 30s) instead of a fixed sleep.
            # A fixed sleep is fragile: slow CI runners may need more than 5s to start.
            for attempt in range(60):
                await asyncio.sleep(0.5)
                if p.poll() is not None:
                    raise RuntimeError(f'MCP server process exited early (rc={p.returncode})')
                try:
                    async with httpx.AsyncClient() as hc:
                        await hc.get('http://localhost:8000/mcp', timeout=1.0)
                    break
                except (httpx.ConnectError, httpx.TimeoutException):
                    if attempt == 59:
                        raise RuntimeError('MCP server did not become ready within 30s')

            # connect to the server and list prompts to force 'fastmcp' logger to get used
            # the listing of the prompts does not require SAPI connection
            async with Client(StreamableHttpTransport('http://localhost:8000/mcp')) as client:
                prompts = await client.list_prompts()
                assert len(prompts) > 1

        finally:
            # kill the server and wait for output tasks
            p.terminate()
            p.wait()

            # Cancel background tasks and collect remaining output
            stdout_task.cancel()
            stderr_task.cancel()

            stdout = ''.join(stdout_lines)
            stderr = ''.join(stderr_lines)

    # Filter out known deprecation warnings (these bypass logging config)
    # These warnings come from uvicorn's dependencies or fastmcp and are not actual logging errors
    stderr_lines = [
        line
        for line in stderr.splitlines()
        if not any(
            pattern in line
            for pattern in [
                'websockets/legacy/__init__.py',
                'websockets.legacy is deprecated',
                'websockets_impl.py',
                'WebSocketServerProtocol is deprecated',
                'warnings.warn',
                'from websockets.server import WebSocketServerProtocol',
                'FastMCPDeprecationWarning',
                'serializer` parameter is deprecated',
                'FunctionTool.from_function(',
            ]
        )
    ]
    filtered_stderr = '\n'.join(stderr_lines)

    # there is only one handler (the root one) in logging-json.conf which sends messages to stdout
    assert filtered_stderr == '', f'Unexpected stderr: {filtered_stderr}'

    # all messages should be JSON-formatted, including those logged by FastMCP loggers
    top_names: set[str] = set()
    for line in stdout.splitlines():
        message = json.loads(line)
        name = message['name']
        top_names.add(name.split('.')[0])

    missing_top_names = {'fastmcp', 'keboola_mcp_server', 'uvicorn'} - top_names
    assert not missing_top_names, f'Missing logger names: {missing_top_names}'


@pytest.mark.asyncio
async def test_oauth_callback_handler_propagates_http_exception(mocker) -> None:
    # handle_oauth_callback() raises starlette.exceptions.HTTPException; oauth_callback_handler must
    # re-raise it as-is (so Starlette renders the real status/detail) rather than falling through to
    # the generic except-Exception branch, which would mask it as an opaque 500.
    server_state = ServerState(config=Config(), runtime_info=ServerRuntimeInfo(transport='streamable-http'))
    oauth_provider = mocker.Mock()
    oauth_provider.handle_oauth_callback = mocker.AsyncMock(side_effect=HTTPException(400, 'Invalid state parameter'))
    routes = CustomRoutes(server_state=server_state, oauth_provider=oauth_provider)

    request = Request({'type': 'http', 'headers': [], 'query_string': b'code=abc&state=xyz'})
    with pytest.raises(HTTPException) as exc:
        await routes.oauth_callback_handler(request)
    assert exc.value.status_code == 400
    assert exc.value.detail == 'Invalid state parameter'


@pytest.mark.parametrize(
    ('query_string', 'expected_call'),
    [
        # right after Connection approved a new client it returns with only the state (AI-3995)
        (b'state=xyz&client_approved=1', (None, 'xyz')),
        (b'code=abc&state=xyz', ('abc', 'xyz')),
        # the state is always required
        (b'code=abc', None),
        (b'', None),
    ],
)
@pytest.mark.asyncio
async def test_oauth_callback_handler_accepts_a_missing_code_but_not_a_missing_state(
    mocker, query_string: bytes, expected_call: tuple[str | None, str] | None
) -> None:
    """The route used to reject any callback without a `code`, which would break the post-approval
    callback; whether a code is required for a given state is decided by handle_oauth_callback()."""
    server_state = ServerState(config=Config(), runtime_info=ServerRuntimeInfo(transport='streamable-http'))
    oauth_provider = mocker.Mock()
    oauth_provider.handle_oauth_callback = mocker.AsyncMock(return_value='https://next.example/oauth/consent')
    routes = CustomRoutes(server_state=server_state, oauth_provider=oauth_provider)
    request = Request({'type': 'http', 'headers': [], 'query_string': query_string})

    if expected_call is None:
        with pytest.raises(HTTPException) as exc:
            await routes.oauth_callback_handler(request)
        assert exc.value.status_code == 400
        oauth_provider.handle_oauth_callback.assert_not_called()
        return

    response = await routes.oauth_callback_handler(request)

    oauth_provider.handle_oauth_callback.assert_awaited_once_with(*expected_call)
    assert response.status_code == 302
    assert response.headers['location'] == 'https://next.example/oauth/consent'


@pytest.mark.parametrize(
    ('error', 'expected_text'),
    [
        ('temporarily_unavailable', 'temporarily unavailable'),
        # the user clicked Deny on Connection's consent screen -- not an outage
        ('access_denied', 'authorization was denied'),
        # dynamic client approval is switched off and the client is not registered
        ('unregistered_client', 'not registered with keboola'),
        # a pre-registered client's row is missing on this stack: an administrator cannot register it
        ('pre_registered_client_missing', 'contact keboola support'),
        # the daily budget of new clients is used up: the page names the next 00:00 UTC reset
        ('approval_limit_reached', 'try again after 20'),
        # the client named another resource than this server (RFC 8707)
        ('invalid_target', 'check the mcp server url'),
    ],
)
@pytest.mark.asyncio
async def test_oauth_callback_handler_renders_error_param_without_invoking_callback(
    mocker, error: str, expected_text: str
) -> None:
    """Regression test for the AI-2883 open-redirect fix: SimpleOAuthProvider.authorize() redirects
    a Connection-check failure to this server's own /oauth/callback with an `error=` param (never to
    the caller-supplied redirect_uri -- see that method's docstring). This route must render that as
    a human-readable 400 HTML page (a person's browser lands here, not the MCP client -- Devin review
    finding, AI-2883) and must NEVER call handle_oauth_callback() for it -- that method expects a
    real `code`/`state` pair and calling it here would be meaningless at best."""
    server_state = ServerState(config=Config(), runtime_info=ServerRuntimeInfo(transport='streamable-http'))
    oauth_provider = mocker.Mock()
    oauth_provider.handle_oauth_callback = mocker.AsyncMock()
    routes = CustomRoutes(server_state=server_state, oauth_provider=oauth_provider)

    request = Request(
        {
            'type': 'http',
            'headers': [],
            'query_string': f'error={error}&error_description=Could+not+verify+OAuth+client'.encode(),
        }
    )
    response = await routes.oauth_callback_handler(request)

    assert response.status_code == 400
    assert response.headers['content-type'].startswith('text/html')
    body = response.body.decode()
    # error_description ('Could not verify OAuth client') is deliberately NOT rendered -- see
    # the next test -- only the fixed generic message is.
    assert 'Could not verify OAuth client' not in body
    assert expected_text in body.lower()
    if error == 'access_denied':
        assert 'unavailable' not in body.lower()
    if error == 'approval_limit_reached':
        assert '00:00 utc' in body.lower()
    oauth_provider.handle_oauth_callback.assert_not_called()


@pytest.mark.asyncio
async def test_oauth_callback_handler_never_reflects_caller_supplied_error_description(mocker) -> None:
    """error_description is a caller-controlled query param; anyone can link
    `/oauth/callback?error=x&error_description=<arbitrary text>` and have it rendered under a
    trusted "Keboola login temporarily unavailable" heading -- content spoofing, not XSS, so
    HTML-escaping it wouldn't be enough. It must never appear in the response body at all, escaped
    or not (Vojtěch Biberle + Devin review, AI-2883)."""
    server_state = ServerState(config=Config(), runtime_info=ServerRuntimeInfo(transport='streamable-http'))
    oauth_provider = mocker.Mock()
    oauth_provider.handle_oauth_callback = mocker.AsyncMock()
    routes = CustomRoutes(server_state=server_state, oauth_provider=oauth_provider)

    request = Request(
        {
            'type': 'http',
            'headers': [],
            'query_string': b'error=temporarily_unavailable&error_description=%3Cscript%3Ealert(1)%3C%2Fscript%3E',
        }
    )
    response = await routes.oauth_callback_handler(request)

    body = response.body.decode()
    assert '<script>' not in body
    assert '&lt;script&gt;' not in body
    assert 'alert(1)' not in body


@pytest.mark.parametrize(
    ('redirect_uri', 'expected_status'),
    [
        # fails SDK validation (no code_challenge) -> SDK would 302 to the caller-supplied URI
        ('https://attacker.example/cb', 400),
        ('https://mcp.example/callback', 302),
    ],
)
def test_add_to_starlette_guards_root_authorize_route(redirect_uri: str, expected_status: int) -> None:
    """Vojtěch Biberle's blocking review finding (AI-2883): the root-level /authorize route is added
    to the outer Starlette app by add_to_starlette(), bypassing the provider's get_middleware() (which
    only wraps the mounted /mcp app), so an invalid request could still be redirected off-origin."""
    from starlette.testclient import TestClient

    from tests.test_oauth import JWT_KEY, FakeSessionStore

    oauth_provider = SimpleOAuthProvider(
        storage_api_url='https://sapi',
        mcp_server_url='https://mcp.example',
        callback_endpoint='/callback',
        client_id='mcp-server-id',
        client_secret='mcp-server-secret',
        server_url='https://oauth.example',
        scope='scope',
        jwt_secret=JWT_KEY,
        session_store=FakeSessionStore(),
    )
    server_state = ServerState(config=Config(), runtime_info=ServerRuntimeInfo(transport='streamable-http'))
    app = Starlette()
    CustomRoutes(server_state=server_state, oauth_provider=oauth_provider).add_to_starlette(app)

    response = TestClient(app, raise_server_exceptions=False).get(
        '/authorize',
        params={'client_id': 'x', 'redirect_uri': redirect_uri, 'response_type': 'code'},
        follow_redirects=False,
    )

    assert response.status_code == expected_status
    if expected_status == 400:
        assert 'attacker.example' not in response.headers.get('location', '')


@pytest.mark.parametrize(
    ('value', 'expected'),
    [(None, None), ('', None), ('100', 100), ('1', 1), ('0', ValueError), ('-3', ValueError), ('abc', ValueError)],
)
def test_parse_positive_int(value: str | None, expected: int | type[ValueError] | None) -> None:
    from keboola_mcp_server.server import _parse_positive_int

    if expected is ValueError:
        with pytest.raises(ValueError, match='my_setting must be a positive integer'):
            _parse_positive_int('my_setting', value)
    else:
        assert _parse_positive_int('my_setting', value) == expected


@pytest.mark.parametrize(
    ('value', 'expected'),
    [
        (None, DEFAULT_SESSION_EXPIRY_WARNING_DAYS),
        ('', DEFAULT_SESSION_EXPIRY_WARNING_DAYS),
        ('  ', DEFAULT_SESSION_EXPIRY_WARNING_DAYS),
        ('0', 0),
        (' 3 ', 3),
        ('-1', ValueError),
        ('abc', ValueError),
        ('1.5', ValueError),
    ],
    ids=['unset', 'empty', 'blank', 'zero_disables', 'padded', 'negative', 'not_a_number', 'not_an_integer'],
)
def test_session_expiry_warning_days(value: str | None, expected: int | type[ValueError]) -> None:
    from keboola_mcp_server.server import _session_expiry_warning_days

    if expected is ValueError:
        with pytest.raises(ValueError, match='KBC_OAUTH_SESSION_EXPIRY_WARNING_DAYS must be a non-negative integer'):
            _session_expiry_warning_days(value)
    else:
        assert _session_expiry_warning_days(value) == expected


def test_nothing_set_leaves_the_session_expiry_notice_off() -> None:
    server = create_server(Config(), runtime_info=ServerRuntimeInfo(transport='stdio'))

    [notice] = [m for m in server.middleware if isinstance(m, SessionExpiryNoticeMiddleware)]
    assert notice._warning == timedelta(0)


@pytest.mark.parametrize(
    ('value', 'expected', 'logged'),
    [
        (None, False, False),
        ('', False, False),
        ('false', False, False),
        ('0', False, False),
        ('true', True, False),
        (' TRUE ', True, False),
        ('1', True, False),
        ('yes', True, False),
        ('on', False, True),
        ('treu', False, True),
    ],
)
def test_scope_enforcement(value: str | None, expected: bool, logged: bool, caplog) -> None:
    from keboola_mcp_server.server import _scope_enforcement

    assert _scope_enforcement(value) is expected
    assert ('KBC_SCOPE_ENFORCEMENT' in caplog.text) is logged


def test_create_server_registers_the_session_expiry_notice() -> None:
    server = create_server(
        Config(oauth_session_expiry_warning_days='3'), runtime_info=ServerRuntimeInfo(transport='stdio')
    )

    notices = [m for m in server.middleware if isinstance(m, SessionExpiryNoticeMiddleware)]
    assert len(notices) == 1
    assert notices[0]._warning == timedelta(days=3)


@pytest.mark.asyncio
async def test_lifespan_closes_the_oauth_provider(mocker) -> None:
    from keboola_mcp_server.server import create_keboola_lifespan

    server_state = ServerState(config=Config(), runtime_info=ServerRuntimeInfo(transport='streamable-http'))
    oauth_provider = mocker.Mock()
    oauth_provider.aclose = mocker.AsyncMock()

    async with create_keboola_lifespan(server_state, oauth_provider)(mocker.Mock()):
        oauth_provider.aclose.assert_not_called()

    oauth_provider.aclose.assert_awaited_once()


class TestCreateServerOAuthSessionStore:
    """OAuth sessions live in Postgres (oauth_session_persistence RFC) -- create_server() must
    refuse to enable OAuth without a DSN rather than silently falling back to something unrevoked."""

    _TEST_ENCRYPTION_KEY = base64.b64encode(b'0' * 32).decode()

    @staticmethod
    def _oauth_config(**overrides) -> Config:
        return Config(
            storage_api_url='https://connection.keboola.com',
            oauth_client_id='client-id',
            oauth_client_secret='client-secret',
            oauth_server_url='https://connection.keboola.com',
            mcp_server_url='https://mcp.keboola.com',
            **overrides,
        )

    def test_raises_without_postgres_dsn(self) -> None:
        with pytest.raises(RuntimeError, match='MCP_DB_URL'):
            create_server(
                self._oauth_config(session_encryption_key=self._TEST_ENCRYPTION_KEY),
                runtime_info=ServerRuntimeInfo(transport='streamable-http'),
            )

    def test_raises_without_session_encryption_key(self) -> None:
        # A silent fallback to a process-local key would make persisted OAuth sessions
        # undecryptable after every restart -- refuse to start instead, same as the DSN check.
        with pytest.raises(RuntimeError, match='KBC_SESSION_ENCRYPTION_KEY'):
            create_server(
                self._oauth_config(postgres_dsn='postgresql://u:p@host/db'),
                runtime_info=ServerRuntimeInfo(transport='streamable-http'),
            )

    def test_constructs_session_store_when_dsn_is_set(self) -> None:
        from keboola_mcp_server.session_store.repository import PostgresSessionStore

        server = create_server(
            self._oauth_config(
                postgres_dsn='postgresql://u:p@host/db', session_encryption_key=self._TEST_ENCRYPTION_KEY
            ),
            runtime_info=ServerRuntimeInfo(transport='streamable-http'),
        )
        assert isinstance(server, FastMCP)
        assert isinstance(server.auth._session_store, PostgresSessionStore)

    def test_no_oauth_configured_needs_no_postgres_dsn(self) -> None:
        # The vast majority of create_server() call sites (local stdio, header/PAT-token sessions)
        # have no OAuth at all -- this must keep working with zero Postgres setup.
        server = create_server(Config(), runtime_info=ServerRuntimeInfo(transport='stdio'))
        assert isinstance(server, FastMCP)
        assert server.auth is None


class TestBootstrapServerEndToEnd:
    """The whole bootstrap flow over a real MCP client and the real middleware chain: a server
    started with nothing but a stack URL lists its tools, provisions a project, and keeps working
    -- the cross-request part the tool-level tests cannot show (agent_provisioning RFC).
    """

    STACK = 'https://connection.test.keboola.com'
    CONFIRM_URL = f'{STACK}/agent-project/confirm?token=kbc_apc_claim_secret'

    @classmethod
    def _provision_response(cls) -> dict:
        return {
            'project': {'id': 4321, 'name': 'Agent project', 'backend': 'snowflake'},
            'accessToken': 'kbc_at_sess-9_secret',
            'refreshToken': 'kbc_rt_sess-9_secret',
            'tokenType': 'Bearer',
            'accessTokenExpiresIn': 3600,
            'sessionId': 'sess-9',
            'backendInitDispatchedAsync': False,
            'claimToken': 'kbc_apc_claim_secret',
            'claimId': 'claim',
            'confirmUrl': cls.CONFIRM_URL,
        }

    @pytest.fixture
    def empty_store(self, tmp_path, monkeypatch) -> None:
        monkeypatch.setattr(auth_login, '_CREDENTIALS_PATH', tmp_path / 'credentials.json')

    @pytest.fixture
    def provisioning_stack(self, monkeypatch) -> list[dict]:
        """Answers the provisioning POST; every other outbound POST fails the test."""
        requests: list[dict] = []

        async def fake_post(_self, url, **kwargs):
            assert str(url).endswith('/manage/programmatic-projects'), f'Unexpected POST to {url}'
            requests.append(kwargs.get('json') or {})
            return httpx.Response(
                200, json=TestBootstrapServerEndToEnd._provision_response(), request=httpx.Request('POST', url)
            )

        monkeypatch.setattr(httpx.AsyncClient, 'post', fake_post)
        return requests

    @pytest.mark.asyncio
    async def test_bootstrap_lists_tools_provisions_and_keeps_the_same_tools(
        self, empty_store: None, provisioning_stack: list[dict]
    ) -> None:
        # Only a stack URL -- no token, no stored login, no OAuth.
        mcp = create_server(Config(storage_api_url=self.STACK), runtime_info=ServerRuntimeInfo(transport='stdio'))
        assert isinstance(mcp, FastMCP)

        async with Client(mcp) as client:
            before = sorted(t.name for t in await client.list_tools())
            assert 'create_project' in before

            result = await client.call_tool('create_project', {'name': 'My project'})
            created = result.structured_content
            assert created['project_id'] == 4321
            assert created['confirm_url'] == self.CONFIRM_URL
            # The credentials must not reach the model context; only the confirm link does.
            assert 'kbc_at_' not in str(result.content)
            assert 'kbc_rt_' not in str(result.content)

            after = sorted(t.name for t in await client.list_tools())

        # `clientId` comes from the MCP client's own clientInfo.name (here the in-process test
        # client, which calls itself "fastmcp"), so the provisioning audit event has real attribution.
        assert provisioning_stack == [{'clientId': 'fastmcp', 'projectName': 'My project'}]

        # The session is signed in from here on: the credential is stored, scoped to the new
        # project. Nothing about the advertised tools changed, so a client that never re-fetches
        # the list mid-session (Claude Code, Cursor) needs no refresh to use them.
        stored = auth_login.load_tokens(self.STACK)
        assert stored is not None
        assert stored.access_token == 'kbc_at_sess-9_secret'
        assert stored.project_ids == [4321]
        assert after == before

    @pytest.mark.asyncio
    async def test_the_tool_is_listed_but_reports_a_stack_without_the_feature(
        self, empty_store: None, monkeypatch
    ) -> None:
        """A stack with `agent-provisioning` switched off 404s the endpoint. The tool is still
        advertised -- whether a stack has the feature is not knowable at `tools/list` time -- so the
        stack's answer has to arrive as a usable message when it is called."""

        async def fake_post(_self, url, **_kwargs):
            return httpx.Response(404, json={}, request=httpx.Request('POST', url))

        monkeypatch.setattr(httpx.AsyncClient, 'post', fake_post)

        mcp = create_server(Config(storage_api_url=self.STACK), runtime_info=ServerRuntimeInfo(transport='stdio'))
        assert isinstance(mcp, FastMCP)

        async with Client(mcp) as client:
            assert 'create_project' in {t.name for t in await client.list_tools()}

            with pytest.raises(ToolError) as excinfo:
                await client.call_tool('create_project')

        message = str(excinfo.value)
        assert '"agent-provisioning" feature' in message
        assert 'Do not retry' in message
        assert 'keboola-mcp-server login' in message
        # Nothing half-provisioned was left behind.
        assert auth_login.load_tokens(self.STACK) is None
