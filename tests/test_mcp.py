import asyncio
import base64
import dataclasses
import functools
import json
import logging
import time
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from fastmcp import Context
from fastmcp.exceptions import ToolError
from fastmcp.server.middleware import MiddlewareContext
from fastmcp.tools import Tool, ToolResult
from mcp.server.auth.middleware.bearer_auth import AuthenticatedUser
from pydantic import BaseModel, Field
from starlette.datastructures import Headers
from starlette.requests import Request

from keboola_mcp_server import auth_login
from keboola_mcp_server.auth_login import TokenSet, save_tokens
from keboola_mcp_server.clients.auth_bridge import StorageTokenResolver
from keboola_mcp_server.clients.base import JsonDict
from keboola_mcp_server.clients.client import DATA_APP_COMPONENT_ID, BranchNotFoundError, KeboolaClient
from keboola_mcp_server.config import Config, ServerRuntimeInfo
from keboola_mcp_server.mcp import (
    CONVERSATION_ID,
    DELETED_BRANCH_ID,
    DIRECTORY_ARGUMENT_VALUES,
    DIRECTORY_TOOLS,
    LISTED_BRANCH_ID,
    STORAGE_API_URL,
    TOKEN_INFO_VAR,
    AggregateError,
    DirectoryProfileMiddleware,
    KeboolaMcpServer,
    PlainFunctionTool,
    ServerState,
    SessionExpiryNoticeMiddleware,
    SessionStateMiddleware,
    ToolsFilteringMiddleware,
    ToonCompactFunctionTool,
    WorkspaceScopeError,
    _exclude_none_serializer,
    _filter_toon_nulls,
    _is_unauthorized,
    conversation_state,
    install_project_id_log_field,
    is_admin_own_token,
    is_strict_workspace_scope,
    process_concurrently,
    toon_serializer,
    unwrap_results,
)
from keboola_mcp_server.multiproject import MultiProjectMiddleware
from keboola_mcp_server.oauth import ProxyAccessToken
from keboola_mcp_server.scope import (
    PAT_WRITES_REFUSAL,
    SCOPE_ENFORCED_KEY,
    SCOPE_KEY,
    SCOPE_TOKEN_ARG,
    WRITES_REFUSED_KEY,
    KaiScopeUnreadable,
    ScopeTokenUnreadable,
    SessionScope,
    resolve_provisioned_binding_aad,
    resolve_scope_binding_aad,
    resolve_scope_key,
)
from keboola_mcp_server.tools.components.utils import _UNSUITABLE_COMPONENTS_MESSAGES, check_suitable
from keboola_mcp_server.workspace import WorkspaceManager


class SimpleModel(BaseModel):
    field1: str | None = None
    field2: int | None = Field(default=None, serialization_alias='field2_alias')
    field3: datetime | None = None


class NestedModel(BaseModel):
    field1: str | None = None
    field2: list[str] | None = None


def _semantic_models_lookup(has_semantic_models: bool | int) -> AsyncMock:
    """`metastore_client.list_objects` answering a bool, or failing with that HTTP status."""
    if isinstance(has_semantic_models, bool):
        return AsyncMock(return_value=[MagicMock()] if has_semantic_models else [])
    request = httpx.Request('GET', 'https://metastore.test/api/v1/repository/semantic-model')
    response = httpx.Response(has_semantic_models, request=request)
    return AsyncMock(side_effect=httpx.HTTPStatusError('metastore error', request=request, response=response))


def _tool(name: str, read_only: bool = False, tags: set[str] | None = None) -> MagicMock:
    tool = MagicMock()
    tool.name = name
    tool.tags = tags or set()
    if read_only:
        tool.annotations.read_only_hint = True
    else:
        tool.annotations = None
    return tool


async def _async_square(n: int) -> int:
    """Simple async function that squares a number after a short delay."""
    await asyncio.sleep(0.01)  # Simulate some async work
    return n * n


async def _async_fail(n: int) -> None:
    """Simple async function that always raises an exception."""
    await asyncio.sleep(0.01)
    raise ValueError(f'Failed for {n}')


async def _async_square_or_fail(n: int) -> int:
    """Async function that squares even numbers and fails for odd numbers."""
    await asyncio.sleep(0.01)
    if n % 2 == 0:
        return n * n
    else:
        raise ValueError(f'Failed for odd number {n}')


@pytest.mark.parametrize(
    ('data', 'expected'),
    [
        (None, ''),
        # Exclude none values from a single model
        (SimpleModel(field1='value1'), '{"field1":"value1"}'),
        # Exclude none values from a list of models
        (
            [SimpleModel(field1='value1', field2=None), SimpleModel(field2=123)],
            '[{"field1":"value1"},{"field2":123}]',
        ),
        # Exclude none values from a dictionary with models
        (
            {'key1': SimpleModel(field1='value1'), 'key2': None, 'key3': SimpleModel(field2=456)},
            '{"key1":{"field1":"value1"},"key3":{"field2":456}}',
        ),
        # Exclude none values from primitives
        ({'key1': 123, 'key2': None, 'key3': 'value'}, '{"key1":123,"key3":"value"}'),
        # Exclude none values with nested structures
        (
            {'key1': [SimpleModel(field1='value1'), None], 'key2': {'nested_key': SimpleModel(field2=789)}},
            '{"key1":[{"field1":"value1"}],"key2":{"nested_key":{"field2":789}}}',
        ),
        (
            {
                'key1': [
                    SimpleModel(field3=datetime(2025, 2, 3, 10, 11, 12, tzinfo=timezone(timedelta(hours=2)))),
                    None,
                ],
                'key2': {'nested_key': SimpleModel(field2=789)},
                'key3': datetime(2025, 1, 1, 1, 2, 3),
            },
            (
                '{"key1":[{"field3":"2025-02-03T10:11:12+02:00"}],'
                '"key2":{"nested_key":{"field2":789}},'
                '"key3":"2025-01-01T01:02:03"}'
            ),
        ),
    ],
)
def test_exclude_none_serializer(data, expected):
    result = _exclude_none_serializer(data)
    assert result == expected


@pytest.mark.parametrize(
    ('data', 'expected'),
    [
        # Top-level None
        (None, 'null'),
        # Empty dict
        ({}, ''),
        # Empty list
        ([], '[]'),
        # Empty tuple
        ((), '[]'),
        # Empty set
        (set(), '[]'),
        # Datetime
        (
            datetime(2025, 1, 1),
            '"2025-01-01T00:00:00"',
        ),
        # Simple dictionary
        (
            {'key': 'value', 'none_key': None},
            'key: value\nnone_key: null',
        ),
        # List
        (
            ['item1', 'item2'],
            '[2]: item1,item2',
        ),
        # Mixed types in a list
        (
            ['a', 1, True, None],
            '[4]: a,1,true,null',
        ),
        # Tuple
        (
            (1, 2, 3),
            '[3]: 1,2,3',
        ),
        # Nested dictionary
        (
            {'a': {'b': 1}},
            'a:\n  b: 1',
        ),
        # Deeply nested None
        (
            {'a': {'b': None}},
            'a:\n  b: null',
        ),
        # Model with some None values - toon_serializer includes None and does NOT use aliases
        (
            SimpleModel(field1='value1', field2=123),
            'field1: value1\nfield2: 123\nfield3: null',
        ),
        # Simple model (only has primitive fields) in a list
        (
            [SimpleModel(field1='value1', field2=123), SimpleModel(field1='value2', field2=456)],
            '[2]{field1,field2,field3}:\n  value1,123,null\n  value2,456,null',
        ),
        # Nested model (has a list field) in a list - this disables the tabular view
        (
            [
                NestedModel(field1='value1', field2=['item1', 'item2']),
                NestedModel(field1='value2', field2=['item3', 'item4']),
            ],
            ('[2]:\n  - field1: value1\n    field2[2]: item1,item2\n  - field1: value2\n    field2[2]: item3,item4'),
        ),
        # Complex structure with models, lists, dicts, and None
        (
            {
                'users': [
                    {'name': 'Alice', 'active': True},
                    {'name': 'Bob', 'active': None},
                ],
                'meta': SimpleModel(field1='test'),
            },
            ('users[2]{name,active}:\n  Alice,true\n  Bob,null\nmeta:\n  field1: test\n  field2: null\n  field3: null'),
        ),
    ],
)
def test_toon_serializer(data, expected):
    result = toon_serializer(data)
    assert result == expected


def test_filter_toon_nulls_single_item_list() -> None:
    data = [{'a': 1, 'b': None, 'c': {'d': None, 'e': 2}}]
    assert _filter_toon_nulls(data) == [{'a': 1, 'c': {'e': 2}}]


def test_filter_toon_nulls_multi_item_list_preserves_alignment() -> None:
    data = [{'a': 1, 'b': None}, {'a': None, 'b': 2}]
    assert _filter_toon_nulls(data) == [{'a': 1, 'b': None}, {'a': None, 'b': 2}]


def test_filter_toon_nulls_multi_item_list_preserves_key_order() -> None:
    data = [
        {
            'b': 1,
            'd': None,
            'a': None,
        },
        {'a': 2, 'b': None, 'c': 3, 'd': None, 'e': None},
    ]
    result = _filter_toon_nulls(data)
    assert result == [{'b': 1, 'a': None, 'c': None}, {'b': None, 'a': 2, 'c': 3}]
    assert list(result[0].keys()) == ['b', 'a', 'c']


@pytest.mark.parametrize(
    ('data', 'expected'),
    [
        ({}, {}),
        ([], []),
        (['a', None, 1], ['a', None, 1]),
        ({'a': None, 'b': 2}, {'b': 2}),
        ({'a': {'b': None, 'c': 3}}, {'a': {'c': 3}}),
        ([{'a': None, 'b': None}, {'a': 1, 'b': None}], [{'a': None}, {'a': 1}]),
        ([{'a': None}, {'b': None}], [{}, {}]),
        ([{'a': {'b': None}, 'c': 1}], [{'a': {}, 'c': 1}]),
        # Test that _filter_toon_nulls applies recursively to lists nested inside dicts
        (
            [
                {'a': 1, 'b': [None, 2, 3]},
                {'a': None, 'b': [4, None]},
            ],
            [
                {'a': 1, 'b': [None, 2, 3]},
                {'a': None, 'b': [4, None]},
            ],
        ),
        # Test with deeper nesting for key 'b'
        (
            [
                {'a': 1, 'b': [{'c': None, 'd': 2}, {'c': None, 'd': None}]},
                {'a': 2, 'b': [{'c': None, 'd': None}, {'c': None, 'd': None}]},
            ],
            [
                {'a': 1, 'b': [{'d': 2}, {'d': None}]},
                {'a': 2, 'b': [{}, {}]},
            ],
        ),
    ],
)
def test_filter_toon_nulls_edge_cases(data, expected) -> None:
    assert _filter_toon_nulls(data) == expected


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('items', 'afunc', 'max_concurrency', 'expected_successes', 'expected_exceptions'),
    [
        # All succeed
        (list(range(5)), _async_square, 2, [0, 1, 4, 9, 16], []),
        # Mixed success and failure (odd numbers fail)
        (list(range(5)), _async_square_or_fail, 3, [0, 4, 16], ['Failed for odd number 1', 'Failed for odd number 3']),
        # All fail
        (list(range(3)), _async_fail, 2, [], ['Failed for 0', 'Failed for 1', 'Failed for 2']),
        # Empty input
        ([], _async_square, 5, [], []),
    ],
    ids=['all_succeed', 'mixed_success_failure', 'all_fail', 'empty_input'],
)
async def test_process_concurrently(items, afunc, max_concurrency, expected_successes, expected_exceptions):
    """Test process_concurrently with various scenarios."""
    results = await process_concurrently(items, afunc, max_concurrency=max_concurrency)

    assert len(results) == len(items)

    successes = sorted([r for r in results if not isinstance(r, BaseException)])
    exceptions = [str(e) for e in results if isinstance(e, BaseException)]

    assert successes == expected_successes
    assert exceptions == expected_exceptions


@pytest.mark.asyncio
async def test_process_concurrently_respects_max_concurrency():
    """Test that max_concurrency limits simultaneous executions."""
    max_concurrency = 3
    current_running = 0
    peak_running = 0
    lock = asyncio.Lock()

    async def track_concurrency(n: int) -> int:
        nonlocal current_running, peak_running
        async with lock:
            current_running += 1
            peak_running = max(peak_running, current_running)
        try:
            await asyncio.sleep(0.01)
            return n * n
        finally:
            async with lock:
                current_running -= 1

    results = await process_concurrently(list(range(10)), track_concurrency, max_concurrency=max_concurrency)

    assert sorted(results) == [i * i for i in range(10)]
    assert peak_running <= max_concurrency


@pytest.mark.asyncio
@pytest.mark.parametrize('max_concurrency', [0, -1, -10])
async def test_process_concurrently_invalid_max_concurrency(max_concurrency):
    """Test that process_concurrently raises ValueError for invalid max_concurrency."""
    with pytest.raises(ValueError, match='max_concurrency must be a positive integer'):
        await process_concurrently([1, 2, 3], _async_square, max_concurrency=max_concurrency)


@pytest.mark.parametrize(
    ('results', 'expected'),
    [
        # All successes
        ([1, 2, 3], [1, 2, 3]),
        # Empty list
        ([], []),
        # Single success
        (['value'], ['value']),
    ],
    ids=['all_successes', 'empty', 'single_success'],
)
def test_unwrap_results_success(results, expected):
    """Test unwrap_results returns successes when no exceptions present."""
    assert unwrap_results(results) == expected


def test_unwrap_results_raises_aggregate_error():
    """Test unwrap_results raises AggregateError when exceptions are present."""
    exc1 = ValueError('error 1')
    exc2 = RuntimeError('error 2')
    results: list[int | BaseException] = [1, exc1, 2, exc2, 3]

    with pytest.raises(AggregateError) as exc_info:
        unwrap_results(results, 'Test errors')

    err = exc_info.value
    assert err.message == 'Test errors'
    assert err.exceptions == [exc1, exc2]
    assert str(err) == 'Test errors (2 errors): ValueError: error 1; RuntimeError: error 2'


def test_unwrap_results_all_exceptions():
    """Test unwrap_results when all results are exceptions."""
    exc1 = ValueError('error 1')
    exc2 = ValueError('error 2')
    results: list[int | BaseException] = [exc1, exc2]

    with pytest.raises(AggregateError) as exc_info:
        unwrap_results(results)

    err = exc_info.value
    assert err.exceptions == [exc1, exc2]
    assert str(err) == 'Multiple errors occurred (2 errors): ValueError: error 1; ValueError: error 2'


class TestToolsFilteringMiddleware:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('scope', 'tool_name', 'tool_read_only', 'refused'),
        [
            (SessionScope(project_ids=[11], read_only=True, confirmed=True), 'update_config', False, True),
            (SessionScope(project_ids=[11], read_only=True, confirmed=True), 'get_tables', True, False),
            (SessionScope(project_ids=[11], read_only=True, confirmed=True), 'set_project_scope', False, False),
            (SessionScope(project_ids=[11], read_only=False, confirmed=True), 'update_config', False, False),
            (SessionScope(project_ids=[11], read_only=True, confirmed=True), 'create_project', False, True),
            (SessionScope(project_ids=[11], read_only=False, confirmed=True), 'create_project', False, False),
        ],
        ids=[
            'write_refused',
            'read_allowed',
            'scope_recovery_allowed',
            'writable_scope_allowed',
            'create_project_refused',
            'create_project_allowed',
        ],
    )
    async def test_read_only_scope_refuses_write_tools(self, scope, tool_name, tool_read_only, refused) -> None:
        tool = MagicMock()
        tool.name = tool_name
        tool.annotations = MagicMock(read_only_hint=True) if tool_read_only else None
        ctx = MagicMock()
        ctx.session = SimpleNamespace(state={SCOPE_KEY: scope, SCOPE_ENFORCED_KEY: True})
        ctx.fastmcp.get_tool = AsyncMock(return_value=tool)
        context = SimpleNamespace(message=SimpleNamespace(name=tool_name), fastmcp_context=ctx)
        middleware = ToolsFilteringMiddleware()
        # Past the scope check the middleware needs a project; stop there so only the scope gate is exercised.
        middleware.get_token_info = AsyncMock(side_effect=RuntimeError('past the scope gate'))
        call_next = AsyncMock()

        if refused:
            with pytest.raises(ToolError, match='scoped read-only'):
                await middleware.on_call_tool(context, call_next)
        elif tool_name in ('set_project_scope', 'create_project'):
            await middleware.on_call_tool(context, call_next)
            call_next.assert_awaited_once()
        else:
            with pytest.raises(RuntimeError, match='past the scope gate'):
                await middleware.on_call_tool(context, call_next)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('layer', [ToolsFilteringMiddleware, MultiProjectMiddleware])
    @pytest.mark.parametrize(
        ('state', 'refusal'),
        [
            ({SCOPE_KEY: SessionScope(project_ids=[11], read_only=True, confirmed=True)}, 'scoped read-only'),
            ({WRITES_REFUSED_KEY: PAT_WRITES_REFUSAL}, 'personal access token'),
            ({SCOPE_KEY: SessionScope(project_ids=[11], confirmed=True)}, None),
            # Not confirmed yet, and no credential at all: what `create_project` is for.
            ({SCOPE_KEY: SessionScope(project_ids=[11])}, None),
            ({}, None),
        ],
        ids=['read_only', 'writes_refused', 'writable', 'unconfirmed', 'bootstrap'],
    )
    @pytest.mark.parametrize('enforced', [True, False], ids=['enforced', 'nothing_set'])
    async def test_create_project_is_refused_by_each_layer(
        self, layer, state: dict, refusal: str | None, enforced: bool
    ) -> None:
        tool = MagicMock()
        tool.name = 'create_project'
        tool.annotations = None
        ctx = MagicMock()
        ctx.session = SimpleNamespace(state={**state, SCOPE_ENFORCED_KEY: enforced})
        ctx.fastmcp.get_tool = AsyncMock(return_value=tool)
        context = SimpleNamespace(message=SimpleNamespace(name='create_project', arguments={}), fastmcp_context=ctx)
        call_next = AsyncMock()
        refusal = refusal if enforced else None

        if refusal:
            with pytest.raises(ToolError, match=refusal):
                await layer().on_call_tool(context, call_next)
            call_next.assert_not_awaited()
        else:
            await layer().on_call_tool(context, call_next)
            call_next.assert_awaited_once_with(context)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('bearer_token', 'listed_branch_id', 'branch_detail', 'expect_filtered'),
        [
            (None, None, None, False),
            (None, '999', {'isDefault': False}, True),
            (None, '999', {'isDefault': True}, False),
            (None, '999', {}, False),
            (None, '999', [{'id': 999}], False),
            (None, '999', httpx.HTTPStatusError('Not found', request=MagicMock(), response=MagicMock()), False),
            (None, '999', httpx.ConnectError('connection refused'), False),
            (None, '999', ValueError('Expecting value'), False),
            ('kbc_at_abc', '999', {'isDefault': False}, True),
        ],
        ids=[
            'no_listed_branch',
            'listed_dev_branch',
            'listed_default_branch',
            'listed_branch_without_is_default',
            'listed_branch_non_dict_detail',
            'listed_missing_branch',
            'listed_branch_lookup_error',
            'listed_branch_non_json_detail',
            'programmatic_listed_dev_branch',
        ],
    )
    async def test_list_tools_filters_data_apps_by_branch(
        self,
        mcp_context_client,
        bearer_token: str | None,
        listed_branch_id: str | None,
        branch_detail: JsonDict | list[JsonDict] | Exception | None,
        expect_filtered: bool,
    ) -> None:
        keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
        keboola_client.bearer_token = bearer_token
        keboola_client.project_id = '558' if bearer_token else None
        keboola_client.storage_client.verify_token = AsyncMock(return_value={'owner': {'features': []}, 'admin': {}})
        keboola_client.storage_client.dev_branch_detail = AsyncMock(
            side_effect=branch_detail if isinstance(branch_detail, Exception) else None,
            return_value=branch_detail,
        )
        if listed_branch_id:
            mcp_context_client.session.state[LISTED_BRANCH_ID] = listed_branch_id

        data_app_tools = [
            'modify_streamlit_data_app',
            'get_data_apps',
            'deploy_data_app',
            'create_python_js_data_app_draft',
            'delete_python_js_data_app_draft',
            'get_data_app_preview_link',
        ]
        tools = [_tool(name) for name in data_app_tools] + [_tool('other_tool')]

        async def call_next(_):
            return tools

        middleware = ToolsFilteringMiddleware()
        context = SimpleNamespace(fastmcp_context=mcp_context_client)
        result = await middleware.on_list_tools(context, call_next)

        result_names = {t.name for t in result}
        for name in data_app_tools:
            if expect_filtered:
                assert name not in result_names
            else:
                assert name in result_names
        assert 'other_tool' in result_names
        if listed_branch_id:
            keboola_client.storage_client.dev_branch_detail.assert_awaited_once_with(listed_branch_id)
        else:
            keboola_client.storage_client.dev_branch_detail.assert_not_called()

    @pytest.mark.asyncio
    async def test_list_tools_programmatic_pre_scope_skips_verify(self, mcp_context_client) -> None:
        # Programmatic session with no confirmed scope: tools/list must not call verify_token (it would
        # block connecting on a slow stack). Advertise the superset; on_call_tool still enforces.
        client = KeboolaClient.from_state(mcp_context_client.session.state)
        client.storage_client.verify_token = AsyncMock(side_effect=AssertionError('verify must not run pre-scope'))

        tools = [_tool('get_tables', read_only=True), _tool('create_flow'), _tool('get_semantic_context')]

        async def call_next(_):
            return tools

        context = SimpleNamespace(fastmcp_context=mcp_context_client)
        # programmatic token + no confirmed scope → filtering skipped, verify_token not called
        with patch('keboola_mcp_server.mcp.is_programmatic_token', return_value=True):
            result = await ToolsFilteringMiddleware().on_list_tools(context, call_next)
        assert {t.name for t in result} == {'get_tables', 'create_flow', 'get_semantic_context'}

    @pytest.mark.asyncio
    async def test_list_tools_project_scoped_verify_failure_lists_all_tools(self, mcp_context_client) -> None:
        # A verify_token failure at list time must never fail tools/list (#605 disconnect regression).
        # The guard checks client.bearer_token, not client.legacy_storage_token (PSGO-280): on a deployed
        # session the latter is already the exchanged per-project legacy token, which would route this
        # session to the non-programmatic path where a verify failure propagates.
        client = KeboolaClient.from_state(mcp_context_client.session.state)
        client.bearer_token = 'kbc_at_abc'
        client.legacy_storage_token = 'legacy-storage-token-for-active-project'
        client.project_id = '558'
        client.storage_client.verify_token = AsyncMock(side_effect=RuntimeError('401 Unauthorized'))
        client.metastore_client.list_objects = AsyncMock(return_value=[MagicMock()])

        tools = [_tool('get_tables', read_only=True), _tool('create_flow'), _tool('create_conditional_flow')]

        async def call_next(_):
            return tools

        context = SimpleNamespace(fastmcp_context=mcp_context_client)
        result = await ToolsFilteringMiddleware().on_list_tools(context, call_next)

        assert {t.name for t in result} == {'get_tables', 'create_flow', 'create_conditional_flow'}
        client.storage_client.verify_token.assert_awaited_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('token_role', 'bearer_token', 'project_id', 'hidden_tools', 'visible_tools'),
        [
            ('admin', None, None, {'update_flow'}, {'modify_flow', 'read_only_tool'}),
            ('share', None, None, {'update_flow'}, {'modify_flow', 'read_only_tool'}),
            ('', None, None, {'modify_flow'}, {'update_flow', 'read_only_tool'}),
            ('readOnly', None, None, {'modify_flow', 'update_flow'}, {'read_only_tool'}),
            ('guest', None, None, {'modify_flow'}, {'update_flow', 'read_only_tool'}),
            # OAuth users: regular/guest users get modify_flow access (different from SAPI)
            ('', 'oauth_token', None, {'update_flow'}, {'modify_flow', 'read_only_tool'}),
            # Empty bearer token behaves the same as no bearer token (SAPI regular)
            ('', '', None, {'modify_flow'}, {'update_flow', 'read_only_tool'}),
            # Project-scoped programmatic sessions are filtered like OAuth ones (AI-4075)
            ('', 'kbc_at_abc', '558', {'update_flow'}, {'modify_flow', 'read_only_tool'}),
            ('readOnly', 'kbc_at_abc', '558', {'modify_flow', 'update_flow'}, {'read_only_tool'}),
        ],
    )
    async def test_list_tools_filters_flow_tools_by_role(
        self,
        mcp_context_client,
        keboola_client,
        token_role: str,
        bearer_token: str | None,
        project_id: str | None,
        hidden_tools: set[str],
        visible_tools: set[str],
    ) -> None:
        keboola_client.bearer_token = bearer_token
        keboola_client.project_id = project_id
        keboola_client.storage_client.verify_token = AsyncMock(
            return_value={'owner': {'features': []}, 'admin': {'role': token_role}}
        )

        tools = [
            _tool('modify_flow'),
            _tool('update_flow'),
            _tool('other_tool'),
            _tool('read_only_tool', read_only=True),
        ]

        async def call_next(_):
            return tools

        middleware = ToolsFilteringMiddleware()
        context = SimpleNamespace(fastmcp_context=mcp_context_client)
        result = await middleware.on_list_tools(context, call_next)

        result_names = {t.name for t in result}
        for tool_name in hidden_tools:
            assert tool_name not in result_names
        for tool_name in visible_tools:
            assert tool_name in result_names

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('token_role', 'bearer_token', 'called_tool', 'tool_read_only', 'expect_error'),
        [
            ('admin', None, 'modify_flow', False, False),
            ('admin', None, 'update_flow', False, True),
            ('share', None, 'modify_flow', False, False),
            ('share', None, 'update_flow', False, True),
            ('', None, 'modify_flow', False, True),
            ('', None, 'update_flow', False, False),
            ('guest', None, 'write_tool', False, False),
            ('guest', None, 'read_only_tool', True, False),
            ('readOnly', None, 'write_tool', False, True),
            ('readOnly', None, 'read_only_tool', True, False),
            # OAuth users: regular users can call modify_flow (different from SAPI regular)
            ('', 'oauth_token', 'modify_flow', False, False),
            ('', 'oauth_token', 'update_flow', False, True),
            # Empty bearer token behaves the same as no bearer token (SAPI regular)
            ('', '', 'modify_flow', False, True),
        ],
    )
    async def test_call_tool_blocks_flow_tools_by_role(
        self,
        mcp_context_client,
        keboola_client,
        token_role: str,
        bearer_token: str | None,
        called_tool: str,
        tool_read_only: bool,
        expect_error: bool,
    ) -> None:
        keboola_client.bearer_token = bearer_token
        keboola_client.storage_client.verify_token = AsyncMock(
            return_value={'owner': {'features': []}, 'admin': {'role': token_role}}
        )

        tool = _tool(called_tool, read_only=tool_read_only)
        mcp_context_client.fastmcp = SimpleNamespace(get_tool=AsyncMock(return_value=tool))
        context = SimpleNamespace(fastmcp_context=mcp_context_client, message=SimpleNamespace(name=called_tool))

        expected = MagicMock()

        async def call_next(_):
            return expected

        middleware = ToolsFilteringMiddleware()
        if expect_error:
            with pytest.raises(ToolError):
                await middleware.on_call_tool(context, call_next)
        else:
            result = await middleware.on_call_tool(context, call_next)
            assert result is expected

    @pytest.mark.asyncio
    @pytest.mark.parametrize('tool_name', ['get_accessible_projects', 'set_project_scope'])
    async def test_call_tool_bootstrap_tools_skip_verify(
        self, mcp_context_client, keboola_client, tool_name: str
    ) -> None:
        # Bootstrap tools must work before any project is chosen (that's their purpose): calling
        # verify_token() here -- which needs a single-project context (X-KBC-ProjectId) -- would 401
        # before the tool's own body (which establishes that context) ever runs.
        keboola_client.storage_client.verify_token = AsyncMock(side_effect=AssertionError('verify must not run'))

        tool = _tool(tool_name)
        mcp_context_client.fastmcp = SimpleNamespace(get_tool=AsyncMock(return_value=tool))
        context = SimpleNamespace(fastmcp_context=mcp_context_client, message=SimpleNamespace(name=tool_name))

        expected = MagicMock()

        async def call_next(_):
            return expected

        result = await ToolsFilteringMiddleware().on_call_tool(context, call_next)
        assert result is expected

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'tool_name',
        [
            'modify_streamlit_data_app',
            'create_python_js_data_app_draft',
            'delete_python_js_data_app_draft',
            'get_data_app_preview_link',
        ],
    )
    @pytest.mark.parametrize(
        ('branch_id', 'expect_error'),
        [
            ('5678', True),
            (None, False),
        ],
    )
    async def test_call_tool_blocks_data_apps_by_branch(
        self,
        mcp_context_client,
        branch_id: str | None,
        expect_error: bool,
        tool_name: str,
    ) -> None:
        keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
        keboola_client.branch_id = branch_id
        keboola_client.storage_client.verify_token = AsyncMock(return_value={'owner': {'features': []}, 'admin': {}})

        tool = _tool(tool_name)
        mcp_context_client.fastmcp = SimpleNamespace(get_tool=AsyncMock(return_value=tool))
        context = SimpleNamespace(fastmcp_context=mcp_context_client, message=SimpleNamespace(name=tool_name))

        expected = MagicMock()

        async def call_next(_):
            return expected

        middleware = ToolsFilteringMiddleware()
        if expect_error:
            with pytest.raises(ToolError, match='Data apps are supported only in the main production branch'):
                await middleware.on_call_tool(context, call_next)
        else:
            result = await middleware.on_call_tool(context, call_next)
            assert result is expected

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('has_semantic_models', 'tool_name', 'bearer_token', 'project_id', 'expect_filtered'),
        [
            (False, 'search_semantic_context', None, None, True),
            (False, 'get_semantic_schema', None, None, True),
            (True, 'search_semantic_context', None, None, False),
            (True, 'get_semantic_schema', None, None, False),
            (False, 'validate_semantic_query', 'kbc_at_abc', '558', True),
            (True, 'validate_semantic_query', 'kbc_at_abc', '558', False),
            (False, 'validate_semantic_query', 'kbc_at_abc', None, False),
            (401, 'search_semantic_context', None, None, False),
            (401, 'validate_semantic_query', 'kbc_at_abc', '558', False),
            (500, 'search_semantic_context', None, None, True),
        ],
        ids=[
            'no_models_search',
            'no_models_schema',
            'with_models_search',
            'with_models_schema',
            'programmatic_project_scoped_no_models',
            'programmatic_project_scoped_with_models',
            'programmatic_pre_scope_no_models',
            'expired_token_keeps_search',
            'programmatic_expired_token_keeps_validate',
            'metastore_error_hides_search',
        ],
    )
    async def test_list_tools_filters_semantic_tools_by_models(
        self,
        mcp_context_client,
        has_semantic_models: bool | int,
        tool_name: str,
        bearer_token: str | None,
        project_id: str | None,
        expect_filtered: bool,
    ) -> None:
        keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
        keboola_client.bearer_token = bearer_token
        keboola_client.project_id = project_id
        keboola_client.storage_client.verify_token = AsyncMock(return_value={'owner': {'features': []}, 'admin': {}})
        keboola_client.metastore_client.list_objects = _semantic_models_lookup(has_semantic_models)

        tools = [
            _tool('search_semantic_context', tags={'semantic'}),
            _tool('get_semantic_context', tags={'semantic'}),
            _tool('get_semantic_schema', tags={'semantic'}),
            _tool('validate_semantic_query', tags={'semantic'}),
            _tool('other_tool'),
        ]

        async def call_next(_):
            return tools

        middleware = ToolsFilteringMiddleware()
        context = SimpleNamespace(fastmcp_context=mcp_context_client)
        result = await middleware.on_list_tools(context, call_next)

        result_names = {t.name for t in result}
        if expect_filtered:
            assert tool_name not in result_names
        else:
            assert tool_name in result_names
        assert 'other_tool' in result_names
        if bearer_token and not project_id:
            keboola_client.storage_client.verify_token.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('has_semantic_models', 'tool_name', 'tool_tags', 'expect_error'),
        [
            (False, 'search_semantic_context', {'semantic'}, True),
            (False, 'get_semantic_schema', {'semantic'}, True),
            (True, 'search_semantic_context', {'semantic'}, False),
            (True, 'get_semantic_schema', {'semantic'}, False),
            (False, 'other_tool', set(), False),
            (401, 'search_semantic_context', {'semantic'}, False),
        ],
        ids=[
            'no_models_search_tool',
            'no_models_schema_tool',
            'with_models_search_tool',
            'with_models_schema_tool',
            'no_models_non_semantic_tool',
            'expired_token_search_tool',
        ],
    )
    async def test_call_tool_blocks_semantic_tools_by_models(
        self,
        mcp_context_client,
        has_semantic_models: bool | int,
        tool_name: str,
        tool_tags: set[str],
        expect_error: bool,
    ) -> None:
        keboola_client = KeboolaClient.from_state(mcp_context_client.session.state)
        keboola_client.storage_client.verify_token = AsyncMock(return_value={'owner': {'features': []}, 'admin': {}})
        keboola_client.metastore_client.list_objects = _semantic_models_lookup(has_semantic_models)

        tool = _tool(tool_name, tags=tool_tags)
        mcp_context_client.fastmcp = SimpleNamespace(get_tool=AsyncMock(return_value=tool))
        context = SimpleNamespace(fastmcp_context=mcp_context_client, message=SimpleNamespace(name=tool_name))

        expected = MagicMock()

        async def call_next(_):
            return expected

        middleware = ToolsFilteringMiddleware()
        if expect_error:
            with pytest.raises(ToolError, match='no semantic models'):
                await middleware.on_call_tool(context, call_next)
        else:
            result = await middleware.on_call_tool(context, call_next)
            assert result is expected

    @pytest.mark.parametrize(
        ('tool_name', 'is_read_only', 'token_role', 'features', 'is_oauth', 'is_main_branch', 'expected_fragment'),
        [
            # feature axis: every MR tool needs the project feature, reads included
            ('get_merge_requests', True, 'admin', set(), False, True, 'branches-merge-requests'),
            ('merge_merge_request', False, 'admin', set(), False, False, 'branches-merge-requests'),
            # role axis: reads open to everyone, writes need admin/share or OAuth
            ('get_merge_requests', True, 'guest', {'branches-merge-requests'}, False, True, None),
            ('get_merge_requests', True, 'developer', {'branches-merge-requests'}, False, True, None),
            ('approve_merge_request', False, 'admin', {'branches-merge-requests'}, False, True, None),
            ('approve_merge_request', False, 'share', {'branches-merge-requests'}, False, True, None),
            ('approve_merge_request', False, 'developer', {'branches-merge-requests'}, False, True, 'admin" or "share'),
            ('approve_merge_request', False, 'reviewer', {'branches-merge-requests'}, False, True, 'admin" or "share'),
            ('approve_merge_request', False, 'guest', {'branches-merge-requests'}, False, True, 'admin" or "share'),
            ('approve_merge_request', False, '', {'branches-merge-requests'}, True, True, None),  # OAuth carve-out
            (
                'update_merge_request',
                False,
                'readOnly',
                {'branches-merge-requests'},
                False,
                True,
                'read-only operations',
            ),
            # branch axis: only create_merge_request is branch-only (denied on main with the branch-agnostic
            # message); merge / request-review / conflicts / resolve run from production with an explicit id
            (
                'create_merge_request',
                False,
                'admin',
                {'branches-merge-requests'},
                False,
                True,
                'development-branch chat',
            ),
            ('request_merge_request_review', False, 'admin', {'branches-merge-requests'}, False, True, None),
            ('merge_merge_request', False, 'admin', {'branches-merge-requests'}, False, True, None),
            ('get_merge_request_conflicts', True, 'guest', {'branches-merge-requests'}, False, True, None),
            ('resolve_merge_request_conflict', False, 'admin', {'branches-merge-requests'}, False, True, None),
            ('create_merge_request', False, 'admin', {'branches-merge-requests'}, False, False, None),
            ('get_merge_request_conflicts', True, 'guest', {'branches-merge-requests'}, False, False, None),
            ('request_merge_request_changes', False, 'share', {'branches-merge-requests'}, False, True, None),
            ('get_merge_requests', True, 'guest', {'branches-merge-requests'}, False, False, None),
        ],
    )
    def test_authorize_merge_request_tools(
        self,
        tool_name: str,
        is_read_only: bool,
        token_role: str,
        features: set[str],
        is_oauth: bool,
        is_main_branch: bool,
        expected_fragment: str | None,
    ) -> None:
        """The three gating axes of the merge-request tools (feature, role + OAuth carve-out, session branch)."""
        denial = ToolsFilteringMiddleware.authorize_tool_call(
            tool_name=tool_name,
            is_read_only=is_read_only,
            is_semantic=False,
            has_semantic_models=False,
            token_role=token_role,
            features=features,
            is_oauth=is_oauth,
            is_main_branch=is_main_branch,
        )
        if expected_fragment is None:
            assert denial is None
        else:
            assert denial is not None and expected_fragment in denial

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('token_role', 'bearer_token', 'features', 'branch_id', 'hidden_tools', 'visible_tools'),
        [
            pytest.param(
                'admin',
                None,
                [],
                None,
                {'get_merge_requests', 'create_merge_request', 'approve_merge_request'},
                set(),
                id='no_feature_hides_all',
            ),
            pytest.param(
                'developer',
                None,
                ['branches-merge-requests'],
                None,
                {'create_merge_request', 'approve_merge_request'},
                {'get_merge_requests', 'get_merge_request_conflicts'},
                id='developer_sees_reads_only',
            ),
            pytest.param(
                '',
                'oauth_token',
                ['branches-merge-requests'],
                None,
                set(),
                {'get_merge_requests', 'create_merge_request', 'approve_merge_request'},
                id='oauth_sees_writes',
            ),
            pytest.param(
                'admin',
                None,
                ['branches-merge-requests'],
                None,
                set(),
                {'create_merge_request', 'merge_merge_request', 'get_merge_request_conflicts'},
                id='branch_only_tools_stay_visible_on_main',
            ),
            pytest.param(
                'admin',
                None,
                ['branches-merge-requests'],
                'dev-55',
                set(),
                {'create_merge_request', 'merge_merge_request', 'approve_merge_request'},
                id='dev_branch_sees_everything',
            ),
        ],
    )
    async def test_list_tools_filters_merge_request_tools(
        self,
        mcp_context_client,
        keboola_client,
        token_role: str,
        bearer_token: str | None,
        features: list[str],
        branch_id: str | None,
        hidden_tools: set[str],
        visible_tools: set[str],
    ) -> None:
        keboola_client.bearer_token = bearer_token
        keboola_client.branch_id = branch_id
        keboola_client.storage_client.verify_token = AsyncMock(
            return_value={'owner': {'features': features}, 'admin': {'role': token_role}}
        )
        tools = [
            _tool('get_merge_requests', read_only=True),
            _tool('get_merge_request_conflicts', read_only=True),
            _tool('create_merge_request'),
            _tool('approve_merge_request'),
            _tool('merge_merge_request'),
            _tool('other_tool'),
        ]

        async def call_next(_):
            return tools

        middleware = ToolsFilteringMiddleware()
        context = SimpleNamespace(fastmcp_context=mcp_context_client)
        result_names = {t.name for t in await middleware.on_list_tools(context, call_next)}

        assert 'other_tool' in result_names
        assert hidden_tools.isdisjoint(result_names)
        assert visible_tools <= result_names

    @pytest.mark.asyncio
    async def test_call_tool_publishes_token_info_for_the_call(self, mcp_context_client, keboola_client) -> None:
        """The tool body reads the verification the middleware already paid for (no second verify_token); the
        contextvar is scoped to the call and reset afterwards."""
        token_info = {'owner': {'id': 1, 'features': ['branches-merge-requests']}, 'admin': {'id': 10, 'role': 'admin'}}
        keboola_client.storage_client.verify_token = AsyncMock(return_value=token_info)
        tool = _tool('get_merge_requests', read_only=True)
        mcp_context_client.fastmcp = SimpleNamespace(get_tool=AsyncMock(return_value=tool))
        context = SimpleNamespace(fastmcp_context=mcp_context_client, message=SimpleNamespace(name=tool.name))

        seen: list = []

        async def call_next(_):
            seen.append(TOKEN_INFO_VAR.get(None))
            return MagicMock()

        await ToolsFilteringMiddleware().on_call_tool(context, call_next)

        assert seen == [token_info]
        assert TOKEN_INFO_VAR.get(None) is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('tool_name', 'read_only', 'expect_refused'),
        [
            pytest.param('get_config', True, False, id='read_served_from_production'),
            pytest.param('update_config', False, True, id='write_refused'),
            # The session now looks like production; the deleted-branch handoff must win over the branch-only denial.
            pytest.param('create_merge_request', False, True, id='branch_only_write_gets_the_handoff'),
        ],
    )
    async def test_call_tool_on_a_session_whose_branch_was_deleted(
        self, mcp_context_client, keboola_client, tool_name: str, read_only: bool, expect_refused: bool
    ) -> None:
        """The session's branch is gone (merged): the client was rebuilt on production (`DELETED_BRANCH_ID`), reads
        go through, writes are refused with the production handoff -- a ToolError, not a protocol error."""
        mcp_context_client.session.state[DELETED_BRANCH_ID] = '273'
        keboola_client.storage_client.verify_token = AsyncMock(
            return_value={
                'owner': {'id': 123, 'features': ['branches-merge-requests']},
                'admin': {'id': 10, 'role': 'admin'},
            }
        )
        tool = _tool(tool_name, read_only=read_only)
        mcp_context_client.fastmcp = SimpleNamespace(get_tool=AsyncMock(return_value=tool))
        context = SimpleNamespace(fastmcp_context=mcp_context_client, message=SimpleNamespace(name=tool.name))
        call_next = AsyncMock(return_value='result')

        if expect_refused:
            with pytest.raises(ToolError) as exc_info:
                await ToolsFilteringMiddleware().on_call_tool(context, call_next)
            assert str(exc_info.value) == (
                'Branch 273 no longer exists; most likely it was deleted after its merge request was merged. This chat '
                'is pinned to that branch: it can still answer questions about production (read-only tools) but cannot '
                'change anything. Tell the user the changes are in production and that to continue working they should '
                'open a new chat in production: https://connection.test.keboola.com/admin/projects/123'
            )
            call_next.assert_not_awaited()
        else:
            assert await ToolsFilteringMiddleware().on_call_tool(context, call_next) == 'result'


class TestSessionExpiryNoticeMiddleware:
    @staticmethod
    def _oauth_request(refresh_expires_in: timedelta | None) -> SimpleNamespace:
        token = ProxyAccessToken(
            token='opaque',
            client_id='claude.ai',
            scopes=[],
            expires_at=None,
            kbc_access_token='kbc_at_x',
            kbc_refresh_expires_at=(datetime.now(timezone.utc) + refresh_expires_in) if refresh_expires_in else None,
        )
        return SimpleNamespace(scope={'user': AuthenticatedUser(token)})

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('warning_days', 'refresh_expires_in', 'has_oauth_user', 'notice'),
        [
            (7, timedelta(days=3, hours=1), True, True),
            (7, timedelta(days=-1), True, True),
            (7, timedelta(days=20), True, False),
            (7, None, True, False),
            (0, timedelta(days=1), True, False),
            (7, timedelta(days=1), False, False),
        ],
        ids=['within_window', 'past_ceiling', 'outside_window', 'date_unknown', 'disabled', 'not_an_oauth_session'],
    )
    async def test_appends_a_notice_only_near_the_ceiling(
        self,
        warning_days: int,
        refresh_expires_in: timedelta | None,
        has_oauth_user: bool,
        notice: bool,
    ) -> None:
        result = ToolResult(content='tool output', structured_content={'a': 1})
        http_rq = self._oauth_request(refresh_expires_in) if has_oauth_user else SimpleNamespace(scope={})

        with patch('keboola_mcp_server.mcp.get_http_request_or_none', return_value=http_rq):
            out = await SessionExpiryNoticeMiddleware(warning_days).on_call_tool(
                MagicMock(), AsyncMock(return_value=result)
            )

        assert out.structured_content == {'a': 1}
        assert out.content[0].text == 'tool output'
        if notice:
            assert len(out.content) == 2
            ends_at = http_rq.scope['user'].access_token.kbc_refresh_expires_at
            assert f'ends on {ends_at.date().isoformat()} ' in out.content[1].text
            assert 'Reconnect the Keboola connector' in out.content[1].text
        else:
            assert len(out.content) == 1

    def test_the_warning_window_must_not_be_negative(self) -> None:
        with pytest.raises(ValueError, match='must not be negative'):
            SessionExpiryNoticeMiddleware(-1)


class TestServerStateStorageTokenResolver:
    """`ServerState.storage_token_resolver` -- PSGO-280 (P1): a fanned-out multi-project call, and
    every request after it, must reuse one pooled resolver/connection per stack URL rather than
    handshaking TLS on every single resolve."""

    def test_returns_none_when_not_deployed(self, monkeypatch) -> None:
        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        server_state = ServerState(config=Config(), runtime_info=ServerRuntimeInfo(transport='stdio'))

        assert server_state.storage_token_resolver('https://connection.keboola.com') is None

    def test_returns_none_without_a_storage_api_url(self, monkeypatch) -> None:
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        server_state = ServerState(config=Config(), runtime_info=ServerRuntimeInfo(transport='http'))

        assert server_state.storage_token_resolver(None) is None

    def test_memoizes_one_resolver_per_stack_url(self, monkeypatch) -> None:
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        server_state = ServerState(config=Config(), runtime_info=ServerRuntimeInfo(transport='http'))

        a1 = server_state.storage_token_resolver('https://connection.keboola.com')
        a2 = server_state.storage_token_resolver('https://connection.keboola.com')
        b = server_state.storage_token_resolver('https://connection.other.keboola.com')

        assert a1 is a2
        assert a1 is not b

    @pytest.mark.asyncio
    async def test_aclose_closes_every_held_resolver(self, monkeypatch, mocker) -> None:
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        server_state = ServerState(config=Config(), runtime_info=ServerRuntimeInfo(transport='http'))
        resolver = server_state.storage_token_resolver('https://connection.keboola.com')
        mocker.patch.object(resolver, 'aclose', mocker.AsyncMock())

        await server_state.aclose()

        resolver.aclose.assert_awaited_once()
        assert server_state.storage_token_resolver('https://connection.keboola.com') is not resolver


class TestSessionStateMiddleware:
    def test_apply_request_config_never_logs_header_values(self, mocker) -> None:
        # Authorization (a live programmatic bearer token) and X-Storage-Api-Token must never
        # appear in the debug log this method emits -- only header names, never values.
        log_debug = mocker.patch('keboola_mcp_server.mcp.LOG.debug')
        config = Config(storage_api_url='https://connection.keboola.com')
        http_rq = MagicMock(spec=Request)
        http_rq.headers = {'Authorization': 'Bearer kbc_at_super_secret', 'X-Storage-Api-Token': 'legacy-secret'}
        http_rq.scope = {}

        SessionStateMiddleware.apply_request_config(http_rq, config, own_stack_storage_api_url=None)

        logged = ' '.join(str(call) for call in log_debug.call_args_list)
        assert 'kbc_at_super_secret' not in logged
        assert 'legacy-secret' not in logged

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('method', 'expected_branch_id', 'expected_listed_branch_id'),
        [
            ('tools/list', None, '999'),
            ('resources/list', None, None),
            ('prompts/list', None, None),
            ('tools/call', '999', None),
            ('resources/read', '999', None),
        ],
        ids=['tools_list', 'resources_list', 'prompts_list', 'tools_call', 'resources_read'],
    )
    async def test_on_request_branch_handling(
        self, method: str, expected_branch_id: str | None, expected_listed_branch_id: str | None
    ):
        config = Config(
            storage_api_url='https://connection.test.keboola.com',
            storage_token='test-token',
            branch_id='999',
        )
        runtime_info = ServerRuntimeInfo(transport='stdio')
        server_state = ServerState(config=config, runtime_info=runtime_info)

        # Use a non-MagicMock session so the middleware enters the branch-handling code path
        session = SimpleNamespace(state={})

        # ctx must pass isinstance(ctx, Context) check, so we use MagicMock(spec=Context).
        # However ctx.session must NOT be a MagicMock (line 146 guard), so we override it.
        ctx = MagicMock(spec=Context)
        ctx.session = session
        ctx.request_context.lifespan_context = server_state

        context = SimpleNamespace(message=SimpleNamespace(), method=method, fastmcp_context=ctx)
        expected_result = object()

        async def call_next(_):
            return expected_result

        captured_configs: list[Config] = []
        captured_own_stack_urls: list[str | None] = []

        async def fake_create_session_state(
            cfg, _runtime_info, readonly=None, *, own_stack_storage_api_url, token_resolver=None
        ):
            captured_configs.append(cfg)
            captured_own_stack_urls.append(own_stack_storage_api_url)
            return {'fake': 'state'}

        middleware = SessionStateMiddleware()

        with (
            patch.object(middleware, 'create_session_state', side_effect=fake_create_session_state),
            patch('keboola_mcp_server.mcp.get_http_request_or_none', return_value=None),
        ):
            result = await middleware.on_request(context, call_next)

        assert result is expected_result
        assert len(captured_configs) == 1
        assert captured_configs[0].branch_id == expected_branch_id
        assert session.state.get(LISTED_BRANCH_ID) == expected_listed_branch_id
        # The session's client is told which stack is the server's own one, so that it can decide
        # whether the Kubernetes step-up header may be sent.
        assert captured_own_stack_urls == ['https://connection.test.keboola.com']

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('method', 'expect_resolver'),
        [
            ('tools/list', False),
            ('resources/list', False),
            ('prompts/list', False),
            ('tools/call', True),
        ],
        ids=['tools_list', 'resources_list', 'prompts_list', 'tools_call'],
    )
    async def test_on_request_gates_token_resolver_by_is_list(
        self, monkeypatch, method: str, expect_resolver: bool
    ) -> None:
        # PSGO-280 (P1): capability-discovery requests (/list) must add no Connection auth
        # round-trips (see the is_list comment in on_request) -- no resolver means no auth-bridge
        # exchange when KeboolaClient.create later builds the client.
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        config = Config(storage_api_url='https://connection.test.keboola.com', storage_token='kbc_at_abc')
        runtime_info = ServerRuntimeInfo(transport='stdio')
        server_state = ServerState(config=config, runtime_info=runtime_info)

        session = SimpleNamespace(state={})
        ctx = MagicMock(spec=Context)
        ctx.session = session
        ctx.request_context.lifespan_context = server_state

        context = SimpleNamespace(message=SimpleNamespace(), method=method, fastmcp_context=ctx)

        async def call_next(_):
            return object()

        captured_resolvers: list[StorageTokenResolver | None] = []

        async def fake_create_session_state(
            cfg, _runtime_info, readonly=None, *, own_stack_storage_api_url, token_resolver=None
        ):
            captured_resolvers.append(token_resolver)
            return {'fake': 'state'}

        middleware = SessionStateMiddleware()

        with (
            patch.object(middleware, 'create_session_state', side_effect=fake_create_session_state),
            patch('keboola_mcp_server.mcp.get_http_request_or_none', return_value=None),
        ):
            await middleware.on_request(context, call_next)

        assert len(captured_resolvers) == 1
        if expect_resolver:
            assert isinstance(captured_resolvers[0], StorageTokenResolver)
        else:
            assert captured_resolvers[0] is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('scope', 'expected_readonly'),
        [
            (None, None),
            (SessionScope(project_ids=[18], read_only=False, confirmed=True), None),
            (SessionScope(project_ids=[18], read_only=True, confirmed=True), True),
        ],
        ids=['no_scope', 'writable_scope', 'readonly_scope'],
    )
    async def test_on_request_threads_scope_read_only_into_session_state(self, scope, expected_readonly) -> None:
        # Security hardening RFC increment: a read-only confirmed scope must be enforced on the
        # base session client too, not just relied on via the (possibly-absent) scoped_token.
        config = Config(storage_api_url='https://connection.test.keboola.com', storage_token='kbc_at_x')
        server_state = ServerState(config=config, runtime_info=ServerRuntimeInfo(transport='stdio'))
        session = SimpleNamespace(state={})
        ctx = MagicMock(spec=Context)
        ctx.session = session
        ctx.request_context.lifespan_context = server_state

        args = {}
        if scope is not None:
            args[SCOPE_TOKEN_ARG] = scope.to_token(resolve_scope_key(config))
        context = SimpleNamespace(message=SimpleNamespace(arguments=args), method='tools/call', fastmcp_context=ctx)

        captured_readonly = []

        async def fake_create_session_state(
            cfg, _runtime_info, readonly=None, *, own_stack_storage_api_url, token_resolver=None
        ):
            captured_readonly.append(readonly)
            return {}

        async def call_next(_):
            return 'ok'

        middleware = SessionStateMiddleware()
        with (
            patch.object(middleware, 'create_session_state', side_effect=fake_create_session_state),
            patch('keboola_mcp_server.mcp.get_http_request_or_none', return_value=None),
        ):
            await middleware.on_request(context, call_next)

        assert captured_readonly == [expected_readonly]

    @pytest.mark.parametrize(
        ('server_storage_api_url', 'headers', 'expected_storage_api_url'),
        [
            # No Storage API URL in the headers: the server's own stack is used.
            (
                'https://connection.keboola.com',
                {'X-Storage-Api-Token': 'header-token'},
                'https://connection.keboola.com',
            ),
            # The expected case: the caller asks for the very stack this server runs on.
            (
                'https://connection.keboola.com',
                {'X-Storage-Api-Url': 'https://connection.keboola.com', 'X-Branch-Id': '123'},
                'https://connection.keboola.com',
            ),
            # The same stack spelled with the scheme's default port is honoured as our own.
            (
                'https://connection.keboola.com:443',
                {'X-Storage-Api-Url': 'https://connection.keboola.com', 'X-Branch-Id': '123'},
                'https://connection.keboola.com',
            ),
            # Another Keboola stack is not honoured ...
            (
                'https://connection.keboola.com',
                {'X-Storage-Api-Url': 'https://connection.north-europe.azure.keboola.com', 'X-Branch-Id': '123'},
                'https://connection.keboola.com',
            ),
            # ... and neither are hosts that only look like this server's stack.
            (
                'https://connection.keboola.com',
                {'X-Storage-Api-Url': 'https://connection.keboola.com.attacker.example'},
                'https://connection.keboola.com',
            ),
            (
                'https://connection.keboola.com',
                {'X-Storage-Api-Url': 'https://connection.attacker.example'},
                'https://connection.keboola.com',
            ),
            (
                'https://connection.keboola.com',
                {'X-Storage-Api-Url': 'https://connection.keboola.com@attacker.example'},
                'https://connection.keboola.com',
            ),
            # A server with no stack of its own (locally run, stdio) keeps taking the URL
            # from the request, which is the only source it has.
            (
                None,
                {'X-Storage-Api-Url': 'https://connection.north-europe.azure.keboola.com'},
                'https://connection.north-europe.azure.keboola.com',
            ),
        ],
        ids=[
            'no_url_in_headers',
            'own_stack',
            'own_stack_default_port',
            'other_stack',
            'lookalike_suffix',
            'foreign_domain',
            'user_info',
            'no_own_stack',
        ],
    )
    def test_apply_request_config_pins_storage_api_url(
        self,
        server_storage_api_url: str | None,
        headers: dict[str, str],
        expected_storage_api_url: str,
    ):
        """A request may not steer the server to a Keboola stack other than its own."""
        config = Config(storage_api_url=server_storage_api_url, storage_token='server-token')
        http_rq = MagicMock(spec=Request)
        http_rq.headers = headers
        http_rq.scope = {}

        applied = SessionStateMiddleware.apply_request_config(
            http_rq, config, own_stack_storage_api_url=server_storage_api_url
        )

        assert applied.storage_api_url == expected_storage_api_url
        # Only the Storage API URL is pinned; the other per-request headers keep working.
        assert applied.storage_token == headers.get('X-Storage-Api-Token', 'server-token')
        assert applied.branch_id == headers.get('X-Branch-Id')

    @pytest.mark.parametrize(
        ('headers', 'expected_storage_token'),
        [
            # A programmatic bearer token arrives only via Authorization -- no Storage-token
            # header/alias reaches it, so apply_request_config must read it directly.
            ({'Authorization': 'Bearer kbc_at_abc'}, 'kbc_at_abc'),
            ({'Authorization': 'Bearer kbc_pat_abc'}, 'kbc_pat_abc'),
            # Case-insensitive "bearer" scheme, matching is_programmatic_token/strip_bearer.
            ({'Authorization': 'bearer kbc_at_abc'}, 'kbc_at_abc'),
            # An explicit Storage-token header always wins; Authorization is never consulted.
            ({'Authorization': 'Bearer kbc_at_abc', 'X-Storage-Api-Token': 'legacy-token'}, 'legacy-token'),
            # A non-programmatic Authorization value must never be forwarded as a Storage token.
            ({'Authorization': 'Bearer some-other-oauth-token'}, None),
            ({}, None),
        ],
        ids=[
            'bearer_access_token',
            'bearer_pat',
            'lowercase_bearer_scheme',
            'explicit_storage_token_wins',
            'non_programmatic_bearer_ignored',
            'no_authorization_header',
        ],
    )
    def test_apply_request_config_reads_programmatic_token_from_authorization_header(
        self, headers: dict[str, str], expected_storage_token: str | None
    ) -> None:
        config = Config(storage_api_url='https://connection.keboola.com')
        http_rq = MagicMock(spec=Request)
        http_rq.headers = headers
        http_rq.scope = {}

        applied = SessionStateMiddleware.apply_request_config(http_rq, config, own_stack_storage_api_url=None)

        assert applied.storage_token == expected_storage_token

    @pytest.mark.parametrize(
        ('server_kwargs', 'headers', 'expected_workspace_id', 'expected_workspace_schema', 'expect_warning'),
        [
            # server pinned by id: header asking for a different id/schema is ignored outright.
            ({'workspace_id': '111'}, {'X-Workspace-Id': '222'}, '111', None, True),
            ({'workspace_id': '111'}, {'X-Workspace-Schema': 'OTHER'}, '111', None, True),
            ({'workspace_id': '111'}, {'X-Workspace-Id': '111'}, '111', None, False),
            ({'workspace_id': '111'}, {}, '111', None, False),
            # server pinned by schema: same treatment, checked/restored together with `workspace_id`
            # rather than per-field -- a schema-pinned server is a single-project deployment that
            # doesn't receive per-request X-Workspace-Id headers in the first place, so an id header
            # here is also dropped (the one previously-uncovered cell from the mcp.py:320 thread).
            ({'workspace_schema': 'SERVER_SCHEMA'}, {'X-Workspace-Schema': 'OTHER'}, None, 'SERVER_SCHEMA', True),
            ({'workspace_schema': 'SERVER_SCHEMA'}, {'X-Workspace-Id': '222'}, None, 'SERVER_SCHEMA', True),
            # an empty schema header is the multi-user opt-out (README), not an override -- it
            # must not restore the server's schema pin.
            ({'workspace_schema': 'SERVER_SCHEMA'}, {'X-Workspace-Schema': ''}, None, '', False),
            # no server-side pin (the shared multi-tenant / AJDA-3052 Data App flow): the header
            # is the only source, so it keeps working.
            ({}, {'X-Workspace-Id': '222'}, '222', None, False),
        ],
        ids=[
            'id_overridden',
            'id_overridden_by_schema_header',
            'id_unchanged',
            'id_no_header',
            'schema_overridden',
            'schema_pin_also_drops_id_header',
            'empty_schema_header_is_opt_out_not_override',
            'no_server_pin',
        ],
    )
    def test_apply_request_config_pins_workspace(
        self,
        caplog: pytest.LogCaptureFixture,
        server_kwargs: dict[str, str],
        headers: dict[str, str],
        expected_workspace_id: str | None,
        expected_workspace_schema: str | None,
        expect_warning: bool,
    ):
        """A workspace pin configured on the server must be authoritative over a request header
        -- mirroring the Storage API URL check above -- but a server with no pin of its own must
        keep taking it from the request (AI-3669 review, workspace.py:836 thread). `workspace_id`
        and `workspace_schema` are checked/restored together, not per-field: the same
        silent-override risk applies to either kind of server pin (AI-3669 review, mcp.py:320
        thread)."""
        config = Config(storage_token='server-token', **server_kwargs)
        http_rq = MagicMock(spec=Request)
        http_rq.headers = headers
        http_rq.scope = {}

        with caplog.at_level('WARNING'):
            applied = SessionStateMiddleware.apply_request_config(http_rq, config, own_stack_storage_api_url=None)

        assert applied.workspace_id == expected_workspace_id
        assert applied.workspace_schema == expected_workspace_schema
        warned = any('is pinned' in r.message for r in caplog.records)
        assert warned is expect_warning

    @pytest.mark.parametrize(
        ('server_kwargs', 'headers', 'expected_workspace_id', 'error'),
        [
            ({}, [('X-Workspace-Scope', 'strict'), ('X-Workspace-Id', '222')], '222', None),
            ({'workspace_id': '111'}, [('X-Workspace-Scope', 'strict')], '111', None),
            # An empty header does not loosen a strict server.
            ({'workspace_scope': 'strict'}, [('X-Workspace-Scope', ''), ('X-Workspace-Id', '222')], '222', None),
            # Without a pin the session would fall back to the MCP-managed workspace.
            ({}, [('X-Workspace-Scope', 'strict')], None, 'requires a workspace pin'),
            ({'workspace_scope': 'strict'}, [], None, 'requires a workspace pin'),
            # The pin set by a broker in front of this server must not be overridden by another spelling or a
            # repeated header the caller adds (`KBC_` wins over `X-`, and a repeated header's last value wins).
            (
                {},
                [('X-Workspace-Scope', 'strict'), ('X-Workspace-Id', '222'), ('KBC-Workspace-Id', '999')],
                None,
                'more than one header',
            ),
            (
                {},
                [('X-Workspace-Scope', 'strict'), ('X-Workspace-Id', '222'), ('x-workspace-id', '999')],
                None,
                'more than one header',
            ),
            # A second, empty scope header must not erase the broker's `strict` (the last value of a repeated
            # header wins, and an empty one counts as absent).
            (
                {},
                [('X-Workspace-Scope', 'strict'), ('X-Workspace-Scope', ''), ('X-Workspace-Id', '222')],
                None,
                'more than one sets it',
            ),
            (
                {},
                [('X-Workspace-Scope', 'strict'), ('KBC-Workspace-Scope', ''), ('X-Workspace-Id', '222')],
                None,
                'more than one sets it',
            ),
        ],
        ids=[
            'header_scope_and_pin',
            'server_pin',
            'server_scope',
            'no_pin',
            'server_scope_no_pin',
            'pin_in_two_spellings',
            'repeated_pin_header',
            'repeated_empty_scope_header',
            'scope_in_two_spellings',
        ],
    )
    def test_apply_request_config_strict_workspace_scope(
        self,
        server_kwargs: dict[str, str],
        headers: list[tuple[str, str]],
        expected_workspace_id: str | None,
        error: str | None,
    ):
        config = Config(storage_token='server-token', **server_kwargs)
        http_rq = MagicMock(spec=Request)
        http_rq.headers = Headers(raw=[(k.lower().encode(), v.encode()) for k, v in headers])
        http_rq.scope = {}

        if error:
            with pytest.raises(WorkspaceScopeError, match=error):
                SessionStateMiddleware.apply_request_config(http_rq, config, own_stack_storage_api_url=None)
        else:
            applied = SessionStateMiddleware.apply_request_config(http_rq, config, own_stack_storage_api_url=None)
            assert applied.is_strict_workspace_scope
            assert applied.workspace_id == expected_workspace_id

    def test_apply_request_config_injects_exchanged_session_token(self):
        from mcp.server.auth.middleware.bearer_auth import AuthenticatedUser
        from starlette.requests import Request

        from keboola_mcp_server.clients.auth_bridge import is_programmatic_token
        from keboola_mcp_server.oauth import ProxyAccessToken

        access_token = ProxyAccessToken(
            token='mcp_proxy',
            client_id='claude.ai',
            scopes=['claudai', 'projectless'],
            expires_at=int(time.time() + 3600),
            kbc_access_token='kbc_at_exchanged',
            session_id='session-1',
        )
        http_rq = Request({'type': 'http', 'headers': [], 'user': AuthenticatedUser(access_token)})
        config = Config(storage_api_url='https://connection.test.keboola.com')

        out_config = SessionStateMiddleware.apply_request_config(http_rq, config, own_stack_storage_api_url=None)

        assert out_config.storage_token == 'kbc_at_exchanged'
        assert is_programmatic_token(out_config.storage_token)

    @pytest.mark.asyncio
    async def test_on_request_persists_remint_of_expiring_oauth_scoped_token(self, monkeypatch) -> None:
        # End-to-end regression for the bug this fixes: a deployed OAuth session's scoped_token
        # expiring mid-conversation silently 401ed every fanned-out call thereafter, since nothing
        # ever refreshed it. on_request must re-mint it (via _resolve_local_tokens) and persist the
        # refresh to the OAuth session row so it's fixed for the rest of the session, not just once.
        from datetime import datetime, timezone

        from mcp.server.auth.middleware.bearer_auth import AuthenticatedUser
        from starlette.requests import Request

        from keboola_mcp_server.oauth import ProxyAccessToken

        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        access_token = ProxyAccessToken(
            token='mcp_proxy',
            client_id='claude.ai',
            scopes=['claudai', 'projectless'],
            expires_at=int(time.time() + 3600),
            kbc_access_token='kbc_at_fresh_oauth',
            session_id='session-1',
            scope_project_ids=[18, 83],
            scope_confirmed=True,
            scope_scoped_token='kbc_at_stale',
            scope_scoped_expires_at=datetime.fromtimestamp(time.time() - 1, tz=timezone.utc),
        )
        http_rq = Request({'type': 'http', 'headers': [], 'user': AuthenticatedUser(access_token)})

        session_store = AsyncMock()
        config = Config(storage_api_url='https://connection.test.keboola.com')
        server_state = ServerState(
            config=config,
            runtime_info=ServerRuntimeInfo(transport='http-compat/streamable-http'),
            session_store=session_store,
        )
        session = SimpleNamespace(state={})
        ctx = MagicMock(spec=Context)
        ctx.session = session
        ctx.request_context.lifespan_context = server_state
        context = SimpleNamespace(message=SimpleNamespace(arguments={}), method='tools/call', fastmcp_context=ctx)

        minted = SimpleNamespace(access_token='kbc_at_reminted', expires_at=time.time() + 3600)

        async def call_next(_):
            return 'ok'

        with (
            patch('keboola_mcp_server.mcp.get_http_request_or_none', return_value=http_rq),
            patch('keboola_mcp_server.mcp.exchange_scoped_token', AsyncMock(return_value=minted)),
            patch.object(SessionStateMiddleware, 'create_session_state', AsyncMock(return_value={})),
        ):
            result = await SessionStateMiddleware().on_request(context, call_next)

        assert result == 'ok'
        session_store.update_scoped_token.assert_awaited_once()
        call = session_store.update_scoped_token.await_args
        assert call.args == ('session-1',)
        assert call.kwargs['project_ids'] == [18, 83]
        assert call.kwargs['scoped_token'] == 'kbc_at_reminted'
        assert call.kwargs['scoped_expires_at'] == datetime.fromtimestamp(minted.expires_at, tz=timezone.utc)

    @pytest.mark.asyncio
    async def test_on_request_applies_persisted_kai_scope(self, monkeypatch) -> None:
        # A deployed, non-OAuth, programmatic-token session (Kai) with no scope_token argument and
        # nothing kept for the conversation must fall back to the kai_scope_store, not auto-lease default.
        from starlette.requests import Request

        from keboola_mcp_server.auth_login import Introspection, ProjectAccess
        from keboola_mcp_server.session_store.kai_scope import KaiScope

        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        http_rq = Request({'type': 'http', 'headers': [(b'x-conversation-id', b'conv-1')], 'user': None})

        kai_scope_store = AsyncMock()
        kai_scope_store.get.return_value = KaiScope(project_ids=[18], read_only=False, confirmed=True)
        config = Config(storage_api_url='https://connection.test.keboola.com', storage_token='kbc_at_kai')
        server_state = ServerState(
            config=config,
            runtime_info=ServerRuntimeInfo(transport='http-compat/streamable-http'),
            kai_scope_store=kai_scope_store,
        )
        session = SimpleNamespace(state={})
        ctx = MagicMock(spec=Context)
        ctx.session = session
        ctx.request_context.lifespan_context = server_state
        context = SimpleNamespace(message=SimpleNamespace(arguments={}), method='tools/call', fastmcp_context=ctx)

        captured_scopes = []

        async def fake_create_session_state(
            cfg, _runtime_info, readonly=None, *, own_stack_storage_api_url, token_resolver=None
        ):
            return {}

        async def call_next(_):
            captured_scopes.append(ctx.session.state.get(SCOPE_KEY))
            return 'ok'

        with (
            patch('keboola_mcp_server.mcp.get_http_request_or_none', return_value=http_rq),
            patch.object(SessionStateMiddleware, 'create_session_state', side_effect=fake_create_session_state),
            patch(
                'keboola_mcp_server.mcp.introspect_token',
                AsyncMock(
                    return_value=Introspection(
                        user_id=42, user_email=None, user_name=None, projects=[ProjectAccess(id=18)]
                    )
                ),
            ),
        ):
            result = await SessionStateMiddleware().on_request(context, call_next)

        assert result == 'ok'
        kai_scope_store.get.assert_awaited_once_with('conv-1', 42)
        assert captured_scopes == [SessionScope(project_ids=[18], read_only=False, confirmed=True)]


def _with_session_store(monkeypatch: pytest.MonkeyPatch) -> None:
    """A server with somewhere to keep a provisioned project's credentials, as a deployed one with OAuth has; without
    it `create_project` refuses before reaching the provisioning endpoint."""
    monkeypatch.setattr(
        'keboola_mcp_server.server.ServerState',
        lambda **kwargs: ServerState(**{**kwargs, 'session_store': AsyncMock()}),
    )


class TestUnreadableKaiScope:
    """A Kai conversation whose scope cannot be read back runs no tool but the scope-recovery ones."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('tool', 'refused'),
        [
            ('update_descriptions', True),
            ('get_buckets', True),
            ('create_project', True),
            ('get_accessible_projects', False),
        ],
    )
    @pytest.mark.parametrize('failure', ['lookup_fails', 'project_lost'])
    async def test_tool_call(self, monkeypatch, tmp_path, tool: str, refused: bool, failure: str) -> None:
        from fastmcp import Client

        from keboola_mcp_server.server import create_server
        from keboola_mcp_server.session_store.kai_scope import KaiScope

        token_file = tmp_path / 'token'
        token_file.write_text('sa-jwt')
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', str(token_file))
        store = AsyncMock()
        store.get.return_value = KaiScope(project_ids=[18], read_only=True, confirmed=True)
        if failure == 'lookup_fails':
            store.get.side_effect = RuntimeError('database is down')
        monkeypatch.setattr('keboola_mcp_server.server.PostgresKaiScopeStore', lambda *_: store)
        introspection = TestReadPersistedKaiScope._introspection([99])
        monkeypatch.setattr('keboola_mcp_server.mcp.introspect_token', AsyncMock(return_value=introspection))
        monkeypatch.setattr('keboola_mcp_server.tools.project.introspect_token', AsyncMock(return_value=introspection))
        provision = AsyncMock(side_effect=RuntimeError('provisioning reached'))
        monkeypatch.setattr('keboola_mcp_server.tools.project.provision_agent_project', provision)
        _with_session_store(monkeypatch)
        sent = []

        async def _handle(_transport, request):
            sent.append(request)
            if request.url.path.endswith('/tokens/verify'):
                return httpx.Response(200, json={'owner': {'id': 18}, 'admin': {'role': 'admin'}})
            if request.url.path.endswith('/resolve-storage-token'):
                return httpx.Response(200, json={'storageToken': 'legacy'})
            return httpx.Response(200, json=[] if request.method == 'GET' else {})

        monkeypatch.setattr(httpx.AsyncHTTPTransport, 'handle_async_request', _handle)
        server = create_server(
            Config(
                storage_api_url='https://connection.test.keboola.com',
                storage_token='kbc_at_kai',
                project_id='18',
                conversation_id='conv-1',
                postgres_dsn='postgresql://unused',
                scope_enforcement='true',
            ),
            runtime_info=ServerRuntimeInfo(transport='stdio'),
        )
        arguments = (
            {'updates': [{'item_id': 'in.c-bucket', 'description': 'x'}]} if tool == 'update_descriptions' else {}
        )

        async with Client(server) as mcp_client:
            result = await mcp_client.call_tool_mcp(tool, arguments)

        assert ('could not be read' in result.content[0].text) is refused
        provision.assert_not_awaited()
        if refused:
            assert result.isError
            # Building the session exchanges tokens; nothing of the tool itself reaches a service.
            assert not [r for r in sent if '/metadata' in r.url.path or r.url.path.endswith('/buckets')]


class TestKaiConversationScope:
    """What a deployed Kai conversation may run, by its stored scope, its token and a resent scope_token."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('token', 'introspection', 'person', 'stored_read_only', 'sent_token', 'write_refusal', 'read_runs'),
        [
            # A stored read-only scope wins over an older writable scope_token.
            ('kbc_at_kai', 200, True, True, True, 'scoped read-only', True),
            ('kbc_at_kai', 200, True, 'broken', True, 'could not be read', False),
            ('kbc_at_kai', 200, True, None, True, None, True),
            # A personal access token, which introspection refuses.
            ('kbc_pat_kai', 403, True, None, False, None, True),
            ('kbc_pat_kai', 403, True, True, False, 'scoped read-only', True),
            ('kbc_pat_kai', 403, False, None, False, 'personal access token', True),
            ('kbc_pat_kai', 403, False, None, True, 'personal access token', True),
            ('kbc_pat_kai', 403, True, 'broken', False, 'could not be read', False),
            # Anything else that fails stays unreadable; an expired token is named.
            ('kbc_at_kai', 403, True, None, False, 'could not be read', False),
            ('kbc_at_kai', 401, True, None, False, 'session has expired', False),
        ],
    )
    @pytest.mark.parametrize('enforcement', ['true', None], ids=['enforced', 'nothing_set'])
    async def test_tool_calls(
        self,
        monkeypatch,
        tmp_path,
        token: str,
        introspection: int,
        person: bool,
        stored_read_only: bool | str | None,
        sent_token: bool,
        write_refusal: str | None,
        read_runs: bool,
        enforcement: str | None,
    ) -> None:
        from fastmcp import Client

        from keboola_mcp_server.server import create_server
        from keboola_mcp_server.session_store.kai_scope import KaiScope

        token_file = tmp_path / 'token'
        token_file.write_text('sa-jwt')
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', str(token_file))
        store = AsyncMock()
        store.get.return_value = None
        if stored_read_only == 'broken':
            store.get.side_effect = RuntimeError('database is down')
        elif stored_read_only is not None:
            store.get.return_value = KaiScope(project_ids=[18], read_only=stored_read_only, confirmed=True)
        monkeypatch.setattr('keboola_mcp_server.server.PostgresKaiScopeStore', lambda *_: store)

        async def _introspect(*_, **__):
            if introspection != 200:
                request = httpx.Request('GET', 'https://connection.test.keboola.com')
                httpx.Response(introspection, request=request).raise_for_status()
            return TestReadPersistedKaiScope._introspection([18])

        monkeypatch.setattr('keboola_mcp_server.mcp.introspect_token', _introspect)
        provision = AsyncMock(side_effect=RuntimeError('provisioning reached'))
        monkeypatch.setattr('keboola_mcp_server.tools.project.provision_agent_project', provision)
        _with_session_store(monkeypatch)
        sent = []

        async def _handle(_transport, request):
            sent.append(request)
            if request.url.path.endswith('/tokens/verify'):
                body = {'owner': {'id': 18}, 'admin': {'role': 'admin'}}
                if person:
                    body['callingCredential'] = {'kind': 'pat', 'person': {'id': 42}}
                return httpx.Response(200, json=body)
            if request.url.path.endswith('/resolve-storage-token'):
                return httpx.Response(200, json={'storageToken': 'legacy'})
            return httpx.Response(200, json=[] if request.method == 'GET' else {})

        monkeypatch.setattr(httpx.AsyncHTTPTransport, 'handle_async_request', _handle)
        config = Config(
            storage_api_url='https://connection.test.keboola.com',
            storage_token=token,
            project_id='18',
            conversation_id='conv-1',
            postgres_dsn='postgresql://unused',
            scope_enforcement=enforcement,
        )
        server = create_server(config, runtime_info=ServerRuntimeInfo(transport='stdio'))
        extra = {}
        if sent_token:
            older = SessionScope(project_ids=[18], read_only=False, confirmed=True)
            extra = {'scope_token': older.to_token(resolve_scope_key(config), aad=resolve_scope_binding_aad(token))}

        async with Client(server) as mcp_client:
            write = await mcp_client.call_tool_mcp(
                'update_descriptions', {'updates': [{'item_id': 'in.c-bucket', 'description': 'x'}], **extra}
            )
            sent_by_write = [r for r in sent if '/metadata' in r.url.path]
            read = await mcp_client.call_tool_mcp('get_buckets', dict(extra))
            created = await mcp_client.call_tool_mcp('create_project', dict(extra))

        # With nothing set, a stored scope holds nothing back: each of these calls runs.
        if enforcement is None:
            write_refusal, read_runs = None, True

        # `create_project` is a write: refused wherever the other write is.
        assert provision.await_count == (1 if write_refusal is None else 0), created.content[0].text
        if write_refusal:
            assert created.isError
            assert write_refusal in created.content[0].text
        assert bool(sent_by_write) is (write_refusal is None), write.content[0].text
        if write_refusal:
            assert write.isError
            assert write_refusal in write.content[0].text
        assert (not read.isError) is read_runs, read.content[0].text
        if enforcement and stored_read_only not in (None, 'broken'):
            store.get.assert_awaited_with('conv-1', 42)


class TestReadPersistedKaiScope:
    """Kai session-scope persistence (pat_token_support/RFC.md, increment 6):
    SessionStateMiddleware._read_persisted_kai_scope."""

    @staticmethod
    def _introspection(project_ids: list[int], user_id: int | None = 42):
        from keboola_mcp_server.auth_login import Introspection, ProjectAccess

        return Introspection(
            user_id=user_id,
            user_email='kai@keboola.com',
            user_name='Kai',
            projects=[ProjectAccess(id=pid) for pid in project_ids],
        )

    @pytest.mark.asyncio
    async def test_returns_stored_scope_when_still_reachable(self) -> None:
        from keboola_mcp_server.session_store.kai_scope import KaiScope

        config = Config(storage_api_url='https://connection.test.keboola.com', storage_token='kbc_at_x')
        config = dataclasses.replace(config, conversation_id='conv-1')
        store = AsyncMock()
        store.get.return_value = KaiScope(project_ids=[18], read_only=False, confirmed=True)

        with patch(
            'keboola_mcp_server.mcp.introspect_token',
            AsyncMock(return_value=self._introspection([18, 83])),
        ):
            scope = await SessionStateMiddleware._read_persisted_kai_scope(config, store)

        assert scope is not None
        assert scope.project_ids == [18]
        assert scope.confirmed is True
        store.get.assert_awaited_once_with('conv-1', 42)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('enforced', [True, False], ids=['enforced', 'nothing_set'])
    async def test_database_outage_is_unreadable(self, enforced: bool) -> None:
        # A Postgres outage must not read as "no scope": the conversation may hold a read-only one.
        from keboola_mcp_server.session_store import DatabaseUnavailableError

        config = Config(storage_api_url='https://connection.test.keboola.com', storage_token='kbc_at_x')
        config = dataclasses.replace(config, conversation_id='conv-1')
        store = AsyncMock()
        store.get.side_effect = DatabaseUnavailableError('Postgres is unavailable (OSError).')

        with patch(
            'keboola_mcp_server.mcp.introspect_token',
            AsyncMock(return_value=self._introspection([18, 83])),
        ):
            if enforced:
                with pytest.raises(KaiScopeUnreadable):
                    await SessionStateMiddleware._read_persisted_kai_scope(config, store, enforced=True)
            else:
                assert await SessionStateMiddleware._read_persisted_kai_scope(config, store) is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize('enforced', [True, False], ids=['enforced', 'nothing_set'])
    async def test_keeps_scope_when_a_project_is_no_longer_reachable(self, enforced: bool) -> None:
        from keboola_mcp_server.session_store.kai_scope import KaiScope

        config = Config(storage_api_url='https://connection.test.keboola.com', storage_token='kbc_at_x')
        config = dataclasses.replace(config, conversation_id='conv-1')
        store = AsyncMock()
        store.get.return_value = KaiScope(project_ids=[18, 83], read_only=False, confirmed=True)

        introspection = AsyncMock(return_value=self._introspection([18]))  # 83 dropped out
        with patch('keboola_mcp_server.mcp.introspect_token', introspection):
            if enforced:
                with pytest.raises(KaiScopeUnreadable):
                    await SessionStateMiddleware._read_persisted_kai_scope(config, store, enforced=True)
                store.drop.assert_not_awaited()
            else:
                assert await SessionStateMiddleware._read_persisted_kai_scope(config, store) is None
                store.drop.assert_awaited_once_with('conv-1', 42)

    @pytest.mark.asyncio
    async def test_added_projects_do_not_invalidate_the_stored_scope(self) -> None:
        from keboola_mcp_server.session_store.kai_scope import KaiScope

        config = Config(storage_api_url='https://connection.test.keboola.com', storage_token='kbc_at_x')
        config = dataclasses.replace(config, conversation_id='conv-1')
        store = AsyncMock()
        store.get.return_value = KaiScope(project_ids=[18], read_only=False, confirmed=True)

        with patch(
            'keboola_mcp_server.mcp.introspect_token',
            AsyncMock(return_value=self._introspection([18, 999])),  # gained access to 999
        ):
            scope = await SessionStateMiddleware._read_persisted_kai_scope(config, store)

        assert scope is not None
        assert scope.project_ids == [18]

    @pytest.mark.asyncio
    async def test_no_stored_row_returns_none(self) -> None:
        config = Config(storage_api_url='https://connection.test.keboola.com', storage_token='kbc_at_x')
        config = dataclasses.replace(config, conversation_id='conv-1')
        store = AsyncMock()
        store.get.return_value = None

        with patch(
            'keboola_mcp_server.mcp.introspect_token',
            AsyncMock(return_value=self._introspection([18])),
        ):
            scope = await SessionStateMiddleware._read_persisted_kai_scope(config, store)

        assert scope is None

    @pytest.mark.asyncio
    async def test_unresolvable_user_id_returns_none_without_lookup(self) -> None:
        config = Config(storage_api_url='https://connection.test.keboola.com', storage_token='kbc_at_x')
        config = dataclasses.replace(config, conversation_id='conv-1')
        store = AsyncMock()

        with patch(
            'keboola_mcp_server.mcp.introspect_token',
            AsyncMock(return_value=self._introspection([18], user_id=None)),
        ):
            scope = await SessionStateMiddleware._read_persisted_kai_scope(config, store)

        assert scope is None
        store.get.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize('enforced', [True, False], ids=['enforced', 'nothing_set'])
    async def test_introspection_failure_is_unreadable(self, enforced: bool) -> None:
        config = Config(storage_api_url='https://connection.test.keboola.com', storage_token='kbc_at_x')
        config = dataclasses.replace(config, conversation_id='conv-1')
        store = AsyncMock()

        with patch(
            'keboola_mcp_server.mcp.introspect_token',
            AsyncMock(side_effect=RuntimeError('network down')),
        ):
            if enforced:
                with pytest.raises(KaiScopeUnreadable):
                    await SessionStateMiddleware._read_persisted_kai_scope(config, store, enforced=True)
            else:
                assert await SessionStateMiddleware._read_persisted_kai_scope(config, store) is None

        store.get.assert_not_awaited()


class TestCreateSessionStateTokenResolutionWiring:
    """`create_session_state` no longer performs credential classification or the auth-bridge
    exchange itself (PSGO-280 follow-up) -- that all moved into `KeboolaClient.create`, which has
    its own exhaustive coverage in `tests/clients/test_client.py::TestKeboolaClientCreate`. What's
    left to test here is the wiring: which `project_id`/headers `create_session_state` computes
    from `config`, and that it forwards whatever `token_resolver` it is given through unchanged.
    """

    @pytest.mark.asyncio
    @pytest.mark.parametrize('project_id', [None, '42'], ids=['no_project_id', 'with_project_id'])
    async def test_project_id_and_header_only_set_for_a_programmatic_token(self, project_id: str | None) -> None:
        config = Config(
            storage_api_url='https://connection.keboola.com', storage_token='kbc_at_abc', project_id=project_id
        )
        runtime_info = ServerRuntimeInfo(transport='http')

        with (
            patch.object(WorkspaceManager, 'create', AsyncMock(return_value='wsm')),
            patch('keboola_mcp_server.mcp.KeboolaClient.create', AsyncMock(wraps=KeboolaClient.create)) as create,
        ):
            state = await SessionStateMiddleware.create_session_state(
                config, runtime_info, own_stack_storage_api_url=None
            )

        assert create.await_args.kwargs['project_id'] == project_id
        client = state[KeboolaClient.STATE_KEY]
        assert client.headers.get('X-KBC-ProjectId') == project_id

    @pytest.mark.asyncio
    async def test_project_id_and_header_omitted_for_a_legacy_token(self) -> None:
        # A legacy project-bound Storage token derives its project from the token itself and must
        # not get X-KBC-ProjectId -- even if config.project_id happens to be set.
        config = Config(
            storage_api_url='https://connection.keboola.com', storage_token='sapi_token_456', project_id='42'
        )
        runtime_info = ServerRuntimeInfo(transport='http')

        with (
            patch.object(WorkspaceManager, 'create', AsyncMock(return_value='wsm')),
            patch('keboola_mcp_server.mcp.KeboolaClient.create', AsyncMock(wraps=KeboolaClient.create)) as create,
        ):
            state = await SessionStateMiddleware.create_session_state(
                config, runtime_info, own_stack_storage_api_url=None
            )

        assert create.await_args.kwargs['project_id'] is None
        client = state[KeboolaClient.STATE_KEY]
        assert 'X-KBC-ProjectId' not in (client.headers or {})

    @pytest.mark.asyncio
    async def test_forwards_the_given_token_resolver_unchanged(self) -> None:
        config = Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_abc', project_id='42')
        runtime_info = ServerRuntimeInfo(transport='http')
        resolver = AsyncMock(spec=StorageTokenResolver)
        resolver.resolve = AsyncMock(return_value='legacy-storage-token-789')

        with (
            patch.object(WorkspaceManager, 'create', AsyncMock(return_value='wsm')),
            patch('keboola_mcp_server.mcp.KeboolaClient.create', AsyncMock(wraps=KeboolaClient.create)) as create,
        ):
            await SessionStateMiddleware.create_session_state(
                config, runtime_info, own_stack_storage_api_url=None, token_resolver=resolver
            )

        assert create.await_args.kwargs['token_resolver'] is resolver

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('workspace_scope', 'workspace_id', 'expected_strict'),
        [(None, '5', False), ('strict', '5', True), ('strict', None, None)],
        ids=['no_scope', 'strict', 'strict_without_pin'],
    )
    async def test_forwards_the_workspace_scope(
        self, workspace_scope: str | None, workspace_id: str | None, expected_strict: bool | None
    ) -> None:
        # The WorkspaceManager guards of a strict scope hang on this flag. A strict scope without a pin is refused
        # here too, for transports (stdio) that never go through `apply_request_config`.
        config = Config(
            storage_api_url='https://connection.keboola.com',
            storage_token='sapi_token_456',
            workspace_id=workspace_id,
            workspace_scope=workspace_scope,
        )
        runtime_info = ServerRuntimeInfo(transport='stdio')

        with patch.object(WorkspaceManager, 'create', AsyncMock(return_value='wsm')) as create:
            if expected_strict is None:
                with pytest.raises(WorkspaceScopeError, match='requires a workspace pin'):
                    await SessionStateMiddleware.create_session_state(
                        config, runtime_info, own_stack_storage_api_url=None
                    )
                create.assert_not_called()
            else:
                state = await SessionStateMiddleware.create_session_state(
                    config, runtime_info, own_stack_storage_api_url=None
                )
                assert create.await_args.kwargs['strict'] is expected_strict
                assert is_strict_workspace_scope(state) is expected_strict

    @pytest.mark.asyncio
    async def test_end_to_end_resolves_legacy_token_when_a_resolver_is_given(self) -> None:
        # One true integration-style test (no mocking KeboolaClient.create itself) confirming the
        # wiring and the factory actually compose end to end.
        config = Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_abc', project_id='42')
        runtime_info = ServerRuntimeInfo(transport='http')
        resolver = AsyncMock(spec=StorageTokenResolver)
        resolver.resolve = AsyncMock(return_value='legacy-storage-token-789')

        with patch.object(WorkspaceManager, 'create', AsyncMock(return_value='wsm')):
            state = await SessionStateMiddleware.create_session_state(
                config, runtime_info, own_stack_storage_api_url=None, token_resolver=resolver
            )

        client = state[KeboolaClient.STATE_KEY]
        assert client.bearer_token == 'kbc_at_abc'
        assert client.legacy_storage_token == 'legacy-storage-token-789'
        resolver.resolve.assert_awaited_once_with(subject_token='kbc_at_abc', project_id=42)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('has_production_client', [True, False], ids=['falls_back_to_production', 'reraised'])
    async def test_deleted_branch_falls_back_to_the_production_client(self, has_production_client: bool) -> None:
        """A Kai chat keeps sending the branch it was opened on after that branch was merged and deleted: the
        session is served from production and marked, instead of every request failing at the protocol level."""
        config = Config(
            storage_api_url='https://connection.keboola.com', storage_token='sapi_token_456', branch_id='273'
        )
        production = KeboolaClient(
            storage_api_url='https://connection.keboola.com', legacy_storage_token='sapi_token_456'
        )
        request = httpx.Request('GET', 'https://connection.keboola.com/v2/storage/dev-branches/273')
        error = BranchNotFoundError(
            'Branch "273" not found',
            branch_id='273',
            request=request,
            response=httpx.Response(404, request=request),
            production_client=production if has_production_client else None,
        )

        with (
            patch.object(WorkspaceManager, 'create', AsyncMock(return_value='wsm')),
            patch('keboola_mcp_server.mcp.KeboolaClient.create', AsyncMock(side_effect=error)),
        ):
            if not has_production_client:
                with pytest.raises(BranchNotFoundError):
                    await SessionStateMiddleware.create_session_state(
                        config, ServerRuntimeInfo(transport='http'), own_stack_storage_api_url=None
                    )
                return
            state = await SessionStateMiddleware.create_session_state(
                config, ServerRuntimeInfo(transport='http'), own_stack_storage_api_url=None
            )

        assert state[KeboolaClient.STATE_KEY] is production
        assert state[KeboolaClient.STATE_KEY].branch_id is None
        assert state[DELETED_BRANCH_ID] == '273'


class TestMaybeUseStoredSession:
    """Local HTTP with no token falls back to the stored PKCE session (PSGO-261)."""

    @pytest.mark.asyncio
    async def test_no_token_loads_stored_session(self, monkeypatch) -> None:
        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        config = Config(storage_api_url='https://connection.keboola.com')  # no token
        with patch('keboola_mcp_server.mcp.get_access_token', AsyncMock(return_value='kbc_at_stored')):
            out = await SessionStateMiddleware._maybe_use_stored_session(config)
        assert out.storage_token == 'kbc_at_stored'

    @pytest.mark.asyncio
    async def test_existing_token_is_noop(self, monkeypatch) -> None:
        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        config = Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_hdr')
        with patch('keboola_mcp_server.mcp.get_access_token', AsyncMock(side_effect=AssertionError('must not read'))):
            out = await SessionStateMiddleware._maybe_use_stored_session(config)
        assert out is config

    @pytest.mark.asyncio
    async def test_list_request_uses_valid_stored_token_without_network_refresh(self, monkeypatch) -> None:
        # /list with a still-valid stored token must not do a network refresh: read it as-is.
        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        config = Config(storage_api_url='https://connection.keboola.com')
        with (
            patch('keboola_mcp_server.mcp.get_access_token', AsyncMock(side_effect=AssertionError('no network'))),
            patch(
                'keboola_mcp_server.mcp.load_tokens',
                return_value=SimpleNamespace(access_token='kbc_at_file', is_near_expiry=False),
            ),
        ):
            out = await SessionStateMiddleware._maybe_use_stored_session(config, refresh=False)
        assert out.storage_token == 'kbc_at_file'

    @pytest.mark.asyncio
    async def test_list_request_refreshes_only_an_expired_stored_token(self, monkeypatch) -> None:
        # /list with an EXPIRED stored token refreshes (once) so session-state Storage calls don't fail.
        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        config = Config(storage_api_url='https://connection.keboola.com')
        with (
            patch('keboola_mcp_server.mcp.get_access_token', AsyncMock(return_value='kbc_at_fresh')) as gat,
            patch(
                'keboola_mcp_server.mcp.load_tokens',
                return_value=SimpleNamespace(access_token='kbc_at_stale', is_near_expiry=True),
            ),
        ):
            out = await SessionStateMiddleware._maybe_use_stored_session(config, refresh=False)
        gat.assert_awaited_once()
        assert out.storage_token == 'kbc_at_fresh'

    @pytest.mark.asyncio
    async def test_deployed_is_noop(self, monkeypatch) -> None:
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        config = Config(storage_api_url='https://connection.keboola.com')
        out = await SessionStateMiddleware._maybe_use_stored_session(config)
        assert out is config

    @pytest.mark.asyncio
    async def test_no_stored_session_is_noop(self, monkeypatch) -> None:
        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        config = Config(storage_api_url='https://connection.keboola.com')
        with patch('keboola_mcp_server.mcp.get_access_token', AsyncMock(side_effect=RuntimeError('no creds'))):
            out = await SessionStateMiddleware._maybe_use_stored_session(config)
        assert out.storage_token is None


class TestReadPersistedLoginScope:
    """Local sessions are scoped at `login` time (Security hardening RFC increment) --
    SessionStateMiddleware._read_persisted_login_scope."""

    @pytest.mark.asyncio
    async def test_returns_confirmed_scope_from_stored_credential(self, monkeypatch) -> None:
        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        config = Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_x')
        stored = SimpleNamespace(project_ids=[18, 83], read_only=True)
        with patch('keboola_mcp_server.mcp.load_tokens', return_value=stored):
            scope = await SessionStateMiddleware._read_persisted_login_scope(config)

        assert scope == SessionScope(project_ids=[18, 83], read_only=True, confirmed=True)

    @pytest.mark.asyncio
    async def test_none_when_credential_predates_the_scoping_choice(self, monkeypatch) -> None:
        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        config = Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_x')
        stored = SimpleNamespace(project_ids=None, read_only=False)
        with patch('keboola_mcp_server.mcp.load_tokens', return_value=stored):
            scope = await SessionStateMiddleware._read_persisted_login_scope(config)

        assert scope is None

    @pytest.mark.asyncio
    async def test_none_when_not_local_programmatic(self, monkeypatch) -> None:
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        config = Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_x')
        with patch('keboola_mcp_server.mcp.load_tokens', side_effect=AssertionError('must not be called')):
            scope = await SessionStateMiddleware._read_persisted_login_scope(config)

        assert scope is None


class TestResolveLocalTokens:
    """SessionStateMiddleware keeps local tokens fresh and re-mints the scoped token (PSGO-261)."""

    @pytest.mark.asyncio
    async def test_deployed_is_noop(self, monkeypatch) -> None:
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        config = Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_x')
        out_config, out_scope = await SessionStateMiddleware._resolve_local_tokens(config, None)
        assert out_config is config
        assert out_scope is None

    @pytest.mark.asyncio
    async def test_deployed_with_confirmed_scope_applies_active_project_id(self, monkeypatch) -> None:
        # Deployed sessions skip token refresh/re-minting (the resolver-exchange path in
        # create_session_state handles that once project_id is known) -- but a confirmed scope's
        # active project id must still be threaded through, or every call after set_project_scope
        # keeps building the active client from the unscoped whole-stack token (PSGO-261 regression:
        # get_accessible_projects worked, every subsequent scoped call 401'd).
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        config = Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_x')
        scope = SessionScope(project_ids=[18], scoped_token='kbc_at_scoped', confirmed=True)
        with patch('keboola_mcp_server.mcp.get_access_token', AsyncMock(side_effect=AssertionError('no PKCE store'))):
            out_config, out_scope = await SessionStateMiddleware._resolve_local_tokens(config, scope)
        assert out_config.project_id == '18'
        assert out_config.storage_token == 'kbc_at_x'  # untouched; resolver-exchange narrows it
        assert out_scope is scope  # untouched

    @pytest.mark.asyncio
    async def test_deployed_confirmed_scope_overrides_a_header_supplied_project_id(self, monkeypatch) -> None:
        # Regression: project_id is header-eligible (X-KBC-ProjectId), so a caller could set
        # config.project_id before scope resolution runs. A confirmed scope's active project must
        # always win -- otherwise a session scoped to project 18 could be silently redirected to
        # whatever project a request header names, via the base (un-swapped) client.
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        config = Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_x', project_id='7')
        scope = SessionScope(project_ids=[18], confirmed=True)
        out_config, out_scope = await SessionStateMiddleware._resolve_local_tokens(config, scope)
        assert out_config.project_id == '18'
        assert out_scope is scope

    @pytest.mark.asyncio
    async def test_deployed_near_expiry_scoped_token_is_reminted(self, monkeypatch) -> None:
        # Regression: a deployed (OAuth) session's scoped_token was never refreshed once minted by
        # set_project_scope, so it silently started 401ing every fanned-out call once it expired,
        # for the rest of the conversation, with no error pointing at the real cause.
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        config = Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_fresh_oauth')
        scope = SessionScope(
            project_ids=[18, 83], scoped_token='kbc_at_stale', scoped_expires_at=time.time() - 1, confirmed=True
        )
        minted = SimpleNamespace(access_token='kbc_at_reminted', expires_at=time.time() + 3600)
        with patch('keboola_mcp_server.mcp.exchange_scoped_token', AsyncMock(return_value=minted)) as exch:
            out_config, out_scope = await SessionStateMiddleware._resolve_local_tokens(config, scope)
        exch.assert_awaited_once_with(
            'https://connection.keboola.com', subject_token='kbc_at_fresh_oauth', project_ids=[18, 83], read_only=False
        )
        assert out_scope.scoped_token == 'kbc_at_reminted'
        assert out_scope.scoped_expires_at == minted.expires_at
        assert out_config.project_id == '18'

    @pytest.mark.asyncio
    async def test_deployed_scoped_token_not_near_expiry_is_untouched(self, monkeypatch) -> None:
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        config = Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_fresh_oauth')
        scope = SessionScope(
            project_ids=[18, 83], scoped_token='kbc_at_live', scoped_expires_at=time.time() + 3600, confirmed=True
        )
        with patch('keboola_mcp_server.mcp.exchange_scoped_token', AsyncMock()) as exch:
            _out_config, out_scope = await SessionStateMiddleware._resolve_local_tokens(config, scope)
        exch.assert_not_awaited()
        assert out_scope is scope

    @pytest.mark.asyncio
    async def test_deployed_remint_failure_keeps_old_scope(self, monkeypatch) -> None:
        # Same failure mode as before this fix (the caller keeps using the stale token and 401s
        # downstream) rather than crashing the request outright.
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        config = Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_fresh_oauth')
        scope = SessionScope(
            project_ids=[18], scoped_token='kbc_at_stale', scoped_expires_at=time.time() - 1, confirmed=True
        )
        with patch(
            'keboola_mcp_server.mcp.exchange_scoped_token', AsyncMock(side_effect=RuntimeError('exchange down'))
        ):
            _out_config, out_scope = await SessionStateMiddleware._resolve_local_tokens(config, scope)
        assert out_scope is scope
        assert out_scope.scoped_token == 'kbc_at_stale'

    @pytest.mark.asyncio
    @pytest.mark.parametrize('enforced', [True, False], ids=['enforced', 'nothing_set'])
    @pytest.mark.parametrize('deployed', [True, False])
    async def test_writable_remint_is_not_kept_for_a_read_only_scope(
        self, monkeypatch, deployed: bool, enforced: bool
    ) -> None:
        if deployed:
            monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        else:
            monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        config = Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_parent')
        scope = SessionScope(
            project_ids=[18],
            read_only=True,
            scoped_token='kbc_at_stale',
            scoped_expires_at=time.time() - 1,
            confirmed=True,
        )
        minted = SimpleNamespace(access_token='kbc_at_writable', expires_at=time.time() + 3600, read_only=False)

        with (
            patch('keboola_mcp_server.mcp.get_access_token', AsyncMock(return_value='kbc_at_parent')),
            patch('keboola_mcp_server.mcp.exchange_scoped_token', AsyncMock(return_value=minted)),
        ):
            out_config, out_scope = await SessionStateMiddleware._resolve_local_tokens(config, scope, enforced=enforced)

        assert out_scope.scoped_token == (None if enforced else 'kbc_at_writable')
        assert out_scope.read_only is True
        # The deployed server leaves the request's own token in the configuration either way.
        expected = 'kbc_at_parent' if enforced or deployed else 'kbc_at_writable'
        assert out_config.storage_token == expected

    @pytest.mark.asyncio
    async def test_legacy_token_is_noop(self, monkeypatch) -> None:
        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        config = Config(storage_api_url='https://connection.keboola.com', storage_token='legacy-sapi-token')
        out_config, out_scope = await SessionStateMiddleware._resolve_local_tokens(config, None)
        assert out_config is config
        assert out_scope is None

    @pytest.mark.asyncio
    async def test_programmatic_no_scope_refreshes_parent(self, monkeypatch) -> None:
        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        config = Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_old')
        with patch('keboola_mcp_server.mcp.get_access_token', AsyncMock(return_value='kbc_at_fresh')):
            out_config, out_scope = await SessionStateMiddleware._resolve_local_tokens(config, None)
        assert out_config.storage_token == 'kbc_at_fresh'
        assert out_scope is None

    @pytest.mark.asyncio
    async def test_default_scope_uses_parent_token_without_minting(self, monkeypatch) -> None:
        # The default (auto-leased) multi-project scope carries no minted token: it uses the parent
        # token and just sets the active project — no exchange call.
        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        config = Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_old')
        scope = SessionScope(project_ids=[11, 22], read_only=False)
        with (
            patch('keboola_mcp_server.mcp.get_access_token', AsyncMock(return_value='kbc_at_parent')),
            patch('keboola_mcp_server.mcp.exchange_scoped_token', AsyncMock()) as exch,
        ):
            out_config, out_scope = await SessionStateMiddleware._resolve_local_tokens(config, scope)
        exch.assert_not_awaited()
        assert out_config.storage_token == 'kbc_at_parent'
        assert out_config.project_id == '11'  # active project = first in scope
        assert out_scope.scoped_token is None

    @pytest.mark.asyncio
    async def test_fresh_scoped_token_is_not_reminted(self, monkeypatch) -> None:
        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        config = Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_old')
        scope = SessionScope(project_ids=[11], scoped_token='kbc_at_live', scoped_expires_at=time.time() + 3600)
        with (
            patch('keboola_mcp_server.mcp.get_access_token', AsyncMock(return_value='kbc_at_parent')),
            patch('keboola_mcp_server.mcp.exchange_scoped_token', AsyncMock()) as exch,
        ):
            out_config, _out_scope = await SessionStateMiddleware._resolve_local_tokens(config, scope)
        exch.assert_not_awaited()
        assert out_config.storage_token == 'kbc_at_live'

    @pytest.mark.asyncio
    async def test_near_expiry_scoped_token_is_reminted(self, monkeypatch) -> None:
        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        config = Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_old')
        scope = SessionScope(project_ids=[11, 22], scoped_token='kbc_at_stale', scoped_expires_at=time.time() - 1)
        minted = SimpleNamespace(access_token='kbc_at_fresh_scoped', expires_at=time.time() + 900)
        with (
            patch('keboola_mcp_server.mcp.get_access_token', AsyncMock(return_value='kbc_at_parent')),
            patch('keboola_mcp_server.mcp.exchange_scoped_token', AsyncMock(return_value=minted)) as exch,
        ):
            out_config, out_scope = await SessionStateMiddleware._resolve_local_tokens(config, scope)
        exch.assert_awaited_once()
        assert out_scope.scoped_token == 'kbc_at_fresh_scoped'
        assert out_config.storage_token == 'kbc_at_fresh_scoped'

    @pytest.mark.asyncio
    async def test_bearer_prefixed_token_is_stripped_before_exchange(self, monkeypatch) -> None:
        # A programmatic token supplied with an explicit `Bearer ` scheme (tolerated on input) must be
        # normalized to bare form; the exchange/introspect helpers add the scheme themselves, so a
        # pre-prefixed value would otherwise become `Authorization: Bearer Bearer …` (PSGO-261).
        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        config = Config(storage_api_url='https://connection.keboola.com', storage_token='Bearer kbc_pat_x')
        scope = SessionScope(project_ids=[11], scoped_token='kbc_at_stale', scoped_expires_at=time.time() - 1)
        minted = SimpleNamespace(access_token='kbc_at_fresh_scoped', expires_at=time.time() + 900)
        exch = AsyncMock(return_value=minted)
        with (
            # No stored PKCE session → falls back to the directly-supplied config token.
            patch('keboola_mcp_server.mcp.get_access_token', AsyncMock(side_effect=RuntimeError)),
            patch('keboola_mcp_server.mcp.exchange_scoped_token', exch),
        ):
            await SessionStateMiddleware._resolve_local_tokens(config, scope)
        exch.assert_awaited_once()
        assert exch.await_args.kwargs['subject_token'] == 'kbc_pat_x'  # bare, no `Bearer ` prefix

    @pytest.mark.asyncio
    async def test_autolease_scopes_all_accessible_projects(self, monkeypatch) -> None:
        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        config = Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_x')
        introspection = SimpleNamespace(
            projects=[SimpleNamespace(id=11), SimpleNamespace(id=22), SimpleNamespace(id=33)]
        )
        with (
            patch('keboola_mcp_server.mcp.get_access_token', AsyncMock(return_value='kbc_at_parent')),
            patch('keboola_mcp_server.mcp.introspect_token', AsyncMock(return_value=introspection)),
        ):
            scope = await SessionStateMiddleware._autolease_default_scope(config)
        assert scope.project_ids == [11, 22, 33]
        assert scope.scoped_token is None  # default scope uses the parent token

    @pytest.mark.asyncio
    async def test_autolease_noop_when_deployed(self, monkeypatch) -> None:
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        config = Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_x')
        assert await SessionStateMiddleware._autolease_default_scope(config) is None


def _b64_key(fill: bytes) -> str:
    """A base64-encoded 32-byte KBC_SESSION_ENCRYPTION_KEY built from a repeated fill byte --
    deterministic test keys, distinct fills give distinct keys."""
    return base64.b64encode(fill * 32).decode('ascii')


class TestScopeToken:
    """The multi-project scope is carried by the caller as the `scope_token` tool argument, not read
    back from ctx.session.state -- which is rebuilt empty on every request under this server's
    default stateless-HTTP transport, so nothing survives there between one tool call and the next.
    Encrypted (AES-GCM), not just signed -- it may carry a live `scoped_token` bearer credential.
    """

    KEY_A = base64.b64decode(_b64_key(b'\x01'))
    KEY_B = base64.b64decode(_b64_key(b'\x02'))

    def test_round_trip(self) -> None:
        scope = SessionScope(
            project_ids=[11, 22], read_only=True, scoped_token='kbc_at_s', scoped_expires_at=1234.0, confirmed=True
        )
        token = scope.to_token(self.KEY_A)
        assert SessionScope.from_token(token, self.KEY_A) == scope

    def test_token_does_not_contain_the_scoped_token_in_the_clear(self) -> None:
        # The whole point of encrypting rather than just signing: a live bearer credential must
        # not be recoverable from the client-visible blob without the key.
        scope = SessionScope(project_ids=[11], scoped_token='kbc_at_super_secret_live_token', confirmed=True)
        token = scope.to_token(self.KEY_A)
        assert 'kbc_at_super_secret_live_token' not in token
        # Also not recoverable via a bare base64-decode (no key at all) -- unlike the old JWS.
        padded = token + '=' * (-len(token) % 4)
        assert b'kbc_at_super_secret_live_token' not in base64.urlsafe_b64decode(padded)

    def test_wrong_key_rejected(self) -> None:
        token = SessionScope(project_ids=[11], confirmed=True).to_token(self.KEY_A)
        with pytest.raises(Exception, match='.+'):
            SessionScope.from_token(token, self.KEY_B)

    def test_resolve_scope_key_prefers_configured_session_encryption_key(self) -> None:
        key = _b64_key(b'\x03')
        assert resolve_scope_key(Config(session_encryption_key=key)) == base64.b64decode(key)

    def test_resolve_scope_key_fallback_is_stable_within_process(self) -> None:
        config = Config()
        assert resolve_scope_key(config) == resolve_scope_key(config)

    @staticmethod
    def _call_tool_context(arguments: dict) -> SimpleNamespace:
        message = SimpleNamespace(name='get_tables', arguments=arguments)
        return SimpleNamespace(message=message, method='tools/call')

    def test_read_scope_from_request_decodes_and_pops_token(self) -> None:
        key = _b64_key(b'\x04')
        config = Config(session_encryption_key=key)
        scope = SessionScope(project_ids=[11, 22], confirmed=True)
        arguments = {'scope_token': scope.to_token(base64.b64decode(key)), 'other_arg': 1}

        context = self._call_tool_context(arguments)
        result = SessionStateMiddleware._read_scope_from_request(context, config)

        assert result == scope
        # Popped so the underlying tool function never sees it as an unexpected argument.
        assert 'scope_token' not in arguments
        assert arguments == {'other_arg': 1}

    @pytest.mark.parametrize(
        'arguments',
        [{}, {'scope_token': None}, {'scope_token': ''}],
        ids=['missing', 'none', 'empty'],
    )
    def test_read_scope_from_request_returns_none_when_absent(self, arguments: dict) -> None:
        config = Config(session_encryption_key=_b64_key(b'\x05'))
        context = self._call_tool_context(dict(arguments))
        assert SessionStateMiddleware._read_scope_from_request(context, config) is None

    @pytest.mark.parametrize(
        'token',
        ['not-a-valid-token', 'AAAA'],
        ids=['malformed', 'truncated'],
    )
    def test_a_scope_token_that_cannot_be_read_is_an_error(self, token: str) -> None:
        # Not "no scope": the caller believes it is working inside the scope that token names, and
        # the fallbacks below it resolve to a *different* project -- so a write tool would quietly
        # run against the caller's own project. For a provisioned project the handle is the only
        # pointer there is, so losing it silently also strands an unclaimed project.
        config = Config(session_encryption_key=_b64_key(b'\x05'))
        context = self._call_tool_context({'scope_token': token})
        with pytest.raises(ScopeTokenUnreadable, match='Stop resending it'):
            SessionStateMiddleware._read_scope_from_request(context, config)

    def test_read_scope_from_request_ignores_non_call_tool_requests(self) -> None:
        # tools/list (and other non-call requests) have a .message, just not one with .arguments.
        context = SimpleNamespace(message=SimpleNamespace(), method='tools/list', fastmcp_context=None)
        assert SessionStateMiddleware._read_scope_from_request(context, Config()) is None

    def test_wrong_key_is_reported_rather_than_silently_dropped(self) -> None:
        # A token minted with a different key (e.g. a replica whose fallback key differs) is
        # unreadable, not absent -- say so, so the caller stops resending it and re-scopes.
        token = SessionScope(project_ids=[11], confirmed=True).to_token(self.KEY_A)
        context = self._call_tool_context({'scope_token': token})
        config = Config(session_encryption_key=base64.b64encode(self.KEY_B).decode())
        with pytest.raises(ScopeTokenUnreadable):
            SessionStateMiddleware._read_scope_from_request(context, config)

    def test_resolve_scope_binding_aad_is_none_locally(self, monkeypatch) -> None:
        # A local `login` session already grants the whole stack to its one user -- no cross-caller
        # boundary to bind, so this must stay a no-op there (see the docstring).
        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        assert resolve_scope_binding_aad('kbc_at_caller') is None

    def test_resolve_scope_binding_aad_is_none_without_a_token(self, monkeypatch) -> None:
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        assert resolve_scope_binding_aad(None) is None

    def test_resolve_scope_binding_aad_differs_per_caller_when_deployed(self, monkeypatch) -> None:
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        aad_a = resolve_scope_binding_aad('kbc_at_caller_a')
        aad_b = resolve_scope_binding_aad('kbc_at_caller_b')
        assert aad_a is not None and aad_b is not None
        assert aad_a != aad_b
        # Stable for the same caller token (mint and later read must agree).
        assert resolve_scope_binding_aad('kbc_at_caller_a') == aad_a

    def test_round_trip_with_binding_aad(self) -> None:
        scope = SessionScope(project_ids=[11], scoped_token='kbc_at_s', confirmed=True)
        token = scope.to_token(self.KEY_A, aad=b'caller-a')
        assert SessionScope.from_token(token, self.KEY_A, aad=b'caller-a') == scope

    def test_a_different_callers_token_is_rejected(self) -> None:
        # The core replay fix: a scope_token minted while serving caller A's request must not be
        # usable by caller B, even with the right key -- only decryptable alongside A's own
        # storage token, which B (having only obtained the opaque string, not A's credential)
        # cannot supply.
        scope = SessionScope(project_ids=[11], scoped_token='kbc_at_s', confirmed=True)
        token = scope.to_token(self.KEY_A, aad=b'caller-a-token')
        with pytest.raises(Exception, match='.+'):
            SessionScope.from_token(token, self.KEY_A, aad=b'caller-b-token')

    def test_replayed_scope_token_from_another_caller_is_refused(self, monkeypatch) -> None:
        # End-to-end: on a deployed server, a scope_token minted for caller A's storage token,
        # replayed by caller B (a different storage token), must not grant B caller A's scoped
        # access -- B holds neither of the keys it could have been sealed under.
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        key = _b64_key(b'\x06')
        config_a = Config(session_encryption_key=key, storage_token='kbc_at_caller_a')
        scope = SessionScope(project_ids=[11], scoped_token='kbc_at_victim_scoped', confirmed=True)
        token = scope.to_token(base64.b64decode(key), aad=resolve_scope_binding_aad(config_a.storage_token))

        context = self._call_tool_context({'scope_token': token})
        config_b = Config(session_encryption_key=key, storage_token='kbc_at_caller_b')
        with pytest.raises(ScopeTokenUnreadable):
            SessionStateMiddleware._read_scope_from_request(context, config_b, 'oauth-session-b')

        # The legitimate caller (same storage token the scope was minted for) still works.
        context = self._call_tool_context({'scope_token': token})
        assert SessionStateMiddleware._read_scope_from_request(context, config_a) == scope

    def test_a_provisioned_handle_survives_the_callers_access_token_rotating(self, monkeypatch) -> None:
        # The regression this guards: the handle used to be sealed with the caller's *current*
        # Keboola access token, which the deployed server rotates roughly hourly -- so the first
        # rotation made it undecryptable and silently stranded an unclaimed project well inside the
        # ~2 h of PAYG credits the feature exists to give the agent (and calling create_project
        # again just orphaned it with a second project).
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        key = _b64_key(b'\x07')
        scope = SessionScope(project_ids=[4321], confirmed=True, provisioned_session_id='sess-row-1')
        token = scope.to_token(base64.b64decode(key), aad=resolve_provisioned_binding_aad('oauth-session-1'))

        # An hour later: same OAuth session, a rotated Keboola access token underneath it.
        context = self._call_tool_context({'scope_token': token})
        config = Config(session_encryption_key=key, storage_token='kbc_at_rotated')
        assert SessionStateMiddleware._read_scope_from_request(context, config, 'oauth-session-1') == scope

    def test_a_provisioned_handle_is_still_bound_to_its_own_oauth_session(self, monkeypatch) -> None:
        # Binding to a stable value must not mean binding to nothing: another OAuth session that
        # obtained the opaque string still cannot read it.
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        key = _b64_key(b'\x08')
        scope = SessionScope(project_ids=[4321], confirmed=True, provisioned_session_id='sess-row-1')
        token = scope.to_token(base64.b64decode(key), aad=resolve_provisioned_binding_aad('oauth-session-1'))

        context = self._call_tool_context({'scope_token': token})
        config = Config(session_encryption_key=key, storage_token='kbc_at_other')
        with pytest.raises(ScopeTokenUnreadable):
            SessionStateMiddleware._read_scope_from_request(context, config, 'oauth-session-2')

    def test_resolve_provisioned_binding_aad_is_none_locally_and_without_a_session(self, monkeypatch) -> None:
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        assert resolve_provisioned_binding_aad(None) is None
        aad = resolve_provisioned_binding_aad('oauth-session-1')
        assert aad is not None
        assert resolve_provisioned_binding_aad('oauth-session-1') == aad  # stable across requests
        assert aad != resolve_provisioned_binding_aad('oauth-session-2')
        # Domain-separated: the two bindings cannot collide on a value that appears in both roles.
        assert aad != resolve_scope_binding_aad('oauth-session-1')

        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        assert resolve_provisioned_binding_aad('oauth-session-1') is None

    @staticmethod
    def _http_rq_with_oauth_user(**access_token_kwargs) -> SimpleNamespace:
        from keboola_mcp_server.oauth import ProxyAccessToken

        access_token = ProxyAccessToken(
            token='opaque-access-token',
            client_id='client-1',
            scopes=[],
            expires_at=None,
            kbc_access_token='kbc_at_x',
            **access_token_kwargs,
        )
        user = AuthenticatedUser(access_token)
        return SimpleNamespace(scope={'user': user})

    def test_read_persisted_oauth_scope_builds_scope_when_confirmed(self) -> None:
        http_rq = self._http_rq_with_oauth_user(
            session_id='session-1',
            scope_project_ids=[11, 22],
            scope_read_only=True,
            scope_confirmed=True,
            scope_scoped_token='kbc_at_scoped',
            scope_scoped_expires_at=datetime.fromtimestamp(1234.0, tz=timezone.utc),
        )
        scope = SessionStateMiddleware._read_persisted_oauth_scope(http_rq)
        assert scope == SessionScope(
            project_ids=[11, 22],
            read_only=True,
            scoped_token='kbc_at_scoped',
            scoped_expires_at=1234.0,
            confirmed=True,
        )

    @pytest.mark.parametrize(
        'access_token_kwargs',
        [
            {'scope_confirmed': False, 'scope_project_ids': [11]},
            {'scope_confirmed': True, 'scope_project_ids': None},
        ],
        ids=['unconfirmed', 'no_project_ids'],
    )
    def test_read_persisted_oauth_scope_returns_none_when_not_confirmed(self, access_token_kwargs: dict) -> None:
        http_rq = self._http_rq_with_oauth_user(**access_token_kwargs)
        assert SessionStateMiddleware._read_persisted_oauth_scope(http_rq) is None

    def test_read_persisted_oauth_scope_returns_none_for_non_oauth_request(self) -> None:
        assert SessionStateMiddleware._read_persisted_oauth_scope(None) is None
        assert SessionStateMiddleware._read_persisted_oauth_scope(SimpleNamespace(scope={})) is None

    def test_read_oauth_session_id_returns_session_id_for_oauth_request(self) -> None:
        http_rq = self._http_rq_with_oauth_user(session_id='session-1')
        assert SessionStateMiddleware._read_oauth_session_id(http_rq) == 'session-1'

    def test_read_oauth_session_id_returns_none_for_non_oauth_request(self) -> None:
        assert SessionStateMiddleware._read_oauth_session_id(None) is None
        assert SessionStateMiddleware._read_oauth_session_id(SimpleNamespace(scope={})) is None

    @pytest.mark.parametrize(
        ('transport', 'session_id', 'deployed', 'kept_in'),
        [
            ('stdio', None, False, 'server'),
            ('streamable-http', 'session-1', False, 'connection'),
            # A self-contained request, or stateless HTTP: the connection serves this request only.
            ('streamable-http', None, False, None),
            # A connection is not bound to the caller's credential.
            ('streamable-http', 'session-1', True, None),
        ],
    )
    def test_conversation_state(
        self, monkeypatch, tmp_path, transport: str, session_id: str | None, deployed: bool, kept_in: str | None
    ) -> None:
        if deployed:
            (tmp_path / 'token').write_text('sa-jwt')
            monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', str(tmp_path / 'token'))
        server_state = ServerState(
            config=Config(), runtime_info=ServerRuntimeInfo(transport=transport), scope_enforcement=True
        )
        connection = SimpleNamespace(session_id=session_id, state={})
        ctx = MagicMock(spec=Context)
        ctx.session = SimpleNamespace(_connection=connection)
        ctx.request_context.lifespan_context = server_state

        expected = {'server': server_state.stdio_conversation, 'connection': connection.state, None: None}[kept_in]
        assert conversation_state(ctx) is expected

    @pytest.mark.asyncio
    async def test_on_list_tools_advertises_scope_token_unconditionally(self) -> None:
        # Unlike MultiProjectMiddleware's `project_ids` filter, this must show up even with no scope
        # confirmed yet (indeed, even before get_accessible_projects has ever been called) -- a
        # tools/list request can't itself carry a scope_token, so scope state can't gate this.
        tool = _tool('get_tables', read_only=True)
        tool.parameters = {'type': 'object', 'properties': {}}
        tool.model_copy = lambda update, _t=tool: SimpleNamespace(name=_t.name, parameters=update['parameters'])
        context = SimpleNamespace(method='tools/list')

        async def call_next(_):
            return [tool]

        tools = await SessionStateMiddleware().on_list_tools(context, call_next)

        assert 'scope_token' in tools[0].parameters['properties']

    @pytest.mark.asyncio
    async def test_on_list_tools_skips_scope_token_when_the_conversation_keeps_it(self) -> None:
        # stdio (and --no-stateless-http streamable-http) keep the scope for the conversation --
        # on_request reuses an already-confirmed scope straight from it, so there's nothing for the
        # caller to resend and advertising scope_token would just be clutter.
        tool = _tool('get_tables', read_only=True)
        tool.parameters = {'type': 'object', 'properties': {}}

        ctx = MagicMock(spec=Context)
        ctx.request_context.lifespan_context = ServerState(
            config=Config(), runtime_info=ServerRuntimeInfo(transport='stdio')
        )
        context = SimpleNamespace(method='tools/list', fastmcp_context=ctx)

        async def call_next(_):
            return [tool]

        tools = await SessionStateMiddleware().on_list_tools(context, call_next)

        assert 'scope_token' not in tools[0].parameters['properties']

    @pytest.mark.asyncio
    async def test_on_list_tools_advertises_scope_token_when_session_state_does_not_persist(self) -> None:
        tool = _tool('get_tables', read_only=True)
        tool.parameters = {'type': 'object', 'properties': {}}
        tool.model_copy = lambda update, _t=tool: SimpleNamespace(name=_t.name, parameters=update['parameters'])

        ctx = MagicMock(spec=Context)
        ctx.request_context.lifespan_context = ServerState(
            config=Config(),
            runtime_info=ServerRuntimeInfo(transport='http-compat/streamable-http', stateless_http=True),
        )
        context = SimpleNamespace(method='tools/list', fastmcp_context=ctx)

        async def call_next(_):
            return [tool]

        tools = await SessionStateMiddleware().on_list_tools(context, call_next)

        assert 'scope_token' in tools[0].parameters['properties']


class TestBootstrapSessionState:
    """A session with only a stack URL -- no token anywhere (agent_provisioning RFC). It must be
    creatable and listable so that `create_project` can be called to obtain the first credential.
    """

    @pytest.mark.asyncio
    async def test_no_token_creates_a_state_without_a_client(self) -> None:
        config = Config(
            storage_api_url='https://connection.keboola.com',
            conversation_id='convo-1',
            workspace_id='5',
            workspace_scope='strict',
        )

        state = await SessionStateMiddleware.create_session_state(
            config, ServerRuntimeInfo(transport='stdio'), own_stack_storage_api_url=None
        )

        assert KeboolaClient.STATE_KEY not in state
        assert WorkspaceManager.STATE_KEY not in state
        assert state[STORAGE_API_URL] == 'https://connection.keboola.com'
        assert state[CONVERSATION_ID] == 'convo-1'
        # The tool limits of a strict workspace scope must hold without a WorkspaceManager too.
        assert is_strict_workspace_scope(state)

    def test_from_state_explains_how_to_get_credentials(self) -> None:
        with pytest.raises(ValueError, match='create_project'):
            KeboolaClient.from_state({})

    @pytest.mark.asyncio
    async def test_a_token_without_a_stack_url_is_still_an_error(self) -> None:
        with pytest.raises(ValueError, match='Storage API URL is not provided'):
            await SessionStateMiddleware.create_session_state(
                Config(storage_token='kbc_at_abc'),
                ServerRuntimeInfo(transport='stdio'),
                own_stack_storage_api_url=None,
            )

    @pytest.mark.asyncio
    async def test_list_tools_is_unfiltered_without_a_client(self) -> None:
        context = MagicMock()
        context.fastmcp_context.session.state = {}
        tools = [MagicMock(spec=Tool)]

        result = await ToolsFilteringMiddleware().on_list_tools(context, AsyncMock(return_value=tools))

        assert result == tools


class TestDirectoryToolProfile:
    """DMD-2482: a session created through the ChatGPT plugin (bound to the router's resource) gets only the reviewed
    directory tools, on every tools/list path and for every call; every other session is unchanged."""

    EXCLUDED = (
        'run_sync_action',
        'create_project',
        'create_python_js_data_app_git_credential',
        'modify_python_js_data_app',
        'change_data_app_git_repository',
        'check_data_app_git_repository',
        'create_python_js_data_app_draft',
        'delete_python_js_data_app_draft',
        'get_data_app_preview_link',
        # A new write tool goes into the directory only after its own review (DMD-3043).
        'update_table_clustering',
    )
    # Generic executors by OpenAI's review: any component, configured with free-form parameters, and their discovery.
    EXCLUDED_GENERIC_CONFIG_TOOLS = (
        'create_config',
        'update_config',
        'add_config_row',
        'update_config_row',
        'get_components',
        'get_config_examples',
        'find_component_id',
    )
    # Feature-gated (`branches-merge-requests`) and not reviewed for the plugin directory yet (DMD-1701). Kept apart
    # from EXCLUDED, whose tools the list/call tests below exercise without project features.
    EXCLUDED_MERGE_REQUEST_TOOLS = (
        'get_merge_requests',
        'create_merge_request',
        'update_merge_request',
        'request_merge_request_review',
        'approve_merge_request',
        'request_merge_request_changes',
        'merge_merge_request',
        'get_merge_request_conflicts',
        'resolve_merge_request_conflict',
    )

    @staticmethod
    def _request(directory_profile: bool | None) -> Request | None:
        """The HTTP request of an OAuth session (None: no HTTP request, e.g. stdio)."""
        if directory_profile is None:
            return None
        token = ProxyAccessToken(
            token='kbc-eu-central-1.opaque',
            client_id='chatgpt-dcr-id',
            scopes=['claudai', 'projectless'],
            kbc_access_token='kbc_at_x',
            directory_profile=directory_profile,
        )
        return Request({'type': 'http', 'headers': [], 'user': AuthenticatedUser(token)})

    def test_the_allow_list_decides_every_registered_tool(self) -> None:
        """Every tool is either on the allow-list or deliberately excluded, so a new tool is a visible decision."""
        from keboola_mcp_server.server import create_server

        mcp = create_server(Config(), runtime_info=ServerRuntimeInfo(transport='stdio'))
        registered = {t.name for t in asyncio.run(mcp.list_tools(run_middleware=False))}

        assert DIRECTORY_TOOLS == (
            registered
            - set(self.EXCLUDED)
            - set(self.EXCLUDED_GENERIC_CONFIG_TOOLS)
            - set(self.EXCLUDED_MERGE_REQUEST_TOOLS)
        )

    @pytest.mark.asyncio
    async def test_the_preview_route_previews_only_directory_tools(self) -> None:
        """`/preview/configuration` does not apply the profile: it takes a Storage or programmatic token, never the
        OAuth token of a router session, and writes nothing. It previews the directory tools plus the generic config
        tools the Keboola UI uses; any other exception is a visible decision. `PREVIEW_TOOLS` is checked against the
        route's own dispatch."""
        from keboola_mcp_server.preview import PREVIEW_TOOLS, _extract_coordinates
        from keboola_mcp_server.server import create_server

        mcp = create_server(Config(), runtime_info=ServerRuntimeInfo(transport='stdio'))
        registered = {t.name for t in await mcp.list_tools(run_middleware=False)}
        workspace_manager = MagicMock()
        workspace_manager.get_data_app_sql_dialect = AsyncMock(return_value='Snowflake')

        assert PREVIEW_TOOLS - DIRECTORY_TOOLS == {'update_config', 'update_config_row'}
        for name in PREVIEW_TOOLS:
            await _extract_coordinates(name, {}, workspace_manager)
        for name in registered - PREVIEW_TOOLS:
            with pytest.raises(ValueError, match='Invalid tool name'):
                await _extract_coordinates(name, {}, workspace_manager)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'path',
        [
            'verified',
            # token verification fails: tools/list falls back to the superset, which must still be the directory one
            'verify_fails',
            # no client in the session yet (bootstrap): the superset again
            'bootstrap',
        ],
    )
    @pytest.mark.parametrize(('directory_profile', 'expect_hidden'), [(True, True), (False, False), (None, False)])
    async def test_list_tools(
        self, mcp_context_client, path: str, directory_profile: bool | None, expect_hidden: bool
    ) -> None:
        client = KeboolaClient.from_state(mcp_context_client.session.state)
        client.bearer_token = 'kbc_at_abc'
        client.project_id = '558'
        if path == 'verify_fails':
            client.storage_client.verify_token = AsyncMock(side_effect=RuntimeError('401 Unauthorized'))
        else:
            client.storage_client.verify_token = AsyncMock(return_value={'owner': {'features': []}, 'admin': {}})
        client.metastore_client.list_objects = AsyncMock(return_value=[MagicMock()])
        if path == 'bootstrap':
            del mcp_context_client.session.state[KeboolaClient.STATE_KEY]
        mcp_context_client.fastmcp = KeboolaMcpServer()
        allowed = ['get_tables', 'query_data', 'modify_flow']
        excluded = [*self.EXCLUDED, *self.EXCLUDED_GENERIC_CONFIG_TOOLS, 'a_tool_added_later']
        tools = [_tool(name) for name in [*allowed, *excluded]]

        with patch('keboola_mcp_server.mcp.get_http_request_or_none', return_value=self._request(directory_profile)):
            result = await ToolsFilteringMiddleware().on_list_tools(
                SimpleNamespace(fastmcp_context=mcp_context_client), AsyncMock(return_value=tools)
            )

        names = {t.name for t in result}
        assert set(allowed) <= names
        for name in excluded:
            assert (name not in names) is expect_hidden

    @staticmethod
    async def _call_through_chain(context: MiddlewareContext, call_next: AsyncMock) -> Any:
        """Runs a tools/call through `DirectoryProfileMiddleware`, `MultiProjectMiddleware` and
        `ToolsFilteringMiddleware` of the server's own middleware list, in the order `create_server` registers them.
        The middlewares in between need a live session; the order check covers them."""
        from keboola_mcp_server.server import create_server

        middleware = create_server(Config(), runtime_info=ServerRuntimeInfo(transport='stdio')).middleware
        kinds = [type(m) for m in middleware]
        assert kinds.index(DirectoryProfileMiddleware) < kinds.index(SessionStateMiddleware)
        assert kinds.index(DirectoryProfileMiddleware) < kinds.index(MultiProjectMiddleware)
        chain_kinds = (DirectoryProfileMiddleware, MultiProjectMiddleware, ToolsFilteringMiddleware)
        chain = [m for m in middleware if type(m) in chain_kinds]
        assert [type(m) for m in chain] == list(chain_kinds)

        handler = call_next
        for mw in reversed(chain):
            handler = functools.partial(mw, call_next=handler)
        return await handler(context)

    @pytest.mark.asyncio
    @pytest.mark.parametrize('tool_name', [*EXCLUDED, *EXCLUDED_GENERIC_CONFIG_TOOLS, 'a_tool_added_later'])
    @pytest.mark.parametrize(('directory_profile', 'expect_denied'), [(True, True), (False, False)])
    async def test_call_tool(
        self, mcp_context_client, keboola_client, tool_name: str, directory_profile: bool, expect_denied: bool
    ) -> None:
        keboola_client.bearer_token = 'kbc_at_abc'
        keboola_client.storage_client.verify_token = AsyncMock(
            return_value={'owner': {'features': []}, 'admin': {'role': 'admin'}}
        )
        mcp_context_client.fastmcp = SimpleNamespace(get_tool=AsyncMock(return_value=_tool(tool_name)))
        context = MiddlewareContext(
            message=SimpleNamespace(name=tool_name, arguments={}),
            fastmcp_context=mcp_context_client,
            method='tools/call',
        )
        expected = MagicMock()

        with patch('keboola_mcp_server.mcp.get_http_request_or_none', return_value=self._request(directory_profile)):
            if expect_denied:
                with pytest.raises(ToolError, match='not available in the Keboola plugin'):
                    await self._call_through_chain(context, AsyncMock(return_value=expected))
                keboola_client.storage_client.verify_token.assert_not_called()
            else:
                assert await self._call_through_chain(context, AsyncMock(return_value=expected)) is expected

    @pytest.mark.asyncio
    async def test_call_tool_checks_the_resolved_name(self, mcp_context_client) -> None:
        """The allow-list is checked against the tool the server resolves the requested name to."""
        mcp_context_client.fastmcp = SimpleNamespace(get_tool=AsyncMock(return_value=_tool('run_sync_action')))
        context = MiddlewareContext(
            message=SimpleNamespace(name='get_tables', arguments={}),
            fastmcp_context=mcp_context_client,
            method='tools/call',
        )

        with (
            patch('keboola_mcp_server.mcp.get_http_request_or_none', return_value=self._request(True)),
            pytest.raises(ToolError, match='"run_sync_action" is not available in the Keboola plugin'),
        ):
            await self._call_through_chain(context, AsyncMock())

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('tool_name', 'arguments', 'expect_verified'),
        [
            # bootstrap tool: exempt from token verification
            ('get_accessible_projects', {}, False),
            # gated tool: verified and checked against role, features and branch
            ('run_job', {'component_id': 'keboola.flow', 'configuration_id': '1'}, True),
        ],
    )
    async def test_call_allowed_tool(
        self, mcp_context_client, keboola_client, tool_name: str, arguments: dict[str, Any], expect_verified: bool
    ) -> None:
        """A plugin session reaches the tools on the allow-list."""
        keboola_client.bearer_token = 'kbc_at_abc'
        keboola_client.storage_client.verify_token = AsyncMock(
            return_value={'owner': {'features': []}, 'admin': {'role': 'admin'}}
        )
        mcp_context_client.fastmcp = SimpleNamespace(get_tool=AsyncMock(return_value=_tool(tool_name)))
        context = MiddlewareContext(
            message=SimpleNamespace(name=tool_name, arguments=arguments),
            fastmcp_context=mcp_context_client,
            method='tools/call',
        )
        expected = MagicMock()
        call_next = AsyncMock(return_value=expected)

        with patch('keboola_mcp_server.mcp.get_http_request_or_none', return_value=self._request(True)):
            assert await self._call_through_chain(context, call_next) is expected

        call_next.assert_awaited_once()
        assert keboola_client.storage_client.verify_token.called is expect_verified

    @pytest.mark.asyncio
    @pytest.mark.parametrize('tool_name', [*EXCLUDED, *EXCLUDED_GENERIC_CONFIG_TOOLS])
    async def test_call_tool_refused_before_the_project_scope(
        self, mcp_context_client, keboola_client, tool_name: str
    ) -> None:
        """With a confirmed multi-project scope, an excluded tool gets the directory message, not a project swap, a
        "Pass project_id" error or a per-project failure from `MultiProjectMiddleware`."""
        mcp_context_client.session.state[SCOPE_KEY] = SessionScope(project_ids=[11, 22], confirmed=True)
        # A read tool would fan out across both projects, a write tool asks which project to target.
        tool = _tool(tool_name, read_only=tool_name == 'get_data_app_preview_link')
        mcp_context_client.fastmcp = SimpleNamespace(get_tool=AsyncMock(return_value=tool))
        context = MiddlewareContext(
            message=SimpleNamespace(name=tool_name, arguments={}),
            fastmcp_context=mcp_context_client,
            method='tools/call',
        )
        call_next = AsyncMock()

        with (
            patch('keboola_mcp_server.mcp.get_http_request_or_none', return_value=self._request(True)),
            patch.object(MultiProjectMiddleware, '_swap_project', AsyncMock()) as swap,
            pytest.raises(ToolError, match='not available in the Keboola plugin'),
        ):
            await self._call_through_chain(context, call_next)

        swap.assert_not_awaited()
        call_next.assert_not_awaited()
        keboola_client.storage_client.verify_token.assert_not_called()

    @pytest.mark.asyncio
    async def test_the_listed_tools_name_only_listed_tools(self, mcp_context_client) -> None:
        """DMD-2512: nothing a plugin session lists (descriptions, parameter and output schemas) names a tool it does
        not have; every other session lists the texts that name them, unchanged."""
        from keboola_mcp_server.server import create_server

        mcp = create_server(Config(), runtime_info=ServerRuntimeInfo(transport='stdio'))
        registered = await mcp.list_tools(run_middleware=False)
        hidden = {t.name for t in registered} - DIRECTORY_TOOLS
        mcp_context_client.fastmcp = mcp
        # A bootstrap session: lists every tool without a token verification.
        del mcp_context_client.session.state[KeboolaClient.STATE_KEY]

        async def tools_list(directory_profile: bool) -> dict[str, str]:
            """What tools/list sends to the client, per tool."""
            with patch(
                'keboola_mcp_server.mcp.get_http_request_or_none', return_value=self._request(directory_profile)
            ):
                listed = await ToolsFilteringMiddleware().on_list_tools(
                    SimpleNamespace(fastmcp_context=mcp_context_client), AsyncMock(return_value=registered)
                )
            return {t.name: json.dumps(t.to_mcp_tool().model_dump(mode='json')) for t in listed}

        directory, regular = await tools_list(True), await tools_list(False)

        assert regular == {t.name: json.dumps(t.to_mcp_tool().model_dump(mode='json')) for t in registered}
        assert not any('<!--' in text for text in (*directory.values(), *regular.values()))
        assert {name: [h for h in hidden if h in text] for name, text in directory.items()} == {
            name: [] for name in DIRECTORY_TOOLS
        }
        # Exactly the tools that name a hidden tool to every other session, or whose arguments the profile limits, have
        # a directory variant.
        names_hidden = {name for name in DIRECTORY_TOOLS if any(h in regular[name] for h in hidden)}
        assert names_hidden | DIRECTORY_ARGUMENT_VALUES.keys() == {
            name for name in DIRECTORY_TOOLS if directory[name] != regular[name]
        }
        assert names_hidden == {
            'create_sql_transformation',
            'deploy_data_app',
            'get_data_apps',
            'modify_streamlit_data_app',
            'search',
            'update_sql_transformation',
        }
        run_job = json.loads(directory['run_job'])['input_schema']['properties']['component_id']
        assert run_job['enum'] == [
            'keboola.snowflake-transformation',
            'keboola.google-bigquery-transformation',
            'keboola.flow',
            'keboola.orchestrator',
        ]
        assert 'enum' not in json.loads(regular['run_job'])['input_schema']['properties']['component_id']

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('component_id', 'directory_profile', 'expect_denied'),
        [
            ('keboola.ex-generic-v2', True, True),
            ('keboola.python-transformation-v2', True, True),
            (None, True, True),
            ('keboola.ex-generic-v2', False, False),
            ('keboola.google-bigquery-transformation', True, False),
            ('keboola.orchestrator', True, False),
        ],
    )
    async def test_run_job_starts_only_sql_transformations_and_flows(
        self,
        mcp_context_client,
        keboola_client,
        component_id: str | None,
        directory_profile: bool,
        expect_denied: bool,
    ) -> None:
        """In a plugin session `run_job` is no generic executor: it starts only what the directory tools create. The
        refusal comes before the token verification and the tool."""
        keboola_client.bearer_token = 'kbc_at_abc'
        keboola_client.storage_client.verify_token = AsyncMock(
            return_value={'owner': {'features': []}, 'admin': {'role': 'admin'}}
        )
        mcp_context_client.fastmcp = SimpleNamespace(get_tool=AsyncMock(return_value=_tool('run_job')))
        arguments = {'configuration_id': '1'} | ({'component_id': component_id} if component_id else {})
        context = MiddlewareContext(
            message=SimpleNamespace(name='run_job', arguments=arguments),
            fastmcp_context=mcp_context_client,
            method='tools/call',
        )
        call_next = AsyncMock(return_value=MagicMock())

        with patch('keboola_mcp_server.mcp.get_http_request_or_none', return_value=self._request(directory_profile)):
            if expect_denied:
                with pytest.raises(ToolError, match='"run_job" accepts only these values of "component_id"'):
                    await self._call_through_chain(context, call_next)
                call_next.assert_not_called()
                keboola_client.storage_client.verify_token.assert_not_called()
            else:
                await self._call_through_chain(context, call_next)
                call_next.assert_awaited_once()

    @pytest.mark.parametrize('component_id', sorted(_UNSUITABLE_COMPONENTS_MESSAGES))
    @pytest.mark.parametrize('runtime', [None, {'workspace': {'enabled': True}}])
    @pytest.mark.parametrize('directory_profile', [True, False])
    def test_check_suitable_names_only_directory_tools(
        self, component_id: str, runtime: dict[str, Any] | None, directory_profile: bool
    ) -> None:
        """DMD-2512: the rejection of a specialized component by the generic config tools points a plugin session only to
        tools it has; every other session still gets `modify_python_js_data_app` for a data app."""
        with (
            patch('keboola_mcp_server.mcp.get_http_request_or_none', return_value=self._request(directory_profile)),
            pytest.raises(ValueError, match='cannot be used with') as error,
        ):
            check_suitable('update_config', component_id, runtime=runtime)

        named = [name for name in self.EXCLUDED if name in str(error.value)]
        if directory_profile or component_id != DATA_APP_COMPONENT_ID:
            assert named == []
        else:
            assert named == ['modify_python_js_data_app']
        # A plugin session that tries to toggle a data app's Storage access gets its own answer, not the redirect.
        storage_access_answer = "A data app's Storage access cannot be changed here; tell the user so." in str(
            error.value
        )
        assert storage_access_answer is (
            directory_profile and component_id == DATA_APP_COMPONENT_ID and runtime is not None
        )
        secrets_answer = "To set a data app's secrets, use the `secrets` argument of " + (
            '`modify_streamlit_data_app`.'
            if directory_profile
            else '`modify_python_js_data_app` / `modify_streamlit_data_app`.'
        )
        assert (secrets_answer in str(error.value)) is (
            component_id == DATA_APP_COMPONENT_ID and not storage_access_answer
        )

    @pytest.mark.parametrize('sql_dialect', ['', 'Snowflake', 'BigQuery'])
    def test_the_directory_instructions_name_only_directory_tools(self, sql_dialect: str) -> None:
        """What a plugin session reads (the server instructions and the project system prompt) never sends it to a tool
        it does not have; the prompt of every other session still names them."""
        from keboola_mcp_server.resources.prompts import _build_dialect_section, get_project_system_prompt, load_prompt
        from keboola_mcp_server.server import create_server

        mcp = create_server(Config(), runtime_info=ServerRuntimeInfo(transport='stdio'))
        hidden = {t.name for t in asyncio.run(mcp.list_tools(run_middleware=False))} - DIRECTORY_TOOLS
        directory_prompt = get_project_system_prompt(sql_dialect, directory=True)
        regular_prompt = get_project_system_prompt(sql_dialect)

        for text in (mcp.instructions, directory_prompt):
            assert [name for name in hidden if name in text] == []
        assert 'run_sync_action' in regular_prompt
        assert '<!--' not in directory_prompt
        assert '<!--' not in regular_prompt

        # Every other session reads the prompt file byte for byte without the marker lines and the `only` blocks.
        # Stripped line by line here, independently of the regular expressions in `prompts/__init__.py`.
        expected, in_only_block = [], False
        for line in load_prompt('project_system_prompt.md').splitlines(keepends=True):
            if line == '<!-- directory:only -->\n':
                in_only_block = True
            elif line == '<!-- /directory:only -->\n':
                in_only_block = False
            elif line not in ('<!-- directory:omit -->\n', '<!-- /directory:omit -->\n') and not in_only_block:
                expected.append(line)
        assert len(expected) < len(load_prompt('project_system_prompt.md').splitlines())
        prefix = _build_dialect_section(sql_dialect) + '\n\n---\n\n' if sql_dialect else ''
        assert regular_prompt == prefix + ''.join(expected)


class TestUnauthorizedDropsARevokedSession:
    """A confirmed agent project revokes the session that created it, so its access token 401s
    while it still looks fresh -- the expiry-driven refresh never runs (agent_provisioning RFC).

    Deleting a credential is destructive, so these cover both directions: the revoked session is
    dropped, and everything that only *looks* like it (a per-request token, a transient failure,
    a scope-related 401) is not.
    """

    CONFIG = Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_revoked')

    @staticmethod
    def _tokens(access_token: str = 'kbc_at_revoked') -> TokenSet:
        return TokenSet(access_token=access_token, refresh_token='kbc_rt_x', expires_at=time.time() + 3600)

    @staticmethod
    def _http_error(status: int) -> httpx.HTTPStatusError:
        return httpx.HTTPStatusError(str(status), request=MagicMock(), response=MagicMock(status_code=status))

    @pytest.mark.asyncio
    @pytest.mark.parametrize('status', [401, 403])
    async def test_a_dead_credential_is_dropped(self, status: int) -> None:
        with (
            patch('keboola_mcp_server.mcp.load_tokens', return_value=self._tokens()),
            patch('keboola_mcp_server.mcp.introspect_token', AsyncMock(side_effect=self._http_error(status))),
            patch('keboola_mcp_server.mcp.forget_rejected_access_token', AsyncMock(return_value=True)) as forget,
        ):
            await SessionStateMiddleware._handle_unauthorized(self.CONFIG)

        forget.assert_awaited_once_with('https://connection.keboola.com', 'kbc_at_revoked')

    @pytest.mark.asyncio
    async def test_a_scope_related_401_keeps_the_credential(self) -> None:
        # Introspection still works -> the credential is valid and the 401 was about something
        # else (an unconfirmed/stale project scope). Dropping it would force a needless re-login.
        with (
            patch('keboola_mcp_server.mcp.load_tokens', return_value=self._tokens()),
            patch('keboola_mcp_server.mcp.introspect_token', AsyncMock(return_value=MagicMock())),
            patch('keboola_mcp_server.mcp.forget_rejected_access_token', AsyncMock()) as forget,
        ):
            await SessionStateMiddleware._handle_unauthorized(self.CONFIG)

        forget.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'failure',
        [
            httpx.ConnectTimeout('connection timed out'),
            httpx.HTTPStatusError('503', request=MagicMock(), response=MagicMock(status_code=503)),
        ],
        ids=['transport_error', 'server_error'],
    )
    async def test_an_unverifiable_credential_is_kept(self, failure: Exception) -> None:
        # Connection could not answer "is this token still valid?" -- that is not evidence the
        # credential is dead, and deleting it over a blip would force a needless re-login.
        with (
            patch('keboola_mcp_server.mcp.load_tokens', return_value=self._tokens()),
            patch('keboola_mcp_server.mcp.introspect_token', AsyncMock(side_effect=failure)),
            patch('keboola_mcp_server.mcp.forget_rejected_access_token', AsyncMock()) as forget,
        ):
            await SessionStateMiddleware._handle_unauthorized(self.CONFIG)

        forget.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_a_per_request_token_never_touches_the_stored_session(self) -> None:
        # A token supplied by a header is not this session's stored credential; its 401 says
        # nothing about the stored one.
        with (
            patch('keboola_mcp_server.mcp.load_tokens', return_value=self._tokens('kbc_at_someone_elses')),
            patch('keboola_mcp_server.mcp.introspect_token', AsyncMock()) as introspect,
            patch('keboola_mcp_server.mcp.forget_rejected_access_token', AsyncMock()) as forget,
        ):
            await SessionStateMiddleware._handle_unauthorized(self.CONFIG)

        introspect.assert_not_awaited()
        forget.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_nothing_is_dropped_without_a_stored_session(self) -> None:
        with (
            patch('keboola_mcp_server.mcp.load_tokens', return_value=None),
            patch('keboola_mcp_server.mcp.introspect_token', AsyncMock()) as introspect,
            patch('keboola_mcp_server.mcp.forget_rejected_access_token', AsyncMock()) as forget,
        ):
            await SessionStateMiddleware._handle_unauthorized(self.CONFIG)

        introspect.assert_not_awaited()
        forget.assert_not_awaited()


@pytest.mark.parametrize(
    ('error', 'expected'),
    [
        (httpx.HTTPStatusError('401', request=MagicMock(), response=MagicMock(status_code=401)), True),
        (httpx.HTTPStatusError('403', request=MagicMock(), response=MagicMock(status_code=403)), False),
        (ValueError('nothing to do with HTTP'), False),
    ],
)
def test_is_unauthorized_direct(error: Exception, expected: bool) -> None:
    assert _is_unauthorized(error) is expected


def test_is_unauthorized_through_the_cause_chain() -> None:
    # `tool_errors()` re-raises most failures as a ToolError wrapping the original.
    original = httpx.HTTPStatusError('401', request=MagicMock(), response=MagicMock(status_code=401))
    try:
        try:
            raise original
        except httpx.HTTPStatusError as e:
            raise ToolError('call failed') from e
    except ToolError as wrapped:
        assert _is_unauthorized(wrapped) is True


class TestProvisionedSessionIsPickedUpByTheNextRequest:
    """The request right after `create_project` must already work against the new project, with no
    restart and no further user action (agent_provisioning RFC, requirement 4).

    Drives the real `on_request` against a real credential file -- the one thing the tool-level
    tests cannot show, since they stop at `save_tokens`.
    """

    STACK = 'https://connection.test.keboola.com'

    @pytest.fixture
    def provisioned_store(self, tmp_path, monkeypatch) -> None:
        """The credential file exactly as `create_project` leaves it."""
        monkeypatch.setattr(auth_login, '_CREDENTIALS_PATH', tmp_path / 'credentials.json')
        save_tokens(
            self.STACK,
            TokenSet(
                access_token='kbc_at_sess-9_secret',
                refresh_token='kbc_rt_sess-9_secret',
                expires_at=time.time() + 3600,
                session_id='sess-9',
                project_ids=[4321],
            ),
        )

    @pytest.mark.asyncio
    async def test_the_next_tool_call_is_signed_in_and_pinned_to_the_new_project(self, provisioned_store: None) -> None:
        server_state = ServerState(
            # No token: the server is still running in bootstrap mode, exactly as it started.
            config=Config(storage_api_url=self.STACK),
            runtime_info=ServerRuntimeInfo(transport='stdio'),
        )
        ctx = MagicMock(spec=Context)
        ctx.session = SimpleNamespace(state={})
        ctx.request_context.lifespan_context = server_state
        context = SimpleNamespace(message=SimpleNamespace(), method='tools/call', fastmcp_context=ctx)

        captured: list[Config] = []

        async def fake_create_session_state(cfg, _runtime_info, readonly=None, **_kwargs):
            captured.append(cfg)
            return {}

        middleware = SessionStateMiddleware()
        with (
            patch.object(middleware, 'create_session_state', side_effect=fake_create_session_state),
            patch('keboola_mcp_server.mcp.get_http_request_or_none', return_value=None),
        ):
            await middleware.on_request(context, AsyncMock(return_value=object()))

        # Signed in: the stored session's access token, with no header and no env to supply one.
        assert captured[0].storage_token == 'kbc_at_sess-9_secret'
        # Pinned to the provisioned project, and confirmed -- so the ask-first scope gate in
        # MultiProjectMiddleware lets data tools straight through.
        assert captured[0].project_id == '4321'
        scope = ctx.session.state[SCOPE_KEY]
        assert scope.project_ids == [4321]
        assert scope.confirmed is True


@pytest.mark.asyncio
async def test_session_state_project_id_is_stamped_on_log_records(caplog):
    """Every log record of the request carries `project_id`, so DD can filter errors by project."""
    install_project_id_log_field()
    await SessionStateMiddleware.create_session_state(
        Config(storage_api_url='https://connection.test.keboola.com', project_id='451'),
        ServerRuntimeInfo(transport='stdio'),
        own_stack_storage_api_url=None,
    )

    logging.getLogger('keboola_mcp_server.test').warning('something failed')

    assert [r.project_id for r in caplog.records if r.getMessage() == 'something failed'] == ['451']


@pytest.mark.parametrize('tool_cls', [PlainFunctionTool, ToonCompactFunctionTool])
def test_function_tool_keeps_whole_docstring(tool_cls: type) -> None:
    """Sections such as `EXAMPLES:` must stay in the description (fastmcp >= 4.1.2 would cut them)."""

    async def my_tool() -> str:
        """Does a thing.

        EXAMPLES:
        - do it
        """
        return 'ok'

    description = tool_cls.from_function(my_tool).description

    assert description == 'Does a thing.\n\nEXAMPLES:\n- do it'


@pytest.mark.parametrize(
    ('token_info', 'expected'),
    [
        ({'owner': {'id': 1}, 'admin': {'id': 10, 'role': 'admin'}}, True),
        ({'owner': {'id': 1}, 'admin': {'id': 10, 'role': 'readOnly'}}, True),
        # an integration, data app or Kai token names no user of the project
        ({'owner': {'id': 1}}, False),
        ({'owner': {'id': 1}, 'admin': {}}, False),
        ({'owner': {'id': 1}, 'admin': None}, False),
    ],
)
@pytest.mark.parametrize('published_by_middleware', [True, False])
@pytest.mark.asyncio
async def test_is_admin_own_token(
    keboola_client: KeboolaClient, token_info: dict[str, Any], expected: bool, published_by_middleware: bool
) -> None:
    keboola_client.storage_client.verify_token = AsyncMock(return_value=token_info)
    token = TOKEN_INFO_VAR.set(token_info if published_by_middleware else None)
    try:
        assert await is_admin_own_token(keboola_client) is expected
    finally:
        TOKEN_INFO_VAR.reset(token)

    assert keboola_client.storage_client.verify_token.await_count == (0 if published_by_middleware else 1)
