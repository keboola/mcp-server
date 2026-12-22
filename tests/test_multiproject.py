import logging
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from fastmcp import Context
from fastmcp.exceptions import ToolError
from fastmcp.exceptions import ValidationError as FastMCPValidationError
from fastmcp.tools import ToolResult
from mcp import types as mt
from pydantic import ValidationError as PydanticValidationError

from keboola_mcp_server.clients.auth_bridge import StorageTokenResolver
from keboola_mcp_server.clients.client import KeboolaClient
from keboola_mcp_server.config import Config, ServerRuntimeInfo
from keboola_mcp_server.mcp import WORKSPACE_SCOPE, ServerState, is_read_only_tool
from keboola_mcp_server.multiproject import _NO_FANOUT_TOOLS, MultiProjectMiddleware
from keboola_mcp_server.scope import SCOPE_KEY, SessionScope
from keboola_mcp_server.server import create_server
from keboola_mcp_server.tools.constants import BOOTSTRAP_TOOLS, MERGE_REQUEST_SESSION_BOUND_TOOLS
from keboola_mcp_server.workspace import WorkspaceManager
from tests.conftest import CANARY, formatted_logs


def _tool(name: str, read_only: bool = False, tags: set[str] | None = None) -> MagicMock:
    tool = MagicMock()
    tool.name = name
    tool.tags = tags or set()
    if read_only:
        tool.annotations.read_only_hint = True
    else:
        tool.annotations = None
    return tool


class TestWriteToolsDeclareProjectId:
    """The middleware routes a write by its `project_id` argument but only the tool signature can advertise it."""

    @pytest.mark.asyncio
    async def test_every_write_tool_declares_project_id(self) -> None:
        server = create_server(
            Config(storage_api_url='https://connection.keboola.com'),
            runtime_info=ServerRuntimeInfo(transport='streamable-http'),
        )
        exempt = BOOTSTRAP_TOOLS | _NO_FANOUT_TOOLS | MERGE_REQUEST_SESSION_BOUND_TOOLS

        tools = await server.local_provider.list_tools()

        missing = sorted(
            tool.name
            for tool in tools
            if not is_read_only_tool(tool)
            and tool.name not in exempt
            and 'project_id' not in (tool.parameters or {}).get('properties', {})
        )
        assert missing == [], f'write tools without a `project_id` argument fail in a multi-project scope: {missing}'


class TestMultiProjectMiddleware:
    """Read tools fan out across the scoped projects; writes and single-project scope do not."""

    @staticmethod
    def _ctx(
        scope: SessionScope | None,
        tool_name: str,
        read_only: bool,
        arguments: dict | None = None,
        workspace_scope: str | None = None,
    ):
        state: dict = {KeboolaClient.STATE_KEY: 'orig-client', WORKSPACE_SCOPE: workspace_scope}
        if scope is not None:
            state[SCOPE_KEY] = scope
        ctx = MagicMock(spec=Context)
        ctx.session = SimpleNamespace(state=state)
        ctx.request_context.lifespan_context = ServerState(
            config=Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_x'),
            runtime_info=ServerRuntimeInfo(transport='stdio'),
        )
        tool = MagicMock()
        tool.name = tool_name
        if read_only:
            tool.annotations.read_only_hint = True
        else:
            tool.annotations = None
        ctx.fastmcp.get_tool = AsyncMock(return_value=tool)
        message = SimpleNamespace(name=tool_name, arguments=arguments if arguments is not None else {})
        context = SimpleNamespace(message=message, fastmcp_context=ctx)
        return context, state

    @staticmethod
    def _result(text: str) -> ToolResult:
        return ToolResult(
            content=[mt.TextContent(type='text', text=text)],
            structured_content={'rows': [text]},
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('scope', 'tool_name', 'read_only', 'workspace_scope'),
        [
            (None, 'get_tables', True, None),
            (SessionScope(project_ids=[11], confirmed=True), 'get_tables', True, None),
            # write, single scoped project: project_id is optional, defaults to the active project.
            (SessionScope(project_ids=[11], confirmed=True), 'update_config', False, None),
            (SessionScope(project_ids=[11, 22], confirmed=True), 'get_accessible_projects', True, None),  # excluded
            # A strict workspace scope stays on its pinned workspace: no fan-out and no ask-first gate.
            (SessionScope(project_ids=[11, 22], confirmed=True), 'get_tables', True, 'strict'),
            (SessionScope(project_ids=[11, 22], confirmed=False), 'query_data', True, 'strict'),
        ],
        ids=[
            'no_scope',
            'single_project',
            'write_tool_single_project',
            'excluded_tool',
            'strict_workspace_scope',
            'strict_workspace_scope_unconfirmed',
        ],
    )
    async def test_passthrough_calls_once(self, scope, tool_name, read_only, workspace_scope) -> None:
        context, _ = self._ctx(scope, tool_name, read_only, workspace_scope=workspace_scope)
        calls = []

        async def call_next(_):
            calls.append(1)
            return self._result('single')

        result = await MultiProjectMiddleware().on_call_tool(context, call_next)
        assert len(calls) == 1
        assert result.content[0].text == 'single'

    @pytest.mark.asyncio
    async def test_unconfirmed_scope_blocks_data_tools(self) -> None:
        # Default (auto-leased, unconfirmed) scope: data tools are gated with an ask-first message.
        scope = SessionScope(project_ids=[11, 22], confirmed=False)
        context, _ = self._ctx(scope, 'get_tables', read_only=True)

        async def call_next(_):
            raise AssertionError('call_next must not run for a gated tool')

        with pytest.raises(ToolError, match='no scope has been confirmed'):
            await MultiProjectMiddleware().on_call_tool(context, call_next)

    @pytest.mark.asyncio
    async def test_unconfirmed_scope_allows_bootstrap_tools(self) -> None:
        scope = SessionScope(project_ids=[11, 22], confirmed=False)
        context, _ = self._ctx(scope, 'get_accessible_projects', read_only=True)
        calls = []

        async def call_next(_):
            calls.append(1)
            return self._result('projects')

        result = await MultiProjectMiddleware().on_call_tool(context, call_next)
        assert len(calls) == 1
        assert result.content[0].text == 'projects'

    @pytest.mark.asyncio
    async def test_write_tool_targets_named_project(self) -> None:
        # 2+ scoped projects, project_id names a non-active one: the client (and workspace) are
        # swapped to that project for the single call, then restored.
        scope = SessionScope(project_ids=[11, 22], scoped_token='kbc_at_s', confirmed=True)
        context, state = self._ctx(scope, 'update_config', read_only=False, arguments={'project_id': '22'})
        active_clients: list = []

        async def call_next(_):
            active_clients.append(state[KeboolaClient.STATE_KEY])
            return self._result('updated')

        with (
            patch.object(
                MultiProjectMiddleware,
                'client_for_project',
                AsyncMock(side_effect=lambda _ss, _url, _token, pid, _ro, **_kw: f'client-{pid}'),
            ),
            patch.object(WorkspaceManager, 'create', AsyncMock(return_value='wsm')),
        ):
            result = await MultiProjectMiddleware().on_call_tool(context, call_next)

        assert active_clients == ['client-22']
        assert state[KeboolaClient.STATE_KEY] == 'orig-client'  # restored
        assert result.content[0].text == 'updated'

    @pytest.mark.asyncio
    async def test_write_tool_no_swap_for_active_project(self) -> None:
        # project_id names the already-active (first) project: no client swap needed.
        scope = SessionScope(project_ids=[11, 22], confirmed=True)
        context, _state = self._ctx(scope, 'update_config', read_only=False, arguments={'project_id': '11'})
        calls = []

        async def call_next(_):
            calls.append(1)
            return self._result('updated')

        with patch.object(MultiProjectMiddleware, 'client_for_project', AsyncMock()) as client_for_project:
            result = await MultiProjectMiddleware().on_call_tool(context, call_next)

        client_for_project.assert_not_called()
        assert len(calls) == 1
        assert result.content[0].text == 'updated'

    @pytest.mark.asyncio
    async def test_write_tool_ambiguous_without_project_id_raises(self) -> None:
        scope = SessionScope(project_ids=[11, 22], confirmed=True)
        context, _ = self._ctx(scope, 'update_config', read_only=False, arguments={})

        async def call_next(_):
            raise AssertionError('call_next must not run for an ambiguous write')

        with pytest.raises(ToolError, match='2 projects are scoped'):
            await MultiProjectMiddleware().on_call_tool(context, call_next)

    @pytest.mark.asyncio
    async def test_branch_only_merge_request_tool_targets_active_project_without_project_id(self) -> None:
        """The five session-bound MR tools declare no project_id: in a 2+ project scope they must still run
        (against the active project's session branch) instead of failing as ambiguous."""
        scope = SessionScope(project_ids=[11, 22], confirmed=True)
        context, state = self._ctx(scope, 'merge_merge_request', read_only=False, arguments={})
        expected = self._result('merged')

        async def call_next(_):
            assert state[KeboolaClient.STATE_KEY] == 'orig-client'  # the active project's client, no swap
            return expected

        result = await MultiProjectMiddleware().on_call_tool(context, call_next)

        assert result is expected

    @pytest.mark.asyncio
    async def test_write_tool_project_id_outside_scope_raises(self) -> None:
        scope = SessionScope(project_ids=[11, 22], confirmed=True)
        context, _ = self._ctx(scope, 'update_config', read_only=False, arguments={'project_id': '33'})

        async def call_next(_):
            raise AssertionError('call_next must not run for an out-of-scope project_id')

        with pytest.raises(ToolError, match='outside the current scope'):
            await MultiProjectMiddleware().on_call_tool(context, call_next)

    @pytest.mark.asyncio
    async def test_get_project_info_targets_named_project(self) -> None:
        # Same single-target resolution as a write tool: 2+ scoped projects, project_id names a
        # non-active one -- swap to it for the call, then restore.
        scope = SessionScope(project_ids=[11, 22], scoped_token='kbc_at_s', confirmed=True)
        context, state = self._ctx(scope, 'get_project_info', read_only=True, arguments={'project_id': '22'})
        active_clients: list = []

        async def call_next(_):
            active_clients.append(state[KeboolaClient.STATE_KEY])
            return self._result('info')

        with (
            patch.object(
                MultiProjectMiddleware,
                'client_for_project',
                AsyncMock(side_effect=lambda _ss, _url, _token, pid, _ro, **_kw: f'client-{pid}'),
            ),
            patch.object(WorkspaceManager, 'create', AsyncMock(return_value='wsm')),
        ):
            result = await MultiProjectMiddleware().on_call_tool(context, call_next)

        assert active_clients == ['client-22']
        assert state[KeboolaClient.STATE_KEY] == 'orig-client'  # restored
        assert result.content[0].text == 'info'

    @pytest.mark.asyncio
    async def test_get_project_info_defaults_for_single_scoped_project(self) -> None:
        # Single scoped project, no project_id given: defaults to it, no swap.
        scope = SessionScope(project_ids=[11], confirmed=True)
        context, _ = self._ctx(scope, 'get_project_info', read_only=True, arguments={})
        calls = []

        async def call_next(_):
            calls.append(1)
            return self._result('info')

        with patch.object(MultiProjectMiddleware, 'client_for_project', AsyncMock()) as client_for_project:
            result = await MultiProjectMiddleware().on_call_tool(context, call_next)

        client_for_project.assert_not_called()
        assert len(calls) == 1
        assert result.content[0].text == 'info'

    @pytest.mark.asyncio
    async def test_get_project_info_ambiguous_without_project_id_raises(self) -> None:
        scope = SessionScope(project_ids=[11, 22], confirmed=True)
        context, _ = self._ctx(scope, 'get_project_info', read_only=True, arguments={})

        async def call_next(_):
            raise AssertionError('call_next must not run for an ambiguous get_project_info')

        with pytest.raises(ToolError, match='2 projects are scoped'):
            await MultiProjectMiddleware().on_call_tool(context, call_next)

    @pytest.mark.parametrize(
        ('pinned_workspace_id', 'expected_workspace_ids'),
        [
            (None, [None, None]),
            # The session's pin names a workspace of the active project (11) only.
            ('77', ['77', None]),
        ],
    )
    @pytest.mark.asyncio
    async def test_read_tool_fans_out_per_project(self, pinned_workspace_id, expected_workspace_ids) -> None:
        scope = SessionScope(
            project_ids=[11, 22], scoped_token='kbc_at_s', scoped_expires_at=time.time() + 3600, confirmed=True
        )
        context, state = self._ctx(scope, 'get_tables', read_only=True)
        original_workspace = None
        if pinned_workspace_id is not None:
            original_workspace = WorkspaceManager(MagicMock(spec=KeboolaClient), workspace_id=pinned_workspace_id)
            state[WorkspaceManager.STATE_KEY] = original_workspace
        active_clients: list = []
        active_workspaces: list = []

        async def call_next(_):
            active_clients.append(state[KeboolaClient.STATE_KEY])
            active_workspaces.append(state[WorkspaceManager.STATE_KEY])
            return self._result('rows')

        with (
            patch.object(
                MultiProjectMiddleware,
                'client_for_project',
                AsyncMock(side_effect=lambda _ss, _url, _token, pid, _ro, **_kw: f'client-{pid}'),
            ),
            patch.object(
                WorkspaceManager,
                'create',
                AsyncMock(side_effect=lambda client, *_args, **_kwargs: f'wsm-{client}'),
            ) as ws_create,
        ):
            result = await MultiProjectMiddleware().on_call_tool(context, call_next)

        # Ran once per project, each against that project's client AND workspace.
        assert active_clients == ['client-11', 'client-22']
        assert active_workspaces == ['wsm-client-11', 'wsm-client-22']
        assert [call.kwargs['workspace_id'] for call in ws_create.await_args_list] == expected_workspace_ids
        # Active client and workspace restored afterwards.
        assert state[KeboolaClient.STATE_KEY] == 'orig-client'
        assert state.get(WorkspaceManager.STATE_KEY) is original_workspace
        # Per-project results are labelled in the text content.
        texts = [c.text for c in result.content]
        assert texts == ['=== project 11 ===', 'rows', '=== project 22 ===', 'rows']
        # Structured output is deep-merged (list fields concatenated) so it still validates the schema.
        assert result.structured_content == {'rows': ['rows', 'rows']}

    @pytest.mark.asyncio
    async def test_swap_project_uses_active_client_url_and_sa_token_path(self, monkeypatch) -> None:
        # _swap_project must use the CURRENT request's Storage API URL (the active client's), not
        # server_state.config's startup/lifespan URL, and must pass the deployed SA token path
        # through to WorkspaceManager.create exactly like create_session_state does.
        monkeypatch.setenv('KBC_KUBERNETES_TOKEN_PATH', '/var/run/secrets/token')
        scope = SessionScope(project_ids=[11, 22], scoped_token='kbc_at_s', confirmed=True)
        context, state = self._ctx(scope, 'get_tables', read_only=True)
        # server_state.config carries a different (stale/absent) URL than the active request client.
        state[KeboolaClient.STATE_KEY] = KeboolaClient(
            storage_api_url='https://connection.request.keboola.com', legacy_storage_token='kbc_at_s'
        )
        seen_calls: list = []

        async def fake_client_for_project(_ss, storage_api_url, _token, pid, _ro, **_kw):
            seen_calls.append((storage_api_url, pid))
            return f'client-{pid}'

        async def call_next(_):
            return self._result('rows')

        with (
            patch.object(MultiProjectMiddleware, 'client_for_project', AsyncMock(side_effect=fake_client_for_project)),
            patch.object(WorkspaceManager, 'create', AsyncMock(return_value='wsm')) as ws_create,
        ):
            await MultiProjectMiddleware().on_call_tool(context, call_next)

        assert seen_calls == [
            ('https://connection.request.keboola.com', 11),
            ('https://connection.request.keboola.com', 22),
        ]
        for call in ws_create.await_args_list:
            assert call.kwargs.get('kubernetes_token_path') == '/var/run/secrets/token'

    @pytest.mark.asyncio
    async def test_fan_out_uses_bearer_token_not_active_project_resolved_token(self) -> None:
        # No scoped_token (auto-leased scope, or set_project_scope's exchange-failure fallback) with
        # a real active client whose .legacy_storage_token has been narrowed to the active project's
        # resolved legacy Storage token by KeboolaClient.create, while .bearer_token stays the
        # whole-stack subject token. Fanning out to a DIFFERENT project must use .bearer_token,
        # never that narrowed .legacy_storage_token -- reusing it would run the fanned-out call
        # against the WRONG project (PSGO-280).
        scope = SessionScope(project_ids=[11, 22], confirmed=True)
        context, state = self._ctx(scope, 'get_tables', read_only=True)
        state[KeboolaClient.STATE_KEY] = KeboolaClient(
            storage_api_url='https://connection.keboola.com',
            legacy_storage_token='legacy-project-11-token',
            bearer_token='kbc_at_whole_stack',
        )
        seen_tokens: list = []

        async def fake_client_for_project(_ss, _url, token, pid, _ro, **_kw):
            seen_tokens.append(token)
            return f'client-{pid}'

        async def call_next(_):
            return self._result('rows')

        with (
            patch.object(MultiProjectMiddleware, 'client_for_project', AsyncMock(side_effect=fake_client_for_project)),
            patch.object(WorkspaceManager, 'create', AsyncMock(return_value='wsm')),
        ):
            await MultiProjectMiddleware().on_call_tool(context, call_next)

        assert seen_tokens == ['kbc_at_whole_stack', 'kbc_at_whole_stack']

    @pytest.mark.asyncio
    async def test_single_target_dispatch_uses_bearer_token_not_active_project_resolved_token(self) -> None:
        # Same hazard as above, for the write/get_project_info single-target dispatch path.
        scope = SessionScope(project_ids=[11, 22], confirmed=True)
        context, state = self._ctx(scope, 'update_config', read_only=False, arguments={'project_id': '22'})
        state[KeboolaClient.STATE_KEY] = KeboolaClient(
            storage_api_url='https://connection.keboola.com',
            legacy_storage_token='legacy-project-11-token',
            bearer_token='kbc_at_whole_stack',
        )
        seen_tokens: list = []

        async def call_next(_):
            return self._result('updated')

        with (
            patch.object(
                MultiProjectMiddleware,
                'client_for_project',
                AsyncMock(
                    side_effect=lambda _ss, _url, token, pid, _ro, **_kw: seen_tokens.append(token) or f'client-{pid}'
                ),
            ),
            patch.object(WorkspaceManager, 'create', AsyncMock(return_value='wsm')),
        ):
            result = await MultiProjectMiddleware().on_call_tool(context, call_next)

        assert seen_tokens == ['kbc_at_whole_stack']
        assert result.content[0].text == 'updated'

    @pytest.mark.parametrize(
        ('tool_name', 'tool_read_only', 'arguments', 'expected_projects'),
        [
            ('get_tables', True, {}, [11, 22]),  # fan-out
            ('get_tables', True, {'project_ids': [22]}, [22]),  # non-active project
            ('update_config', False, {'project_id': '22'}, [22]),  # write on a non-active project
        ],
        ids=['fan_out_read', 'non_active_read', 'non_active_write'],
    )
    @pytest.mark.parametrize(
        ('read_only', 'expected_subject'),
        [(True, 'kbc_at_whole_stack'), (False, None)],
        ids=['read_only_scope_resolves_through_parent', 'writable_scope_resolves_through_bearer'],
    )
    @pytest.mark.asyncio
    async def test_read_only_scope_resolves_through_parent_token(
        self, tool_name, tool_read_only, arguments, expected_projects, read_only, expected_subject
    ) -> None:
        # A read-only scope keeps its read-only scoped token as the Storage Bearer, so Connection
        # enforces read-only too, and hands the auth-bridge only the writable parent as the subject.
        scope = SessionScope(project_ids=[11, 22], read_only=read_only, scoped_token='kbc_at_scoped', confirmed=True)
        context, state = self._ctx(scope, tool_name, read_only=tool_read_only, arguments=dict(arguments))
        state[KeboolaClient.STATE_KEY] = KeboolaClient(
            storage_api_url='https://connection.keboola.com',
            legacy_storage_token='legacy-project-11-token',
            bearer_token='kbc_at_whole_stack',
        )
        seen: list = []

        async def fake_client_for_project(_ss, _url, token, pid, ro, resolution_subject=None, queue_family=None):
            seen.append((pid, token, ro, resolution_subject))
            return f'client-{pid}'

        async def call_next(_):
            return self._result('rows')

        with (
            patch.object(MultiProjectMiddleware, 'client_for_project', AsyncMock(side_effect=fake_client_for_project)),
            patch.object(WorkspaceManager, 'create', AsyncMock(return_value='wsm')),
        ):
            await MultiProjectMiddleware().on_call_tool(context, call_next)

        assert seen == [(pid, 'kbc_at_scoped', read_only, expected_subject) for pid in expected_projects]

    @pytest.mark.parametrize(
        ('tool_name', 'tool_read_only', 'arguments'),
        [
            ('update_config', False, {'project_id': '22'}),  # non-active project
            ('update_config', False, {'project_id': '11'}),  # active project
            ('get_tables', True, {}),  # fan-out
        ],
        ids=['non_active_write', 'active_write', 'fan_out_read'],
    )
    @pytest.mark.asyncio
    async def test_read_only_scope_with_real_clients_refuses_writes_and_never_bridges_the_read_only_token(
        self, tool_name, tool_read_only, arguments
    ) -> None:
        scope = SessionScope(project_ids=[11, 22], read_only=True, scoped_token='kbc_at_readonly', confirmed=True)
        context, state = self._ctx(scope, tool_name, read_only=tool_read_only, arguments=dict(arguments))
        state[KeboolaClient.STATE_KEY] = KeboolaClient(
            storage_api_url='https://connection.keboola.com',
            legacy_storage_token='legacy-project-11-token',
            bearer_token='kbc_at_whole_stack',
        )
        resolver = MagicMock()
        resolver.resolve = AsyncMock(return_value='legacy-token')
        outcomes: list = []

        async def call_next(_):
            client = KeboolaClient.from_state(state)
            if not tool_read_only:
                with pytest.raises(RuntimeError, match='Forbidden POST operation on a readonly client'):
                    await client.storage_client.raw_client.post('buckets', data={'name': 'x'})
                outcomes.append('refused')
            return self._result('rows')

        with (
            patch.object(ServerState, 'storage_token_resolver', MagicMock(return_value=resolver)),
            patch.object(WorkspaceManager, 'create', AsyncMock(return_value='wsm')),
            patch('httpx.AsyncClient.post', AsyncMock(side_effect=AssertionError('a write reached the network'))),
        ):
            await MultiProjectMiddleware().on_call_tool(context, call_next)

        assert outcomes == ([] if tool_read_only else ['refused'])
        subjects = {call.kwargs['subject_token'] for call in resolver.resolve.await_args_list}
        assert subjects == {'kbc_at_whole_stack'}
        assert resolver.resolve.await_count >= 1

    @pytest.mark.parametrize(
        ('tool_name', 'tool_read_only', 'arguments'),
        [
            ('update_config', False, {'project_id': '22'}),  # non-active project write
            ('get_tables', True, {}),  # fan-out read
        ],
        ids=['non_active_write', 'fan_out_read'],
    )
    @pytest.mark.asyncio
    async def test_read_only_scope_with_pass_on_never_bridges_and_targets_get_the_scoped_token(
        self, monkeypatch, tool_name, tool_read_only, arguments
    ) -> None:
        # DMD-3510 with the pass-on switch on: the auth-bridge is never called for the queue-family
        # use, and the three targets (jobs-queue/AI-service/sync-actions) of every per-project client
        # get the credential that bounds the read-only session -- its scoped token, with the
        # project header -- never the writable parent.
        monkeypatch.setenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', 'true')
        scope = SessionScope(project_ids=[11, 22], read_only=True, scoped_token='kbc_at_readonly', confirmed=True)
        context, state = self._ctx(scope, tool_name, read_only=tool_read_only, arguments=dict(arguments))
        state[KeboolaClient.STATE_KEY] = KeboolaClient(
            storage_api_url='https://connection.keboola.com',
            legacy_storage_token='legacy-project-11-token',
            bearer_token='kbc_at_whole_stack',
        )
        resolver = MagicMock()
        resolver.resolve = AsyncMock(return_value='legacy-token')
        seen_headers: list = []

        async def call_next(_):
            client = KeboolaClient.from_state(state)
            if not tool_read_only:
                with pytest.raises(RuntimeError, match='Forbidden POST operation on a readonly client'):
                    await client.storage_client.raw_client.post('buckets', data={'name': 'x'})
            for service_client in (client.jobs_queue_client, client.ai_service_client, client.sync_actions_client):
                seen_headers.append(dict(service_client.raw_client.headers))
            return self._result('rows')

        with (
            patch.object(ServerState, 'storage_token_resolver', MagicMock(return_value=resolver)),
            patch.object(WorkspaceManager, 'create', AsyncMock(return_value='wsm')),
            patch('httpx.AsyncClient.post', AsyncMock(side_effect=AssertionError('a write reached the network'))),
        ):
            await MultiProjectMiddleware().on_call_tool(context, call_next)

        resolver.resolve.assert_not_awaited()
        assert seen_headers
        for headers in seen_headers:
            assert headers.get('Authorization') == 'Bearer kbc_at_readonly'
            assert headers.get('X-KBC-ProjectId') in {'11', '22'}
            assert 'kbc_at_whole_stack' not in str(headers)
            assert 'X-StorageAPI-Token' not in headers

    @pytest.mark.parametrize(
        ('tool_name', 'tool_read_only', 'arguments', 'expected_calls'),
        [
            ('update_config', False, {'project_id': '22'}, 1),  # non-active project write
            ('get_tables', True, {}, 2),  # fan-out read over both scoped projects
        ],
        ids=['non_active_write', 'fan_out_read'],
    )
    @pytest.mark.asyncio
    async def test_read_only_scope_without_token_with_pass_on_refuses_the_targets_and_never_sends_the_parent(
        self, monkeypatch, tool_name, tool_read_only, arguments, expected_calls
    ) -> None:
        # Review finding 1 (artifact a-9208a2a28042) in the multiproject swap path: a read-only
        # scope still WITHOUT a scoped token (on_request's mint failed or was not allowed on this
        # request) gets the refusal here too -- the swap path mints nothing (allow_mint=False adds
        # no auth round-trip). Every per-project client's three targets fail with the clear error,
        # the auth-bridge is never called, and the writable parent is never sent anywhere.
        monkeypatch.setenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', 'true')
        scope = SessionScope(project_ids=[11, 22], read_only=True, confirmed=True)
        context, state = self._ctx(scope, tool_name, read_only=tool_read_only, arguments=dict(arguments))
        state[KeboolaClient.STATE_KEY] = KeboolaClient(
            storage_api_url='https://connection.keboola.com',
            legacy_storage_token='legacy-project-11-token',
            bearer_token='kbc_at_whole_stack',
        )
        resolver = MagicMock()
        resolver.resolve = AsyncMock(return_value='legacy-token')
        refusals: list = []

        async def call_next(_):
            client = KeboolaClient.from_state(state)
            for prop in ('jobs_queue_client', 'ai_service_client', 'sync_actions_client'):
                with pytest.raises(RuntimeError, match='read-only'):
                    getattr(client, prop)
                refusals.append(prop)
            for raw in (client._jobs_queue_client, client._ai_service_client, client._sync_actions_client):
                assert 'kbc_at_whole_stack' not in str(raw.raw_client.headers)
                assert not raw.raw_client.headers.get('Authorization')
            return self._result('rows')

        with (
            patch.object(ServerState, 'storage_token_resolver', MagicMock(return_value=resolver)),
            patch.object(WorkspaceManager, 'create', AsyncMock(return_value='wsm')),
        ):
            await MultiProjectMiddleware().on_call_tool(context, call_next)

        assert len(refusals) == 3 * expected_calls
        resolver.resolve.assert_not_awaited()

    @pytest.mark.parametrize('read_only', [True, False], ids=['read_only', 'writable'])
    @pytest.mark.asyncio
    async def test_client_for_project_passes_the_resolution_subject(self, read_only) -> None:
        server_state = ServerState(
            config=Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_x'),
            runtime_info=ServerRuntimeInfo(transport='stdio'),
        )
        with patch.object(KeboolaClient, 'create', AsyncMock(return_value='client')) as create:
            await MultiProjectMiddleware.client_for_project(
                server_state,
                'https://connection.keboola.com',
                'kbc_at_readonly',
                22,
                read_only,
                resolution_subject='kbc_at_parent',
            )

        assert create.await_args.kwargs['readonly'] is (True if read_only else None)
        assert create.await_args.kwargs['storage_token'] == 'kbc_at_readonly'
        assert create.await_args.kwargs['resolution_subject'] == 'kbc_at_parent'

    @pytest.mark.asyncio
    async def test_query_data_targets_single_project_workspace(self) -> None:
        # query_data is no longer excluded: with the project_ids filter it runs once against that
        # project's own workspace, so the user can query any scoped project without re-scoping.
        scope = SessionScope(project_ids=[11, 22], scoped_token='kbc_at_s', confirmed=True)
        context, state = self._ctx(scope, 'query_data', read_only=True, arguments={'project_ids': [22]})
        seen_workspaces: list = []

        async def call_next(_):
            seen_workspaces.append(state[WorkspaceManager.STATE_KEY])
            return self._result('csv')

        with (
            patch.object(
                MultiProjectMiddleware,
                'client_for_project',
                AsyncMock(side_effect=lambda _ss, _url, _token, pid, _ro, **_kw: f'client-{pid}'),
            ),
            patch.object(
                WorkspaceManager,
                'create',
                AsyncMock(side_effect=lambda client, *_args, **_kwargs: f'wsm-{client}'),
            ),
        ):
            result = await MultiProjectMiddleware().on_call_tool(context, call_next)

        assert seen_workspaces == ['wsm-client-22']  # ran against project 22's workspace
        assert result.content[0].text == 'csv'

    @pytest.mark.asyncio
    async def test_project_filter_single_target_runs_once(self) -> None:
        # project_ids filter narrows a multi-project scope to one project: one call, that project's
        # client, and the filter is stripped from the arguments the tool receives.
        scope = SessionScope(project_ids=[11, 22, 33], scoped_token='kbc_at_s', confirmed=True)
        context, state = self._ctx(scope, 'get_tables', read_only=True, arguments={'project_ids': [22]})
        # A pin of the active project (11) must not leak into project 22.
        state[WorkspaceManager.STATE_KEY] = WorkspaceManager(MagicMock(spec=KeboolaClient), workspace_id='77')
        seen_clients: list = []
        seen_workspaces: list = []

        async def call_next(_):
            seen_clients.append(state[KeboolaClient.STATE_KEY])
            seen_workspaces.append(state[WorkspaceManager.STATE_KEY])
            return self._result('t')

        with (
            patch.object(
                MultiProjectMiddleware,
                'client_for_project',
                AsyncMock(side_effect=lambda _ss, _url, _token, pid, _ro, **_kw: f'client-{pid}'),
            ),
            patch.object(
                WorkspaceManager,
                'create',
                AsyncMock(side_effect=lambda client, *_args, **_kwargs: f'wsm-{client}'),
            ) as ws_create,
        ):
            result = await MultiProjectMiddleware().on_call_tool(context, call_next)

        assert seen_clients == ['client-22']  # ran once, against project 22 only
        assert seen_workspaces == ['wsm-client-22']  # its own workspace
        assert ws_create.await_args.kwargs['workspace_id'] is None
        assert state[KeboolaClient.STATE_KEY] == 'orig-client'  # restored
        assert 'project_ids' not in context.message.arguments  # stripped before the tool
        assert result.content[0].text == 't'  # raw single-project result, not an envelope

    @pytest.mark.asyncio
    async def test_project_filter_subset_fans_out(self) -> None:
        scope = SessionScope(project_ids=[11, 22, 33], scoped_token='kbc_at_s', confirmed=True)
        context, state = self._ctx(scope, 'get_tables', read_only=True, arguments={'project_ids': [11, 33]})
        seen_clients: list = []

        async def call_next(_):
            seen_clients.append(state[KeboolaClient.STATE_KEY])
            return self._result('t')

        with (
            patch.object(
                MultiProjectMiddleware,
                'client_for_project',
                AsyncMock(side_effect=lambda _ss, _url, _token, pid, _ro, **_kw: f'client-{pid}'),
            ),
            patch.object(
                WorkspaceManager,
                'create',
                AsyncMock(side_effect=lambda client, *_args, **_kwargs: f'wsm-{client}'),
            ),
        ):
            await MultiProjectMiddleware().on_call_tool(context, call_next)

        assert seen_clients == ['client-11', 'client-33']  # only the requested subset, in scope order

    @pytest.mark.asyncio
    async def test_project_filter_outside_scope_raises(self) -> None:
        scope = SessionScope(project_ids=[11, 22], scoped_token='kbc_at_s', confirmed=True)
        context, _ = self._ctx(scope, 'get_tables', read_only=True, arguments={'project_ids': [99]})

        async def call_next(_):
            raise AssertionError('must not run for an out-of-scope filter')

        with pytest.raises(ToolError, match='outside the current scope'):
            await MultiProjectMiddleware().on_call_tool(context, call_next)

    @pytest.mark.asyncio
    async def test_on_list_tools_injects_project_filter(self) -> None:
        scope = SessionScope(project_ids=[11, 22], confirmed=True)
        # a read fan-out tool, an excluded tool, and a write tool
        read_tool = _tool('get_tables', read_only=True)
        read_tool.parameters = {'type': 'object', 'properties': {'bucket_ids': {'type': 'array'}}}
        excluded = _tool('get_project_info', read_only=True)
        excluded.parameters = {'type': 'object', 'properties': {}}
        write_tool = _tool('update_config', read_only=False)
        write_tool.parameters = {'type': 'object', 'properties': {}}
        for t in (read_tool, excluded, write_tool):
            t.model_copy = lambda update, _t=t: SimpleNamespace(name=_t.name, parameters=update['parameters'])

        context, _ = self._ctx(scope, 'x', read_only=True)

        async def call_next(_):
            return [read_tool, excluded, write_tool]

        tools = await MultiProjectMiddleware().on_list_tools(context, call_next)
        by_name = {t.name: t for t in tools}
        assert 'project_ids' in by_name['get_tables'].parameters['properties']
        assert 'project_ids' not in by_name['get_project_info'].parameters['properties']
        assert 'project_ids' not in by_name['update_config'].parameters['properties']

    @pytest.mark.asyncio
    async def test_on_list_tools_unconfirmed_scope_lists_all_tools(self) -> None:
        # Data tools are NOT hidden before scope is confirmed: hiding relied on the client re-fetching
        # after tools/list_changed, which Claude Code doesn't do mid-session. All tools stay listed;
        # the call-time ask-first gate steers to set_project_scope instead.
        scope = SessionScope(project_ids=[11, 22], confirmed=False)
        context, _ = self._ctx(scope, 'x', read_only=True)

        async def call_next(_):
            return [
                _tool('get_accessible_projects', read_only=True),
                _tool('set_project_scope', read_only=True),
                _tool('get_tables', read_only=True),
                _tool('update_config', read_only=False),
            ]

        tools = await MultiProjectMiddleware().on_list_tools(context, call_next)
        assert {t.name for t in tools} == {
            'get_accessible_projects',
            'set_project_scope',
            'get_tables',
            'update_config',
        }

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('scope', 'workspace_scope'),
        [(None, None), (SessionScope(project_ids=[11, 22], confirmed=True), 'strict')],
        ids=['no_scope', 'strict_workspace_scope'],
    )
    async def test_on_list_tools_is_passthrough(self, scope, workspace_scope) -> None:
        # Legacy Storage-token session (no SessionScope) or a strict workspace scope: every tool stays advertised,
        # unchanged -- a strict session never fans out, so it gets no project filter either.
        context, _ = self._ctx(scope, 'x', read_only=True, workspace_scope=workspace_scope)

        async def call_next(_):
            return [_tool('get_tables', read_only=True), _tool('update_config', read_only=False)]

        tools = await MultiProjectMiddleware().on_list_tools(context, call_next)
        assert {t.name for t in tools} == {'get_tables', 'update_config'}

    @staticmethod
    def _items_result(n: int) -> ToolResult:
        return ToolResult(
            content=[mt.TextContent(type='text', text=f'{n} items')],
            structured_content={'buckets': list(range(n)), 'total': n},
        )

    def test_merge_small_keeps_full_detail(self) -> None:
        merged = MultiProjectMiddleware._merge([(11, self._items_result(2)), (22, self._items_result(3))])
        # Under the cap: per-project text envelopes + fully merged lists; counters summed.
        # Non-dict list items (plain ints here) are left alone -- nothing to attribute.
        assert merged.structured_content == {'buckets': [0, 1, 0, 1, 2], 'total': 5}
        assert [c.text for c in merged.content] == ['=== project 11 ===', '2 items', '=== project 22 ===', '3 items']

    @staticmethod
    def _dict_items_result(project_id: int, n: int) -> ToolResult:
        return ToolResult(
            content=[mt.TextContent(type='text', text=f'{n} items')],
            structured_content={'tables': [{'id': f'p{project_id}-t{i}'} for i in range(n)], 'total': n},
        )

    def test_tag_items_with_project_stamps_dict_items_only(self) -> None:
        tagged = MultiProjectMiddleware._tag_items_with_project(
            {'tables': [{'id': 't1'}, {'id': 't2'}], 'ids': [1, 2], 'total': 2}, project_id=42
        )
        assert tagged == {
            'tables': [{'id': 't1', '_scope_project_id': 42}, {'id': 't2', '_scope_project_id': 42}],
            'ids': [1, 2],  # non-dict items untouched
            'total': 2,
        }

    def test_tag_items_with_project_passes_through_non_dict_and_none(self) -> None:
        assert MultiProjectMiddleware._tag_items_with_project(None, project_id=42) is None
        assert MultiProjectMiddleware._tag_items_with_project([1, 2, 3], project_id=42) == [1, 2, 3]

    def test_merge_small_stamps_project_id_on_dict_items_in_structured_content(self) -> None:
        # Attribution must survive a client that reads only structured_content, not the text envelope.
        merged = MultiProjectMiddleware._merge(
            [(11, self._dict_items_result(11, 2)), (22, self._dict_items_result(22, 1))]
        )
        assert merged.structured_content == {
            'tables': [
                {'id': 'p11-t0', '_scope_project_id': 11},
                {'id': 'p11-t1', '_scope_project_id': 11},
                {'id': 'p22-t0', '_scope_project_id': 22},
            ],
            'total': 3,
        }

    @pytest.mark.asyncio
    async def test_fan_out_partial_failure_returns_successes_with_retry_hint(self) -> None:
        scope = SessionScope(project_ids=[11, 22], scoped_token='kbc_at_s', confirmed=True)
        context, state = self._ctx(scope, 'get_tables', read_only=True)

        async def call_next(_):
            if state[KeboolaClient.STATE_KEY] == 'client-22':
                raise RuntimeError('boom-22')
            return self._result('rows')

        with (
            patch.object(
                MultiProjectMiddleware,
                'client_for_project',
                AsyncMock(side_effect=lambda _ss, _url, _token, pid, _ro, **_kw: f'client-{pid}'),
            ),
            patch.object(
                WorkspaceManager,
                'create',
                AsyncMock(side_effect=lambda client, *_args, **_kwargs: f'wsm-{client}'),
            ),
        ):
            result = await MultiProjectMiddleware().on_call_tool(context, call_next)

        # Project 11 succeeded; project 22's failure is a retry hint, not a total failure.
        assert result.structured_content == {'rows': ['rows']}
        texts = [c.text for c in result.content]
        assert any('project 22 failed' in t and 'project_ids=[22]' in t for t in texts)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'failure',
        [RuntimeError('boom canary-s3cr3t-ai4029'), ToolError('boom canary-s3cr3t-ai4029')],
        ids=['internal_error', 'tool_error'],
    )
    async def test_fan_out_failure_log_does_not_contain_secrets(
        self, failure: Exception, caplog: pytest.LogCaptureFixture
    ) -> None:
        scope = SessionScope(project_ids=[11, 22], scoped_token='kbc_at_s', confirmed=True)
        context, state = self._ctx(
            scope, 'get_tables', read_only=True, arguments={'parameters': {'#password': 'canary-s3cr3t-ai4029'}}
        )

        async def call_next(_):
            if state[KeboolaClient.STATE_KEY] == 'client-22':
                raise failure
            return self._result('rows')

        with (
            patch.object(
                MultiProjectMiddleware,
                'client_for_project',
                AsyncMock(side_effect=lambda _ss, _url, _token, pid, _ro, **_kw: f'client-{pid}'),
            ),
            patch.object(
                WorkspaceManager,
                'create',
                AsyncMock(side_effect=lambda client, *_args, **_kwargs: f'wsm-{client}'),
            ),
        ):
            await MultiProjectMiddleware().on_call_tool(context, call_next)

        records = [r for r in caplog.records if 'Fan-out call failed' in r.getMessage()]
        assert len(records) == 1
        formatted = logging.Formatter().format(records[0])
        assert 'canary-s3cr3t-ai4029' not in formatted
        assert type(failure).__name__ in formatted
        assert 'project 22' in formatted

    @pytest.mark.asyncio
    async def test_fan_out_all_failed_raises_aggregate(self) -> None:
        scope = SessionScope(project_ids=[11, 22], scoped_token='kbc_at_s', confirmed=True)
        context, _ = self._ctx(scope, 'get_tables', read_only=True)

        async def call_next(_):
            raise RuntimeError('down')

        with (
            patch.object(
                MultiProjectMiddleware,
                'client_for_project',
                AsyncMock(side_effect=lambda _ss, _url, _token, pid, _ro, **_kw: f'client-{pid}'),
            ),
            patch.object(
                WorkspaceManager,
                'create',
                AsyncMock(side_effect=lambda client, *_args, **_kwargs: f'wsm-{client}'),
            ),
            pytest.raises(ToolError, match='failed for all 2 scoped'),
        ):
            await MultiProjectMiddleware().on_call_tool(context, call_next)

    @pytest.mark.asyncio
    async def test_fan_out_validation_error_raised_once_not_per_project(self) -> None:
        # A bad argument (e.g. get_components with no component_ids) fails identically in every
        # project, so it must surface as ONE clean validation error, not N copies + an aggregate.
        scope = SessionScope(project_ids=[11, 22], scoped_token='kbc_at_s', confirmed=True)
        context, state = self._ctx(scope, 'get_tables', read_only=True)
        calls = []

        async def call_next(_):
            calls.append(state[KeboolaClient.STATE_KEY])
            raise PydanticValidationError.from_exception_data('get_tables', [])

        with (
            patch.object(
                MultiProjectMiddleware,
                'client_for_project',
                AsyncMock(side_effect=lambda _ss, _url, _token, pid, _ro, **_kw: f'client-{pid}'),
            ),
            patch.object(
                WorkspaceManager,
                'create',
                AsyncMock(side_effect=lambda client, *_args, **_kwargs: f'wsm-{client}'),
            ),
            pytest.raises(PydanticValidationError),
        ):
            await MultiProjectMiddleware().on_call_tool(context, call_next)

        # Aborted after the first project; not retried across the rest.
        assert calls == ['client-11']

    @pytest.mark.asyncio
    async def test_fan_out_validation_error_wrapped_in_tool_error_raised_once(self) -> None:
        # In practice, `ValidationErrorMiddleware` (registered inner of this middleware -- see
        # server.py's registration order) converts a FastMCPValidationError raised during argument
        # validation into a ToolError (`raise ToolError(...) from e`) before it ever reaches this
        # middleware's except clauses, so the bare-PydanticValidationError case covered by
        # test_fan_out_validation_error_raised_once_not_per_project never actually happens on a
        # real server (reproduced live: `get_configs` called with `component_types=""`). This must
        # still surface as ONE clean error, not N duplicated copies + a confusing aggregate.
        scope = SessionScope(project_ids=[120, 512], scoped_token='kbc_at_s', confirmed=True)
        context, state = self._ctx(scope, 'get_tables', read_only=True)
        calls = []

        async def call_next(_):
            calls.append(state[KeboolaClient.STATE_KEY])
            cause = FastMCPValidationError('Found 2 validation error(s) for call[get_configs]')
            cause.__cause__ = PydanticValidationError.from_exception_data('get_configs', [])
            err = ToolError('Found 2 validation error(s) for call[get_configs]')
            err.__cause__ = cause
            raise err

        with (
            patch.object(
                MultiProjectMiddleware,
                'client_for_project',
                AsyncMock(side_effect=lambda _ss, _url, _token, pid, _ro, **_kw: f'client-{pid}'),
            ),
            patch.object(
                WorkspaceManager,
                'create',
                AsyncMock(side_effect=lambda client, *_args, **_kwargs: f'wsm-{client}'),
            ),
            pytest.raises(ToolError, match=r'^Found 2 validation error\(s\) for call\[get_configs\]$'),
        ):
            await MultiProjectMiddleware().on_call_tool(context, call_next)

        # Aborted after the first project; not retried (and duplicated) across the rest.
        assert calls == ['client-120']

    def test_merge_large_degrades_to_count_first(self, monkeypatch) -> None:
        # Lower the cap so a modest result trips the count-first path.
        monkeypatch.setattr(MultiProjectMiddleware, '_FANOUT_MAX_ITEMS', 3)
        merged = MultiProjectMiddleware._merge([(11, self._items_result(2)), (22, self._items_result(3))])
        # Single guidance note (no per-project full dump), lists truncated, counters preserved.
        assert len(merged.content) == 1
        note = merged.content[0].text
        assert 'project 11: 2' in note
        assert 'project 22: 3' in note
        assert 'search tool' in note
        assert 'project_ids' in note
        assert len(merged.structured_content['buckets']) == 3  # truncated to the cap
        assert merged.structured_content['total'] == 5  # true total preserved


class TestActiveProjectReadOnlyGuard:
    """The active-project shortcut only skips the per-project client swap when the base client
    already honors the scope's read_only -- defense in depth for the fail-open case where
    SessionStateMiddleware couldn't build the base client read-only (Security hardening RFC
    increment)."""

    @staticmethod
    def _ctx_with_client(scope: SessionScope, tool_name: str, read_only_tool: bool, client_readonly) -> tuple:
        client = MagicMock(spec=KeboolaClient)
        client.readonly = client_readonly
        client.legacy_storage_token = 'kbc_at_x'
        client.storage_api_url = 'https://connection.keboola.com'
        state: dict = {KeboolaClient.STATE_KEY: client, SCOPE_KEY: scope}
        ctx = MagicMock(spec=Context)
        ctx.session = SimpleNamespace(state=state)
        ctx.request_context.lifespan_context = ServerState(
            config=Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_x'),
            runtime_info=ServerRuntimeInfo(transport='stdio'),
        )
        tool = MagicMock()
        tool.name = tool_name
        tool.annotations.read_only_hint = read_only_tool if read_only_tool else None
        ctx.fastmcp.get_tool = AsyncMock(return_value=tool)
        message = SimpleNamespace(name=tool_name, arguments={})
        context = SimpleNamespace(message=message, fastmcp_context=ctx)
        return context, state, client

    @pytest.mark.asyncio
    async def test_skips_swap_when_base_client_already_readonly(self, mocker) -> None:
        scope = SessionScope(project_ids=[11], read_only=True, confirmed=True)
        context, _, _ = self._ctx_with_client(scope, 'get_tables', read_only_tool=True, client_readonly=True)
        swap = mocker.patch.object(MultiProjectMiddleware, '_swap_project', new=AsyncMock())

        async def call_next(_):
            return 'ok'

        await MultiProjectMiddleware().on_call_tool(context, call_next)
        swap.assert_not_called()

    @pytest.mark.asyncio
    async def test_swaps_when_base_client_is_not_readonly_despite_readonly_scope(self, mocker) -> None:
        # The fail-open case: the base client couldn't be built read-only (e.g. an older session
        # predating the fix), so the active-project shortcut must not trust it -- fall through to
        # a real per-project swap, which enforces read_only itself.
        scope = SessionScope(project_ids=[11], read_only=True, confirmed=True)
        context, state, _ = self._ctx_with_client(scope, 'get_tables', read_only_tool=True, client_readonly=None)
        state[WorkspaceManager.STATE_KEY] = WorkspaceManager(MagicMock(spec=KeboolaClient), workspace_id='77')
        swapped_workspace_ids = []

        async def fake_swap(
            state_, server_state, storage_api_url, base_token, project_id, read_only, workspace_id, **_kw
        ):
            new_client = MagicMock(spec=KeboolaClient)
            new_client.readonly = read_only or None
            state_[KeboolaClient.STATE_KEY] = new_client
            swapped_workspace_ids.append(workspace_id)

        mocker.patch.object(MultiProjectMiddleware, '_swap_project', new=AsyncMock(side_effect=fake_swap))
        mocker.patch.object(WorkspaceManager, 'create', new=AsyncMock(return_value='wsm'))

        captured_readonly = []

        async def call_next(_):
            captured_readonly.append(state[KeboolaClient.STATE_KEY].readonly)
            return 'ok'

        await MultiProjectMiddleware().on_call_tool(context, call_next)
        assert captured_readonly == [True]
        # The active project keeps the session's workspace pin.
        assert swapped_workspace_ids == ['77']


class TestClientForProject:
    """`client_for_project` just asks `ServerState.storage_token_resolver` for the (possibly-None)
    auth-bridge resolver and hands it to `KeboolaClient.create` -- the resolve-success/failure/
    no-resolver behavior itself is covered once, in
    tests/clients/test_client.py::TestKeboolaClientCreate."""

    @pytest.mark.asyncio
    async def test_uses_the_resolver_server_state_provides(self, mocker) -> None:
        server_state = ServerState(
            config=Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_x'),
            runtime_info=ServerRuntimeInfo(transport='http'),
        )
        resolver = AsyncMock(spec=StorageTokenResolver)
        resolver.resolve = AsyncMock(return_value='legacy-storage-token-789')
        get_resolver = mocker.patch.object(ServerState, 'storage_token_resolver', return_value=resolver)

        client = await MultiProjectMiddleware.client_for_project(
            server_state, 'https://connection.keboola.com', 'kbc_at_abc', 11, False
        )

        assert client.bearer_token == 'kbc_at_abc'
        assert client.legacy_storage_token == 'legacy-storage-token-789'
        resolver.resolve.assert_awaited_once_with(subject_token='kbc_at_abc', project_id=11)
        get_resolver.assert_called_once_with('https://connection.keboola.com')

    @pytest.mark.asyncio
    async def test_no_resolver_when_not_deployed(self, monkeypatch) -> None:
        monkeypatch.delenv('KBC_KUBERNETES_TOKEN_PATH', raising=False)
        server_state = ServerState(
            config=Config(storage_api_url='https://connection.keboola.com', storage_token='kbc_at_x'),
            runtime_info=ServerRuntimeInfo(transport='stdio'),
        )

        client = await MultiProjectMiddleware.client_for_project(
            server_state, 'https://connection.keboola.com', 'kbc_at_abc', 11, False
        )

        assert client.legacy_storage_token == 'kbc_at_abc'


@pytest.mark.parametrize(
    ('arguments', 'shown'),
    [
        pytest.param({'password': CANARY}, False, id='password'),
        pytest.param({'ssh_key': CANARY}, False, id='ssh_key'),
        pytest.param({'password': None, 'ssh_key': None}, True, id='unset'),
    ],
)
def test_failed_project_log_hides_a_plain_named_secret(caplog, arguments: dict, shown: bool) -> None:
    MultiProjectMiddleware._log_failed_project(1, RuntimeError(f'upstream echoed {CANARY}'), arguments)

    assert (CANARY in formatted_logs(caplog)) is shown
