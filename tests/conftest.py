import logging

import pytest
from fastmcp import Context
from fastmcp.server.context import FastMCPRequestContext
from mcp.server.session import ServerSession

from keboola_mcp_server.clients.ai_service import AIServiceClient
from keboola_mcp_server.clients.base import RawKeboolaClient
from keboola_mcp_server.clients.client import KeboolaClient
from keboola_mcp_server.clients.jobs_queue import JobsQueueClient
from keboola_mcp_server.clients.metastore import MetastoreClient
from keboola_mcp_server.clients.scheduler import SchedulerClient
from keboola_mcp_server.clients.storage import AsyncStorageClient
from keboola_mcp_server.clients.stream import StreamClient
from keboola_mcp_server.clients.sync_actions import SyncActionsClient
from keboola_mcp_server.config import Config, ServerRuntimeInfo
from keboola_mcp_server.mcp import CONVERSATION_ID, ServerState
from keboola_mcp_server.workspace import WorkspaceManager

CANARY = 'canary-s3cr3t-ai4029'


@pytest.fixture(autouse=True)
def _pass_on_switch_off_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    """The DMD-3510 pass-on switch is off unless a test sets it explicitly.

    Every pre-existing test asserts today's (switch-off) behavior, so the env var is cleared for
    the whole suite -- a developer machine or CI runner that exports it must not change what the
    suite proves. A test that exercises pass-on sets `KEBOOLA_API_PASS_ON_BEARER_ENABLED` itself.
    """
    monkeypatch.delenv('KEBOOLA_API_PASS_ON_BEARER_ENABLED', raising=False)


@pytest.fixture(autouse=True)
def _scoped_token_mint_fails_unless_mocked(monkeypatch: pytest.MonkeyPatch) -> None:
    """The read-only scoped-token mint never reaches the network in the unit suite.

    `scope.choose_queue_family_credential` mints a read-only scoped token when a read-only scope
    has none (DMD-3510 review follow-up); without this patch such a test would attempt a real
    HTTP call. The default failure is the safe direction (the call is refused, never leaked), and
    a test that exercises the mint mocks `keboola_mcp_server.scope.exchange_scoped_token` itself,
    which overrides this patch.
    """

    async def _fail_mint(*args: object, **kwargs: object) -> None:
        raise RuntimeError('scoped-token mint is not mocked in this test')

    monkeypatch.setattr('keboola_mcp_server.scope.exchange_scoped_token', _fail_mint)


def formatted_logs(caplog: pytest.LogCaptureFixture) -> str:
    formatter = logging.Formatter()
    return '\n'.join(formatter.format(record) for record in caplog.records)


@pytest.fixture
def keboola_client(mocker) -> KeboolaClient:
    """Creates mocked `KeboolaClient` instance with mocked sub-clients."""
    client = mocker.AsyncMock(KeboolaClient)
    client.storage_api_url = 'https://connection.test.keboola.com'
    client.branch_id = None
    client.project_id = None
    client.legacy_storage_token = 'test-token'
    client.bearer_token = None  # Default to no bearer token
    client.hostname_suffix = 'test.keboola.com'
    client.headers = {}
    client.with_branch_id = mocker.AsyncMock(return_value=client)
    # No project feature unless a test turns it on (an awaited mock attribute would otherwise be truthy).
    client.has_feature = mocker.AsyncMock(return_value=False)
    # New per-session flow-schema cache: default to "empty cache" so resolve_flow_schema()
    # always exercises the (patched) fetch_component in tests instead of returning a MagicMock.
    client.get_cached_flow_schema = mocker.Mock(return_value=None)
    client.cache_flow_schema = mocker.Mock()

    # Mock API clients
    client.storage_client = mocker.AsyncMock(AsyncStorageClient)
    client.storage_client.project_id.return_value = '69420'
    client.jobs_queue_client = mocker.AsyncMock(JobsQueueClient)
    client.ai_service_client = mocker.AsyncMock(AIServiceClient)
    client.scheduler_client = mocker.AsyncMock(SchedulerClient)
    client.sync_actions_client = mocker.AsyncMock(SyncActionsClient)
    client.metastore_client = mocker.AsyncMock(MetastoreClient)
    client.stream_client = mocker.AsyncMock(StreamClient)

    # Mock the underlying api_client for async clients if needed for deeper testing
    client.storage_client.api_client = mocker.AsyncMock(RawKeboolaClient)
    client.jobs_queue_client.api_client = mocker.AsyncMock(RawKeboolaClient)
    client.ai_service_client.api_client = mocker.AsyncMock(RawKeboolaClient)

    return client


@pytest.fixture
def workspace_manager(mocker) -> WorkspaceManager:
    """Creates mocked `WorkspaceManager` instance of a project that does not enforce row-level security."""
    manager = mocker.MagicMock(WorkspaceManager)
    manager.is_governed.return_value = False
    manager.get_rls_scope.return_value = None
    return manager


@pytest.fixture
def empty_context(mocker) -> Context:
    """Creates the mocked `mcp.server.fastmcp.Context` instance with the `ServerSession` and empty state."""
    ctx = mocker.MagicMock(Context)
    ctx.session = mocker.MagicMock(ServerSession)
    ctx.session.state = {}
    ctx.session.client_params = None
    ctx.session_id = None
    ctx.client_id = None
    ctx.request_context = mocker.MagicMock(FastMCPRequestContext)
    ctx.request_context.lifespan_context = ServerState(Config(), ServerRuntimeInfo(transport='stdio'))
    # `meta` is an instance attribute of FastMCPRequestContext (set in __init__), not a class attribute,
    # so MagicMock(spec=FastMCPRequestContext) doesn't expose it. Default it to None so tools that read
    # the progressToken don't trip AttributeError; individual tests can override.
    ctx.request_context.meta = None
    return ctx


@pytest.fixture
def mcp_context_client(
    keboola_client: KeboolaClient, workspace_manager: WorkspaceManager, empty_context: Context
) -> Context:
    """Fills the empty_context's state with the `KeboolaClient` and `WorkspaceManager` mocks."""
    client_context = empty_context
    client_context.session.state[WorkspaceManager.STATE_KEY] = workspace_manager
    client_context.session.state[KeboolaClient.STATE_KEY] = keboola_client
    client_context.session.state[CONVERSATION_ID] = 'convo-1234'
    return client_context
