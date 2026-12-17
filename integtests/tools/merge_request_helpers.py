"""
Helpers shared by the merge-request integration tests (`test_merge_requests.py` and
`test_merge_request_storage_changes.py`): plain Storage API calls, branch and configuration setup, and the MCP context
for a project.
"""

import json
import logging
import time
from dataclasses import dataclass
from typing import Any

import httpx
from fastmcp import Context
from mcp.server.session import ServerSession
from mcp.types import ClientCapabilities, InitializeRequestParams

from keboola_mcp_server.clients.client import KeboolaClient
from keboola_mcp_server.config import Config
from keboola_mcp_server.mcp import ServerRuntimeInfo, ServerState
from keboola_mcp_server.workspace import WorkspaceManager

LOG = logging.getLogger(__name__)

COMPONENT_ID = 'keboola.python-transformation-v2'  # the component of the configurations the tests create


def api_request(method: str, url: str, token: str, **kwargs: Any) -> Any:
    headers = {'X-StorageApi-Token': token, 'Content-Type': 'application/json'}
    resp = httpx.request(method, url, headers=headers, timeout=60, **kwargs)
    resp.raise_for_status()
    return resp.json() if resp.content else {}


def wait_for_storage_job(base_url: str, token: str, job_id: str, timeout: int = 120) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        job = api_request('GET', f'{base_url}/v2/storage/jobs/{job_id}', token)
        if job.get('status') == 'success':
            return job
        if job.get('status') in ('error', 'warning', 'terminated', 'cancelled', 'canceled'):
            raise RuntimeError(f'Storage job {job_id} failed: {job}')
        time.sleep(2)
    raise TimeoutError(f'Storage job {job_id} did not complete within {timeout}s')


def create_branch(base_url: str, token: str, name: str) -> str:
    job = api_request('POST', f'{base_url}/v2/storage/dev-branches', token, json={'name': name})
    job = wait_for_storage_job(base_url, token, str(job['id']))
    return str(job['results']['id'])


def branch_exists(base_url: str, token: str, branch_id: str) -> bool:
    try:
        api_request('GET', f'{base_url}/v2/storage/dev-branches/{branch_id}', token)
        return True
    except httpx.HTTPStatusError as e:
        if e.response.status_code == 404:
            return False
        raise


def delete_branch(base_url: str, token: str, branch_id: str) -> None:
    try:
        if branch_exists(base_url, token, branch_id):
            job = api_request('DELETE', f'{base_url}/v2/storage/dev-branches/{branch_id}', token)
            wait_for_storage_job(base_url, token, str(job['id']))
    except Exception:
        LOG.exception(f'Failed to delete branch {branch_id}')


def config_path(base_url: str, branch_id: str | None, config_id: str | None = None) -> str:
    prefix = f'{base_url}/v2/storage' + (f'/branch/{branch_id}' if branch_id else '')
    return f'{prefix}/components/{COMPONENT_ID}/configs' + (f'/{config_id}' if config_id else '')


def create_config(base_url: str, token: str, branch_id: str | None, name: str, parameters: dict) -> str:
    result = api_request(
        'POST',
        config_path(base_url, branch_id),
        token,
        json={
            'name': name,
            'description': 'Integration test config',
            'configuration': json.dumps({'parameters': parameters}),
        },
    )
    return str(result['id'])


@dataclass
class MergeRequestProject:
    storage_api_url: str
    storage_api_token: str
    lock_metadata_key: str | None  # the run's own lock entry in default-branch metadata; None for the override


async def build_context(mocker, project: MergeRequestProject, *, branch_id: str | None) -> Context:
    keboola_client = KeboolaClient(
        storage_api_url=project.storage_api_url,
        legacy_storage_token=project.storage_api_token,
        headers={'User-Agent': 'KeboolaMCPServer/integtest'},
    )
    if branch_id is not None:
        keboola_client = await keboola_client.with_branch_id(branch_id)
    workspace_manager = await WorkspaceManager.create(keboola_client)
    ctx = mocker.MagicMock(Context)
    ctx.session = mocker.MagicMock(ServerSession)
    ctx.session.state = {KeboolaClient.STATE_KEY: keboola_client, WorkspaceManager.STATE_KEY: workspace_manager}
    ctx.session.client_params = InitializeRequestParams(
        protocolVersion='1', capabilities=ClientCapabilities(), clientInfo={'name': 'integtest-mr', 'version': '0.0.1'}
    )
    ctx.client_id = 'KeboolaMCPServer/integtest'
    ctx.session_id = None
    ctx.request_context = mocker.MagicMock()
    ctx.request_context.lifespan_context = ServerState(
        Config(storage_api_url=project.storage_api_url, storage_token=project.storage_api_token),
        ServerRuntimeInfo(transport='stdio'),
    )
    return ctx
