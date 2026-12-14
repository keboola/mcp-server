"""Integration tests for the merge-request tools (Branches 2.0, non-SOX flow).

Project: by default they run on the pool project this run already holds under the project lock (see
`integtests/project_lock.py`), so two CI runs never share a project; only one merge request of a project can be
merging at a time. Every pool project must have the `branches-merge-requests` feature with 0 required approvals;
the module fails (it does not skip) when one lacks the feature. For a local run against a project of your own, set
`INTEGTEST_STORAGE_TOKEN_MERGE_REQUESTS`; that project is not locked, so do not share it between parallel runs.

A merge deletes the source branch, so every test creates its own branch (named `integtest-mr-*`). Production
configurations of the conflict scenario are purged from the trash too, a module guard fails the run when a dev
branch, configuration (also in the trash) or workspace is left behind, and each test checks that the run's own
lock entry in default-branch metadata is unchanged. Connection cannot delete a merge request, so the published
merge requests stay in the project's history.
"""

import json
import logging
import os
import time
import uuid
from collections.abc import Generator
from dataclasses import dataclass
from typing import Any

import httpx
import pytest
import pytest_asyncio
from fastmcp import Context
from mcp.server.session import ServerSession
from mcp.types import ClientCapabilities, InitializeRequestParams

from integtests.cleanup import purge_configuration
from integtests.conftest import STORAGE_API_TOKENS_ENV_VAR
from keboola_mcp_server.clients.client import KeboolaClient
from keboola_mcp_server.config import Config
from keboola_mcp_server.mcp import ServerRuntimeInfo, ServerState
from keboola_mcp_server.tools.merge_requests.models import MergeRequestsDetailOutput
from keboola_mcp_server.tools.merge_requests.storage_changes import NOT_BRANCHED_STORAGE_REASON
from keboola_mcp_server.tools.merge_requests.tools import (
    create_merge_request,
    get_merge_request_conflicts,
    get_merge_requests,
    merge_merge_request,
    request_merge_request_review,
    resolve_merge_request_conflict,
    update_merge_request,
)
from keboola_mcp_server.workspace import WorkspaceManager

LOG = logging.getLogger(__name__)

MERGE_REQUESTS_TOKEN_ENV_VAR = 'INTEGTEST_STORAGE_TOKEN_MERGE_REQUESTS'
COMPONENT_ID = 'keboola.python-transformation-v2'
BRANCH_GONE_TIMEOUT_SEC = 120
BRANCH_PREFIX = 'integtest-mr-'


def _api_request(method: str, url: str, token: str, **kwargs: Any) -> Any:
    headers = {'X-StorageApi-Token': token, 'Content-Type': 'application/json'}
    resp = httpx.request(method, url, headers=headers, timeout=60, **kwargs)
    resp.raise_for_status()
    return resp.json() if resp.content else {}


def _wait_for_storage_job(base_url: str, token: str, job_id: str, timeout: int = 120) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        job = _api_request('GET', f'{base_url}/v2/storage/jobs/{job_id}', token)
        if job.get('status') == 'success':
            return job
        if job.get('status') in ('error', 'warning', 'terminated', 'cancelled', 'canceled'):
            raise RuntimeError(f'Storage job {job_id} failed: {job}')
        time.sleep(2)
    raise TimeoutError(f'Storage job {job_id} did not complete within {timeout}s')


def _create_branch(base_url: str, token: str, name: str) -> str:
    job = _api_request('POST', f'{base_url}/v2/storage/dev-branches', token, json={'name': name})
    job = _wait_for_storage_job(base_url, token, str(job['id']))
    return str(job['results']['id'])


def _branch_exists(base_url: str, token: str, branch_id: str) -> bool:
    try:
        _api_request('GET', f'{base_url}/v2/storage/dev-branches/{branch_id}', token)
        return True
    except httpx.HTTPStatusError as e:
        if e.response.status_code == 404:
            return False
        raise


def _delete_branch(base_url: str, token: str, branch_id: str) -> None:
    try:
        if _branch_exists(base_url, token, branch_id):
            job = _api_request('DELETE', f'{base_url}/v2/storage/dev-branches/{branch_id}', token)
            _wait_for_storage_job(base_url, token, str(job['id']))
    except Exception:
        LOG.exception(f'Failed to delete branch {branch_id}')


def _config_path(base_url: str, branch_id: str | None, config_id: str | None = None) -> str:
    prefix = f'{base_url}/v2/storage' + (f'/branch/{branch_id}' if branch_id else '')
    return f'{prefix}/components/{COMPONENT_ID}/configs' + (f'/{config_id}' if config_id else '')


def _create_config(base_url: str, token: str, branch_id: str | None, name: str, parameters: dict) -> str:
    result = _api_request(
        'POST',
        _config_path(base_url, branch_id),
        token,
        json={
            'name': name,
            'description': 'Integration test config',
            'configuration': json.dumps({'parameters': parameters}),
        },
    )
    return str(result['id'])


def _update_config(
    base_url: str, token: str, branch_id: str | None, config_id: str, parameters: dict, change: str
) -> None:
    _api_request(
        'PUT',
        _config_path(base_url, branch_id, config_id),
        token,
        json={'configuration': json.dumps({'parameters': parameters}), 'changeDescription': change},
    )


async def _purge_config(project: 'MergeRequestProject', config_id: str) -> None:
    """Deletes a production configuration from production and from the trash."""
    client = KeboolaClient(storage_api_url=project.storage_api_url, legacy_storage_token=project.storage_api_token)
    try:
        await purge_configuration(client.storage_client, COMPONENT_ID, config_id)
    except Exception:
        LOG.exception(f'Failed to purge production config {config_id}')


def _snapshot(project: 'MergeRequestProject') -> dict[str, set[str]]:
    """What a run of this module must leave exactly as it found it."""
    url, token = project.storage_api_url, project.storage_api_token
    configs = _api_request('GET', _config_path(url, None), token)
    trashed = _api_request('GET', _config_path(url, None), token, params={'isDeleted': 'true'})
    assert all(c.get('isDeleted') for c in trashed), 'the trash listing returned configurations that are not deleted'
    return {
        'dev branches': {str(b['id']) for b in _api_request('GET', f'{url}/v2/storage/dev-branches', token)},
        'production configurations': {str(c['id']) for c in configs},
        'configurations in the trash': {str(c['id']) for c in trashed},
        'workspaces': {str(w['id']) for w in _api_request('GET', f'{url}/v2/storage/workspaces', token)},
    }


def _lock_value(project: 'MergeRequestProject') -> str | None:
    """The value of this run's own lock entry in default-branch metadata."""
    url, token = project.storage_api_url, project.storage_api_token
    for entry in _api_request('GET', f'{url}/v2/storage/branch/default/metadata', token):
        if entry.get('key') == project.lock_metadata_key:
            return str(entry.get('value'))
    return None


@dataclass
class MergeRequestProject:
    storage_api_url: str
    storage_api_token: str
    lock_metadata_key: str | None  # the run's own lock entry in default-branch metadata; None for the override


def _has_merge_requests(storage_api_url: str, token: str) -> tuple[bool, str]:
    owner = _api_request('GET', f'{storage_api_url}/v2/storage/tokens/verify', token).get('owner', {})
    return 'branches-merge-requests' in owner.get('features', []), f'{owner.get("name")!r} ({owner.get("id")})'


@pytest.fixture(scope='session')
def mr_project(request: pytest.FixtureRequest, storage_api_url: str, env_file_loaded: bool) -> MergeRequestProject:
    """
    The project the merge-request tests run against.

    By default the pool project this run already holds under the project lock, so parallel CI runs never share a
    project (only one merge request of a project can be merging at a time). INTEGTEST_STORAGE_TOKEN_MERGE_REQUESTS
    overrides it for local runs against a project of your own. Every pool project must have the
    `branches-merge-requests` feature: a project without it fails the module instead of skipping it.
    """
    override = os.getenv(MERGE_REQUESTS_TOKEN_ENV_VAR, '').strip()
    if override:
        has_feature, label = _has_merge_requests(storage_api_url, override)
        if not has_feature:
            pytest.fail(f'project {label} must have the branches-merge-requests feature enabled')
        return MergeRequestProject(storage_api_url, override, lock_metadata_key=None)

    missing = []
    for token in os.getenv(STORAGE_API_TOKENS_ENV_VAR, '').split():
        has_feature, label = _has_merge_requests(storage_api_url, token)
        if not has_feature:
            missing.append(label)
    if missing:
        pytest.fail(f'pool projects without the branches-merge-requests feature: {", ".join(missing)}')
    project_lock = request.getfixturevalue('project_lock')
    project = MergeRequestProject(
        storage_api_url,
        project_lock.endpoint.storage_api_token,
        lock_metadata_key=project_lock.lock_info.metadata_key,
    )
    # A cancelled run leaves its branch (and the open merge request on it) behind; the lock makes them ours to remove.
    for branch in _api_request('GET', f'{storage_api_url}/v2/storage/dev-branches', project.storage_api_token):
        if str(branch.get('name', '')).startswith(BRANCH_PREFIX):
            _delete_branch(storage_api_url, project.storage_api_token, str(branch['id']))
    return project


@pytest.fixture(scope='module', autouse=True)
def _leaves_no_orphans(mr_project: MergeRequestProject) -> Generator[None, Any, None]:
    """Asserts that the module leaves no dev branch, configuration (also in the trash) or workspace behind."""
    before = _snapshot(mr_project)
    yield
    after = _snapshot(mr_project)
    leftovers = {kind: sorted(after[kind] - before[kind]) for kind in after if after[kind] - before[kind]}
    assert not leftovers, f'merge-request integration tests left objects behind: {leftovers}'


@pytest.fixture
def keeps_the_lock(mr_project: MergeRequestProject) -> Generator[None, Any, None]:
    """A merge must not touch this run's own project-lock entry in default-branch metadata."""
    if mr_project.lock_metadata_key is None:
        yield
        return
    before = _lock_value(mr_project)
    assert before is not None, "the run's lock entry is missing before the test"
    yield
    assert _lock_value(mr_project) == before, 'a merge changed the project lock entry'


@pytest.fixture
def dev_branch(mr_project: MergeRequestProject) -> Generator[str, Any, None]:
    """A fresh development branch per test (a merge deletes it)."""
    branch_id = _create_branch(
        mr_project.storage_api_url, mr_project.storage_api_token, f'{BRANCH_PREFIX}{uuid.uuid4().hex[:8]}'
    )
    try:
        yield branch_id
    finally:
        _delete_branch(mr_project.storage_api_url, mr_project.storage_api_token, branch_id)


async def _build_context(mocker, project: MergeRequestProject, *, branch_id: str | None) -> Context:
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


@pytest_asyncio.fixture
async def branch_context(mocker, mr_project: MergeRequestProject, dev_branch: str) -> Context:
    return await _build_context(mocker, mr_project, branch_id=dev_branch)


@pytest_asyncio.fixture
async def production_context(mocker, mr_project: MergeRequestProject) -> Context:
    return await _build_context(mocker, mr_project, branch_id=None)


def _wait_until_branch_gone(project: MergeRequestProject, branch_id: str) -> None:
    deadline = time.time() + BRANCH_GONE_TIMEOUT_SEC
    while time.time() < deadline:
        if not _branch_exists(project.storage_api_url, project.storage_api_token, branch_id):
            return
        time.sleep(3)
    raise TimeoutError(f'Source branch {branch_id} still exists {BRANCH_GONE_TIMEOUT_SEC}s after the merge')


def _assert_storage_changes_without_branched_storage(project: MergeRequestProject, changes: Any) -> None:
    """
    A pool project has no branched storage, where Storage Changes do not apply (DMD-3541): the status says so instead
    of reporting an error, and adds no warning.
    """
    features = set(
        _api_request('GET', f'{project.storage_api_url}/v2/storage/tokens/verify', project.storage_api_token)
        .get('owner', {})
        .get('features', [])
    )
    if features & {'storage-branches', 'protected-default-branch'}:
        assert changes is not None and changes.available, changes
        return
    assert changes is not None
    assert (changes.available, changes.unavailable_reason) == (False, NOT_BRANCHED_STORAGE_REASON)
    assert changes.warnings == []


@pytest.mark.asyncio
async def test_happy_path_create_then_merge(
    branch_context: Context,
    production_context: Context,
    mr_project: MergeRequestProject,
    dev_branch: str,
    keeps_the_lock: None,
) -> None:
    """Non-SOX default (0 approvals): create → merge, no review step; the MR is published and the branch is deleted."""
    config_id = _create_config(
        mr_project.storage_api_url,
        mr_project.storage_api_token,
        dev_branch,
        f'integtest-new-{uuid.uuid4().hex[:6]}',
        {'x': 1},
    )
    try:
        created = await create_merge_request(branch_context, title='integtest happy path')
        assert created.state == 'development'
        _assert_storage_changes_without_branched_storage(mr_project, created.status.storage_changes)
        assert created.status.mergeable is True
        assert 'merge_merge_request' in created.status.next_step

        updated = await update_merge_request(
            branch_context, merge_request_id=created.id, description='updated by integtest'
        )
        assert (updated.id, updated.description, updated.title) == (created.id, 'updated by integtest', created.title)

        # 0 required approvals: request-review lands straight in `approved` and the changeLog gets populated
        reviewed = await request_merge_request_review(branch_context)
        if reviewed.state == 'in_review':
            _, project_label = _has_merge_requests(mr_project.storage_api_url, mr_project.storage_api_token)
            pytest.fail(
                f'project {project_label} requires approvals: request-review left merge request {created.id} in '
                '`in_review`; these tests need 0 required approvals (set it in the project settings).'
            )
        assert reviewed.state == 'approved'
        assert {c.configuration_id for c in reviewed.changed_configurations} == {config_id}

        merged = await merge_merge_request(branch_context)
        assert merged.merged is True, merged
        assert merged.state == 'published'
        assert merged.source_branch_deleting is True
        assert 'production' in merged.next_step

        detail = await get_merge_requests(production_context, merge_request_ids=[created.id])
        assert isinstance(detail, MergeRequestsDetailOutput)
        published = detail.merge_requests[0]
        assert published.derived_state == 'merged'
        assert {c.configuration_id for c in published.changed_configurations} == {config_id}

        _wait_until_branch_gone(mr_project, dev_branch)
    finally:
        await _purge_config(mr_project, config_id)


@pytest.mark.asyncio
@pytest.mark.parametrize('resolve_from', ['branch', 'production'])
async def test_conflict_is_reported_and_resolved(
    mocker, mr_project: MergeRequestProject, resolve_from: str, keeps_the_lock: None
) -> None:
    """
    Change the same configuration on the branch and in production → conflict → take ours → merge succeeds.

    The refused merge is always issued from the branch (it leaves the MR `approved`, which makes the branch
    read-only in kbc-ui and switches Kai off there); the conflict → resolve → merge steps then run either from the
    same branch session or from a production session with an explicit `merge_request_id` (the Kai route).
    """
    url, token = mr_project.storage_api_url, mr_project.storage_api_token
    # A conflict needs the configuration on both sides, so it must exist in production BEFORE the branch is
    # created (a development branch is a copy of production at creation time).
    config_id = _create_config(url, token, None, f'integtest-conflict-{uuid.uuid4().hex[:6]}', {'query': 'SELECT 1'})
    branch_id: str | None = None
    try:
        branch_id = _create_branch(url, token, f'{BRANCH_PREFIX}conflict-{uuid.uuid4().hex[:8]}')
        ctx = await _build_context(mocker, mr_project, branch_id=branch_id)
        _update_config(url, token, branch_id, config_id, {'query': 'SELECT 2'}, 'branch change')
        _update_config(url, token, None, config_id, {'query': 'SELECT 3'}, 'production change')

        created = await create_merge_request(ctx, title='integtest conflict')
        assert created.status.merge_blockers == ['conflicts']
        assert created.status.mergeable is False

        refused = await merge_merge_request(ctx)
        assert refused.merged is False
        assert refused.refusal == 'conflicts'
        assert refused.conflicts is not None and {c.configuration_id for c in refused.conflicts} == {config_id}
        assert 'read-only in the Keboola UI' in refused.next_step

        if resolve_from == 'production':
            ctx = await _build_context(mocker, mr_project, branch_id=None)
            mr_kwargs: dict[str, Any] = {'merge_request_id': created.id}
        else:
            mr_kwargs = {}

        conflicts = await get_merge_request_conflicts(ctx, **mr_kwargs)
        assert [c.configuration_id for c in conflicts.conflicts] == [config_id]
        conflict = conflicts.conflicts[0]
        assert conflict.conflicting_paths == ['/configuration/parameters/query']
        assert {c.changed_by for c in conflict.changes} == {'both'}
        assert conflict.suggested_take is None

        resolved = await resolve_merge_request_conflict(
            ctx, component_id=COMPONENT_ID, configuration_id=config_id, take='ours', **mr_kwargs
        )
        assert resolved.resolved is True and resolved.mode == 'ours'
        assert resolved.remaining_conflicts == []
        assert 'merge_merge_request' in resolved.status.next_step
        if resolve_from == 'production':
            assert f'merge_merge_request(merge_request_id={created.id})' in resolved.status.next_step

        merged = await merge_merge_request(ctx, **mr_kwargs)
        assert merged.merged is True, merged
        production = _api_request('GET', _config_path(url, None, config_id), token)
        assert production['configuration'] == {'parameters': {'query': 'SELECT 2'}}
        _wait_until_branch_gone(mr_project, branch_id)
    finally:
        if branch_id is not None:
            _delete_branch(url, token, branch_id)
        await _purge_config(mr_project, config_id)
