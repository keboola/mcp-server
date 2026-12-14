"""
Integration test of the storage changes in the merge request status (DMD-3541).

Project: the Storage Changes endpoint works only in projects with branched storage, which the pool projects do not
have, so this runs on the dedicated `storage-branches` project (`INTEGTEST_STORAGE_TOKEN_STORAGE_BRANCHES`, the
project of `test_storage_branches.py`). That project has no lock: every run creates its own uniquely named
production bucket, development branch and merge request content, and deletes the branch and the bucket afterwards,
so parallel runs never touch each other's objects. Connection cannot delete a merge request, so the canceled merge
request stays in the project's history.

Scenario: two production tables are pulled into a new (tracked) branch; one is deleted in the branch, the other in
production. The status must report a `deleted` and a `removedInProduction` entry with their warnings, and the merge
recommendation in `next_step` must start with the removed-in-production warning.
"""

import logging
import os
import time
import uuid
from typing import Any

import httpx
import pytest

from integtests.tools.test_merge_requests import (
    MergeRequestProject,
    _api_request,
    _build_context,
    _create_branch,
    _create_config,
    _delete_branch,
    _wait_for_storage_job,
)
from keboola_mcp_server.tools.merge_requests.storage_changes import removed_in_production_warning
from keboola_mcp_server.tools.merge_requests.tools import create_merge_request, get_merge_requests

LOG = logging.getLogger(__name__)

STORAGE_BRANCHES_TOKEN_ENV_VAR = 'INTEGTEST_STORAGE_TOKEN_STORAGE_BRANCHES'
BRANCHED_STORAGE_FEATURES = frozenset({'storage-branches', 'protected-default-branch'})
RECORD_TIMEOUT_SEC = 60


def _await_if_job(base_url: str, token: str, response: Any) -> None:
    """Some Storage deletes answer with an async job; wait for it so the next step sees the result."""
    if isinstance(response, dict) and response.get('status') in ('waiting', 'processing') and response.get('id'):
        _wait_for_storage_job(base_url, token, str(response['id']))


def _create_table(base_url: str, token: str, bucket_id: str, name: str) -> str:
    resp = httpx.post(
        f'{base_url}/v2/storage/buckets/{bucket_id}/tables',
        headers={'X-StorageApi-Token': token},
        data={'name': name, 'delimiter': ',', 'dataString': '"id","value"\n1,"a"\n2,"b"'},
        timeout=60,
    )
    resp.raise_for_status()
    return str(resp.json()['id'])


def _pull_table(base_url: str, token: str, branch_id: str, table_id: str) -> None:
    job = _api_request('POST', f'{base_url}/v2/storage/branch/{branch_id}/tables/{table_id}/pull', token)
    _wait_for_storage_job(base_url, token, str(job['id']))


def _delete_table(base_url: str, token: str, table_id: str, branch_id: str | None = None) -> None:
    prefix = f'{base_url}/v2/storage' + (f'/branch/{branch_id}' if branch_id else '')
    _await_if_job(base_url, token, _api_request('DELETE', f'{prefix}/tables/{table_id}', token))


def _changes_of(base_url: str, token: str, branch_id: str, removed: str, deleted: str) -> dict:
    """The branch's Storage Changes once both expected entries are recorded (the record is written after the event)."""
    deadline = time.time() + RECORD_TIMEOUT_SEC
    while True:
        raw = _api_request('GET', f'{base_url}/v2/storage/branch/{branch_id}/changes/tables', token)
        by_id = {t.get('id'): t.get('changeType') for t in raw.get('tables', [])}
        if (by_id.get(removed), by_id.get(deleted)) == ('removedInProduction', 'deleted') or time.time() > deadline:
            return raw
        time.sleep(3)


@pytest.fixture
def branched_project(storage_api_url: str, env_file_loaded: bool) -> MergeRequestProject:
    token = os.getenv(STORAGE_BRANCHES_TOKEN_ENV_VAR, '').strip()
    if not token:
        pytest.fail(
            f'{STORAGE_BRANCHES_TOKEN_ENV_VAR} must be set to a storage token for a project with branched storage'
        )
    owner = _api_request('GET', f'{storage_api_url}/v2/storage/tokens/verify', token).get('owner', {})
    features = set(owner.get('features', []))
    label = f'{owner.get("name")!r} ({owner.get("id")})'
    if not features & BRANCHED_STORAGE_FEATURES:
        pytest.fail(f'project {label} must have branched storage (storage-branches or protected-default-branch)')
    if 'branches-merge-requests' not in features:
        pytest.fail(f'project {label} must have the branches-merge-requests feature enabled')
    return MergeRequestProject(storage_api_url, token, lock_metadata_key=None)


@pytest.mark.asyncio
async def test_status_reports_tables_deleted_in_the_branch_and_removed_in_production(
    mocker, branched_project: MergeRequestProject
) -> None:
    url, token = branched_project.storage_api_url, branched_project.storage_api_token
    uid = uuid.uuid4().hex[:8]
    bucket_id = _api_request('POST', f'{url}/v2/storage/buckets', token, json={'name': f'mr-sc-{uid}', 'stage': 'in'})[
        'id'
    ]
    branch_id: str | None = None
    try:
        gone = _create_table(url, token, bucket_id, 'gone_in_production')
        deleted = _create_table(url, token, bucket_id, 'deleted_in_branch')
        branch_id = _create_branch(url, token, f'integtest-mr-sc-{uid}')
        _pull_table(url, token, branch_id, gone)
        _pull_table(url, token, branch_id, deleted)
        _delete_table(url, token, deleted, branch_id=branch_id)
        _delete_table(url, token, gone)
        # A configuration change, so the branch has something to merge.
        _create_config(url, token, branch_id, f'integtest-sc-{uid}', {'x': 1})

        raw = _changes_of(url, token, branch_id, removed=gone, deleted=deleted)
        LOG.info(f'Storage Changes of branch {branch_id}: {raw}')

        ctx = await _build_context(mocker, branched_project, branch_id=branch_id)
        created = await create_merge_request(ctx, title=f'integtest storage changes {uid}')
        detail = (await get_merge_requests(ctx, merge_request_ids=[created.id])).merge_requests[0]

        changes = detail.status.storage_changes
        assert changes is not None and changes.available, changes
        assert changes.tables_tracked_since is not None
        assert gone in changes.tables['removedInProduction']
        assert deleted in changes.tables['deleted']
        warnings = {(w.code, w.table_id): w.message for w in changes.warnings}
        assert warnings[('TABLE_REMOVED_IN_PRODUCTION', gone)] == removed_in_production_warning(gone)
        assert warnings[('TABLE_DELETED_IN_BRANCH', deleted)] == (
            f'Table {deleted} was deleted in the branch. Merging does not delete it in production.'
        )
        assert ('BRANCH_NOT_TRACKED', None) not in warnings

        if 'merge_merge_request' not in detail.status.next_step:
            pytest.fail(
                f'next_step does not recommend the merge, so the warning prefix cannot be checked (the project may '
                f'require approvals): {detail.status.next_step!r}'
            )
        assert detail.status.next_step.startswith(removed_in_production_warning(gone))
    finally:
        if branch_id is not None:
            _delete_branch(url, token, branch_id)
        try:
            _await_if_job(url, token, _api_request('DELETE', f'{url}/v2/storage/buckets/{bucket_id}?force=true', token))
        except Exception:
            LOG.exception(f'Failed to delete bucket {bucket_id}')
