"""
The storage changes of a merge request's source branch (`GET /v2/storage/branch/{branchId}/changes/tables`).

Read-only and never blocking: the section informs the agent (tables the merged configurations will not find in
production, tables a merge does not delete) but `mergeable`, the blockers and the merge tool are unaffected. The
warning texts are shared word for word with the kbagent CLI (DMD-3541 / DMD-3542).
"""

from collections.abc import Mapping
from typing import Any

import httpx

from keboola_mcp_server.tools.merge_requests.models import StorageChanges, StorageChangeWarning

# Change types in the order they are reported; an unknown type from the backend is kept after them, never dropped.
KNOWN_CHANGE_TYPES: tuple[str, ...] = ('new', 'modified', 'deleted', 'removedInProduction')
MAX_TABLES_PER_TYPE = 20

UNTRACKED_WARNING = (
    'This branch was created before removed tables were tracked, so tables removed in the branch or in production '
    'are not reported.'
)


def removed_in_production_warning(table_id: str) -> str:
    return (
        f'Table {table_id} was pulled from production and later deleted there. The merged configurations will not '
        'find it in production.'
    )


def deleted_in_branch_warning(table_id: str) -> str:
    return f'Table {table_id} was deleted in the branch. Merging does not delete it in production.'


def parse_storage_changes(raw: Any) -> StorageChanges:
    """Builds the section from the endpoint's response; a response of an unexpected shape is reported unavailable."""
    if not isinstance(raw, Mapping) or not isinstance(raw.get('tables'), list):
        return storage_changes_unavailable('the response has an unexpected shape')
    tracked_since = raw.get('tablesTrackedSince')
    tracked_since = str(tracked_since) if tracked_since else None

    ids_by_type: dict[str, list[str]] = {change_type: [] for change_type in KNOWN_CHANGE_TYPES}
    for entry in raw['tables']:
        if not isinstance(entry, Mapping):
            continue
        change_type = str(entry.get('changeType') or 'unknown')
        ids_by_type.setdefault(change_type, []).append(str(entry.get('id') or ''))

    tables = {change_type: ids[:MAX_TABLES_PER_TYPE] for change_type, ids in ids_by_type.items()}
    warnings = [
        StorageChangeWarning(code='TABLE_REMOVED_IN_PRODUCTION', table_id=t, message=removed_in_production_warning(t))
        for t in tables['removedInProduction']
    ]
    warnings += [
        StorageChangeWarning(code='TABLE_DELETED_IN_BRANCH', table_id=t, message=deleted_in_branch_warning(t))
        for t in tables['deleted']
    ]
    # A null value means an untracked branch; a missing key means a backend that predates the field, where the
    # untracked sentence would be false.
    if tracked_since is None and 'tablesTrackedSince' in raw:
        warnings.append(StorageChangeWarning(code='BRANCH_NOT_TRACKED', table_id=None, message=UNTRACKED_WARNING))
    return StorageChanges(
        available=True,
        unavailable_reason=None,
        tables_tracked_since=tracked_since,
        counts={change_type: len(ids) for change_type, ids in ids_by_type.items()},
        tables=tables,
        truncated=any(len(ids) > MAX_TABLES_PER_TYPE for ids in ids_by_type.values()),
        warnings=warnings,
    )


def storage_changes_unavailable(reason: str) -> StorageChanges:
    return StorageChanges(
        available=False,
        unavailable_reason=reason,
        tables_tracked_since=None,
        counts={},
        tables={},
        truncated=False,
        warnings=[],
    )


NOT_BRANCHED_STORAGE_CODE = 'storage.tables.changesRequireBranchedStorage'
NOT_BRANCHED_STORAGE_REASON = 'Storage Changes apply only to projects with branched storage.'


def _error_body(error: httpx.HTTPStatusError) -> Mapping[str, Any]:
    try:
        body = error.response.json()
    except ValueError:
        return {}
    return body if isinstance(body, Mapping) else {}


def storage_changes_from_error(error: httpx.HTTPError) -> StorageChanges:
    """
    The section when the endpoint could not be read. A project without branched storage (`storage-branches` or
    `protected-default-branch`) answers 400 `storage.tables.changesRequireBranchedStorage`: the comparison does not
    apply there, which is not an error. Every other failure keeps its HTTP status or transport error as the reason.
    """
    if (
        isinstance(error, httpx.HTTPStatusError)
        and error.response.status_code == 400
        and _error_body(error).get('code') == NOT_BRANCHED_STORAGE_CODE
    ):
        return storage_changes_unavailable(NOT_BRANCHED_STORAGE_REASON)
    return storage_changes_unavailable(unavailable_reason(error))


def unavailable_reason(error: httpx.HTTPError) -> str:
    """Why the endpoint could not be read: the status and the backend's message, or the transport error."""
    if isinstance(error, httpx.HTTPStatusError):
        body = _error_body(error)
        message = str(body.get('error') or body.get('message') or '')
        status = error.response.status_code
        return f'HTTP {status}: {message}' if message else f'HTTP {status}'
    return f'network error: {type(error).__name__}'
