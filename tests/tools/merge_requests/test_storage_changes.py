from typing import Any

import httpx
import pytest

from keboola_mcp_server.tools.merge_requests.models import StorageChangeWarning
from keboola_mcp_server.tools.merge_requests.storage_changes import (
    UNTRACKED_WARNING,
    parse_storage_changes,
    storage_changes_from_error,
)

TRACKED = '2027-01-12T09:30:00+0100'


def _entry(table_id: str, change_type: str) -> dict[str, Any]:
    return {'id': table_id, 'changeType': change_type, 'origin': 'pulled'}


def test_groups_all_change_types_and_keeps_unknown_ones() -> None:
    raw = {
        'tablesTrackedSince': TRACKED,
        'tables': [
            _entry('in.c-a.new_1', 'new'),
            _entry('in.c-a.mod_1', 'modified'),
            _entry('in.c-a.del_1', 'deleted'),
            _entry('in.c-a.gone_1', 'removedInProduction'),
            _entry('in.c-a.gone_2', 'removedInProduction'),
            _entry('in.c-a.odd_1', 'renamed'),
        ],
    }

    changes = parse_storage_changes(raw)

    assert changes.available is True and changes.unavailable_reason is None
    assert changes.tables_tracked_since == TRACKED
    assert changes.counts == {'new': 1, 'modified': 1, 'deleted': 1, 'removedInProduction': 2, 'renamed': 1}
    assert changes.tables == {
        'new': ['in.c-a.new_1'],
        'modified': ['in.c-a.mod_1'],
        'deleted': ['in.c-a.del_1'],
        'removedInProduction': ['in.c-a.gone_1', 'in.c-a.gone_2'],
        'renamed': ['in.c-a.odd_1'],
    }
    assert changes.truncated is False
    assert changes.warnings == [
        StorageChangeWarning(
            code='TABLE_REMOVED_IN_PRODUCTION',
            table_id='in.c-a.gone_1',
            message='Table in.c-a.gone_1 was pulled from production and later deleted there. The merged '
            'configurations will not find it in production.',
        ),
        StorageChangeWarning(
            code='TABLE_REMOVED_IN_PRODUCTION',
            table_id='in.c-a.gone_2',
            message='Table in.c-a.gone_2 was pulled from production and later deleted there. The merged '
            'configurations will not find it in production.',
        ),
        StorageChangeWarning(
            code='TABLE_DELETED_IN_BRANCH',
            table_id='in.c-a.del_1',
            message='Table in.c-a.del_1 was deleted in the branch. Merging does not delete it in production.',
        ),
    ]


@pytest.mark.parametrize('tracked_since', [None, ''], ids=['null', 'empty'])
def test_untracked_branch_gets_the_untracked_warning(tracked_since: str | None) -> None:
    changes = parse_storage_changes({'tablesTrackedSince': tracked_since, 'tables': [_entry('in.c-a.t', 'new')]})

    assert changes.tables_tracked_since is None
    assert changes.counts == {'new': 1, 'modified': 0, 'deleted': 0, 'removedInProduction': 0}
    assert changes.warnings == [
        StorageChangeWarning(code='BRANCH_NOT_TRACKED', table_id=None, message=UNTRACKED_WARNING)
    ]
    assert UNTRACKED_WARNING == (
        'This branch was created before removed tables were tracked, so tables removed in the branch or in '
        'production are not reported.'
    )


def test_table_lists_are_capped_and_counts_stay_full() -> None:
    raw = {'tablesTrackedSince': TRACKED, 'tables': [_entry(f'in.c-a.t{i}', 'deleted') for i in range(25)]}

    changes = parse_storage_changes(raw)

    assert changes.counts['deleted'] == 25
    assert changes.tables['deleted'] == [f'in.c-a.t{i}' for i in range(20)]
    assert changes.truncated is True
    assert len(changes.warnings) == 20


@pytest.mark.parametrize('raw', [None, [], {'tables': 'x'}, {'tablesTrackedSince': TRACKED}], ids=str)
def test_unexpected_response_is_unavailable(raw: Any) -> None:
    changes = parse_storage_changes(raw)

    assert changes.available is False
    assert changes.unavailable_reason == 'the response has an unexpected shape'
    assert (changes.counts, changes.tables, changes.warnings, changes.truncated) == ({}, {}, [], False)


@pytest.mark.parametrize(
    ('error', 'expected'),
    [
        pytest.param(
            httpx.HTTPStatusError(
                'x',
                request=httpx.Request('GET', 'https://x'),
                response=httpx.Response(403, json={'error': 'You do not have access to the bucket'}),
            ),
            'HTTP 403: You do not have access to the bucket',
            id='403_with_message',
        ),
        pytest.param(
            httpx.HTTPStatusError(
                'x', request=httpx.Request('GET', 'https://x'), response=httpx.Response(404, text='<html>')
            ),
            'HTTP 404',
            id='404_older_stack',
        ),
        pytest.param(httpx.ReadTimeout('slow'), 'network error: ReadTimeout', id='network'),
    ],
)
def test_unavailable_reason(error: httpx.HTTPError, expected: str) -> None:
    assert storage_changes_from_error(error).unavailable_reason == expected


def test_a_response_without_the_tracking_field_reports_no_untracked_warning() -> None:
    """A backend that predates `tablesTrackedSince` says nothing about tracking, so the untracked sentence is wrong."""
    changes = parse_storage_changes({'tables': [_entry('in.c-a.t', 'modified')]})

    assert changes.available is True
    assert changes.tables_tracked_since is None
    assert changes.warnings == []
    assert changes.counts == {'new': 0, 'modified': 1, 'deleted': 0, 'removedInProduction': 0}
    assert changes.tables == {'new': [], 'modified': ['in.c-a.t'], 'deleted': [], 'removedInProduction': []}


def _status_error(status: int, body: Any) -> httpx.HTTPStatusError:
    request = httpx.Request('GET', 'https://connection.test/v2/storage/branch/55/changes/tables')
    return httpx.HTTPStatusError('x', request=request, response=httpx.Response(status, json=body, request=request))


@pytest.mark.parametrize(
    ('error', 'expected_reason'),
    [
        pytest.param(
            _status_error(
                400,
                {
                    'error': 'Table changes are only available in projects with branched storage.',
                    'code': 'storage.tables.changesRequireBranchedStorage',
                    'status': 'error',
                },
            ),
            'Storage Changes apply only to projects with branched storage.',
            id='400_no_branched_storage_does_not_apply',
        ),
        pytest.param(
            _status_error(400, {'error': 'Bad request', 'code': 'storage.tables.changesNotAvailableOnDefaultBranch'}),
            'HTTP 400: Bad request',
            id='400_other_code_stays_an_error',
        ),
        pytest.param(
            _status_error(403, {'error': 'Access denied', 'code': 'storage.tables.changesRequireBranchedStorage'}),
            'HTTP 403: Access denied',
            id='403_is_never_does_not_apply',
        ),
        pytest.param(httpx.ConnectError('refused'), 'network error: ConnectError', id='network'),
    ],
)
def test_storage_changes_from_error(error: httpx.HTTPError, expected_reason: str) -> None:
    changes = storage_changes_from_error(error)

    assert (changes.available, changes.unavailable_reason) == (False, expected_reason)
    assert (changes.counts, changes.tables, changes.warnings, changes.truncated) == ({}, {}, [], False)
