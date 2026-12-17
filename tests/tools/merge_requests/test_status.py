from typing import Any

import pytest

from keboola_mcp_server.tools.merge_requests.models import ConflictRef, StorageChanges, Viewer
from keboola_mcp_server.tools.merge_requests.status import (
    SessionContext,
    build_next_step,
    build_status,
    derive_allowed_actions,
    derive_merge_blockers,
    derive_state,
    derive_viewer,
    request_changes_reason,
)
from keboola_mcp_server.tools.merge_requests.storage_changes import parse_storage_changes


def _mr(state: str = 'development', **extra: Any) -> dict[str, Any]:
    return {'id': 1, 'state': state, 'creator': {'id': 10, 'name': 'Alice'}, 'reviewers': [], 'approvals': [], **extra}


def _conflict(cid: str = 'cfg-1') -> ConflictRef:
    return ConflictRef(
        component_id='keboola.ex-db',
        configuration_id=cid,
        message='changed on both sides',
        is_deleted=False,
        dev_branch_version_identifier='a',
        default_branch_version_identifier='b',
    )


ON_BRANCH_WRITER = SessionContext(on_mr_branch=True, can_write=True)
ON_BRANCH_READER = SessionContext(on_mr_branch=True, can_write=False)
PRODUCTION_WRITER = SessionContext(on_mr_branch=False, can_write=True, on_production=True)
PRODUCTION_READER = SessionContext(on_mr_branch=False, can_write=False, on_production=True)
OTHER_BRANCH_WRITER = SessionContext(on_mr_branch=False, can_write=True)  # a chat on a different dev branch
UNKNOWN_VIEWER = Viewer(is_creator=None, has_approved=None)
BRANCH_URL = 'https://connection.test/admin/projects/1/branch/55/development-overview'
PROJECT_URL = 'https://connection.test/admin/projects/1/'
NAVIGATION = {'merge_request_id': 42, 'branch_url': BRANCH_URL, 'project_url': PROJECT_URL}


@pytest.mark.parametrize(
    ('mr', 'expected'),
    [
        pytest.param(_mr('development'), 'in_development', id='development'),
        pytest.param(_mr('in_review'), 'in_review', id='in_review'),
        pytest.param(_mr('approved'), 'approved', id='approved'),
        pytest.param(_mr('in_merge'), 'in_merge', id='in_merge'),
        pytest.param(_mr('published'), 'merged', id='published_is_merged'),
        pytest.param(_mr('canceled'), 'closed', id='canceled_is_closed'),
        pytest.param(
            _mr('development', reviewers=[{'id': 20, 'name': 'Bob', 'status': 'rejected'}]),
            'rejected',
            id='non_creator_rejection',
        ),
        pytest.param(
            _mr('development', reviewers=[{'id': 10, 'name': 'Alice', 'status': 'rejected'}]),
            'closed',
            id='creator_self_rejection_is_closed',
        ),
        pytest.param(
            _mr('in_review', reviewers=[{'id': 20, 'name': 'Bob', 'status': 'rejected'}]),
            'in_review',
            id='rejection_only_counts_in_development',
        ),
        pytest.param(_mr('development', derivedState='rejected'), 'rejected', id='server_first_override'),
        pytest.param(_mr('development', derivedState='nonsense'), 'in_development', id='unknown_server_value_ignored'),
        pytest.param(_mr('blocked_new'), 'unknown', id='unknown_raw_state'),
    ],
)
def test_derive_state(mr: dict[str, Any], expected: str) -> None:
    assert derive_state(mr) == expected


@pytest.mark.parametrize(
    ('mr', 'conflicts', 'expected'),
    [
        pytest.param(_mr('development'), None, [], id='development_nothing_fetched'),
        pytest.param(_mr('development'), [], [], id='development_no_conflicts'),
        pytest.param(_mr('development'), [_conflict()], ['conflicts'], id='conflicts'),
        pytest.param(_mr('in_review'), None, ['approvals'], id='approvals_kept_without_conflict_fetch'),
        pytest.param(_mr('in_review'), [_conflict()], ['conflicts', 'approvals'], id='concurrent_blockers'),
        pytest.param(_mr('in_merge'), None, ['state'], id='in_merge'),
        pytest.param(_mr('published'), None, ['state'], id='published'),
        pytest.param(_mr('canceled'), None, ['state'], id='canceled'),
        pytest.param(_mr('approved'), [], [], id='approved_mergeable'),
        pytest.param(_mr('blocked_new'), [], ['state'], id='unknown_state_blocks'),
        pytest.param(
            _mr('in_review', mergeBlockers=['state']),
            [_conflict()],
            ['state', 'conflicts'],
            id='server_first_unions_live_conflicts',
        ),
        pytest.param(_mr('approved', mergeBlockers=[]), [], [], id='server_first_empty'),
        pytest.param(
            _mr('approved', mergeBlockers=['some_new_kind']),
            [],
            ['some_new_kind'],
            id='server_first_keeps_unknown_kind',
        ),
    ],
)
def test_derive_merge_blockers(mr: dict[str, Any], conflicts: list[ConflictRef] | None, expected: list[str]) -> None:
    assert derive_merge_blockers(mr, conflicts) == expected


@pytest.mark.parametrize(
    ('mr', 'expected'),
    [
        pytest.param(_mr('development'), ['request_review', 'merge', 'update', 'resolve_conflicts'], id='development'),
        pytest.param(_mr('in_review'), ['approve', 'request_changes', 'update', 'resolve_conflicts'], id='in_review'),
        pytest.param(_mr('approved'), ['request_changes', 'merge', 'update', 'resolve_conflicts'], id='approved'),
        pytest.param(_mr('in_merge'), ['update'], id='in_merge'),
        pytest.param(_mr('published'), [], id='published'),
        pytest.param(_mr('canceled'), [], id='canceled'),
        pytest.param(_mr('weird'), [], id='unknown_state'),
        pytest.param(_mr('published', allowedActions=['update']), ['update'], id='server_first_override'),
    ],
)
def test_derive_allowed_actions(mr: dict[str, Any], expected: list[str]) -> None:
    assert derive_allowed_actions(mr) == expected


@pytest.mark.parametrize(
    ('mr', 'admin_id', 'expected'),
    [
        pytest.param(_mr(), None, Viewer(is_creator=None, has_approved=None), id='no_admin_block_is_unknown'),
        pytest.param(_mr(), 10, Viewer(is_creator=True, has_approved=False), id='creator'),
        pytest.param(_mr(), '10', Viewer(is_creator=True, has_approved=False), id='creator_str_vs_int'),
        pytest.param(
            _mr(approvals=[{'approverId': '20', 'approverName': 'Bob'}]),
            20,
            Viewer(is_creator=False, has_approved=True),
            id='approver_id_string_on_the_wire',
        ),
        pytest.param(_mr(), 99, Viewer(is_creator=False, has_approved=False), id='bystander'),
        pytest.param(
            _mr(viewer={'isCreator': False, 'hasApproved': True}),
            10,
            Viewer(is_creator=False, has_approved=True),
            id='server_first_override',
        ),
        pytest.param(_mr(viewer={}), 10, Viewer(is_creator=True, has_approved=False), id='empty_server_viewer_ignored'),
    ],
)
def test_derive_viewer(mr: dict[str, Any], admin_id: Any, expected: Viewer) -> None:
    assert derive_viewer(mr, admin_id) == expected


@pytest.mark.parametrize(
    ('row', 'kwargs', 'expected_fragment'),  # row 10.1 = 10a, 12.1 = 12a
    [
        pytest.param(
            0,
            {'state': 'blocked_new', 'derived_state': 'unknown', 'allowed_actions': [], 'merge_blockers': ['state']},
            "state this server does not recognize ('blocked_new'); do not act on it",
            id='0_unknown_state_recommends_nothing',
        ),
        pytest.param(
            1,
            {'state': 'published', 'derived_state': 'merged', 'allowed_actions': [], 'merge_blockers': ['state']},
            "branch 'reporting' is being deleted. This chat is pinned to that branch: it can still answer questions "
            f'about production but cannot make changes. Tell the user to continue in production ({PROJECT_URL}); '
            'include the link.',
            id='1_merged_from_the_branch_chat',
        ),
        pytest.param(
            1,
            {
                'state': 'published',
                'derived_state': 'merged',
                'allowed_actions': [],
                'merge_blockers': ['state'],
                'session': PRODUCTION_WRITER,
            },
            "branch 'reporting' is being deleted; nothing more to do on it.",
            id='1b_merged_seen_from_production',
        ),
        pytest.param(
            2, {'state': 'canceled', 'derived_state': 'closed', 'merge_blockers': ['state']}, 'closed', id='2_closed'
        ),
        pytest.param(
            3,
            {
                'state': 'in_merge',
                'derived_state': 'in_merge',
                'merge_blockers': ['state'],
                'allowed_actions': ['update'],
            },
            'Do not edit this branch',
            id='3_in_merge_is_a_warning',
        ),
        pytest.param(
            4,
            {
                'merge_blockers': ['conflicts'],
                'conflicts': [_conflict('a'), _conflict('b')],
                'remaining_conflicts': [_conflict('b')],
            },
            'Resolve the next conflict: keboola.ex-db/b (1 left)',
            id='4_remaining_conflicts',
        ),
        pytest.param(
            5,
            {'merge_blockers': ['conflicts'], 'conflicts': [_conflict()], 'session': PRODUCTION_WRITER},
            '1 conflict block the merge; call get_merge_request_conflicts(merge_request_id=42) and resolve them one '
            "by one with resolve_merge_request_conflict (the resolutions are written to branch 'reporting').",
            id='5_conflicts_from_production_act_by_id',
        ),
        pytest.param(
            5,
            {'merge_blockers': ['conflicts'], 'conflicts': [_conflict()], 'session': OTHER_BRANCH_WRITER},
            f"1 conflict block the merge; they must be handled from a chat on branch 'reporting' ({BRANCH_URL}) or "
            'from a production chat, calling get_merge_request_conflicts(merge_request_id=42) there. Tell the user, '
            'including the link.',
            id='5c_conflicts_from_another_branch_hand_off_with_link',
        ),
        pytest.param(
            6,
            {'merge_blockers': ['conflicts'], 'conflicts': [_conflict()], 'last_refusal': 'conflicts'},
            'with resolve_merge_request_conflict. Note: the refused merge left the merge request approved, which '
            'makes this branch read-only in the Keboola UI; if Kai becomes unavailable on it, continue from a '
            'production chat with merge_request_id=42',
            id='6d_refused_merge_on_branch_warns_about_the_ui_read_only_branch',
        ),
        pytest.param(
            6,
            {'merge_blockers': ['conflicts'], 'conflicts': [_conflict('a'), _conflict('b')]},
            '2 conflicts block the merge',
            id='6_conflicts_on_branch',
        ),
        pytest.param(
            6,
            {'merge_blockers': ['conflicts'], 'conflicts': None},
            'Conflicts block the merge; call get_merge_request_conflicts',
            id='6c_conflicts_blocker_without_a_fetched_list',
        ),
        pytest.param(
            7,
            {
                'state': 'in_review',
                'derived_state': 'in_review',
                'merge_blockers': ['approvals'],
                'viewer': Viewer(is_creator=False, has_approved=True),
                'pending': ['Bob'],
            },
            'You already approved; wait for the other reviewers (Bob)',
            id='7_already_approved',
        ),
        pytest.param(
            8,
            {
                'state': 'in_review',
                'derived_state': 'in_review',
                'merge_blockers': ['approvals'],
                'viewer': Viewer(is_creator=True, has_approved=False),
                'pending': ['Bob'],
            },
            'cannot approve your own',
            id='8_creator_waits',
        ),
        pytest.param(
            9,
            {
                'state': 'in_review',
                'derived_state': 'in_review',
                'merge_blockers': ['approvals'],
                'allowed_actions': ['approve', 'request_changes', 'update'],
            },
            'Approve it (approve_merge_request) or request changes (request_merge_request_changes).',
            id='9_reviewer_may_approve_and_request_changes',
        ),
        pytest.param(
            9,
            {
                'state': 'in_review',
                'derived_state': 'in_review',
                'merge_blockers': ['approvals'],
                'allowed_actions': ['approve', 'update'],
            },
            'Approve it (approve_merge_request).',
            id='9_reviewer_may_only_approve',
        ),
        pytest.param(
            9,
            {
                'state': 'in_review',
                'derived_state': 'in_review',
                'merge_blockers': ['approvals'],
                'allowed_actions': ['request_changes', 'update'],
            },
            "Waiting for a reviewer's approval; you cannot approve it, but you can request changes "
            '(request_merge_request_changes).',
            id='9_writer_may_only_request_changes',
        ),
        pytest.param(
            10,
            {
                'state': 'in_review',
                'derived_state': 'in_review',
                'merge_blockers': ['approvals'],
                'allowed_actions': ['update'],
            },
            "Waiting for a reviewer's approval.",
            id='10_writer_without_review_actions_waits',
        ),
        pytest.param(
            10,
            {
                'state': 'in_review',
                'derived_state': 'in_review',
                'merge_blockers': ['approvals'],
                'session': ON_BRANCH_READER,
            },
            "Waiting for a reviewer's approval",
            id='10_reader_waits',
        ),
        pytest.param(
            10.1,
            {'merge_blockers': ['review_not_requested'], 'allowed_actions': ['request_review', 'update']},
            'This project requires approvals before a merge and no review has been requested yet; request a review (request_merge_request_review).',
            id='10a_review_not_requested_on_branch',
        ),
        pytest.param(
            10.1,
            {
                'merge_blockers': ['review_not_requested'],
                'allowed_actions': ['request_review', 'update'],
                'session': PRODUCTION_WRITER,
            },
            'This project requires approvals before a merge and no review has been requested yet; request a review from here with request_merge_request_review(merge_request_id=42).',
            id='10a_review_not_requested_from_production',
        ),
        pytest.param(
            10.1,
            {
                'merge_blockers': ['review_not_requested'],
                'allowed_actions': ['request_review', 'update'],
                'session': OTHER_BRANCH_WRITER,
            },
            f"This project requires approvals before a merge and no review has been requested yet; request one from a chat on branch 'reporting' ({BRANCH_URL}) or from a production chat with "
            'request_merge_request_review(merge_request_id=42). Tell the user, including the link.',
            id='10a_review_not_requested_from_another_branch',
        ),
        pytest.param(
            10.1,
            {'merge_blockers': ['review_not_requested'], 'allowed_actions': ['update'], 'session': ON_BRANCH_WRITER},
            'This project requires approvals before a merge and no review has been requested yet; ask the author or a project admin to request a review.',
            id='10a_review_not_requested_without_the_action',
        ),
        pytest.param(
            10.1,
            {'merge_blockers': ['review_not_requested'], 'session': ON_BRANCH_READER},
            'This project requires approvals before a merge and no review has been requested yet; ask the author or a project admin to request a review.',
            id='10a_review_not_requested_reader',
        ),
        pytest.param(
            10.1,
            {
                'derived_state': 'rejected',
                'rejection_reason': 'typo in query',
                'merge_blockers': ['review_not_requested'],
            },
            'Changes were requested (typo in query); address them on the branch first. This project requires approvals before a merge and no review has been requested yet; request a review '
            '(request_merge_request_review).',
            id='10a_rejected_in_a_project_that_requires_approvals',
        ),
        pytest.param(
            11,
            {'last_refusal': 'not_ready', 'refusal_message': 'Cannot merge, branch is in "development" state.'},
            'request a review (request_merge_request_review). Backend: Cannot merge',
            id='11_not_ready_in_development_means_request_review',
        ),
        pytest.param(
            11,
            {
                'last_refusal': 'not_ready',
                'refusal_message': 'Cannot merge.',
                'allowed_actions': ['merge', 'update'],
            },
            'This project requires approvals before a merge; ask the author or a project admin to request a review. '
            'Backend: Cannot merge.',
            id='11_not_ready_in_development_without_request_review',
        ),
        pytest.param(
            11,
            {
                'state': 'approved',
                'derived_state': 'approved',
                'last_refusal': 'not_ready',
                'refusal_message': 'Locked.',
            },
            'wait for it to clear, then merge again. Backend: Locked.',
            id='11b_not_ready_elsewhere_means_wait',
        ),
        pytest.param(
            6,
            {'last_refusal': 'conflicts'},
            'refused because of conflicts; call get_merge_request_conflicts',
            id='6b_conflict_refusal_without_a_list',
        ),
        pytest.param(
            5,
            {'last_refusal': 'conflicts', 'session': PRODUCTION_WRITER},
            'The merge was refused because of conflicts; call get_merge_request_conflicts(merge_request_id=42)',
            id='5b_conflict_refusal_without_a_list_from_production',
        ),
        pytest.param(
            12,
            {'derived_state': 'rejected', 'rejection_reason': 'typo in query'},
            'Changes were requested (typo in query); address them',
            id='12_rejected_before_merge',
        ),
        pytest.param(
            12.1,
            {'state': 'approved', 'derived_state': 'approved', 'merge_blockers': ['merge_in_progress']},
            'Another merge request of this project is being merged; wait until it finishes, then merge this one '
            'again with merge_merge_request. Note: the merge request is approved, which makes this branch read-only '
            'in the Keboola UI; if Kai becomes unavailable on it, continue from a production chat with '
            'merge_request_id=42',
            id='12a_merge_in_progress_on_branch',
        ),
        pytest.param(
            12.1,
            {'merge_blockers': ['merge_in_progress'], 'session': PRODUCTION_WRITER},
            'Another merge request of this project is being merged; wait until it finishes, then merge this one from here with '
            'merge_merge_request(merge_request_id=42).',
            id='12a_merge_in_progress_from_production',
        ),
        pytest.param(
            12.1,
            {'merge_blockers': ['merge_in_progress'], 'session': OTHER_BRANCH_WRITER},
            f"Another merge request of this project is being merged; once it finishes, merge this one from a chat on branch 'reporting' ({BRANCH_URL}) or from a "
            'production chat with merge_merge_request(merge_request_id=42). Tell the user, including the link.',
            id='12a_merge_in_progress_from_another_branch',
        ),
        pytest.param(
            12.1,
            {'merge_blockers': ['merge_in_progress'], 'session': PRODUCTION_READER},
            'Another merge request of this project is being merged; this one can be merged after it finishes.',
            id='12a_merge_in_progress_reader',
        ),
        pytest.param(
            12.1,
            {'merge_blockers': ['merge_in_progress'], 'allowed_actions': ['request_review', 'update']},
            'Another merge request of this project is being merged; this one can be merged after it finishes.',
            id='12a_merge_in_progress_without_the_merge_action',
        ),
        pytest.param(
            13,
            {'session': PRODUCTION_WRITER},
            'Ready to merge; merge it from here with merge_merge_request(merge_request_id=42) (irreversible; branch '
            "'reporting' is deleted afterwards).",
            id='13_merge_from_production_by_id',
        ),
        pytest.param(
            13,
            {'session': OTHER_BRANCH_WRITER},
            f"Ready to merge; tell the user to open a chat on branch 'reporting' ({BRANCH_URL}) or in production and "
            'merge it there with merge_merge_request(merge_request_id=42). Include the link.',
            id='13b_merge_from_another_branch_hands_off_with_link',
        ),
        pytest.param(13, {'session': PRODUCTION_READER}, 'read-only', id='13c_production_reader_gets_no_merge'),
        pytest.param(14, {}, 'merge it with merge_merge_request (irreversible', id='14_merge_from_development'),
        pytest.param(
            14,
            {
                'state': 'approved',
                'derived_state': 'approved',
                'allowed_actions': ['request_changes', 'merge', 'update', 'resolve_conflicts'],
            },
            'the source branch is deleted afterwards). Note: the merge request is approved, which makes this branch '
            'read-only in the Keboola UI; if Kai becomes unavailable on it, continue from a production chat with '
            'merge_request_id=42',
            id='14b_approved_on_branch_warns_about_the_ui_read_only_branch',
        ),
        pytest.param(15, {'session': ON_BRANCH_READER}, 'read-only', id='15_reader_fallback'),
    ],
)
def test_next_step_rows(row: float, kwargs: dict[str, Any], expected_fragment: str) -> None:
    defaults: dict[str, Any] = {
        'state': 'development',
        'derived_state': 'in_development',
        'merge_blockers': [],
        'conflicts': None,
        'allowed_actions': ['request_review', 'merge', 'update', 'resolve_conflicts'],
        'viewer': UNKNOWN_VIEWER,
        'pending': [],
        'session': ON_BRANCH_WRITER,
        'branch_from_name': 'reporting',
        **NAVIGATION,
    }
    assert expected_fragment in build_next_step(**{**defaults, **kwargs})


@pytest.mark.parametrize(
    ('kwargs', 'expected_fragment', 'reason'),
    [
        pytest.param(
            {
                'state': 'in_review',
                'derived_state': 'in_merge',
                'merge_blockers': ['state', 'conflicts', 'approvals'],
                'conflicts': [_conflict()],
            },
            'A merge is running',
            'state beats conflicts beats approvals',
            id='precedence_state_first',
        ),
        pytest.param(
            {
                'state': 'in_review',
                'derived_state': 'in_review',
                'merge_blockers': ['conflicts', 'approvals'],
                'conflicts': [_conflict()],
            },
            'block the merge',
            'conflicts beat approvals',
            id='precedence_conflicts_before_approvals',
        ),
        pytest.param(
            {'merge_blockers': ['merge_in_progress'], 'last_refusal': 'not_ready', 'refusal_message': 'Locked.'},
            'Another merge request of this project is being merged; wait until it finishes',
            'a not_ready refusal of a development merge request during another merge is that merge, not approvals',
            id='precedence_merge_in_progress_before_not_ready_refusal',
        ),
        pytest.param(
            {'merge_blockers': ['review_not_requested'], 'last_refusal': 'not_ready', 'session': PRODUCTION_WRITER},
            'This project requires approvals before a merge and no review has been requested yet; request a review '
            'from here with request_merge_request_review(merge_request_id=42).',
            'a not_ready refusal with review_not_requested gets row 10a with its session variants, not row 11',
            id='precedence_review_not_requested_before_not_ready_refusal',
        ),
        pytest.param(
            {'derived_state': 'rejected', 'rejection_reason': 'typo in query', 'merge_blockers': ['merge_in_progress']},
            'Changes were requested (typo in query); address them on the branch, then merge again.',
            'requested changes are addressed before waiting for another merge',
            id='precedence_rejected_before_merge_in_progress',
        ),
        pytest.param(
            {'merge_blockers': ['review_not_requested', 'merge_in_progress']},
            'request a review',
            'a review the caller can request now wins over waiting for another merge',
            id='precedence_review_not_requested_before_merge_in_progress',
        ),
        pytest.param(
            {
                'state': 'in_review',
                'derived_state': 'in_review',
                'merge_blockers': ['approvals', 'merge_in_progress'],
                'allowed_actions': ['approve', 'request_changes', 'update', 'resolve_conflicts'],
            },
            'Approve it',
            'approvals win over waiting for another merge',
            id='precedence_approvals_before_merge_in_progress',
        ),
        pytest.param(
            {'merge_blockers': ['merge_in_progress', 'conflicts'], 'conflicts': [_conflict()]},
            'block the merge',
            'conflicts win over waiting for another merge',
            id='precedence_conflicts_before_merge_in_progress',
        ),
        pytest.param(
            {},
            'merge it',
            'from development the recommendation is merge, not request review',
            id='development_recommends_merge_not_review',
        ),
        pytest.param(
            {'last_refusal': None},
            'merge it',
            'without last_refusal the table would loop back to merge',
            id='without_refusal_merge_again',
        ),
        pytest.param(
            {
                'state': 'in_review',
                'derived_state': 'in_review',
                'merge_blockers': ['approvals'],
                'viewer': Viewer(is_creator=None, has_approved=None),
                'allowed_actions': ['approve', 'request_changes', 'update', 'resolve_conflicts'],
            },
            'Approve it',
            'rows 7/8 fire only on True, not on None',
            id='none_viewer_falls_through_to_row_9',
        ),
        pytest.param(
            {'derived_state': 'rejected', 'session': PRODUCTION_WRITER},
            'Changes were requested',
            'rejected is told before the merge handoff',
            id='rejected_before_merge_rows',
        ),
        pytest.param(
            {'session': SessionContext(on_mr_branch=True, can_write=False)},
            'read-only',
            'no write recommended to a session that cannot perform it',
            id='no_write_for_reader',
        ),
        pytest.param(
            {
                'merge_blockers': ['conflicts'],
                'conflicts': [_conflict()],
                'session': PRODUCTION_WRITER,
                'branch_from_name': None,
            },
            "the merge request's source branch",
            'unknown branch name degrades gracefully',
            id='handoff_without_branch_name',
        ),
    ],
)
def test_next_step_rules(kwargs: dict[str, Any], expected_fragment: str, reason: str) -> None:
    defaults: dict[str, Any] = {
        'state': 'development',
        'derived_state': 'in_development',
        'merge_blockers': [],
        'conflicts': None,
        'allowed_actions': ['request_review', 'merge', 'update', 'resolve_conflicts'],
        'viewer': UNKNOWN_VIEWER,
        'pending': [],
        'session': ON_BRANCH_WRITER,
        'branch_from_name': 'reporting',
        **NAVIGATION,
    }
    assert expected_fragment in build_next_step(**{**defaults, **kwargs}), reason


@pytest.mark.parametrize(
    ('mr', 'conflicts', 'expected_mergeable', 'expected_blockers'),
    [
        pytest.param(_mr('approved'), None, None, [], id='not_fetched_is_none'),
        pytest.param(_mr('approved'), [], True, [], id='fetched_empty_is_true'),
        pytest.param(_mr('approved'), [_conflict()], False, ['conflicts'], id='conflicts_is_false'),
        pytest.param(_mr('in_review'), [], False, ['approvals'], id='approvals_blocker_even_without_conflicts'),
        pytest.param(_mr('blocked_new'), [], False, ['state'], id='unknown_state_is_never_mergeable'),
    ],
)
def test_build_status_mergeable_fail_closed(
    mr: dict[str, Any],
    conflicts: list[ConflictRef] | None,
    expected_mergeable: bool | None,
    expected_blockers: list[str],
) -> None:
    status = build_status(mr, conflicts=conflicts, admin_id=10, session=ON_BRANCH_WRITER, branch_from_name='reporting')

    assert status.mergeable is expected_mergeable
    assert status.merge_blockers == expected_blockers
    assert status.conflicts == conflicts
    assert status.state == mr['state']


@pytest.mark.parametrize(
    ('mr', 'session', 'expected_blockers', 'expected_next_step'),
    [
        pytest.param(
            _mr(
                'development',
                derivedState='in_development',
                mergeBlockers=['review_not_requested'],
                allowedActions=['request_review', 'update', 'resolve_conflicts'],
                viewer={'isCreator': True, 'hasApproved': False},
            ),
            ON_BRANCH_WRITER,
            ['review_not_requested'],
            'This project requires approvals before a merge and no review has been requested yet; request a review '
            '(request_merge_request_review).',
            id='development_in_a_project_that_requires_approvals',
        ),
        pytest.param(
            _mr(
                'approved',
                derivedState='approved',
                mergeBlockers=['merge_in_progress'],
                allowedActions=['request_changes', 'merge', 'update', 'resolve_conflicts'],
                viewer={'isCreator': True, 'hasApproved': False},
            ),
            ON_BRANCH_WRITER,
            ['merge_in_progress'],
            'Another merge request of this project is being merged; wait until it finishes, then merge this one '
            'again with merge_merge_request. Note: the merge request is approved, which makes this branch read-only '
            'in the Keboola UI; if Kai becomes unavailable on it, continue from a production chat with '
            'merge_request_id=1 (get_merge_request_conflicts, resolve_merge_request_conflict, merge_merge_request '
            'work there).',
            id='approved_while_another_merge_request_is_merged',
        ),
    ],
)
def test_build_status_server_only_blockers(
    mr: dict[str, Any],
    session: SessionContext,
    expected_blockers: list[str],
    expected_next_step: str,
) -> None:
    """Server-shaped payloads (DMD-1988 T4): blockers the local fallback never derives drive mergeable and next_step."""
    status = build_status(mr, conflicts=[], admin_id=10, session=session, branch_from_name='reporting')

    assert status.merge_blockers == expected_blockers
    assert status.mergeable is False
    assert status.next_step == expected_next_step


@pytest.mark.parametrize('last_refusal', ['conflicts', 'not_ready'])
def test_build_status_refusal_beats_local_derivation(last_refusal: str) -> None:
    status = build_status(
        _mr('approved'),
        conflicts=[],
        admin_id=10,
        session=ON_BRANCH_WRITER,
        branch_from_name='reporting',
        last_refusal=last_refusal,  # type: ignore[arg-type]
    )

    assert status.mergeable is False
    assert 'Ready: merge it' not in status.next_step


def test_build_status_names_and_reason() -> None:
    mr = _mr(
        'development',
        reviewers=[{'id': 20, 'name': 'Bob', 'status': 'rejected'}, {'id': 30, 'name': 'Cid', 'status': 'approved'}],
        approvals=[{'approverId': '30', 'approverName': 'Cid'}],
        activityLog=[
            {'eventType': 'review_requested', 'admin': {'id': 10, 'name': 'Alice'}, 'note': '', 'createdAt': 't1'},
            {
                'eventType': 'changes_requested',
                'admin': {'id': 20, 'name': 'Bob'},
                'note': 'fix the join',
                'createdAt': 't2',
            },
        ],
    )

    status = build_status(mr, conflicts=[], admin_id=10, session=ON_BRANCH_WRITER, branch_from_name='reporting')

    assert status.derived_state == 'rejected'
    assert status.approved_by == ['Cid']
    assert status.pending_reviewers == ['Bob']
    assert status.viewer == Viewer(is_creator=True, has_approved=False)
    assert 'fix the join' in status.next_step
    assert request_changes_reason(_mr()) is None


@pytest.mark.parametrize(
    ('extra', 'expected'),
    [
        pytest.param(
            {},
            'Approve it (approve_merge_request) or request changes (request_merge_request_changes).',
            id='no_server_actions_falls_back_to_the_state_table',
        ),
        pytest.param(
            {'allowedActions': ['request_changes', 'update']},
            "Waiting for a reviewer's approval; you cannot approve it, but you can request changes "
            '(request_merge_request_changes).',
            id='server_actions_win',
        ),
    ],
)
def test_build_status_row_9_follows_the_server_allowed_actions(extra: dict[str, Any], expected: str) -> None:
    """Server-first: the backend's `allowedActions` (per caller, role included) decide row 9; without them the local
    state table keeps today's text."""
    mr = _mr('in_review', reviewers=[{'id': 20, 'name': 'Bob', 'status': 'requested'}], **extra)

    status = build_status(mr, conflicts=[], admin_id=99, session=ON_BRANCH_WRITER, branch_from_name='reporting')

    assert status.next_step == expected


def _storage_changes(removed: int, deleted: int = 0) -> StorageChanges:
    return parse_storage_changes(
        {
            'tablesTrackedSince': '2027-01-12T09:30:00+0100',
            'tables': [{'id': f'in.c-a.gone_{i}', 'changeType': 'removedInProduction'} for i in range(removed)]
            + [{'id': f'in.c-a.del_{i}', 'changeType': 'deleted'} for i in range(deleted)],
        }
    )


def _gone(i: int) -> str:
    return (
        f'Table in.c-a.gone_{i} was pulled from production and later deleted there. The merged configurations will '
        'not find it in production. '
    )


_MERGE_ROWS = [
    pytest.param({}, id='14_on_branch'),
    pytest.param({'session': PRODUCTION_WRITER}, id='13_from_production'),
    pytest.param({'session': OTHER_BRANCH_WRITER}, id='13_handoff_from_another_branch'),
    pytest.param({'merge_blockers': ['merge_in_progress']}, id='12a_on_branch'),
    pytest.param({'merge_blockers': ['merge_in_progress'], 'session': PRODUCTION_WRITER}, id='12a_from_production'),
    pytest.param({'merge_blockers': ['merge_in_progress'], 'session': OTHER_BRANCH_WRITER}, id='12a_handoff'),
]
_ROW_DEFAULTS: dict[str, Any] = {
    'state': 'development',
    'derived_state': 'in_development',
    'merge_blockers': [],
    'conflicts': None,
    'allowed_actions': ['request_review', 'merge', 'update', 'resolve_conflicts'],
    'viewer': UNKNOWN_VIEWER,
    'pending': [],
    'session': ON_BRANCH_WRITER,
    'branch_from_name': 'reporting',
    **NAVIGATION,
}


@pytest.mark.parametrize('kwargs', _MERGE_ROWS)
@pytest.mark.parametrize(
    ('storage_changes', 'expected_lead'),
    [
        pytest.param(_storage_changes(1, deleted=2), _gone(0), id='one_removed'),
        pytest.param(_storage_changes(3), _gone(0) + _gone(1) + _gone(2), id='three_removed'),
        pytest.param(
            _storage_changes(4),
            _gone(0) + _gone(1) + _gone(2) + '1 more table was removed in production: see storage_changes.warnings. ',
            id='four_removed_uses_the_singular',
        ),
        pytest.param(
            _storage_changes(5),
            _gone(0) + _gone(1) + _gone(2) + '2 more tables were removed in production: see storage_changes.warnings. ',
            id='five_removed_uses_the_plural',
        ),
        pytest.param(
            _storage_changes(25),
            _gone(0)
            + _gone(1)
            + _gone(2)
            + '22 more tables were removed in production: see storage_changes.warnings. ',
            id='more_than_three_counts_the_full_number',
        ),
        pytest.param(_storage_changes(0, deleted=2), '', id='deleted_only_is_not_in_next_step'),
        pytest.param(parse_storage_changes(None), '', id='unavailable'),
        pytest.param(None, '', id='not_fetched'),
    ],
)
def test_merge_rows_start_with_tables_removed_in_production(
    kwargs: dict[str, Any], storage_changes: StorageChanges | None, expected_lead: str
) -> None:
    """Rows 12a, 13 and 14 recommend the merge: they lead with the warning and keep their own text unchanged."""
    args = {**_ROW_DEFAULTS, **kwargs}
    row_text = build_next_step(**args)
    assert 'merge_merge_request' in row_text

    assert build_next_step(**args, storage_changes=storage_changes) == expected_lead + row_text


@pytest.mark.parametrize(
    'kwargs',
    [
        pytest.param({'merge_blockers': ['conflicts'], 'conflicts': [_conflict()]}, id='6_conflicts'),
        pytest.param(
            {
                'state': 'in_review',
                'derived_state': 'in_review',
                'merge_blockers': ['approvals'],
                'allowed_actions': ['approve', 'request_changes'],
            },
            id='9_approvals',
        ),
        pytest.param({'merge_blockers': ['review_not_requested']}, id='10a_review_not_requested'),
        pytest.param({'last_refusal': 'not_ready'}, id='11_not_ready'),
        pytest.param({'derived_state': 'rejected'}, id='12_rejected'),
        pytest.param({'merge_blockers': ['merge_in_progress'], 'session': ON_BRANCH_READER}, id='12a_reader_waits'),
        pytest.param({'session': ON_BRANCH_READER}, id='15_reader'),
    ],
)
def test_other_rows_do_not_mention_tables_removed_in_production(kwargs: dict[str, Any]) -> None:
    args = {**_ROW_DEFAULTS, **kwargs}

    assert build_next_step(**args, storage_changes=_storage_changes(2)) == build_next_step(**args)


def test_build_status_carries_the_storage_changes() -> None:
    storage_changes = _storage_changes(1, deleted=1)

    status = build_status(
        _mr('development'),
        conflicts=[],
        admin_id=10,
        session=ON_BRANCH_WRITER,
        branch_from_name='reporting',
        storage_changes=storage_changes,
    )

    assert status.storage_changes == storage_changes
    assert status.mergeable is True  # never blocks
    assert status.merge_blockers == []
    assert status.next_step.startswith(_gone(0) + 'Ready: merge it with merge_merge_request')
    assert (
        build_status(_mr(), conflicts=[], admin_id=10, session=ON_BRANCH_WRITER, branch_from_name='r').storage_changes
        is None
    )
