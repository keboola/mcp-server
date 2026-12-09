# RFC: `check_data_app_git_repository` — find out before the copy whether a Git switch can work

Linear: [AJDA-3964](https://linear.app/keboola/issue/AJDA-3964)

Follows [`data_app_git_repository_change`](../data_app_git_repository_change/RFC.md).

## Problem

`change_data_app_git_repository` reports a blocker (no GitHub connection, repository not covered by the GitHub App,
unreadable repository, open drafts) only when it is called. By then the user has copied the code and accepted that the
Keboola-managed repository will be deleted. The platform has no dry run of the change.

## Required Behavior

New read-only tool `check_data_app_git_repository`, data-apps tag, main branch only. It changes nothing.

| Parameter | Meaning |
| --- | --- |
| `target` | `external` or `managed`, as in the change tool |
| `configuration_id` | prod app; optional for `external` (the create flow has no app yet), required for `managed` |
| `repository`, `branch` | as in the change tool; `repository` is required for `external` |
| `auth_type` | `organization` (default), `password`, `ssh_key`, `none` |
| `username`, `password`, `ssh_key` | only with the matching `auth_type`; sent once to the probe, never in output or logs |

Result: `{can_change, blockers: [{reason, message, fix}], repository_empty, branches, hint}`. Every blocker is
reported at once. `fix` says who can fix it and how.

| `reason` | Source |
| --- | --- |
| `openDrafts` | `GET` app drafts; the message names each draft. Not asked for `managed` when the app is already managed |
| `draftsUnknown` | the drafts could not be read; open drafts cannot be ruled out, so `can_change` is false. Fix: retry, or look in the UI |
| `notAdmin` | `POST /git/repository` answers 403 |
| `noGitHubConnection` | 400, `No GitHub connection for "<owner>" in organization "<id>".` |
| `repositoryNotCovered` | 400, `The requested repository is not covered by this GitHub installation.` or `No GitHub connection in this organization covers "<repo>".` |
| `hostNotSupported` | 400, `No GitHub App is registered for "<host>" on this stack.`, `... cannot issue Git tokens ...`, or `Repository host "<host>" cannot use "authType: organization" ...` |
| `targetUnreachable` | any other 400 (the git error, with credentials already removed by the platform) |
| `branchNotFound` | the repository has branches and the given one is not among them |

- An empty repository is not a blocker. It is the normal state before the code is copied. The tool reports it as
  readable and empty and says the branch is checked when the change is called.
- Any other status (404 on a stack without the endpoint, 5xx) is raised unchanged.
- The probe mints a read token, so a GitHub App installation whose write access still waits for approval passes. This
  shows only when the first draft pushes. The docstring says so.
- Annotations: read-only, idempotent, open-world. Hidden from the ChatGPT directory profile like the change tool.

## Resolution Strategy

- `clients/data_science.py`: `check_git_repository` posts to `git/repository` and returns the branch names.
- `tools/data_apps.py`: `check_data_app_git_repository`, `GitChangeBlocker`, `CheckedGitRepositoryOutput`;
  `_git_check_blocker` maps status and text. A secret is also scrubbed from any message.
- `mcp.py`: registered, and added to `DATA_APP_BRANCH_GATED_TOOLS`.
- No backend change. A `dryRun` flag on `POST /v2/apps/{id}/git-repo/change` was rejected: it needs the same
  change on the backend, and it reports only the first blocker in the order of the real switch (drafts hide a missing
  connection).

## Test Plan

Unit tests for each blocker, an empty repository, a missing branch, several blockers at once, the `managed` target, the
create flow without `configuration_id`, bad arguments, and that no secret appears in the output.
