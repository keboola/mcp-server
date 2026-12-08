# RFC: `change_data_app_git_repository` — switch a data app's Git repository

Linear: [AJDA-3942](https://linear.app/keboola/issue/AJDA-3942/mcp-server-support-git-repochange-for-data-apps)

Platform side: sandboxes-service `POST /v2/apps/{appId}/git-repo/change` (AJDA-3141, sandboxes-service#824).

## Problem

`modify_python_js_data_app` refuses to move an app off its Keboola-managed repository and tells the agent to
"create a new app with git_repository instead". Kai and other MCP agents follow that text and create duplicate apps.
The platform can now switch the repository in place.

## Required Behavior

New tool `change_data_app_git_repository`, data-apps tag, main branch only.

| Parameter | Meaning |
| --- | --- |
| `configuration_id` | prod python-js or Streamlit app (legacy drafts are rejected) |
| `entrypoint` | Streamlit only; refused early for python-js (the API answers 400); omitted keeps the stored one |
| `target` | `external` or `managed` |
| `repository` | required with `external`; URL without credentials |
| `branch` | omitted keeps the stored branch |
| `auth_type` | `organization`, `password`, `ssh_key`, `none`; omitted keeps the stored credentials |
| `username`, `password`, `ssh_key` | only with the matching `auth_type`; sent once, never in output or logs |

- The tool does not copy code and does not deploy. The description tells the agent to copy the code first (push it
  to the target repository), then switch, then `deploy_data_app`; going back to `managed` gives an empty repository.
- Result: `changed` (repository, branch, `auth_type`, `config_version`) or `unchanged` on `204`.
- Every `409` `context.reason` maps to a message that says what to do: `openDrafts` lists the drafts and names
  `delete_python_js_data_app_draft`; `targetUnreachable`, `branchNotFound`, `appBusy`, `configurationChanged`,
  `configurationNotFound`, `managedRepositoryNotFound` likewise. Other statuses pass through unchanged.
- `RawKeboolaClient.post` repeats a POST answered with `409` `appBusy` up to three times (1 s, 2 s, 4 s), then
  raises. Calls with `retry=False` (drafts) are never repeated. Any other `409` is final.
- `modify_python_js_data_app` on an existing app no longer writes the Git section of the configuration: `branch`
  and `git_repository` + `git_auth='organization'` call the same endpoint. `git_repository` is refused for an app on
  a Keboola-managed repository (or when that cannot be told): leaving it deletes the repository, so only the new tool
  does it. Create paths are unchanged.

## Resolution Strategy

- `clients/data_science.py`: `change_app_git_repository` and `GitRepositoryChangeResponse`.
- `clients/base.py`: `appBusy` repeat in `post`; an empty or `204` body returns `{}`; the error text carries
  `context.reason`.
- `tools/data_apps.py`: the tool, argument validation (no credentials in the URL, auth fields match `auth_type`),
  conflict messages.
- A separate tool for the full switch, not new parameters of `modify_python_js_data_app`: it is a separate API call with its own
  preconditions, while `modify_*` writes the configuration through Storage.
- In `modify_*` the endpoint runs first; the app is then re-read and the remaining updates (name, auth, storage,
  slug) are written on top of the new configuration version.

## Scope

In: the tool, the `appBusy` repeat, docs. Out: copying code, deploying, listing credentials of the old repository.

## Testing / Verification

Unit tests with mocks: client request body and `204`; tool arguments for every `auth_type`; secrets absent from output
and errors; each `409` reason; draft rejection; `entrypoint` for Streamlit and its refusal for python-js; `appBusy` repeat count, `retry=False`, other `409`.
The endpoint may not be live on every stack yet; no live test is part of this change.
