# Python-JS Data Apps: Prod + Drafts

**Linear**: [AI-3286](https://linear.app/keboola/issue/AI-3286)
(supersedes the MVP shipped in v1.63.0 under [AI-3005](https://linear.app/keboola/issue/AI-3005))
**Status**: shipped in v1.64.0.

---

## Overview

Python-JS data apps are backed by a **git repository**: source code lives in the repo, not in the Storage configuration. The MCP server exposes a small set of primitives — `modify_python_js_data_app`, `deploy_data_app`, `create_python_js_data_app_git_credential`, `get_data_apps`, `delete_python_js_data_app_draft`, `get_data_app_preview_link` — that together support a **two-app project model**:

- A persistent **prod app** that users actually run. The prod app **owns the only managed git repo** in the project.
- Zero or more **drafts** parented to that prod app. A draft is a Storage configuration with `parameters.dataApp.isDraft=true` and `parameters.dataApp.parentConfigurationId=<prod cfg id>`; it's an *external-git* app that clones the parent prod's repo at a pinned branch on every deploy. Drafts serve as the LLM's iteration sandbox.

Drafts are surfaced in the Keboola UI under their parent prod app. They are also discoverable via `get_data_apps`: detail responses for a python-js **prod** app carry a `drafts: [...]` array, each entry with the `git_branch` it deploys. Cleanup is explicit — the agent calls `delete_python_js_data_app_draft` once the draft's branch has been promoted to `main`.

**MCP never invokes git.** All git operations (clone, branch, commit, push, merge, branch-delete) are owned by the agent. MCP owns: credentials minting, configs, deploys, draft lifecycle (create + delete).

```
┌─────────────────────────── Project ───────────────────────────┐
│                                                                │
│   ┌────────────────┐                       ┌────────────────┐ │
│   │   Prod App     │                       │     Draft      │ │
│   │ (persistent)   │                       │                │ │
│   │                │                       │ slug:          │ │
│   │ slug: demo     │                       │  demo-draft    │ │
│   │ branch: main   │  external-git config  │ isDraft: true  │ │
│   │ mode: prod     │ ◄──── points at ──────┤ parentConfig:  │ │
│   │                │                       │  PROD          │ │
│   │ owns managed   │                       │ parameters.    │ │
│   │   git repo R   │                       │  dataApp.git:  │ │
│   │                │                       │  { repo: R,    │ │
│   │                │                       │    #password,  │ │
│   │                │                       │    branch:     │ │
│   │                │                       │  draft-<hex> } │ │
│   └────────────────┘                       └────────────────┘ │
│         │                                            │         │
│         ▼                                            ▼         │
│    Prod URL                              Preview URL (dev mode)│
└────────────────────────────────────────────────────────────────┘
                         ▲
                         │
                         └── get_data_apps([PROD]) returns
                             prod detail + drafts: [DRAFT]
```

---

## Why prod owns the repo

The data-science platform does not yet support sharing a managed repo across apps (`existingRepoUrl` on `POST /apps` is silently dropped; every app gets a fresh managed repo). Until the platform gains native draft support, we **flip the ownership**: the prod app is the canonical managed-repo owner, and each draft is an *external-git* app whose `parameters.dataApp.git` block tells the data-app runtime to clone the prod repo on deploy. The prod-side credential is minted by the MCP server when creating the draft (the platform accepts unlimited per-app credentials, so this is non-destructive).

---

## Tool surface

| Tool | Change in v1.64.0 | Purpose |
|---|---|---|
| `modify_python_js_data_app` | Default draft branch is a generated, unique `'draft-<6-hex>'` (v1.64 shipped the fixed literal `'init'`; it was replaced — see below). Drafts persist `parameters.dataApp.parentConfigurationId` so they can be discovered cheaply. Docstring rewritten to drop "dev twin". | Create/update a prod app; create a draft bound to the parent prod app's managed repo. |
| `deploy_data_app` | No behaviour change (later: publishes the latest config version). Docstring reframes `mode='dev'` as "deploys the draft as a **dev version of the data app**" (hot reload + auto-auth for iframe preview). | Deploy/redeploy or stop. `mode='dev'` only meaningful on drafts. |
| `create_python_js_data_app_git_credential` | No behaviour change. Docstring tightens the prod-only contract: drafts have no managed repo, always mint against prod. | Mint a one-time HTTPS token on a python-js prod app's managed repo. |
| `get_data_apps` | Detail responses for python-js **prod** apps now include a `drafts: [...]` array of `DataAppSummary` entries — every draft (`isDraft=true`, `parentConfigurationId == <prod-cfg>`) parented to that prod, fetched with one extra `configuration_list` round-trip. Empty for drafts themselves and for Streamlit apps. | List or detail-fetch data apps; discover drafts. |
| **NEW** `delete_python_js_data_app_draft` | New tool. Deletes a draft's data-app instance (DSAPI) and its Storage configuration. Refuses prod apps (no `isDraft` flag) and Streamlit apps. | Cleanup primitive — call after a draft's branch has been promoted to `main`. |

The flow is taught to the LLM exclusively through tool docstrings; there is no MCP prompt.

### Runtime image version

The data-science platform now picks a default runtime image for python-js apps, so the MCP server **does not write `runtime.image.version`** into newly created python-js configs. Legacy configs written by earlier MCP versions may still carry a pinned image — those values are preserved verbatim on update via deepcopy, but the MCP never sets or overwrites the pin. To change the image used by a specific app, edit the config directly in the Keboola UI.

### Per-app workspace (Storage access)

A python-js app can read Storage only if a workspace ID reaches it as the `WORKSPACE_ID` environment variable. The app opts in through its own configuration: with `runtime.workspace.enabled = true`, the platform provisions a workspace **per data app** and injects its ID. No project feature is needed.

Older apps may still carry a `parameters.dataApp.secrets.WORKSPACE_ID` entry, written by earlier MCP versions for projects that could not get a per-app workspace. The MCP server no longer writes this secret, but it still respects one that is there (see below).

The MCP server never writes `BRANCH_ID`, `KBC_TOKEN` or `KBC_URL` into a python-js configuration — the platform surfaces those at runtime regardless. (Streamlit apps still receive the full secret set from the MCP server, because they have no `runtime` block at all.)

#### The `storage_access` argument

`modify_python_js_data_app(storage_access=...)` sets `runtime.workspace.enabled`. `data_app.storage_access_enabled` in the response reports the resulting state.

| Call | `storage_access` | Effect |
|---|---|---|
| create | omitted | Storage access **on** — the historical default, unchanged |
| create | `True` | Storage access on, explicitly |
| create | `False` | Storage access off: no `runtime.workspace` block |
| update | omitted | **No-op.** Whatever the app has, it keeps |
| update | `True` | Turns it on — writes `runtime.workspace.enabled = true`; a legacy `WORKSPACE_ID` secret already there is kept |
| update | `False` | Turns it off — writes `runtime.workspace.enabled = false` **and** removes any legacy `WORKSPACE_ID` secret |

A change on the update path only reaches the running app after a redeploy (`deploy_data_app`).

#### What Storage access grants

The workspace is scoped to the **whole project**, not to the tables the app queries: the app can read every table in the project's Storage. That is normally what is wanted — it is why the read-only workspace is the default pattern — but it is worth stating to the user rather than leaving them to discover it, and the `storage_access` tool description tells agents to do so. It matters most when the app is `no-auth`, where project-wide read sits behind a URL anyone can open. An app that must be limited to particular tables needs an input/output mapping via `storage`, not this switch.

Note the MCP does not currently verify that the platform-provisioned per-app workspace is read-only in practice (see the comment in `workspace.py`), so treat "read-only" as the platform's contract rather than something this server enforces.

#### Backfill: explicit only

**An update never backfills Storage access.** Omitting `storage_access` leaves the stored config untouched, so renaming an app or changing its auto-suspend can neither grant nor revoke its Storage access. Repairing an app that fails with `missing required env vars: WORKSPACE_ID` is a deliberate `storage_access=True` call.

#### Legacy `WORKSPACE_ID` secrets

`parameters.dataApp.secrets` reach the app as environment variables regardless of `runtime.workspace`, so an older app with a legacy `WORKSPACE_ID` secret still has Storage access. Two details follow from that:

- **Disabling removes the legacy `WORKSPACE_ID` secret.** Writing only `runtime.workspace.enabled = false` would leave the app still receiving `WORKSPACE_ID`.
- **`storage_access_enabled` reports the union of both markers.** Reporting the union is the safe direction to err: telling a caller Storage access is off while the app can still read Storage is the dangerous answer.

Turning Storage access off does not deprovision an already-provisioned workspace; it only stops `WORKSPACE_ID` reaching the next deploy. Cleanup of the orphan is the platform's.

Writing `parameters.dataApp.secrets.WORKSPACE_ID` by hand — through the UI or a generic config write — is not supported: `update_config` refuses `keboola.data-apps` outright, and the `secrets` argument (see [Custom secrets](#custom-secrets)) refuses `WORKSPACE_ID`. Use `storage_access` instead. Other, custom secrets are written with the `secrets` argument.

Note that the `WORKSPACE_ID` secret is still the mechanism for Streamlit apps: they have no `runtime` block, so the full secret set from the MCP server remains their only way to get Storage access.

### Custom secrets

`modify_python_js_data_app` and `modify_streamlit_data_app` take `secrets: dict[str, str | None]`, on create and on update. The app gets each secret as an environment variable.

**Contract**

- `{NAME: "value"}` sets the secret or replaces it. `{NAME: null}` removes it; removing a name that is not stored does nothing.
- Secrets not named in the call are kept. The argument never replaces the whole `parameters.dataApp.secrets` block.
- Without `secrets` (or with `None`), the stored secrets are not touched.
- The whole request is checked before anything is written. One invalid entry refuses the call and nothing changes (on python-js, not even a Git change in the same call).

**Names**

- A key is `NAME` or `#NAME`; both mean the same secret. `NAME` must match `^[A-Za-z_][A-Za-z0-9_]*$`.
- Python-js matches names without case (`api_key` replaces a stored `#API_KEY`). Streamlit keeps the case (`#api_key` and `#API_KEY` are two secrets).
- Two keys in one call that name the same secret (`API_KEY` + `#API_KEY`; on python-js also `api_key` + `API_KEY`) are refused.
- The platform names `KBC_TOKEN`, `KBC_URL`, `WORKSPACE_ID` and `BRANCH_ID` (in any case) are refused, both to set and to remove. `WORKSPACE_ID` and `BRANCH_ID` stay managed by the MCP server and `storage_access`.
- A value must be a non-empty string: `""` is refused (use `null` to remove), and so is the `[REDACTED]` placeholder that config reads return. A value that is already a `KBC::` cipher is stored as it is.

**Encryption**

- Every secret is stored as `#NAME` with a `KBC::` cipher, encrypted for the `keboola.data-apps` component and the project.
- Updates go through the Storage config update, which encrypts every plaintext `#` value and refuses to store plaintext (fail closed).
- The data-science create call (`POST /apps`) does not encrypt. On create the MCP server encrypts the secrets first; if any value is not a `KBC::` cipher afterwards, the call fails and no app is created.

**Deploy and drafts**

- The app gets a changed secret on the next `deploy_data_app`.
- A v2 draft copies the prod configuration when it is created, and drafts have no update API. Set secrets on the prod app (`configuration_id` of prod), then create a new draft, or delete and recreate an existing one.
- A legacy draft (`isDraft` configuration) takes `secrets` on its own `configuration_id`.

**Values never leave the server**

- The output has only the names: `secrets_set` and `secrets_removed` (without `#`, `None` when `secrets` was not given), and a `change_summary` line.
- Errors name keys, never values.
- `secrets` is in the redacted tool arguments (`_SECRET_ARGUMENTS` in `redaction.py`), so telemetry events and logs carry neither the argument values nor the failure text of such a call.
- There is no tool to list or read secret values.

### Authentication: HTTPS tokens

Managed repos authenticate over **HTTPS** with one-time tokens minted by sandboxes-service. The MCP server does not surface SSH at all — no keypair generation, no `GIT_SSH_COMMAND`, no `~/.ssh` plumbing.

For the standard draft create flow, `modify_python_js_data_app` mints the prod-side token internally and returns a ready-to-use `git_clone_url` of the form `https://kai:<secret>@<host>/<path>.git`. For the lost-token recovery flow, `create_python_js_data_app_git_credential` does the same on demand. The hardcoded username `kai` is set by the constant `_MANAGED_GIT_REPO_USERNAME` in `src/keboola_mcp_server/tools/data_apps.py`; the git-service ignores the username portion and only validates the token.

The platform supports multiple credentials per app, so minting a fresh credential never invalidates earlier ones — important for the recovery flow below and for parallel iteration.

### Credential lifecycle

- A new credential is minted on the parent **prod** app every time a draft is created. The prod-side credential is encrypted into the draft's `parameters.dataApp.git.#password`.
- **Deleting a draft via `delete_python_js_data_app_draft` does NOT revoke that credential.** The MCP surface has no list/delete-credential affordance; rotation is the user's job via the Keboola UI. (DSAPI does support `DELETE /apps/{id}/git-repo/credentials/{credentialId}`, but the MCP server does not store the credential ID on the draft to make targeted revocation possible.)
- Because the platform accepts unlimited per-app credentials and ignores stale ones for auth purposes, accumulated drafts produce stale-but-harmless credentials on the prod app over time. Treat this as a known trade-off until the platform gains native draft support.

---

## Create flow (new project bootstrap)

Use when there is no prod app yet. The agent creates the prod app first (which owns the managed repo), then creates a draft bound to that repo, iterates with the user on the draft branch, finally merges into `main`, redeploys prod, and tears down the draft.

```
Step 1: modify_python_js_data_app(
            slug='demo',
        )                    ──► { configuration_id: PROD, repo_url: R }
                                  (R = bare HTTPS URL of PROD's managed repo)
                                        │
                                        ▼
Step 2: modify_python_js_data_app(
            slug='demo-draft',
            parent_configuration_id=PROD,
        )                    ──► { configuration_id: DRAFT, repo_url: R,
                                   git_clone_url: U, branch: 'draft-<hex>' }
                                  (U = https://kai:<secret>@host/path.git)
                                        │
                                        ▼
Step 3: YOU: git clone U; git checkout -b <branch>   (a new app's repo
        starts with one initial commit on main; an older app's repo may be
        empty, then push an empty main first); write app.py;
        git push origin <branch>
                                        │
                                        ▼
Step 4: deploy_data_app(
            action='deploy',
            configuration_id=DRAFT,
            mode='dev',
        )                    ──► preview URL serving the draft branch as a dev version
                                 (hot reload + auto-auth iframe preview)
                                        │
                                        ▼ (user approves)
                                        │
Step 5: YOU: git checkout main && git merge <branch>   (main exists: a new
        app's repo starts with an initial commit on it, an older empty one got
        an empty main in step 3);
        git push origin main; git push origin --delete <branch>
                                        │
                                        ▼
Step 6: deploy_data_app(
            action='deploy',
            configuration_id=PROD,
        )                    ──► prod URL now serves merged main
                                        │
                                        ▼
Step 7: delete_python_js_data_app_draft(
            configuration_id=DRAFT,
        )                    ──► DRAFT (config + data-app instance) torn down
```

Key invariants:

- Only **PROD** owns a managed repo (`use_managed_git_repo=True`). The draft is created with `use_managed_git_repo=False`, a populated `parameters.dataApp.git` block, `isDraft=true`, and `parentConfigurationId=PROD`.
- The draft's `repo_url` equals PROD's `repo_url` — they are the same physical repo on the git-service side.
- The token embedded in `git_clone_url` was minted against **PROD**, not the draft. Existing prod-side tokens are not invalidated.
- Step 4 uses `mode='dev'` to deploy the draft as a dev version (hot reload + iframe auto-auth). Step 6 (prod redeploy) uses no `mode` / no `branch` — prod always deploys `main` from its own managed repo.
- Step 7 deletes the draft via the MCP tool. The draft's prod-side credential is **not** revoked.

---

## Edit flow (modifying an existing data app)

Use when the user wants to change an existing prod app. The agent already has the prod's `configuration_id`, so it goes straight to a fresh credential + draft creation with a descriptive branch.

```
Step 1: create_python_js_data_app_git_credential(
            configuration_id=PROD,
        )                    ──► { git_clone_url: U }
                                 (mint a fresh prod-side token)
                                        │
                                        ▼
Step 2: modify_python_js_data_app(
            slug='demo-draft-<suffix>',
            parent_configuration_id=PROD,
            branch='add-revenue-filter',   (descriptive — pick a useful name)
        )                    ──► { configuration_id: DRAFT, repo_url: R,
                                   git_clone_url: U2, branch: <as supplied> }
                                        │
                                        ▼
Step 3: YOU: git clone U2; git checkout <branch> (create from main);
        edit source; git push origin <branch>
                                        │
                                        ▼
Step 4: deploy_data_app(
            action='deploy',
            configuration_id=DRAFT,
            mode='dev',
        )                    ──► preview URL serving the draft branch
                                        │
                                        ▼ (user approves)
                                        │
Step 5: YOU: git checkout main; git merge <branch>;
        git push origin main; git push origin --delete <branch>
                                        │
                                        ▼
Step 6: deploy_data_app(
            action='deploy',
            configuration_id=PROD,
        )                    ──► prod URL now serves merged main
                                        │
                                        ▼
Step 7: delete_python_js_data_app_draft(
            configuration_id=DRAFT,
        )                    ──► DRAFT torn down
```

Key invariants:

- The prod app's `configuration_id` is **never** modified in this flow — only its underlying git `main` is updated and the app is redeployed.
- The draft's pinned branch is set in its `parameters.dataApp.git.branch` at create time. There is no deploy-time override — `deploy_data_app(mode='dev')` always deploys the pinned branch.
- Slugs must be unique across the prod and its drafts — append a short suffix (e.g. `-draft-abc123`).

---

## Continue-draft flow (resuming an unfinished iteration)

Use when the user wants to continue work on a draft they started earlier but never promoted. The agent has the prod's `configuration_id` but no working clone and no draft handle.

```
Step 1: get_data_apps(
            configuration_ids=[PROD],
        )                    ──► prod detail with drafts: [...]
                                 (Pick the draft the user means — ask if
                                  multiple and unclear. Each entry exposes
                                  configuration_id, slug, and pinned branch
                                  via its config.)
                                        │
                                        ▼
Step 2: create_python_js_data_app_git_credential(
            configuration_id=PROD,         (always mint against prod —
        )                    ──►            drafts have no repo of their own)
                                 { git_clone_url: U }
                                        │
                                        ▼
Step 3: YOU: git clone U; git checkout <draft's pinned branch>;
        resume work; git push
                                        │
                                        ▼
Step 4: deploy_data_app(
            action='deploy',
            configuration_id=<DRAFT>,
            mode='dev',
        )                    ──► preview URL — the draft's branch is already
                                 pinned in its config, no override needed
                                        │
                                        ▼ (user approves)
                                        │
Step 5-7: Same promote/cleanup sequence as Scenario A steps 5–7.
```

Key invariants:

- `get_data_apps(configuration_ids=[PROD])` is the discovery primitive. There is no `list_drafts` tool — the drafts surface inline on the prod's detail response.
- Drafts in trash (deleted via `delete_python_js_data_app_draft` or the UI) are not included in `drafts: [...]`.

---

## Customer GitHub repository flow (organization git auth)

A prod app can deploy straight from a customer's GitHub repository instead of a Keboola-managed one. The platform clones it through the Keboola organization's GitHub App connection: a short-lived, read-only token is minted from oauth-service at workload start, so **no credential is passed to the MCP or stored in the configuration**.

```
1. modify_python_js_data_app(
       name='Sales app',
       git_repository='https://github.com/acme/sales-app',
       git_auth='organization',
       branch='main',            # optional, defaults to 'main'
   )                   ──► { configuration_id: PROD, repo_url: 'https://github.com/acme/sales-app', branch: 'main' }
                            useManagedGitRepo: false, no credential minted
2. create_python_js_data_app_git_credential(configuration_id=PROD)
                       ──► { git_clone_url: 'https://x-access-token:<token>@github.com/acme/sales-app.git',
                             credential_id: null, expires_at: '…' }
3. git push to a work branch, then create_python_js_data_app_draft(configuration_id=PROD, git_branch=...)
4. deploy_data_app(action='deploy', configuration_id=PROD)   # production mode only
```

The push token comes from `POST /v2/apps/{appId}/git-repo/access-token` whenever `GET /v2/apps/{appId}/git-repo` reports `supportsAccessToken: true`:

- It is a write-scoped GitHub App installation token for that one repository. It is not stored, cannot be listed or revoked, and expires in about an hour: on a push that fails with 401/403, mint a new one and `git remote set-url`.
- Kai pushes the work branch itself, so the draft is created on an existing branch: sandboxes-service never cuts a branch on GitHub for it.
- `400` "permissions not approved": the GitHub organization owner has not approved the GitHub App's write access yet. `400` otherwise: a read-only role, or the organization connection. `502`/`503`: the stack cannot issue write tokens.
- A repository connected with a personal token, an SSH key or no credentials (`supportsAccessToken: false`) gets no credential: the tool says to switch the app to organization auth.

The stored `parameters.dataApp.git` block is the same one the Keboola UI writes:

```json
{"repository": "https://github.com/acme/sales-app", "branch": "main", "authType": "organization", "private": true}
```

Rules (mirroring sandboxes-service `GitNode` and `OrganizationRepositoryValidator`):

- `git_repository` and `git_auth` go together; only `git_auth='organization'` is supported.
- The URL must be `https://<host>/<owner>/<repository>[.git]` on `github.com` or a `*.ghe.com` host — no embedded credentials, port, query, fragment or extra path. The stack's own list of GitHub hosts is authoritative; a host the stack has no GitHub App for fails at deploy time with an actionable message.
- `authType: organization` and explicit credentials (`username`/`#password`/`#sshKey`) are mutually exclusive.
- **Changing the repository, branch or Git auth of an existing app**: always `change_data_app_git_repository` (see **Switch the git repository**), never an edit of the configuration's Git section. It checks that the target repository and branch can be read, handles managed and external apps, and revokes credentials on a repository the app left. `modify_python_js_data_app` on an existing app does the same for `branch`, and for `git_repository` + `git_auth='organization'` on an app already on an external repository: both call the same endpoint, they never write the Git section of the configuration. It refuses to move an app off a Keboola-managed repository (that deletes the repository); `change_data_app_git_repository` does that, and also covers the other auth types, the `managed` target and the Streamlit `entrypoint`.
- Drafts and their preview links work as on a Keboola-managed repo. `deploy_data_app(mode='dev')` is rejected for every app.
- `get_data_apps` / `modify_python_js_data_app` report such apps with `git_auth_type='organization'`.
- When the deploy or the app run fails because the organization is not connected, or the GitHub App is not installed on the repository owner, the error carries the hint: someone who is both a Keboola organization admin and an owner of the GitHub organization installs the Keboola GitHub App first, then connects the GitHub organization, following https://help.keboola.com/management/organization/#connect-github (not a menu path, which most customer admins do not see). When the stack has no GitHub App for the repository's host, the error says so.

---

## Switch the git repository

`change_data_app_git_repository(configuration_id=PROD, target='external'|'managed', repository=..., branch=..., entrypoint=..., auth_type=..., username=..., password=..., ssh_key=...)` calls `POST /v2/apps/{appId}/git-repo/change` of the sandboxes service. It serves every data app type (python-js and Streamlit; `entrypoint` is for Streamlit only). It moves a prod app between a Keboola-managed and an external repository, in both directions, or between two external repositories.

- **It never copies code and never deploys.** To leave a managed repository: push the code to the target repository first, call the tool, then `deploy_data_app`. To go back to `managed`: the repository is new and empty; push the code with `create_python_js_data_app_git_credential`, then deploy.
- **Close drafts first.** An app with open drafts answers `409 openDrafts`; the tool lists the drafts and asks for `delete_python_js_data_app_draft` on each.
- **PATCH semantics.** An omitted `repository`, `branch` or `auth_type` keeps the stored value. `auth_type` may be omitted only when `repository` is the stored one.
- **Auth.** `organization` (HTTPS GitHub URL, no stored credential), `password` (`username` + `password`, HTTPS URL), `ssh_key` (`ssh_key`, SSH URL), `none` (public repository). A URL with embedded credentials is refused locally. Secrets are sent once and are not part of the output or the logs.
- **Check first.** `check_data_app_git_repository(target=..., configuration_id=..., repository=..., branch=..., auth_type=...)` is read-only and reports every blocker at once (`openDrafts`, `notAdmin`, `noGitHubConnection`, `repositoryNotCovered`, `hostNotSupported`, `targetUnreachable`, `branchNotFound`), each with who can fix it. Call it before asking the user to copy code or to confirm the deletion of a managed repository, and again after a blocker is fixed. An empty repository is not a blocker: the branch is checked at the change. It cannot see whether the GitHub App has write access. `configuration_id` may be omitted for `external` when the app does not exist yet.
- **Result.** `response='changed'` with the repository, branch, `auth_type` and `config_version`, or `'unchanged'` when the platform answered `204`.
- **Conflicts.** Each `409` reason (`openDrafts`, `targetUnreachable`, `branchNotFound`, `appBusy`, `configurationChanged`, `configurationNotFound`, `managedRepositoryNotFound`) becomes a message that says what to do. `appBusy` on any POST is first repeated a few times with a short delay. A `400` shows the API's own message.
- A Keboola-managed repository the app leaves is deleted with its credentials; the hint tells the agent to have the user update every reference to it. An app already on an external repository keeps its stored repository (and credentials) when `repository` / `auth_type` are omitted.

---

## Update flow (deployment metadata only)

Distinct from create / edit: when only `auto_suspend_after_seconds`, `name`, `description`, `authentication_type`, or `storage` need to change on an existing app, call `modify_python_js_data_app(configuration_id=<id>, ...)`. The update path:

- Updates the Storage configuration in place — works on both prod apps and drafts.
- **Rejects** `slug` (immutable subdomain), `parent_configuration_id` (repo binding is fixed at creation), and `branch` (only meaningful for draft creates).
- After updating, the caller MUST call `deploy_data_app(...)` so changes take effect. The deploy publishes the latest saved configuration version (see [Configuration publishing](#configuration-publishing)).

The update flow does NOT involve git — source code changes go through the edit flow. To rotate or add a token, use `create_python_js_data_app_git_credential` on the prod app.

---

## Recovering when the cached HTTPS token is lost

The sandbox the LLM iterates in is ephemeral: when a user returns later to continue an old draft, a fresh sandbox spins up and the conversation is restored, but the `git_clone_url` returned in the previous session is gone with the wiped filesystem. The LLM now holds a `configuration_id` for an existing prod app (and maybe a draft via `get_data_apps`) but cannot `git clone`/`pull`/`push` against the managed repo.

The data-science API accepts **multiple credentials per app**, so registering a fresh one never invalidates credentials already held by other clients (e.g. a teammate iterating against the same prod app's repo).

One-call recovery:

```
1. create_python_js_data_app_git_credential(
       configuration_id=<existing PROD app's cfg id>,
   )                   ──► { credential_id, secret, git_clone_url }
                            git access restored — clone with git_clone_url
```

Always call against the **prod** app's configuration ID — the draft has no managed repo of its own. (Calling against a draft's configuration ID returns a clear "only python-js managed-repo apps have a credentials endpoint" error.)

---

## Parameter reference

### `modify_python_js_data_app(parent_configuration_id=...)`

- **Type**: `Optional[str]`
- **When valid**: create only (raises `ValueError` if set on update).
- **Semantics**: when set, the new app is created as a draft: `use_managed_git_repo=False`, `isDraft=true`, `parentConfigurationId=<this value>`, and `parameters.dataApp.git` populated with the parent's managed repo URL, a freshly minted prod-side HTTPS token (encrypted via the Keboola encryption service), and the draft branch. The parent app must be a python-js app with a managed repo — Streamlit and draft parents are rejected.
- **Returned**: the parent's `repo_url` is returned as `repo_url` unchanged; a `git_clone_url` with the embedded prod-issued token is returned alongside.
- **Stored**: `parentConfigurationId` is **create-only** and immutable. It powers cheap draft discovery via `get_data_apps` detail.

### `modify_python_js_data_app(branch=...)`

- **Type**: `Optional[str]`
- **When valid**: draft create (paired with `parent_configuration_id`) and create with `git_repository` (defaults to `main` there). On update it changes the branch through git-repo/change, like `change_data_app_git_repository(branch=...)`. Rejected on other prod creates.
- **Semantics**: pins the draft to this branch (`parameters.dataApp.git.branch`). When unset, defaults to a freshly generated `'draft-<6-hex>'` (`_generate_default_draft_branch`), unique per draft. Must not be `main` (reserved for the prod app); must be non-empty and contain no whitespace.
- **Uniqueness**: the generated default cannot collide. A branch the **agent supplies** still can — a descriptive name like `'add-revenue-filter'` reused across sessions already exists on the repo. That does not fail loudly: a bare `git checkout add-revenue-filter` in a fresh clone resolves to the stale `origin/add-revenue-filter` tip instead of branching off `main`. The tool's `change_summary` therefore instructs the agent to branch explicitly (`git fetch origin && git checkout -B <branch> --no-track origin/main` — `--no-track` so `origin/main` does not become the draft branch's upstream, which would make a bare `git push` target `main`) and, when deliberately resuming a branch, to verify `git rev-list --count <branch>..origin/main` is 0. If the push is then rejected as non-fast-forward, the branch holds unmerged commits from an abandoned draft — `git push --force-with-lease` or delete the remote branch first, never a bare `git checkout`. See **The stale-branch failure mode** below.

### `deploy_data_app(mode=...)`

- **Type**: `Optional[Literal['dev', 'production']]`
- **Semantics**: `mode='dev'` deploys the target as a **dev version of the data app** — the runtime uses a development `setup.sh` (hot reload), and the data-app proxy enables an auto-auth path so an iframe preview can render without a manual login. Only meaningful on drafts (python-js apps with `isDraft=true`). For prod redeploys, omit `mode`.

#### Configuration publishing

The data-science API pins every app to a **published** Storage config version (`app.configVersion`). The runtime reads secrets, `runtime.workspace`, the git binding, size etc. from that pinned version, not from the latest one. A `PATCH /apps/{id}` without `configVersion` restarts the app and re-pulls git code, but keeps the old pinned version — so config-only changes never went live, while the tool reported the latest version as deployed.

`deploy_data_app(action='deploy')` therefore always sends `configVersion = <latest Storage config version>` for python-js apps too (Streamlit already did). This is exactly what the Keboola UI's Deploy / Publish buttons send. There is no opt-out: publishing is what "deploy" means to every caller, and the consent gate for prod deploys sits on the `deploy_data_app` call itself.

The response reports the truth:

- `deployment_info.version` — the config version the app is actually running (DSAPI `configVersion`).
- `deployment_info.latest_config_version` — the latest saved Storage config version.
- `deployment_info.has_unpublished_changes` — `true` when latest > published (e.g. a config change was saved after the deploy was triggered). The same fields are on the `get_data_apps` detail path, so drift is detectable without the UI.

### `create_python_js_data_app_git_credential(configuration_id=...)`

- **`configuration_id`** (`str`, required): Storage configuration ID of an existing python-js **prod** app (i.e. one with a managed repo). The tool resolves it to the underlying `data_app_id` and rejects Streamlit apps with a clear error. Drafts also reject — always mint against prod.
- **Returns**:
  - `credential_id` — UUID of the credential row on sandboxes-service. Useful only for diagnostics; the MCP surface does not expose list/delete endpoints.
  - `secret` — the one-time HTTPS token. **Cannot be retrieved again** by any subsequent read — store it if you need to reuse it outside of `git_clone_url`.
  - `git_clone_url` — ready-to-use authenticated URL of the form `https://kai:<secret>@<host>/<path>.git`. Pass directly to `git clone`.
  - `permissions` — always `readWrite` (the tool does not expose a permissions knob).

### `delete_python_js_data_app_draft(configuration_id=...)`

- **`configuration_id`** (`str`, required): Storage configuration ID of an existing python-js **draft** (i.e. one with `parameters.dataApp.isDraft=true`). Refuses prod apps and Streamlit apps.
- **Behaviour**: calls DSAPI `DELETE /apps/{data_app_id}` (deletes the data-app instance) followed by Storage `DELETE /branch/{branch}/components/keboola.data-apps/configs/{cfg}` (with `skip_trash=False`, so the config goes to trash for the platform-standard 7 days). Stale prod-side credentials are NOT revoked.
- **Returns**: `{response: 'deleted', configuration_id, data_app_id, parent_configuration_id, links}`. The parent configuration_id is surfaced so the agent can pivot back to the prod app for the next step (e.g. a prod redeploy).

### `get_data_app_preview_link(configuration_id=...)`

- **`configuration_id`** (`str`, required): Storage configuration ID of any data app running in dev mode, usually a python-js **draft** deployed with `deploy_data_app(mode='dev')`.
- **Behaviour**: calls DSAPI `POST /apps/{data_app_id}/preview-link` (sandboxes-service mints a 60 s signed link). The agent opens `url` in its browser; apps-proxy turns it into a session cookie for that app host only (about 4 h idle, 12 h cap, valid only while the app stays in dev mode). The link works for any app type while the app is in dev mode. After one successful open the session keeps working (it slides while in use); get a new link only when the app shows its login page ("This app is password protected") or looks broken until reloaded, or when the previous `url` was not opened before its `link_expires_at`.
- **Returns**: `{url, link_expires_at}`. `url` carries the token in its `#t=` fragment and is never logged by the MCP server.
- **Refusals**: not in dev mode (draft → deploy with `mode='dev'`; prod → preview a draft, never switch prod to dev; other app types → not in dev mode; tell the user, do not change its deploy mode), no URL yet, other-project token (400 today, 403 later), 404 no route (stack without the endpoint yet), 404 deleted app, 503 preview links not configured on the stack.

### `get_data_apps(configuration_ids=[<prod-cfg>])` — `drafts: [...]`

- For a python-js **prod** app, the detail response includes a `drafts: list[DataAppSummary]` field containing every draft whose `parameters.dataApp.parentConfigurationId == <prod-cfg>`.
- Empty `[]` for: drafts themselves, Streamlit apps, prod apps with no drafts.
- Drafts in trash are not listed (the storage configuration list endpoint omits them).
- Cost: one extra `configuration_list` call + up to N parallel detail fetches (N = number of drafts). Acceptable in practice — N is typically 0–3 and detail fetches are already heavier than the summary list path.

### `modify_python_js_data_app(authentication_type=...)`

- **Type**: `'no-auth' | 'basic-auth' | 'oidc' | 'default'` (default: `'default'`).
- **Semantics on create**: `'default'` and `'basic-auth'` both apply HTTP basic authentication (safe-by-default for new apps); `'no-auth'` exposes the app publicly.
- **Draft restriction**: `'no-auth'` is rejected on drafts — a draft inherits the prod app's data access, so disabling its authentication would expose Storage-reading and Storage-writing endpoints publicly. Use it only on the prod app, and only when the user explicitly asks for a public app. Never disable authentication to make a preview work — the in-platform preview (`deploy_data_app(mode='dev')`) authenticates on top of the configured auth.
- **Semantics on update**: `'default'` leaves the existing `authorization` block untouched (so OIDC and other advanced setups configured outside the MCP survive); `'basic-auth'` and `'no-auth'` overwrite it.
- **OIDC**: `'oidc'` (with the `oidc` argument: `client_id`, `issuer_url`, optional `logout_url` and `allowed_roles`) switches an existing prod app to OIDC login. It is rejected on create and on drafts, because a draft has its own URL and so its own callback URL. The tool never takes a client secret.
  1. Create the app with `'basic-auth'`. The output has `oidc_callback_url` and `oidc_callback_urls`.
  2. The user registers every URL in `oidc_callback_urls` at the identity provider and gives you the `client_id`.
  3. Update the app with `authentication_type='oidc'` and `oidc`.
  4. The user enters the client secret in the app's Authentication section in the Keboola UI. If the client can open URLs, it is asked to open that page.
  5. Call `deploy_data_app` last.

  `allowed_roles` lists the identity provider groups that may open the app; the UI shows them as "Allowed Roles" and keeps them on save, also on a provider whose form has no roles field (Google, Auth0). The provider must send a `groups` claim (ID token or userinfo), and a user in none of the groups gets 403. Values must match exactly; Entra ID sends group object IDs unless the app registration is set to emit names. The tool rejects `allowed_roles` with a Google issuer: Google sends no `groups` claim, so the roles would deny every user (leave `allowed_roles` out, or pass `[]` to remove stored roles). Leave it empty on Auth0: `groups` is a restricted claim there, and the UI has no roles field for it. Without roles (key absent), any user the provider logs in may open the app. Per-provider setup: [Limit sign-in to groups](https://help.keboola.com/data-apps/authentication/#limit-sign-in-to-groups-allowed-roles).

  If the output has `oidc_setup_required=true`, the app has no client secret yet and cannot log anyone in; tell the user to follow `change_summary`. In `oidc`, null keeps the stored `logout_url` / `allowed_roles`; `''` or `[]` removes them. The slug stays fixed on OIDC apps. The `oidc` provider is always stored with the id `oidc-1`.
- **Wire shape**: identical to Streamlit — `authorization.app_proxy.{auth_providers, auth_rules}`. The DSAPI's python-js endpoint accepts this block alongside `useManagedGitRepo: true`.

---

## What's intentionally NOT a separate tool

Several variants of this flow could have been packaged as dedicated tools but were left out:

- **`create_draft_data_app(parent_configuration_id)`** — `modify_python_js_data_app` with the `parent_configuration_id` parameter is already exactly that; adding a separate tool name would just duplicate the surface.
- **Credential listing/deletion** — out of scope; per-app credentials are append-only from the MCP surface (sandboxes-service supports listing/getting/deleting via `GET /apps/{id}/git-repo/credentials`, `GET .../credentials/{credentialId}`, and `DELETE .../credentials/{credentialId}`, but the MCP server does not expose them). The platform UI is the rotation/cleanup affordance.
- **Single promote-to-prod tool** — the agent does merge+push+branch-delete locally, then `delete_python_js_data_app_draft` + `deploy_data_app(prod_id)`. No bundled MCP tool, because MCP does not run git.
- **SSH credential support** — the swagger lets sandboxes-service issue `ssh_key` credentials as well, but the MCP surface mints only `http_token` credentials. Users who need SSH access provision it through the platform UI directly.

---

## Wire-level details (data-science API + Storage)

The tool surface maps to the underlying APIs as follows. Confirm field names with the platform team if they ever change.

| Tool parameter | API endpoint | Field on the wire |
|---|---|---|
| Prod create (default) | `POST /apps` | `useManagedGitRepo: true`. No `parameters.dataApp.git` block. |
| `parent_configuration_id` (draft) | `POST /apps` | `useManagedGitRepo` omitted/false. `configuration.parameters.dataApp.git = {repository, username, '#password' (encrypted via EncryptionClient), branch}`. Also writes `isDraft: true` and `parentConfigurationId: <prod cfg id>`. |
| `git_repository` + `git_auth='organization'` (prod create) | `POST /apps` | `useManagedGitRepo` omitted/false. `configuration.parameters.dataApp.git = {repository, branch, authType: 'organization', private: true}` — no credential, nothing encrypted. |
| `deploy_data_app(mode='dev')` | `PATCH /apps/{id}` | `mode: 'dev'` (alongside `desiredState: 'running'`). The deployed branch is whatever the draft's config pins — there is no deploy-time branch field. |
| `deploy_data_app(action='deploy')` (any mode) | `PATCH /apps/{id}` | `configVersion: <latest Storage config version>`, `desiredState: 'running'`, `restartIfRunning: true` — publishes the latest config. |
| `create_python_js_data_app_git_credential` | `POST /apps/{id}/git-repo/credentials` | Request: `{type: 'http_token', permissions: 'readWrite'}`. Response: `{id, type, permissions, secret, ...}`. The one-time `secret` is what we embed (with `kai` as username) into `git_clone_url`. |
| (clone URL lookup) | `GET /apps/{id}/git-repo` | Response: `{sshUrl, httpsUrl, isManagedGitRepo}`. The MCP server uses `httpsUrl` only. |
| `storage_access` (create default on; update explicit only) | `POST /apps` / Storage config update | `configuration.runtime.workspace.enabled` (disable also removes a legacy `configuration.parameters.dataApp.secrets.WORKSPACE_ID`) |
| `secrets` (create and update) | `POST /apps` / Storage config update | `configuration.parameters.dataApp.secrets['#NAME']` = `KBC::` cipher. Create encrypts through the Encryption API before `POST /apps`; update encrypts in the Storage config update. Other stored secrets are kept. |
| `delete_python_js_data_app_draft` | `DELETE /apps/{id}` + `DELETE /branch/{branch}/components/keboola.data-apps/configs/{cfg}` | Two-call sequence: DSAPI delete first, then Storage delete (without `skip_trash`). |
| `get_data_app_preview_link` | `POST /apps/{id}/preview-link` | No request body. Response: `{url, linkExpiresAt}`. 400 when the app is not in dev mode or has no URL yet; 503 when the stack has no preview signing keys. |
| `get_data_apps` drafts lookup | `GET /branch/{branch}/components/keboola.data-apps/configs` | One Storage list call per prod detail fetch; results filtered by `configuration.parameters.dataApp.parentConfigurationId`. |
| `parentConfigurationId` (in draft config) | (none — Storage-only field) | Lives at `configuration.parameters.dataApp.parentConfigurationId`. Create-only, immutable. |

---

## End-to-end verification checklist

Against `data-science.canary-orion.keboola.dev`:

**Create flow**

- [ ] `modify_python_js_data_app(slug='demo')` returns `(PROD, R)`. `R` starts with `https://` (no `git@`).
- [ ] `modify_python_js_data_app(slug='demo-draft', parent_configuration_id=PROD)` returns `(DRAFT, R, git_clone_url, 'draft-<hex>')`. `git_clone_url` matches `https://kai:<secret>@<host>/<path>.git`.
- [ ] Creating a second default-branch draft on the same PROD returns a **different** branch name.
- [ ] Inspect `DRAFT`'s Storage config in the UI:
  - [ ] `parameters.dataApp.git.repository == R`.
  - [ ] `parameters.dataApp.git.#password` is encrypted ciphertext (`KBC::ConfigSecureGKMS::...`).
  - [ ] `parameters.dataApp.git.branch` matches `draft-[0-9a-f]{6}` and equals the returned `branch`.
  - [ ] `parameters.dataApp.isDraft == true`.
  - [ ] `parameters.dataApp.parentConfigurationId == <PROD cfg id>`.
- [ ] `git clone <git_clone_url>` works with no local key plumbing.
- [ ] Push a minimal `app.py` on the returned draft branch.
- [ ] `deploy_data_app(configuration_id=DRAFT, mode='dev')` produces a working preview URL serving the branch as a dev version.
- [ ] `get_data_apps(configuration_ids=[PROD])` returns prod detail with `DRAFT` listed in `drafts: [...]`.
- [ ] Locally `git checkout main && git merge <branch> && git push && git push origin --delete <branch>`.
- [ ] `deploy_data_app(configuration_id=PROD)` produces a working prod URL serving merged `main`.
- [ ] `delete_python_js_data_app_draft(configuration_id=DRAFT)` returns `{response: 'deleted', parent_configuration_id: PROD}` and `DRAFT` disappears from `drafts: [...]` on the next `get_data_apps(configuration_ids=[PROD])`.

**Edit flow**

- [ ] Given an existing `PROD`, `create_python_js_data_app_git_credential(configuration_id=PROD)` returns a fresh `git_clone_url`.
- [ ] `modify_python_js_data_app(slug='demo-draft-xyz', parent_configuration_id=PROD, branch='add-revenue-filter')` returns `(DRAFT2, R, U, 'add-revenue-filter')`.
- [ ] Push `add-revenue-filter` to `R` via the embedded credential.
- [ ] `deploy_data_app(configuration_id=DRAFT2, mode='dev')` previews the branch.
- [ ] Merge into `main` and push.
- [ ] `deploy_data_app(configuration_id=PROD)` now serves the merged code.
- [ ] `delete_python_js_data_app_draft(configuration_id=DRAFT2)` cleans up.

**Continue-draft flow**

- [ ] Given an existing `PROD` with a draft `DRAFT3` pinned to branch `wip-add-chart`, `get_data_apps(configuration_ids=[PROD])` returns `drafts: [...]` with `DRAFT3` and its branch visible.
- [ ] `create_python_js_data_app_git_credential(configuration_id=PROD)` returns a fresh `git_clone_url`.
- [ ] `git clone`, `git checkout wip-add-chart`, push another commit.
- [ ] `deploy_data_app(configuration_id=DRAFT3, mode='dev')` deploys the branch as a dev version (the draft's config pins the branch).

**Lost-token recovery flow**

- [ ] Pretend the `git_clone_url` from a prior session is gone.
- [ ] `create_python_js_data_app_git_credential(configuration_id=PROD)` returns a fresh `git_clone_url`.
- [ ] Cloning `R` with the new URL works.
- [ ] Existing clones from before the recovery remain usable (server accepts multiple credentials; old ones are not revoked).
- [ ] `create_python_js_data_app_git_credential(configuration_id=<streamlit cfg>)` raises a clear "only python-js apps" error.

**Safety**

- [ ] `delete_python_js_data_app_draft(configuration_id=PROD)` raises a clear "prod app, not a draft" error and does not delete anything.
- [ ] `delete_python_js_data_app_draft(configuration_id=<streamlit cfg>)` raises "only supports python-js data apps".

---

## Why the draft branch is generated, not fixed

A fixed default branch name is unsafe here, and the failure is silent. With one literal name, every
default-branch draft of a given prod app asks for the same branch. In a full clone where
`origin/<branch>` already exists, `git checkout <branch>` creates a local branch **tracking the
stale remote tip** — it does not branch off `main`, and it does not warn. The draft then previews
outdated code, and promoting it can regress production, with nothing erroring anywhere. A docstring
saying "create it from `main`" is advice; the DWIM is behavior.

A stale branch only lingers when the promote-time delete (`git push origin --delete <branch>`,
step 5) was skipped or failed — an abandoned draft, a manual promote, an interrupted session.

Hence:

- The generated default is unique per draft (`draft-<6-hex>`), so the default path cannot collide.
- An agent-supplied branch still can, and the server must not silently rename what the caller asked
  for. Instead the draft-create response carries an explicit instruction to branch off `origin/main`
  (`git checkout -B <branch> --no-track origin/main`) plus a `rev-list` behind-check for the
  deliberate-resume case.

**Still missing on the platform side:** the data-science API exposes only
`GET /apps/{id}/git-repo` and `POST /apps/{id}/git-repo/credentials` — there is **no branch-list
endpoint**, so MCP cannot detect a collision server-side and reject or auto-suffix a colliding
agent-supplied branch. If such an endpoint lands, that check belongs on the draft create path.

---

## v1.63 → v1.64 migration

The dev-twin terminology is gone. Internally, "dev twin" → "draft"; in the wire, drafts now persist `parentConfigurationId`. (v1.64 also changed the default branch from `iter-<6-hex>` to the literal `'init'`; that half was reverted to a random `draft-<6-hex>` — see the section above.) User-facing tool parameters did not change shape — `parent_configuration_id` and `branch` keep their names — but the doc framing, docstrings, and default branch differ. A new tool `delete_python_js_data_app_draft` ships in v1.64.0.

| | v1.63 (MVP) | v1.64 (this doc) |
|---|---|---|
| Iteration entity name | "dev twin" | "draft" |
| Default iteration branch | `iter-<6-hex>` (random) | `'init'` (literal) — superseded by `draft-<6-hex>` (random) |
| Draft → prod linkage on the wire | (not stored) | `parameters.dataApp.parentConfigurationId` (Storage config; create-only) |
| Drafts of a prod, discovery | Scan all configs and filter by repo URL (no MCP surface) | `get_data_apps(configuration_ids=[PROD])` returns `drafts: [...]` |
| Cleanup affordance | UI "Discard" button only | `delete_python_js_data_app_draft` MCP tool |
| Tool docs | `docs/python-js-data-apps.md` v1.63 | this file |

For background on why the platform behaves this way, see the **Why prod owns the repo** section above.
