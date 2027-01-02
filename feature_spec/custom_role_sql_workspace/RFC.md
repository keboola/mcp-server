# RFC: SQL workspace of a person with custom roles only

Linear: [DMD-3516](https://linear.app/keboola/issue/DMD-3516)

## Problem

SQL tools do not work for a person who holds custom roles only. The MCP workspace reads the whole Storage through
read-only storage access, and Connection refuses that access to such a person.

## Required Behavior

| Session | Workspace |
|---|---|
| Member with a built-in role, Storage token, pinned session | Unchanged. |
| Custom roles only (`isCustomRoleToken`, `adminOwner`, no `admin`) | Own workspace per person and branch, without read-only storage access, reading the tables the person may export. |

- Queries name the bucket tables directly.
- Above the table cap (`KBC_CUSTOM_ROLE_TABLE_CAP`, default 500) the tool asks for `data_scope`, and remembers it.
- A table whose export the role does not allow is left out and named in the result.
- A project with row-level security, a project with its own backend, and data apps are refused with a message.
- Without the rights the tools need, the message names them.

## Resolution Strategy

`custom_role_workspace.py`, used by `WorkspaceManager`:

1. The tables are declared as `direct-grant` input mapping of the configuration `mcp-user-<admin id>` of
   `keboola.mcp-server-tool`.
2. The workspace is created from that configuration, pinned to its version, with the person's own rights (no step-up).
3. An update of the mapping names the workspace, so Connection synchronises the grants; the workspace moves to the new
   version only when that succeeds, and the query runs only then.
4. The tables are written again, and each of them asked about, when the last check is older than
   `KBC_CUSTOM_ROLE_CHECK_INTERVAL_SEC` (default 600), when the workspace is behind the configuration or when the
   tables differ. The time of the check and the tables left out are kept in `parameters` of the configuration.
5. A table which the list shows as impossible to grant is left out and named, the tables of the production branch in
   a development branch among them. An alias shared from another project is tried. When the job which applies the
   grants fails, the table or bucket its message names is left out with the aliases of the same source project, and
   the rest is written again; the workspace keeps what it read meanwhile. A message which names nothing, the fifth
   failure, or more than half of the time of the check used leaves all such aliases out. One deadline bounds the
   whole check.
6. `get_project_info` makes no workspace for such a person and answers without its ID.
7. The answer of `query_data`, successful or not, names the tables left out, why, when the refused and failed ones
   are tried again, and a remembered `data_scope`. An empty `data_scope` forgets it.

Needs from Connection: direct grants for the component, and the refused tables named in the 403 of an update. A stack
without them is answered at once with a message.
