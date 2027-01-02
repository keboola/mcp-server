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
4. The mapping is written again at the first SQL call of a session, and whenever the workspace is at a version this
   session did not write.

Needs from Connection: direct grants for the component, and the refused tables named in the 403 of an update.

## Limits

- A role which gets narrower changes no grant until the next session writes the mapping. Revoking on the change of a
  role is Connection's work.
- Between the version check and the query another synchronisation can run.
