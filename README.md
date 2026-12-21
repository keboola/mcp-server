[![Ask DeepWiki](https://deepwiki.com/badge.svg)](https://deepwiki.com/keboola/mcp-server)

# Keboola MCP Server

> Connect your AI agents, MCP clients (**Cursor**, **Claude**, **Windsurf**, **VS Code** ...) and other AI assistants to Keboola. Expose data, transformations, SQL queries, and job triggers—no glue code required. Deliver the right data to agents when and where they need it.

## Overview

Keboola MCP Server is an open-source bridge between your Keboola project and modern AI tools. It turns Keboola features—like storage access, SQL transformations, and job triggers—into callable tools for Claude, Cursor, CrewAI, LangChain, Amazon Q, and more.

- [Quick Start](#-quick-start-remote-mcp-server-easiest-way)
- [Local Setup](#local-mcp-server-setup-custom-or-dev-way)

## Features

With the AI Agent and MCP Server, you can:

- **Storage**: Query tables directly and manage table or bucket descriptions
- **Components**: Create, List and inspect extractors, writers, data apps, and transformation configurations
- **SQL**: Create SQL transformations with natural language
- **Jobs**: Run components and transformations, and retrieve job execution details
- **Flows**: Build and manage workflow pipelines using Conditional Flows and Orchestrator Flows.
- **Data Apps**: Create, deploy and manage Keboola Data Apps displaying your queries over storage data — python-js apps on a Keboola-managed repository or on a customer GitHub repository (cloned through the organization's GitHub connection, no stored credential), and Streamlit apps.
- **Metadata**: Search, read, and update project documentation and object metadata using natural language
- **Dev Branches**: Work safely in development branches outside of production, where all operations are scoped to the selected branch.

---

## 🚀 Quick Start: Remote MCP Server (Easiest Way)

The easiest way to use Keboola MCP Server is through our **Remote MCP Server**. This hosted solution eliminates the need for local setup, configuration, or installation.

### What is the Remote MCP Server?

Our remote server is hosted on every multi-tenant Keboola stack and supports OAuth authentication. You can connect to it from any AI assistant that supports remote Streamable HTTP connection and OAuth authentication.

### How to Connect

1. **Get your remote server URL**: Navigate to your Keboola Project Settings → `MCP Server` tab
2. **Copy the server URL**: It will look like `https://mcp.<YOUR_REGION>.keboola.com/mcp`
3. **Configure your AI assistant**: Paste the URL into your AI assistant's MCP settings
4. **Authenticate**: You'll be prompted to log in with your Keboola account. Which project(s) to work on is chosen afterwards, in the conversation (e.g. "list my Keboola projects" / "use project X")

### Supported Clients

- **[Cursor](https://cursor.com)**: Use the "Install In Cursor" button in your project's MCP Server settings or click
  this button
  [![Install MCP Server](https://cursor.com/deeplink/mcp-install-dark.svg)](cursor://anysphere.cursor-deeplink/mcp/install?name=keboola&config=eyJ1cmwiOiJodHRwczovL21jcC51cy1lYXN0NC5nY3Aua2Vib29sYS5jb20vbWNwIn0%3D)
- **[Claude Desktop](https://claude.ai)**: Add the integration via Settings → Integrations
- **[Claude Code](https://www.anthropic.com/)**: Install using `claude mcp add --transport http keboola <URL>` (see below for details)
- **[Windsurf](https://windsurf.ai)**: Configure with the remote server URL
- **[Make](https://make.com)**: Configure with the remote server URL
- **Other MCP clients**: Configure with the remote server URL

#### Claude Code Setup

Claude Code is a command-line interface tool that allows you to interact with Claude using your terminal. You can install the Keboola MCP Server integration using a simple command.

**Installation:**

Run the following command in your terminal, replacing `<YOUR_REGION>` with your Keboola region:

```bash
claude mcp add --transport http keboola https://mcp.<YOUR_REGION>.keboola.com/mcp
```

**Region-specific commands:**

| Region | Installation Command |
|--------|----------------------|
| US Virginia AWS | `claude mcp add --transport http keboola https://mcp.keboola.com/mcp` |
| US Virginia GCP | `claude mcp add --transport http keboola https://mcp.us-east4.gcp.keboola.com/mcp` |
| EU Frankfurt AWS | `claude mcp add --transport http keboola https://mcp.eu-central-1.keboola.com/mcp` |
| EU Ireland Azure | `claude mcp add --transport http keboola https://mcp.north-europe.azure.keboola.com/mcp` |
| EU Frankfurt GCP | `claude mcp add --transport http keboola https://mcp.europe-west3.gcp.keboola.com/mcp` |

**Usage:**

Once installed, you can use the Keboola MCP Server in Claude Code by typing `/mcp` in your conversation and selecting the Keboola tools you want to use.

**Authentication:**

When you first use the Keboola MCP Server in Claude Code, a browser window will open prompting you to:
1. Log in with your Keboola account
2. Authorize the connection

After authentication, you can start using Keboola tools directly from Claude Code. Project selection happens afterward, in the conversation — just ask Claude which Keboola project(s) to use.

For detailed setup instructions and region-specific URLs, see our [Remote Server Setup documentation](https://help.keboola.com/ai/mcp-server/#remote-server-setup).

### Using Development Branches
You can work safely in [Keboola development branches](https://help.keboola.com/components/branches/) without affecting your production data. The remotely hosted MCP Servers respect the `KBC_BRANCH_ID` parameter and will scope all operations to the specified branch. You can find the development branch ID in the URL when navigating to the development branch in the UI, for example: `https://connection.us-east4.gcp.keboola.com/admin/projects/PROJECT_ID/branch/BRANCH_ID/dashboard`. The branch ID must be included in each request using the header `X-Branch-Id: <branchId>`, otherwise the MCP Server uses production branch as default. This should be managed by the AI client or the environment handling the server connection.

### Tool Authorization and Access Control

When using HTTP-based transports (Streamable HTTP), you can control which tools are available to clients using HTTP headers. This is useful for restricting AI agent capabilities or enforcing compliance policies.

#### Authorization Headers

| Header | Description | Example |
|--------|-------------|---------|
| `X-Allowed-Tools` | Comma-separated list of allowed tools | `get_configs,get_buckets,query_data` |
| `X-Disallowed-Tools` | Comma-separated list of tools to exclude | `create_config,run_job` |
| `X-Read-Only-Mode` | Restrict to read-only tools only | `true`, `1`, or `yes` |

#### Filter Behavior

Filters apply in order: allowed → read-only intersection → disallowed exclusion. Empty headers = no restriction.

#### Read-Only Tools

Read-only tools are those annotated with `readOnlyHint=True`. These tools only retrieve information without making any changes to your Keboola project. For the current list of read-only tools, see the [TOOLS.md](TOOLS.md) file which is an auto-generated snapshot of the actual tool set.

#### Example: Read-Only Access

```
X-Read-Only-Mode: true
```

#### Deferred Tool Loading

| Header | Description | Example |
|--------|-------------|---------|
| `X-Deferred-Tools` | Comma-separated list of tools to list with `_meta["anthropic/alwaysLoad"] = false` | `run_sync_action,get_flow_schema` |

Claude Code / Claude Agent SDK clients that register the server with `alwaysLoad: true` keep these tools deferred behind tool search instead of loading their definitions up front. The header only changes the `tools/list` metadata — it does not hide or authorize tools. Empty header or unknown tool names = no change.

For detailed documentation, see [developers.keboola.com/integrate/mcp/#tool-authorization-and-access-control](https://developers.keboola.com/integrate/mcp/#tool-authorization-and-access-control).

### Row-Level and Column-Level Security

Row- and column-level policies are Keboola Metastore objects (`rls-policy`, `cls-policy`), written through the Metastore
API (the `kbagent rls` / `kbagent cls` commands are not in any kbagent release yet). This server neither reads nor
applies them. In a project that has the `row-level-security` feature it creates its workspace (the `mcp-workspace-<hex>`
configuration of the `keboola.mcp-server-tool` component) with the Connection login type `governed`. A governed
workspace has no credentials: only the Query Service can read it, and the Query Service filters every `query_data`
result by the policies of the project. There is no rewriting in this server and no fallback: what the Query Service
refuses, `query_data` returns as an error.

- **What turns it on.** The project feature is checked by this server only; Connection needs no feature or role to
  create a governed workspace (Snowflake or BigQuery, no public key). The stack's Connection must accept the login type
  `governed` for the project's backend: a stack that does not refuses the create, and then every tool that needs the
  workspace fails (there is no fallback to an ordinary workspace). Enforcement on BigQuery is not verified end to end on
  a production stack. An older ordinary MCP workspace is not deleted: it is skipped as soon as the feature is on. With
  the feature on, a `workspace_schema` or `X-Workspace-Id` pin is accepted only for a governed workspace (an ordinary
  one would read around the policies), so a pin to the old workspace, or to a data app's own ordinary workspace, is
  refused; delete the old one. When the feature is turned off, the workspace this server picks by itself is an ordinary
  one (an existing one, or a new one it creates). This takes effect in a new session: a running session keeps the
  workspace it already resolved. A `workspace_schema` or `X-Workspace-Id` pin to a governed workspace is still accepted,
  and the Query Service still applies the policies there; remove or change the pin to read through an ordinary
  workspace. The governed workspace is not deleted: it stays in the project and is used again when the feature is
  turned back on.
- **Deny by default.** A table that neither an `rls-policy` nor a `cls-policy` covers is refused for an administrator
  (the agent sees `Row-level security does not allow this query`) and reads as no rows for an ordinary reader such as a
  data app end user (a `"*"` rule opens a table to every identified reader). A `cls-policy` alone opens its table: all
  rows, only its columns, for the readers it names; any other reader is refused. A statement that reads no table
  (`SELECT 1`) runs.
- **Refused statements.** A governed statement is refused (403, the same generic text for every reason) when it uses
  `IDENTIFIER()`, `TABLE()` outside `FROM`, an AI function (`AI_*`, BigQuery `AI.*`), `TO_FILE`, `READ_CSV` /
  `READ_PARQUET`, `SECRET`, a session-context function (`CURRENT_USER`, `CURRENT_ROLE`, `CURRENT_STATEMENT`, ...),
  `NEXTVAL`, `$x` or `@@x`, a control character, or an unquoted name with a non-ASCII character or `$$`, or when it is
  over 32 KiB, 200 CTEs or 300 table references. `CURRENT_DATE`, `CURRENT_TIME` and `CURRENT_TIMESTAMP` stay allowed (as
  of Query Service 1.25 and policy engine 0.1.8). A 503 `Row-level security could not be applied to this workspace`
  means nothing ran because the policies could not be applied; it can be transient. A failed governed statement returns
  `The statement failed. Its error text is not shown for a workspace with row-level security`.
- **Who is the reader.** The Query Service resolves the reader from the administrator's own token of the project: the
  programmatic token this server forwards (`kbc_at_` / `kbc_pat_`, including the child PAT of a multi-project scope,
  sent with `X-KBC-ProjectId`) or an administrator's own master Storage token. Any other token (an integration, a data
  app, Kai) names no end user, has no verified identity and reads nothing from a governed table. The administrator's
  subject is `keboola|<adminId>` and the identity carries no groups, so group rules never match.
- **Bindings.** Without a binding a workspace gets every policy of the project, and this server never creates one. To
  give a workspace only some policies, bind them to its KID:
  `KID:<stack-id>:project-<project-id>:workspace-<workspace-id>` (a workspace of the default branch; a branch workspace
  also has `branch-<branch-id>` before `project`). The stack id is the one the Query Service is configured with
  (`QUERY_RLS_STACK_ID`, for example `dev-keboola-aws-eu-west-1`), the workspace id is in the `get_project_info` output,
  and a `policy-binding` Metastore object with that KID writes the binding (no kbagent command for it is released yet).
  A binding is an allowlist: it keeps only the policies it lists, so it can leave out any policy, an organization-scope
  one included, and loosen access. One that lists no `rls-policy` drops every row policy, so a table covered by a kept
  `cls-policy` opens with all rows. A binding applies to the next query and does not follow the session to another
  workspace: a branch session, or a workspace that is recreated, has a new KID and starts again with every policy.
- **Limits.** The workspace id of the server's workspace is also what a data app gets as `WORKSPACE_ID` when no separate
  workspace is provisioned for it; the app queries with its own token, has no verified identity, and reads nothing from
  governed tables.
- **Metadata.** The metadata tools show only what the Query Service lets the reader read. `get_tables` and `search`
  (which then does not use the global search, as its counts include the hidden tables) leave out a table the reader may
  not read. For an administrator's own token (the `verify_token` response has an `admin` object), they list the IDs of
  such tables in `tables_hidden_by_policy`: `get_tables` the hidden tables asked for by ID or in the asked buckets,
  `search` the hidden tables whose ID or name matches (never their columns or descriptions). The same token lists these
  tables through the Storage API anyway, and the field tells the agent that a security policy in Project settings >
  Data access is missing. For any other token `get_tables` reports a hidden table asked for by ID as not found, as no
  policy can grant it to a reader that is not identified. A table with a column policy shows only
  the columns of the policy (also in its primary key and in what `search` matches). A readable table is shown without
  its number of rows and its size, which count the rows that a row policy hides. `get_buckets` still lists every bucket,
  but without the number of tables and the size, which count the hidden tables. This needs the Query Service endpoint
  `POST /api/v1/branches/{branch}/workspaces/{workspace}/rls/scope`, and fails closed: when the Query Service cannot
  say, a tool of a governed project returns an error with a short message and no table. A project without the feature is
  not affected and makes no extra call.

---

## Local MCP Server Setup (Custom or Dev Way)

Run the MCP server on your own machine for full control and easy development. Choose this when you want to customize tools, debug locally, or iterate quickly. You’ll install the server, authenticate (a one-time browser login — no token to paste), and start it. This approach offers maximum flexibility (custom tools, local logging, offline iteration) but requires manual setup and you manage updates and secrets yourself.

The server supports multiple **transport** options, which can be selected by providing the `--transport <transport>` argument when starting the server:
- `stdio` - Default when `--transport` is not specified. Standard input/output, typically used for local deployment with a single client.
- `streamable-http` - Runs the server remotely over HTTP with a bidirectional streaming channel, allowing the client and server to continuously exchange messages. Connect via <url>/mcp (e.g., http://localhost:8000/mcp).
- `http-compat` - An alias for `streamable-http`, kept for backwards compatibility.

To work with your Keboola project the server needs two things: your **Keboola Region** (`KBC_STORAGE_API_URL`) and a way to **authenticate**. The recommended way is a one-time browser **login** — you never create, copy, or paste a token. Optionally set `KBC_BRANCH_ID` to work inside a development branch.

Some of the variables are not taken from the request headers:
- `KBC_STORAGE_API_URL`: a server that was started with its own Storage API URL (the `--api-url` parameter or the `KBC_STORAGE_API_URL` environment variable) only serves that one Keboola stack. An `X-Storage-Api-Url` header asking for a different host is ignored (a warning is logged) — the server keeps its own URL for the request. Start the server without a Storage API URL of its own if you want each request to choose its stack.
- `KBC_KUBERNETES_TOKEN_PATH` (deployed servers only, see [docs/kubernetes-sa-auth.md](docs/kubernetes-sa-auth.md)): read from the environment only, never from a header.
- `KBC_WORKSPACE_ID` / `KBC_WORKSPACE_SCHEMA`: same idea as the Storage API URL above — a server started with its own workspace pin (via either variable, or `--workspace-id`) keeps that pin for every request; an `X-Workspace-Id` or `X-Workspace-Schema` header asking for a different workspace is ignored (a warning is logged). A server with no pin of its own (the shared multi-user case) keeps taking the pin from the request, per-request, as described below.

### Logging in

Sign in once with your browser; the server stores the session and refreshes it automatically, so there are no tokens to manage:

```bash
uvx keboola_mcp_server login --api-url https://connection.YOUR_REGION.keboola.com
```

This opens your browser to sign in to Keboola, then saves the stack-wide session to `~/.keboola/mcp/credentials.json` (readable only by you, one entry per stack). Afterwards, start the server with only `KBC_STORAGE_API_URL` set — no token required. Which project(s) to work on is chosen afterwards, in the conversation (`get_accessible_projects` / `set_project_scope`), not during login.

| Command | What it does |
|---------|--------------|
| `login --api-url <url>` | Sign in to a stack |
| `login --force` | Sign in again / switch account |
| `login --show-token` | Print the current session token (debugging) |
| `logout [--api-url <url>] [--all]` | Remove the stored session for a stack (or all stacks) |

When you start the server over **stdio in an interactive terminal** with no stored session, it runs this browser login automatically on first start. MCP clients (Claude, Cursor, …) launch the server in the background where a browser can't open, so run `login` once yourself first.

#### Starting without a Keboola account

You can also start the server with only `KBC_STORAGE_API_URL` and no credentials at all. It comes up in *bootstrap mode*: tools that need Keboola access explain how to get a credential, and one tool works without one — `create_project`. It creates a new Keboola project, signs the session in to it, and returns a confirmation URL. Opening that URL in a browser and signing in makes the project permanently yours; until then it is temporary and Keboola may reclaim it, and once you confirm, the session the tool created is revoked and you continue with your own `login`.

This needs a stack with agent provisioning enabled; elsewhere the tool reports that it is not available.

The same thing is possible without running a server at all, on a **remotely hosted** MCP server whose
operator has enabled it (`KBC_ALLOW_ANONYMOUS_PROVISIONING`): such a deployment also serves
`https://mcp.<stack>/mcp-anonymous`, which accepts no credentials. Point your client there with no
authentication, call `create_project`, and keep working in the project that call created — the server
holds its credentials for you and the tool hands back an opaque `scope_token` to resend on later
calls. It is a separate URL because the ordinary `/mcp` endpoint has to keep refusing unauthenticated
requests: that refusal is how MCP clients know to start the OAuth login. Once you claim the project,
switch to `/mcp` and sign in with the account that now owns it.

#### Authenticating without a browser

For containers or CI where a browser login isn't possible, provide a Keboola [access or personal access token](https://help.keboola.com/management/project/tokens/) directly — set `KBC_STORAGE_TOKEN` (env var) or send the `X-StorageAPI-Token` header — together with `KBC_PROJECT_ID` (or the `X-KBC-ProjectId` header) to select the project. On HTTP transports these can be supplied per request as headers, so each request carries its own credentials.

### KBC_WORKSPACE_ID

Pins queries to one specific, already-existing workspace by its ID instead of the schema-based lookup above, and takes precedence over `KBC_WORKSPACE_SCHEMA` when both are set. This is the option a Data App / kai-agent caller supplies, as the `X-Workspace-Id` header, so that Kai embedded in that app queries only through its own workspace.

Set via the `KBC_WORKSPACE_ID` environment variable, the `--workspace-id` CLI flag, or (per-request, for multi-user deployments) the `X-Workspace-Id` header.

### KBC_WORKSPACE_SCOPE

`strict` limits a session to its pinned workspace, for Kai in a Data App whose workspace has direct-grant input mapping. The session then:

- offers only `query_data`, `get_buckets`, `get_tables`, `get_project_info` and `docs_query`, whatever the authorization headers say (they can narrow this list further, not widen it);
- never looks up or creates the MCP-managed workspace and never fans out across projects;
- refuses a workspace with read-only access to the whole Storage, and refuses configuration previews.

It requires a workspace pin (`KBC_WORKSPACE_ID` / `X-Workspace-Id`). `strict` is the only accepted value, so a request can tighten a session but never loosen a server-side `strict`. Set via the `KBC_WORKSPACE_SCOPE` environment variable or, per request, the `X-Workspace-Scope` header.

### KBC_STORAGE_API_URL (Keboola Region)

Your Keboola Region API URL depends on your deployment region. You can determine your region by looking at the URL in your browser when logged into your Keboola project:

| Region | API URL |
|--------|---------|
| AWS North America | `https://connection.keboola.com` |
| AWS Europe | `https://connection.eu-central-1.keboola.com` |
| Google Cloud EU | `https://connection.europe-west3.gcp.keboola.com` |
| Google Cloud US | `https://connection.us-east4.gcp.keboola.com` |
| Azure EU | `https://connection.north-europe.azure.keboola.com` |

### KBC_BRANCH_ID (Optional)

To operate on a specific [Keboola development branch](https://help.keboola.com/components/branches/), set the branch ID using the `KBC_BRANCH_ID` parameter. The MCP server scopes its functionality to the specified branch, ensuring all changes remain isolated and do not impact the production branch.

- If not provided, the server uses the production branch by default.
- For development work, set `KBC_BRANCH_ID` to the numeric ID of your branch (e.g., `123456`). You can find the development branch ID in the URL when navigating to the development branch in the UI, for example: `https://connection.us-east4.gcp.keboola.com/admin/projects/PROJECT_ID/branch/BRANCH_ID/dashboard`.
- On remote transports, you can override per-request with the HTTP header `X-Branch-Id: <branchId>` or `KBC_BRANCH_ID: <branchId>`.


### Installation

Make sure you have:

- [ ] Python 3.11+ installed
- [ ] Access to a Keboola project with admin rights
- [ ] Your preferred MCP client (Claude, Cursor, etc.)

**Note**: Make sure you have `uv` installed. The MCP client will use it to automatically download and run the Keboola MCP Server.
**Installing uv**:

*macOS/Linux*:

```bash
#if homebrew is not installed on your machine use:
# /bin/bash -c "$(curl -fsSL https://raw.githubusercontent.com/Homebrew/install/HEAD/install.sh)"

# Install using Homebrew
brew install uv
```

*Windows*:

```powershell
# Using the installer script
powershell -ExecutionPolicy ByPass -c "irm https://astral.sh/uv/install.ps1 | iex"

# Or using pip
pip install uv

# Or using winget
winget install --id=astral-sh.uv -e
```

For more installation options, see the [official uv documentation](https://docs.astral.sh/uv/getting-started/installation/).


### Running Keboola MCP Server

There are four ways to use the Keboola MCP Server, depending on your needs:

### Option A: Integrated Mode (Recommended)

In this mode, Claude or Cursor automatically starts the MCP server for you.

1. **Log in once** in a terminal so a session is stored (the client launches the server in the background, where a browser can't open):
   ```bash
   uvx keboola_mcp_server login --api-url https://connection.YOUR_REGION.keboola.com
   ```
2. Configure your MCP client (Claude/Cursor) with the settings below — only `KBC_STORAGE_API_URL` is needed.
3. The client will automatically launch the MCP server when needed.

#### Claude Desktop Configuration

1. Go to Claude (top left corner of your screen) -> Settings → Developer → Edit Config (if you don't see the claude_desktop_config.json, create it)
2. Add the following configuration:
3. Restart Claude desktop for changes to take effect

```json
{
  "mcpServers": {
    "keboola": {
      "command": "uvx",
      "args": ["keboola_mcp_server --transport <transport>"],
      "env": {
        "KBC_STORAGE_API_URL": "https://connection.YOUR_REGION.keboola.com",
        "KBC_BRANCH_ID": "your_branch_id_optional"
      }
    }
  }
}
```

Config file locations:

- **macOS**: `~/Library/Application Support/Claude/claude_desktop_config.json`
- **Windows**: `%APPDATA%\Claude\claude_desktop_config.json`

#### Cursor Configuration

1. Go to Settings → MCP
2. Click "+ Add new global MCP Server"
3. Configure with these settings:

```json
{
  "mcpServers": {
    "keboola": {
      "command": "uvx",
      "args": ["keboola_mcp_server --transport <transport>"],
      "env": {
        "KBC_STORAGE_API_URL": "https://connection.YOUR_REGION.keboola.com",
        "KBC_BRANCH_ID": "your_branch_id_optional"
      }
    }
  }
}
```

**Note**: Use short, descriptive names for MCP servers. Since the full tool name includes the server name and must stay under ~60 characters, longer names may be filtered out in Cursor and will not be displayed to the Agent.


#### Cursor Configuration for Windows WSL

When running the MCP server from Windows Subsystem for Linux with Cursor AI, use this configuration:

```json
{
  "mcpServers": {
    "keboola":{
      "command": "wsl.exe",
      "args": [
          "bash",
          "-c '",
          "export KBC_STORAGE_API_URL=https://connection.YOUR_REGION.keboola.com &&",
          "export KBC_BRANCH_ID=your_branch_id_optional &&",
          "/snap/bin/uvx keboola_mcp_server --transport <transport>",
          "'"
      ]
    }
  }
}
```

### Option B: Local Development Mode

For developers working on the MCP server code itself:

1. Clone the repository and set up a local environment
2. Configure Claude/Cursor to use your local Python path:

```json
{
  "mcpServers": {
    "keboola": {
      "command": "/absolute/path/to/.venv/bin/python",
      "args": [
        "-m",
        "keboola_mcp_server --transport <transport>"
      ],
      "env": {
        "KBC_STORAGE_API_URL": "https://connection.YOUR_REGION.keboola.com",
        "KBC_BRANCH_ID": "your_branch_id_optional"
      }
    }
  }
}
```

### Option C: Manual CLI Mode (For Testing Only)

You can run the server manually in a terminal for testing or debugging:

```bash
# Sign in once (stores a session under ~/.keboola/mcp), then start the server.
export KBC_STORAGE_API_URL=https://connection.YOUR_REGION.keboola.com
uvx keboola_mcp_server login --api-url "$KBC_STORAGE_API_URL"

uvx keboola_mcp_server --transport streamable-http
```

> **Note**: This mode is primarily for debugging or testing. For normal use with Claude or Cursor,
> you do not need to manually run the server.

> **Note**: The server will use the Streamable HTTP transport and listen on `localhost:8000` for incoming connections at `/mcp`.
> You can use `--port` and `--host` parameters to make it listen elsewhere.

### Option D: Using Docker

A container can't open a browser, so authenticate with a token (see [Authenticating without a browser](#authenticating-without-a-browser)): set `KBC_STORAGE_TOKEN` to a Keboola access/personal access token and `KBC_PROJECT_ID` to the target project. (Over HTTP you can instead pass `X-StorageAPI-Token` / `X-KBC-ProjectId` headers per request and omit these.)

```shell
docker pull keboola/mcp-server:latest

docker run \
  --name keboola_mcp_server \
  --rm \
  -it \
  -p 127.0.0.1:8000:8000 \
  -e KBC_STORAGE_API_URL="https://connection.YOUR_REGION.keboola.com" \
  -e KBC_STORAGE_TOKEN="YOUR_KEBOOLA_TOKEN" \
  -e KBC_PROJECT_ID="YOUR_PROJECT_ID" \
  -e KBC_BRANCH_ID="YOUR_BRANCH_ID_OPTIONAL" \
  keboola/mcp-server:latest \
  --transport streamable-http \
  --host 0.0.0.0
```

> **Note**: The server will use the Streamable HTTP transport and listen on `localhost:8000` for incoming connections at `/mcp`.
> You can change `-p` to map the container's port somewhere else.

### Do I Need to Start the Server Myself?

| Scenario | Need to Run Manually? | Use This Setup |
|----------|----------------------|----------------|
| Using Claude/Cursor | No | Configure MCP in app settings |
| Developing MCP locally | No (Claude starts it) | Point config to python path |
| Testing CLI manually | Yes | Use terminal to run |
| Using Docker | Yes | Run docker container |

## Using MCP Server

Once your MCP client (Claude/Cursor) is configured and running, you can start querying your Keboola data:

### Verify Your Setup

You can start with a simple query to confirm everything is working:

```text
What buckets and tables are in my Keboola project?
```

### Examples of What You Can Do

**Data Exploration:**

- "What tables contain customer information?"
- "Run a query to find the top 10 customers by revenue"

**Data Analysis:**

- "Analyze my sales data by region for the last quarter"
- "Find correlations between customer age and purchase frequency"

**Data Pipelines:**

- "Create a SQL transformation that joins customer and order tables"
- "Start the data extraction job for my Salesforce component"

## Compatibility

### MCP Client Support

| **MCP Client** | **Support Status** | **Connection Method** |
|----------------|-------------------|----------------------|
| Claude (Desktop & Web) | ✅ supported | stdio |
| Cursor | ✅ supported | stdio |
| Windsurf, Zed, Replit | ✅ Supported | stdio |
| Codeium, Sourcegraph | ✅ Supported | Streamable HTTP |
| Custom MCP Clients | ✅ Supported | Streamable HTTP or stdio |

## Supported Tools

**Note:** Your AI agents will automatically adjust to new tools.

For a complete list of available tools with detailed descriptions, parameters, and usage examples, see [TOOLS.md](TOOLS.md).

## Troubleshooting

### Common Issues

| Issue | Solution |
|-------|----------|
| **Authentication Errors** | Re-run `keboola_mcp_server login` (or, if authenticating with a token, verify the token and `KBC_PROJECT_ID`) |
| **Connection Timeout** | Check network connectivity |

## Development

### Installation

Basic setup:

```bash
uv sync --extra dev
```

With the basic setup, you can use `uv run tox` to run tests and check code style.

Recommended setup:

```bash
uv sync --extra dev --extra tests --extra integtests --extra codestyle
```

With the recommended setup, packages for testing and code style checking will be installed which allows IDEs like
VsCode or Cursor to check the code or run tests during development.

### Integration tests

To run integration tests locally, use `uv run tox -e integtests`.
NOTE: You will need to set the following environment variables:

- `INTEGTEST_POOL_STORAGE_API_URL`
- `INTEGTEST_STORAGE_TOKENS`
- `INTEGTEST_STORAGE_TOKEN_STORAGE_BRANCHES`

In order to get these values, you need dedicated Keboola projects for integration tests.
Each test session creates its own read-only workspace, so no workspace schema needs to be
configured. See `integtests/README.md` for detailed setup instructions and design documentation.

### Updating `uv.lock`

Update the `uv.lock` file if you have added or removed dependencies. Also consider updating the lock with newer dependency
versions when creating a release (`uv lock --upgrade`).

### Updating Tool Documentation

When you make changes to any tool descriptions (docstrings in tool functions), you must regenerate the `TOOLS.md` documentation file to reflect these changes:

```bash
uv run python -m src.keboola_mcp_server.generate_tool_docs
```

### Tracing (OpenTelemetry)

The Docker image includes the `otel` extra: the OpenTelemetry SDK, the OTLP/HTTP exporter and the instrumentations of
the libraries the server uses (Starlette, httpx, asyncpg, logging). The deployment starts the server (and the router,
`--mode router`) under `opentelemetry-instrument` and configures it with the standard `OTEL_*` environment variables,
for example:

```bash
OTEL_SERVICE_NAME=mcp-server \
OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318 \
OTEL_EXPORTER_OTLP_PROTOCOL=http/protobuf \
OTEL_TRACES_EXPORTER=otlp OTEL_METRICS_EXPORTER=none OTEL_LOGS_EXPORTER=none \
OTEL_PROPAGATORS=tracecontext OTEL_PYTHON_LOG_CORRELATION=true OTEL_SEMCONV_STABILITY_OPT_IN=http \
uv run --extra otel opentelemetry-instrument python -m keboola_mcp_server.cli --transport streamable-http
```

- Every HTTP request gets a Starlette server span and a client span per outbound Keboola API or Postgres call. A
  request that runs an MCP method also gets FastMCP's own span of it (e.g. `tools/call get_buckets`); other routes
  (`/health-check`, the OAuth endpoints) do not. Which trace the spans join is decided by the incoming context: a
  `traceparent` header makes them part of the caller's trace, and trace context in an MCP request's `_meta` becomes
  the parent of FastMCP's span (the HTTP span is then kept as a link). Without incoming context each request starts a
  new trace. JSON log lines carry `otelTraceID` / `otelSpanID`.
- Without `opentelemetry-instrument` (the default `ENTRYPOINT`, `uvx`, stdio) nothing is traced or exported.
- `OTEL_EXPORTER_OTLP_TIMEOUT` is in seconds in OpenTelemetry Python.
- On shutdown the server's and the router's lifespans flush the queued spans (`flush_traces` in `telemetry.py`).

The image does not contain `ddtrace`.

### Releasing

We do **not** cut a release for every merged PR. Work lands on the trunk (`main`)
continuously, and we release periodically once changes have been re-tested together —
this avoids breaking working setups for users.

A release is made by pushing **one or two git tags**:

- `vX.Y.Z` — the MCP server release (always)
- `agent-vX.Y.Z` — the In Platform Agent release (only when the agent is being released too)

Either tag triggers `release.yml` CI, which builds and publishes the Docker image. KaiBench
runs only on production `vX.Y.Z` tags (not `agent-vX.Y.Z`, and not `-dev.` prereleases). Use
the `release-notes` skill — it prepares the release notes and draft PR and walks through
tagging both `vX.Y.Z` and `agent-vX.Y.Z`.

## Support and Feedback

**⭐ The primary way to get help, report bugs, or request features is by [opening an issue on GitHub](https://github.com/keboola/mcp-server/issues/new). ⭐**

The development team actively monitors issues and will respond as quickly as possible. For general information about Keboola, please use the resources below.

## Resources

- [User Documentation](https://help.keboola.com/)
- [Developer Documentation](https://developers.keboola.com/)
- [Keboola Platform](https://www.keboola.com)
- [Issue Tracker](https://github.com/keboola/mcp-server/issues/new) ← **Primary contact method for MCP Server**

## Connect

- [LinkedIn](https://www.linkedin.com/company/keboola)
- [Twitter](https://x.com/keboola)
- [Changelog](https://changelog.keboola.com/)


[//]: # (mcp-name: com.keboola/mcp -- keep this line for registry.modelcontextprotocol.io)
