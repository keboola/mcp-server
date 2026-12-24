import asyncio
import dataclasses
import logging
from datetime import datetime, timezone
from typing import Annotated, Literal, cast

import httpx
from fastmcp import Context, FastMCP
from mcp.types import ToolAnnotations
from pydantic import BaseModel, Field

from keboola_mcp_server.auth_login import (
    AgentProvisioningUnavailableError,
    exchange_scoped_token,
    get_access_token,
    introspect_token,
    load_tokens,
    provision_agent_project,
    sanitize_client_id,
    save_tokens,
)
from keboola_mcp_server.clients.assertion import AssertionBroker, AssertionGrant
from keboola_mcp_server.clients.auth_bridge import is_programmatic_token, strip_bearer
from keboola_mcp_server.clients.base import InvalidArgumentError, JsonDict
from keboola_mcp_server.clients.client import KeboolaClient
from keboola_mcp_server.config import MetadataField, deployed_sa_token_path
from keboola_mcp_server.errors import tool_errors
from keboola_mcp_server.links import Link, ProjectLinksManager
from keboola_mcp_server.mcp import (
    CONVERSATION_ID,
    STORAGE_API_URL,
    ServerState,
    conversation_state,
    is_directory_session,
    process_concurrently,
    remember_scope,
)
from keboola_mcp_server.mcp import PlainFunctionTool as FunctionTool
from keboola_mcp_server.multiproject import MultiProjectMiddleware
from keboola_mcp_server.resources.prompts import get_project_system_prompt
from keboola_mcp_server.scope import (
    KAI_STORED_SCOPE_KEY,
    OAUTH_SESSION_ID_KEY,
    SCOPE_KEY,
    ProjectIdArg,
    SessionScope,
    persist_scope,
    resolve_provisioned_binding_aad,
    resolve_scope_binding_aad,
    resolve_scope_key,
)
from keboola_mcp_server.scope_renewal import reachable_project_ids
from keboola_mcp_server.workspace import RLS_FEATURE, RlsScopeUnavailableError, WorkspaceManager

LOG = logging.getLogger(__name__)

PROJECT_TOOLS_TAG = 'project'


def add_project_tools(mcp: FastMCP) -> None:
    """Add project tools to the MCP server."""

    LOG.info(f'Adding tool {get_project_info.__name__} to the MCP server.')
    mcp.add_tool(
        FunctionTool.from_function(
            get_project_info,
            annotations=ToolAnnotations(
                readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False
            ),
            tags={PROJECT_TOOLS_TAG},
        )
    )

    LOG.info(f'Adding tool {update_project_description.__name__} to the MCP server.')
    mcp.add_tool(
        FunctionTool.from_function(
            update_project_description,
            annotations=ToolAnnotations(
                readOnlyHint=False, destructiveHint=True, idempotentHint=True, openWorldHint=False
            ),
            tags={PROJECT_TOOLS_TAG},
        )
    )

    LOG.info(f'Adding tool {get_accessible_projects.__name__} to the MCP server.')
    mcp.add_tool(
        FunctionTool.from_function(
            get_accessible_projects,
            annotations=ToolAnnotations(
                readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False
            ),
            tags={PROJECT_TOOLS_TAG},
        )
    )

    LOG.info(f'Adding tool {set_project_scope.__name__} to the MCP server.')
    mcp.add_tool(
        FunctionTool.from_function(
            set_project_scope,
            annotations=ToolAnnotations(
                readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False
            ),
            tags={PROJECT_TOOLS_TAG},
        )
    )

    LOG.info(f'Adding tool {create_project.__name__} to the MCP server.')
    mcp.add_tool(
        FunctionTool.from_function(
            create_project,
            annotations=ToolAnnotations(
                readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=False
            ),
            tags={PROJECT_TOOLS_TAG},
        )
    )

    LOG.info('Project tools initialized.')


async def _parent_subject_token(client: KeboolaClient) -> str:
    """
    Resolves the whole-stack (parent) programmatic token used to introspect/scope.

    On a local (non-deployed) session, prefers the refreshable token from the local PKCE
    credential store (so re-scoping always starts from the parent, never from an already-narrowed
    scoped token). On the deployed server the local store is never consulted: it holds no session
    for the current request's caller, and -- since it's shared across every concurrent session on
    the pod -- reading (or refreshing-and-writing) it here would risk leaking one tenant's session
    into another's request. Falls back to whatever bearer the client currently carries (a
    directly-supplied PAT, an HTTP bearer, or an OAuth-exchanged session token).
    """
    if not is_programmatic_token(client.bearer_token):
        raise ValueError(
            'Project scoping requires a Keboola programmatic token (kbc_at_/kbc_pat_). '
            'Run "keboola-mcp-server login --api-url <url>" first, or supply such a token.'
        )
    if deployed_sa_token_path():
        return strip_bearer(cast(str, client.bearer_token))
    try:
        return await get_access_token(client.storage_api_url)
    except RuntimeError:
        return strip_bearer(cast(str, client.bearer_token))


async def _resolve_branch_context(client: KeboolaClient) -> tuple[str | int, str, bool]:
    """
    Resolves the current branch's id, name, and dev-branch flag from the storage API.

    `client.branch_id` is None on the default/production branch (normalized by
    `KeboolaClient.with_branch_id`), so we look up the branches list and pick either
    the entry matching the client's branch_id or the one with `isDefault=True`.
    """
    target_branch_id = client.branch_id
    branches = await client.storage_client.branches_list()

    selected: JsonDict | None = None
    for branch in branches:
        if target_branch_id is None:
            if branch.get('isDefault') is True:
                selected = branch
                break
        else:
            if str(branch.get('id')) == str(target_branch_id):
                selected = branch
                break

    if selected is None:
        # Should not happen in a healthy project, but stay defensive.
        fallback_id: str | int = target_branch_id if target_branch_id is not None else 'default'
        return fallback_id, 'unknown', target_branch_id is not None

    branch_id = cast(
        str | int,
        selected.get('id', target_branch_id if target_branch_id is not None else 'default'),
    )
    branch_name = cast(str, selected.get('name', 'unknown'))
    is_development_branch = selected.get('isDefault') is not True
    return branch_id, branch_name, is_development_branch


def _get_toolset_restrictions(role: str) -> str | None:
    """
    Returns a human-readable description of toolset restrictions for the given user role,
    or None if no special restrictions apply.
    """
    role = role.lower()
    if role == 'readonly':
        return (
            f'Your Keboola user role is "{role}". '
            'Only read-only tools are available. '
            'All write operations (creating, updating, or deleting resources) are disabled.'
        )
    if not role or role == 'unknown':
        return 'Your Keboola user role is unknown. You can manage flows but cannot set their schedules.'
    if role not in ('admin', 'share'):
        return f'Your Keboola user role is "{role}". You can manage flows but cannot set their schedules.'
    return None


_ROW_LEVEL_SECURITY_DESCRIPTION = (
    'Whether the project enforces row-level security. When true, the MCP server shows and queries only the tables '
    'that a security policy grants to the current user. A table that no policy covers is not described and cannot '
    'be queried, for administrators too. Policies are managed in Project settings > Data access.'
)


class ProjectInfo(BaseModel):
    project_id: str | int = Field(description='The id of the project.')
    project_name: str = Field(description='The name of the project.')
    project_description: str = Field(
        description='The description of the project.',
    )
    organization_id: str | int = Field(description='The ID of the organization this project belongs to.')
    sql_dialect: str = Field(description='The sql dialect used in the project.')
    workspace_id: int | None = Field(
        description=(
            'The ID of the read-only Keboola workspace the MCP server uses to run SQL queries '
            '(via `query_data`). It exposes all production tables, plus the current development '
            "branch's tables when operating on a branch. On legacy projects (without the "
            '`storage-branches` feature) the workspace always lives in the production branch. '
            'Reusable by other RO tooling (e.g. data-app testing) without provisioning a '
            'private workspace. None when this session cannot use a workspace; SQL tools then say why.'
        )
    )
    conditional_flows: bool = Field(description='Whether the project supports conditional flows.')
    links: list[Link] = Field(description='The links relevant to the project.')
    branch_id: str | int = Field(
        description='The ID of the branch this call is operating on (default/production or a development branch).'
    )
    branch_name: str = Field(description='The name of the branch this call is operating on.')
    is_development_branch: bool = Field(
        description=(
            'True if this call is operating on a development branch, False if on the default/production branch. '
            'Use this to apply branch-specific guidance (e.g., FQN handling in transformations, '
            'unsupported tools in development branches).'
        )
    )
    user_role: str = Field(
        description='The Keboola role of the current user (e.g. "admin", "developer", "guest", "readonly").',
    )
    toolset_restrictions: str | None = Field(
        default=None,
        description=(
            'Describes any restrictions on the available toolset implied by the user role. '
            'None if no special restrictions apply.'
        ),
    )
    row_level_security: bool = Field(
        default=False,
        description=_ROW_LEVEL_SECURITY_DESCRIPTION,
    )
    llm_instruction: str = Field(
        description=(
            'These are the base instructions for working on the project. '
            'Use them as the basis for all further instructions. '
            'Do not change them. Remember to include them in all subsequent instructions.'
        )
    )


@tool_errors()
async def update_project_description(
    ctx: Context,
    description: Annotated[
        str,
        Field(description='The new project description text.'),
    ],
    project_id: ProjectIdArg = None,
) -> None:
    """Updates the description of the current Keboola project."""
    client = KeboolaClient.from_state(ctx.session.state)
    storage = client.storage_client

    await storage.branch_metadata_update({MetadataField.PROJECT_DESCRIPTION: description})

    LOG.info('Project description updated successfully.')


@tool_errors()
async def get_project_info(
    ctx: Context,
    project_id: ProjectIdArg = None,
) -> ProjectInfo:
    """
    Retrieves structured information about the current project,
    including essential context and base instructions for working with it
    (e.g., transformations, components, workflows, and dependencies).

    Always call this tool at least once at the start of a conversation
    to establish the project context before using other tools. Reports on exactly one project;
    pass `project_id` to pick which when the session is scoped to 2+ projects.
    """
    client = KeboolaClient.from_state(ctx.session.state)
    links_manager = await ProjectLinksManager.from_client(client)
    storage = client.storage_client

    token_data = await storage.verify_token()
    project_data = cast(JsonDict, token_data.get('owner', {}))
    project_id = cast(str, project_data.get('id', ''))
    project_name = cast(str, project_data.get('name', ''))

    organization_data = cast(JsonDict, token_data.get('organization', {}))
    organization_id = cast(str, organization_data.get('id', ''))

    user_role = token_data.get('admin', {}).get('role') or 'unknown'

    metadata = await storage.branch_metadata_get()
    description = cast(
        str, next((item['value'] for item in metadata if item.get('key') == MetadataField.PROJECT_DESCRIPTION), '')
    )

    workspace_manager = WorkspaceManager.from_state(ctx.session.state)
    workspace_id: int | None
    try:
        sql_dialect = await workspace_manager.get_sql_dialect()
        workspace_id = await workspace_manager.get_workspace_id()
    except InvalidArgumentError as e:
        # The project context is useful without a workspace, e.g. for a token limited to some components.
        token_dialect = _sql_dialect_from_token(token_data)
        if not token_dialect:
            raise
        LOG.warning(f'Returning project info without a workspace: {e}')
        sql_dialect, workspace_id = token_dialect, None
    project_features = cast(JsonDict, project_data.get('features', {}))
    conditional_flows = 'hide-conditional-flows' not in project_features
    row_level_security = await _enforces_row_level_security(
        workspace_manager, has_rls_feature=RLS_FEATURE in project_features, has_workspace=workspace_id is not None
    )
    links = links_manager.get_project_links()

    branch_id, branch_name, is_development_branch = await _resolve_branch_context(client)

    project_info = ProjectInfo(
        project_id=project_id,
        project_name=project_name,
        project_description=description,
        organization_id=organization_id,
        sql_dialect=sql_dialect,
        workspace_id=workspace_id,
        conditional_flows=conditional_flows,
        links=links,
        branch_id=branch_id,
        branch_name=branch_name,
        is_development_branch=is_development_branch,
        user_role=user_role,
        toolset_restrictions=_get_toolset_restrictions(user_role),
        row_level_security=row_level_security,
        llm_instruction=get_project_system_prompt(
            sql_dialect, directory=is_directory_session(), row_level_security=row_level_security
        ),
    )

    LOG.info('Returning unified project info.')
    return project_info


async def _enforces_row_level_security(
    workspace_manager: WorkspaceManager, *, has_rls_feature: bool, has_workspace: bool
) -> bool:
    """Whether the session reads through a governed workspace. When that cannot be resolved, the project feature
    decides: it is safer to tell the model that tables may be hidden than to let it say they do not exist."""
    if not has_rls_feature:
        return False
    if not has_workspace:
        return True
    try:
        return await workspace_manager.is_governed()
    except RlsScopeUnavailableError:
        LOG.warning('Cannot resolve the governed state of the workspace, using the project feature.')
        return True


def _sql_dialect_from_token(token_data: JsonDict) -> str | None:
    """Derives the project's SQL dialect from the token's owner.defaultBackend, without a workspace."""
    backend = cast(JsonDict, token_data.get('owner', {})).get('defaultBackend')
    if backend == 'snowflake':
        return 'Snowflake'
    if backend == 'bigquery':
        return 'BigQuery'
    return None


def _organization_from_token(token_data: JsonDict) -> tuple[str | None, str | None]:
    """Derives (organization_id, organization_name) from the token's organization field, the same
    field get_project_info reads for organization_id."""
    organization = cast(JsonDict, token_data.get('organization') or {})
    org_id = organization.get('id')
    return (str(org_id) if org_id is not None else None, organization.get('name'))


class AccessibleProject(BaseModel):
    id: int = Field(description='The project id.')
    name: str | None = Field(default=None, description='The project name.')
    role: str | None = Field(default=None, description='The user role in this project (e.g. "admin").')
    in_scope: bool = Field(default=False, description='Whether the session is currently scoped to this project.')
    sql_dialect: str | None = Field(
        default=None, description='The SQL dialect of the project ("Snowflake" or "BigQuery").'
    )
    organization_id: str | None = Field(default=None, description='The ID of the organization this project belongs to.')
    organization_name: str | None = Field(default=None, description='The name of the organization, if known.')
    row_level_security: bool | None = Field(
        default=None,
        description=(
            'Whether the project has row-level security switched on (the project feature), None when unknown. '
            'When true, the MCP server shows and queries only the tables that a security policy grants to the '
            'current user, administrators included. Policies are managed in Project settings > Data access.'
        ),
    )


class BaseInstructionGroup(BaseModel):
    """Base working instructions shared by all projects of one SQL dialect (dialect-specific system prompt)."""

    project_ids: list[int] = Field(description='The scoped projects these instructions apply to.')
    sql_dialect: str | None = Field(default=None, description='The SQL dialect these projects share.')
    row_level_security: bool = Field(
        default=False, description='Whether these projects have row-level security switched on.'
    )
    instructions: str = Field(description='The base working instructions for projects of this dialect.')


class AccessibleProjects(BaseModel):
    user_email: str | None = Field(default=None, description='The email of the authenticated user.')
    projects: list[AccessibleProject] = Field(description='The projects the current token can reach across the stack.')
    scoped_project_ids: list[int] | None = Field(
        default=None,
        description='The projects the session is currently scoped to, or null if no scope has been confirmed yet.',
    )
    read_only: bool | None = Field(default=None, description='Whether the current scoped token is read-only.')
    scope_token: str | None = Field(
        default=None,
        description=(
            'Opaque token encoding the confirmed scope, or null if none is confirmed yet. The server '
            'does not remember the scope between calls -- pass this value as the "scope_token" '
            'argument on every subsequent tool call in this conversation.'
        ),
    )
    base_instructions: list[BaseInstructionGroup] | None = Field(
        default=None,
        description=(
            'The base working instructions, grouped by SQL dialect and row-level security (deduplicated across '
            'projects). '
            'Only present when the tool is called with with_llm_instruction=true; request this once at the '
            'start of a conversation.'
        ),
    )
    llm_instruction: str = Field(
        description='Guidance for the assistant on how to use this result (distinct from base_instructions).',
    )


class ProjectScope(BaseModel):
    project_ids: list[int] = Field(description='The projects the session is now scoped to.')
    read_only: bool = Field(description='Whether the scoped token is read-only.')
    scope_token: str | None = Field(
        default=None,
        description=(
            'Opaque token encoding this scope, or null for an OAuth-authenticated session (the '
            'server persists the scope itself in that case -- no need to resend it). Otherwise, pass '
            'this value as the "scope_token" argument on every subsequent tool call in this conversation.'
        ),
    )
    llm_instruction: str = Field(description='Guidance for the assistant on the new scope.')


async def _persist_oauth_scope(ctx: Context, scope: SessionScope) -> bool:
    """Persists ``scope`` on the caller's OAuth session row, if this is an OAuth-authenticated
    session (see mcp.OAUTH_SESSION_ID_KEY). No-op (returns False) for PAT/header-token sessions,
    which either use `_persist_kai_scope` or keep relying on scope_token.
    """
    session_id = ctx.session.state.get(OAUTH_SESSION_ID_KEY)
    if not session_id:
        return False
    session_store = ServerState.from_context(ctx).session_store
    if session_store is None:
        return False
    await persist_scope(session_store, session_id, scope)
    return True


async def _persist_kai_scope(ctx: Context, scope: SessionScope, client: KeboolaClient, parent_token: str) -> bool:
    """Persists ``scope`` for a deployed, non-OAuth, programmatic-token session (Kai) -- see
    `feature_spec/pat_token_support/RFC.md` ("Kai (header-token) session-scope persistence").
    No-op (returns False) when this isn't such a session, or no conversation_id/store is available.
    """
    conversation_id = ctx.session.state.get(CONVERSATION_ID)
    if not conversation_id or not deployed_sa_token_path() or not is_programmatic_token(client.bearer_token):
        return False
    server_state = ServerState.from_context(ctx)
    store = server_state.kai_scope_store
    if store is None:
        return False
    introspection = await introspect_token(client.storage_api_url, subject_token=parent_token)
    if introspection.user_id is None:
        return False
    await store.upsert(
        conversation_id,
        introspection.user_id,
        project_ids=scope.project_ids,
        read_only=scope.read_only,
        confirmed=scope.confirmed,
    )
    return True


async def _project_verify_info(
    server_state: ServerState,
    storage_api_url: str,
    subject_token: str,
    project_id: int,
    broker: AssertionBroker | None = None,
) -> tuple[int, str | None, str | None, str | None, bool]:
    """Fetches one project's SQL dialect, organization (id, name) and row-level security feature via a single
    token verify, the parent token narrowed with X-KBC-ProjectId.

    No workspace is provisioned — the dialect comes from the token's owner.defaultBackend and the
    organization from the token's organization field, so this is one cheap Storage API call per
    project (the same call get_project_info makes for a single project).
    """
    per_client = await MultiProjectMiddleware.client_for_project(
        server_state,
        storage_api_url,
        subject_token,
        project_id,
        read_only=True,
        # Listing what the login reaches needs the login's own credential, also in a narrowed scope.
        assertion=AssertionGrant(broker, credential=strip_bearer(subject_token)) if broker else None,
    )
    token_data = await per_client.storage_client.verify_token()
    org_id, org_name = _organization_from_token(token_data)
    features = cast(JsonDict, token_data.get('owner', {})).get('features') or []
    return project_id, _sql_dialect_from_token(token_data), org_id, org_name, RLS_FEATURE in features


@tool_errors()
async def get_accessible_projects(
    ctx: Context,
    with_llm_instruction: Annotated[
        bool,
        Field(
            description=(
                'If true, include the base working instructions (base_instructions), grouped by SQL dialect. '
                'Request this once at the very start of a conversation; omit it on later calls.'
            )
        ),
    ] = False,
) -> AccessibleProjects:
    """
    Lists the Keboola projects the current login can access across the stack, each with its SQL
    dialect and organization.

    Only call this when a data tool call has actually failed asking you to confirm a project scope --
    the session may already be pre-scoped (e.g. the user chose specific projects at `login` time), in
    which case data tools already work and this call would just be extra, unnecessary API traffic.
    When a scope genuinely is needed: present the projects, ask whether the user wants to work across
    all of them or a subset, then call `set_project_scope` with their choice. This tool compacts
    several API calls (token introspection plus a per-project token verify for the SQL dialect and
    organization) into one result, so the assistant does not need a separate get_project_info call per
    project. Pass with_llm_instruction=true on the first call to also receive the base working
    instructions grouped by dialect.
    """
    client = KeboolaClient.from_state(ctx.session.state)
    subject_token = await _parent_subject_token(client)
    introspection = await introspect_token(client.storage_api_url, subject_token=subject_token)

    scope = ctx.session.state.get(SCOPE_KEY)
    scoped_ids = scope.project_ids if isinstance(scope, SessionScope) and scope.confirmed else None

    # Enrich each project with its SQL dialect + organization (concurrently). Best-effort: a project
    # whose verify fails simply keeps these fields None rather than failing the whole listing.
    server_state = ServerState.from_context(ctx)
    verify_info: dict[int, tuple[str | None, str | None, str | None, bool | None]] = {}
    results = await process_concurrently(
        [p.id for p in introspection.projects],
        lambda pid: _project_verify_info(
            server_state,
            client.storage_api_url,
            subject_token,
            pid,
            client.assertion_broker,
        ),
    )
    for result in results:
        if isinstance(result, asyncio.CancelledError):
            raise result  # never swallow cancellation — let it propagate
        if isinstance(result, BaseException):
            LOG.warning(f'Could not resolve SQL dialect/organization for a project: {result}', exc_info=result)
            continue
        pid, dialect, org_id, org_name, row_level_security = result
        verify_info[pid] = (dialect, org_id, org_name, row_level_security)

    projects = []
    for p in introspection.projects:
        dialect, org_id, org_name, row_level_security = verify_info.get(p.id, (None, None, None, None))
        projects.append(
            AccessibleProject(
                id=p.id,
                name=p.name,
                role=p.role,
                in_scope=scoped_ids is not None and p.id in scoped_ids,
                sql_dialect=dialect,
                organization_id=org_id,
                organization_name=org_name,
                row_level_security=row_level_security,
            )
        )

    # Optionally attach the base working instructions, grouped by dialect so the (large) prompt is
    # sent once per distinct dialect rather than duplicated per project.
    base_instructions: list[BaseInstructionGroup] | None = None
    if with_llm_instruction:
        directory = is_directory_session()
        by_variant: dict[tuple[str | None, bool], list[int]] = {}
        for p in projects:
            by_variant.setdefault((p.sql_dialect, bool(p.row_level_security)), []).append(p.id)
        base_instructions = [
            BaseInstructionGroup(
                project_ids=ids,
                sql_dialect=dialect,
                row_level_security=row_level_security,
                # No/unknown dialect -> pass '' so the prompt omits dialect-specific guidance rather
                # than defaulting to Snowflake (which would mislead a BigQuery/unknown project).
                instructions=get_project_system_prompt(
                    dialect or '', directory=directory, row_level_security=row_level_security
                ),
            )
            for (dialect, row_level_security), ids in by_variant.items()
        ]

    if scoped_ids is None:
        instruction = (
            'No project scope has been confirmed yet. Ask the user whether to operate across all these '
            'projects or a subset, then call "set_project_scope" with the chosen project ids. Never write '
            'to more than one project without explicit user confirmation.'
        )
        is_persisted = False
    else:
        is_persisted = (
            bool(ctx.session.state.get(OAUTH_SESSION_ID_KEY))
            or bool(ctx.session.state.get(KAI_STORED_SCOPE_KEY))
            or conversation_state(ctx) is not None
        )
        instruction = (
            f'Session is currently scoped to {len(scoped_ids)} project(s). Call "set_project_scope" to '
            'change the scope.'
            if is_persisted
            else f'Session is currently scoped to {len(scoped_ids)} project(s). Resend "scope_token" on every '
            'subsequent tool call to keep it in effect; call "set_project_scope" to change the scope.'
        )
    return AccessibleProjects(
        user_email=introspection.user_email,
        projects=projects,
        scoped_project_ids=scoped_ids,
        read_only=scope.read_only if scoped_ids is not None else None,
        scope_token=(
            scope.to_token(resolve_scope_key(server_state.config), aad=resolve_scope_binding_aad(client.bearer_token))
            if scoped_ids is not None and not is_persisted
            else None
        ),
        base_instructions=base_instructions,
        llm_instruction=instruction,
    )


@tool_errors()
async def set_project_scope(
    ctx: Context,
    project_ids: Annotated[
        list[int] | None,
        Field(
            description='The project ids to scope the session to. '
            'Omit or pass null to scope to ALL accessible projects.'
        ),
    ] = None,
    read_only: Annotated[
        bool,
        Field(
            description='If true, the session is read-only: write tools are refused in every scoped project '
            '(enforced by this server, and by Connection through a read-only scoped token).'
        ),
    ] = False,
) -> ProjectScope:
    """
    Scopes the current session to a set of Keboola projects.

    Mints a scoped access token (narrowed to `project_ids`, optionally read-only) that is used for the
    rest of the conversation. Read-only tools then run against every scoped project in a single call;
    write/modify/delete tools take a `project_id` argument naming which scoped project to target (required
    once 2+ projects are scoped). Call this when the user states which projects to work on; it can be
    called again any time to re-scope.

    On most transports the server does not remember this scope between calls: pass the returned
    `scope_token` as the `scope_token` argument on every subsequent tool call in this conversation
    to keep it in effect. Not needed for a local server or an OAuth-authenticated session, both of
    which persist the confirmed scope server-side instead -- `scope_token` is null there. A local
    server keeps it for the connection only: a new connection or a restarted server needs a new
    confirmation.
    """
    client = KeboolaClient.from_state(ctx.session.state)
    parent_token = await _parent_subject_token(client)

    # Distinguish "omit/null" (scope to all) from an explicit empty list, which is almost certainly a
    # caller mistake and must not silently broaden the scope to every project.
    if project_ids is not None and len(project_ids) == 0:
        raise ValueError('project_ids must be a non-empty list of project ids, or omitted/null to scope to all.')

    ids = list(project_ids or [])
    if not ids:
        introspection = await introspect_token(client.storage_api_url, subject_token=parent_token)
        ids = reachable_project_ids(introspection)
    if not ids:
        raise ValueError('No accessible projects to scope to.')

    # Mint a token narrowed to the chosen projects. If the exchange endpoint is unavailable on the
    # stack, fall back to the whole-stack parent token (still narrowed per request by X-KBC-ProjectId)
    # so scoping/fan-out keeps working without the security narrowing.
    connection_enforces_read_only = False
    unenforced_reason = 'the scoped-token exchange was unavailable'
    try:
        minted = await exchange_scoped_token(
            client.storage_api_url, subject_token=parent_token, project_ids=ids, read_only=read_only
        )
        # A writable token is not kept for a read-only scope; what was asked for holds either way.
        usable = minted.read_only or not read_only
        if not usable:
            unenforced_reason = 'Connection answered with a writable token, which is not used'
        scope = SessionScope(
            project_ids=ids,
            read_only=read_only or minted.read_only,
            scoped_token=minted.access_token if usable else None,
            scoped_expires_at=minted.expires_at if usable else None,
            confirmed=True,
        )
        connection_enforces_read_only = minted.read_only
    except Exception as e:
        if isinstance(e, httpx.HTTPStatusError) and e.response.status_code in (400, 401, 403):
            # Client error (bad project_ids, invalid/insufficient token): the input or auth is wrong,
            # not the exchange endpoint — surface it instead of silently downgrading to an unscoped
            # whole-stack token, which would mislead the caller about what was actually scoped.
            raise
        # Any other failure (network/timeout/unavailable exchange endpoint, or a non-400/401/403
        # HTTP status): fall back so scoping still works, narrowed per request by X-KBC-ProjectId,
        # without the extra token-scoping security narrowing.
        LOG.warning('Scoped-token exchange failed; scoping with the whole-stack token instead.', exc_info=True)
        scope = SessionScope(project_ids=ids, read_only=read_only, confirmed=True)
    remember_scope(ctx, scope)
    # What was found out about these projects before is out of date: the person has just chosen them.
    ServerState.from_context(ctx).scope_renewals.forget(ids)

    # Scope-first UX: the tool list is filtered to scoping-only until a scope is confirmed. Now that
    # it is, tell the client to re-fetch so the full tool set appears. Best-effort — clients that
    # don't act on list_changed still work (the data tools are no longer gated once scope is set).
    try:
        await ctx.session.send_tool_list_changed()
    except Exception as e:
        LOG.debug(f'Could not send tools/list_changed after scoping: {e}')

    multi = len(ids) > 1
    server_state = ServerState.from_context(ctx)
    stored = await _persist_oauth_scope(ctx, scope) or await _persist_kai_scope(ctx, scope, client, parent_token)
    persisted = stored or conversation_state(ctx) is not None
    scope_token = (
        None
        if persisted
        else scope.to_token(resolve_scope_key(server_state.config), aad=resolve_scope_binding_aad(client.bearer_token))
    )
    if stored:
        resend_instruction = (
            'The server persists this scope server-side for the rest of the conversation -- no need to resend it.'
        )
    elif persisted:
        resend_instruction = (
            'The server persists this scope server-side for this connection -- no need to resend it. A new '
            'connection or a restarted server needs a new confirmation.'
        )
    else:
        resend_instruction = (
            'The server does not remember this scope between calls -- pass "scope_token" as an argument on every '
            'subsequent tool call in this conversation.'
        )
    # Read-only is always enforced by this server (its clients refuse write operations regardless of
    # scoped_token) -- and additionally by Connection when a real read-only scoped_token exists. The
    # exchange-failure fallback above has none, so say so explicitly.
    read_only_note = (
        f' (enforced by this server only -- {unenforced_reason}, so Connection itself does not additionally '
        'restrict this session.)'
        if scope.read_only and not connection_enforces_read_only
        else ''
    )
    return ProjectScope(
        project_ids=ids,
        read_only=scope.read_only,
        scope_token=scope_token,
        llm_instruction=(
            (
                f'Session scoped to {len(ids)} projects. Read-only tools return results per project. '
                'Write operations require a project_id argument naming which scoped project to target '
                f'-- no re-scope needed to switch targets. {resend_instruction}{read_only_note}'
            )
            if multi
            else f'Session scoped to project {ids[0]}. {resend_instruction}{read_only_note}'
        ),
    )


class CreatedProject(BaseModel):
    """A project provisioned by `create_project`, and what the human has to do about it.

    Deliberately carries no token material: the access and refresh tokens the provisioning endpoint
    returns are stored in the local credential store and never enter the tool result, which would
    put them in the model's context and the conversation transcript.
    """

    project_id: int = Field(description='The id of the newly created project.')
    project_name: str = Field(description='The name of the newly created project.')
    backend: str = Field(description='The storage backend the project was created with.')
    confirm_url: str = Field(
        description=(
            'The URL the human must open to claim the project. Until they do, the project is not '
            'owned by anyone and can be reclaimed by Keboola.'
        )
    )
    backend_init_pending: bool = Field(
        description=(
            'True when the storage backend is still being initialised in the background, so the '
            'first data operations may fail for a short while.'
        )
    )
    scope_token: str | None = Field(
        default=None,
        description=(
            'Opaque handle to the session this project was created with, on servers that keep it '
            'server-side (the deployed one). Pass it as the "scope_token" argument on every later tool '
            'call in this conversation -- without it the next call has no credentials for the project. '
            'Null on a locally run server, which keeps the session in its own credential file and needs '
            'nothing resent. Carries no Keboola token: the credentials stay encrypted on the server.'
        ),
    )
    llm_instruction: str = Field(description='What to tell the user next.')


@tool_errors(
    recovery_instructions={
        # The tool stays listed on every stack -- whether a stack has agent provisioning is not
        # known at tools/list time (it would cost a Connection round-trip on every listing, and a
        # bootstrap session has no credential to make one with), and hiding it would only turn a
        # clear answer into a missing tool. So the stack's answer is delivered here instead: this
        # is not retryable, and the user has other ways to get a project.
        AgentProvisioningUnavailableError: (
            'Do not retry this tool on this stack -- the feature is switched off there, not '
            'temporarily unavailable. Tell the user that this Keboola stack cannot create a project '
            'for them, and that they can instead use a project they already have (run '
            '"keboola-mcp-server login --api-url <stack-url>", or supply a Legacy Storage token), '
            'create one in the Keboola UI, or ask their Keboola administrator to enable the '
            '"agent-provisioning" feature on the stack.'
        )
    }
)
async def create_project(
    ctx: Context,
    name: Annotated[
        str | None,
        Field(description='Name for the new project and its organization. Defaults to "Agent project".'),
    ] = None,
    backend: Annotated[
        Literal['snowflake', 'bigquery'] | None,
        Field(
            description=(
                'Storage backend for the new project. Omit to use whichever backend the stack\'s agent '
                'maintainer defaults to (Snowflake when it has both).'
            )
        ),
    ] = None,
) -> CreatedProject:
    """
    Creates a brand-new Keboola project for a session that has no Keboola credentials yet, and
    signs this session in to it.

    Use this when the user has no Keboola project to work in -- it is how a first-time user gets
    started without leaving the conversation. Whether a given caller may create a project is
    Keboola's decision, not this tool's; on a locally run server it does refuse when the session is
    already signed in, because that server keeps only one session per stack and would overwrite it.

    Not every Keboola stack offers this -- it is gated by a stack feature. On a stack without it the
    tool says so and the user has to bring their own project instead; that is a fact about the
    stack, so do not retry.

    The project starts out owned by nobody. Show the user the returned `confirm_url` and tell them
    to open it: signing in there makes the project permanently theirs. Until they do, the project is
    temporary and Keboola may reclaim it, and once they do, the session created here is revoked and
    they continue with their own login. Data tools work against the new project in the meantime --
    that is the point: the agent can build in the project before anyone signs anything.

    When the result carries a `scope_token`, resend it as the "scope_token" argument on every later
    tool call in this conversation: that is what keeps the session signed in to the new project.
    """
    storage_api_url = ctx.session.state.get(STORAGE_API_URL) or ServerState.from_context(ctx).config.storage_api_url
    if not storage_api_url:
        raise ValueError(
            'No Keboola stack URL is configured. Start the server with --api-url (or KBC_STORAGE_API_URL) '
            'pointing at the stack to create the project on.'
        )

    # Where the provisioned session can be kept decides what this tool may do, not who is asking:
    # whether a given caller is allowed to provision is the provisioning endpoint's decision, and
    # it answers it on its own (remote_agent_provisioning RFC). The server-side session store is
    # the deployed server's place to keep one; a local server has the per-user credential file.
    session_store = ServerState.from_context(ctx).session_store
    if session_store is None and deployed_sa_token_path():
        # A deployed pod serves every caller from one process, so its credential file is shared:
        # writing a provisioned session into it would hand that session to every other session on
        # the replica. With no session store configured there is nowhere safe to put it at all.
        raise ValueError(
            'This server cannot create a Keboola project: it has no session storage configured to keep '
            'the new project\'s credentials in. Report this to whoever operates it; in the meantime use a '
            'project you already have, or create one in the Keboola UI.'
        )

    if session_store is None and (KeboolaClient.STATE_KEY in ctx.session.state or load_tokens(storage_api_url)):
        # Not a permission rule -- the local credential file holds exactly one session per stack and
        # profile, so provisioning into it would overwrite the login this session is using.
        raise ValueError(
            f'This session already has Keboola credentials for {storage_api_url}, and this server keeps '
            'only one session per stack, so creating a project here would replace them. Use the projects '
            'this session can already reach (see "get_accessible_projects"), create the new project from '
            'the Keboola UI, or run this tool from a session that is not signed in.'
        )

    client_id = sanitize_client_id(ctx.session.client_params.client_info.name if ctx.session.client_params else None)
    provisioned = await provision_agent_project(
        storage_api_url, client_id=client_id, project_name=name, backend=backend
    )

    # Keeping the session is what makes the next tool call work, and where it is kept is the only
    # thing that differs between a local and a deployed server.
    scope_token: str | None = None
    if session_store is not None:
        # Deployed: the credentials go into the session store, encrypted at rest with the key this
        # deployment already uses for OAuth sessions, and only the row id travels back to the caller
        # (inside the encrypted `scope_token` every tool already accepts). The caller echoes that
        # handle like any other scope_token; `SessionStateMiddleware` resolves it, refreshes the
        # access token when it nears expiry, and revokes the row when the claim kills the session.
        _, _, session = await session_store.create(
            client_id=client_id,
            user_email=None,
            kbc_access_token=provisioned.tokens.access_token,
            kbc_refresh_token=provisioned.tokens.refresh_token,
            kbc_access_expires_at=datetime.fromtimestamp(provisioned.tokens.expires_at, tz=timezone.utc),
        )
        scope = SessionScope(
            project_ids=[provisioned.project_id],
            confirmed=True,
            provisioned_session_id=session.id,
        )
        # Bound to the caller it was minted for, so a handle obtained some other way (a leaked
        # transcript) cannot be replayed by anyone else. Which binding depends on what this caller
        # has that is *stable*: an OAuth session is identified by its session id, while its Keboola
        # access token is rotated roughly hourly underneath it and would make the handle
        # undecryptable long before the project is claimed (see `resolve_provisioned_binding_aad`).
        # A session without one -- a programmatic token, whose credential this server never rotates
        # -- binds to that credential as `set_project_scope` does. The newcomer this feature exists
        # for holds neither, and gets an unbound handle.
        oauth_session_id = ctx.session.state.get(OAUTH_SESSION_ID_KEY)
        if oauth_session_id:
            aad = resolve_provisioned_binding_aad(cast(str, oauth_session_id))
        else:
            caller_bearer = (
                KeboolaClient.from_state(ctx.session.state).bearer_token
                if KeboolaClient.STATE_KEY in ctx.session.state
                else None
            )
            aad = resolve_scope_binding_aad(caller_bearer)
        scope_token = scope.to_token(resolve_scope_key(ServerState.from_context(ctx).config), aad=aad)
        remember_scope(ctx, scope)
    else:
        # Local: the per-user credential file. `_maybe_use_stored_session` reads it on the next
        # request, `get_access_token` refreshes it before the 1h access token expires, and
        # `project_ids` makes `_read_persisted_login_scope` hand back a confirmed single-project
        # scope, so data tools are usable immediately rather than held at the ask-first gate.
        save_tokens(
            storage_api_url,
            dataclasses.replace(provisioned.tokens, project_ids=[provisioned.project_id], read_only=False),
        )
    LOG.info(f'Provisioned agent project {provisioned.project_id} on {storage_api_url}.')

    return CreatedProject(
        project_id=provisioned.project_id,
        project_name=provisioned.project_name,
        backend=provisioned.backend,
        confirm_url=provisioned.confirm_url,
        backend_init_pending=provisioned.backend_init_dispatched_async,
        scope_token=scope_token,
        llm_instruction=(
            f'Project {provisioned.project_id} ("{provisioned.project_name}", {provisioned.backend}) was '
            'created and this session is now signed in to it, so the other tools work. The project is '
            'NOT owned by anyone yet: show the user the confirm_url and ask them to open it and sign in, '
            'which makes the project theirs permanently -- otherwise Keboola may reclaim it. After they '
            'confirm, this session ends and they continue with their own login.'
            + (
                ' Resend the returned scope_token as the "scope_token" argument on every later tool call '
                'in this conversation -- it is what keeps this session signed in to the new project.'
                if scope_token
                else ''
            )
            + (
                ' The storage backend is still being set up, so the first data operations may fail for a '
                'moment; retry them.'
                if provisioned.backend_init_dispatched_async
                else ''
            )
        ),
    )
