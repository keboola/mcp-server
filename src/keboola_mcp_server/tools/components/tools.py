"""
Keboola Component Management Tools for MCP Server.

This module provides the core tools for managing Keboola components and their configurations
through the Model Context Protocol (MCP) interface. It serves as the main entry point for
component-related operations in the MCP server.

## Tool Categories

### Component/Configuration Discovery
- `get_components`: Retrieve detailed component information including schemas
- `find_component_id`: Search for components by natural language query
- `get_configs`: Get details for specific configurations or list all configurations
- `get_config_examples`: Get sample configuration examples for a component

### Configuration Management
- `create_config`: Create new root component configurations
- `update_config`: Update existing root configurations
- `add_config_row`: Add new configuration rows to existing configurations
- `update_config_row`: Update existing configuration rows

### SQL Transformations
- `create_sql_transformation`: Create new SQL transformations with code blocks
- `update_sql_transformation`: Update existing SQL transformation configurations
"""

import copy
import json
import logging
from collections.abc import Sequence
from datetime import datetime, timezone
from typing import Annotated, Any, cast

from fastmcp import Context
from fastmcp.exceptions import ToolError
from httpx import HTTPStatusError
from mcp.types import ToolAnnotations
from pydantic import Field

from keboola_mcp_server.clients.client import KeboolaClient
from keboola_mcp_server.clients.storage import ConfigurationAPIResponse, JsonDict
from keboola_mcp_server.errors import tool_errors
from keboola_mcp_server.links import ProjectLinksManager
from keboola_mcp_server.mcp import (
    KeboolaMcpServer,
    ToonCompactFunctionTool,
    is_directory_session,
    process_concurrently,
)
from keboola_mcp_server.mcp import PlainFunctionTool as FunctionTool
from keboola_mcp_server.scope import ProjectIdArg
from keboola_mcp_server.tools.components.model import (
    Component,
    ComponentSummary,
    ComponentType,
    ConfigParamUpdate,
    ConfigToolOutput,
    Configuration,
    FullConfigId,
    GetComponentsOutput,
    GetConfigsDetailOutput,
    GetConfigsListOutput,
    GetConfigsOutput,
    SimplifiedTfBlocks,
    TfParamUpdate,
    TransformationConfiguration,
    VariableDefinition,
)
from keboola_mcp_server.tools.components.utils import (
    BIGQUERY_TRANSFORMATION_ID,
    FOLDER_SUPPORTING_COMPONENT_IDS,
    SNOWFLAKE_TRANSFORMATION_ID,
    VARIABLES_COMPONENT_ID,
    _apply_vars_to_parent_cfg,
    add_ids,
    apply_configuration_folder,
    apply_configuration_variables,
    build_folder_hint,
    build_folder_preview,
    check_suitable,
    create_transformation_configuration,
    expand_component_types,
    fetch_component,
    folder_field_description,
    get_config_folders,
    get_sql_transformation_id_from_sql_dialect,
    list_configs_by_ids,
    list_configs_by_types,
    set_cfg_creation_metadata,
    set_cfg_update_metadata,
    set_configuration_folder,
    set_nested_value,
    update_params,
    update_transformation_parameters,
)
from keboola_mcp_server.tools.constants import CONFIG_DIFF_PREVIEW_TAG
from keboola_mcp_server.tools.lookup import unwrap_lookup_results
from keboola_mcp_server.tools.validation import (
    validate_processors_configuration,
    validate_root_parameters_configuration,
    validate_root_storage_configuration,
    validate_row_parameters_configuration,
    validate_row_storage_configuration,
)
from keboola_mcp_server.workspace import WorkspaceManager

LOG = logging.getLogger(__name__)

COMPONENT_TOOLS_TAG = 'components'


# ============================================================================
# TOOL REGISTRATION
# ============================================================================


def add_component_tools(mcp: KeboolaMcpServer) -> None:
    """Add tools to the MCP server."""
    # Component/Configuration discovery tools
    mcp.add_tool(
        FunctionTool.from_function(
            get_components,
            tags={COMPONENT_TOOLS_TAG},
            annotations=ToolAnnotations(
                readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False
            ),
        )
    )
    mcp.add_tool(
        ToonCompactFunctionTool.from_function(
            get_configs,
            tags={COMPONENT_TOOLS_TAG},
            annotations=ToolAnnotations(
                readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False
            ),
        )
    )
    mcp.add_tool(
        FunctionTool.from_function(
            get_config_examples,
            tags={COMPONENT_TOOLS_TAG},
            annotations=ToolAnnotations(
                readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False
            ),
        )
    )

    # Configuration management tools
    mcp.add_tool(
        FunctionTool.from_function(
            create_config,
            tags={COMPONENT_TOOLS_TAG},
            annotations=ToolAnnotations(
                readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=False
            ),
        )
    )
    mcp.add_tool(
        FunctionTool.from_function(
            update_config,
            tags={COMPONENT_TOOLS_TAG, CONFIG_DIFF_PREVIEW_TAG},
            annotations=ToolAnnotations(
                readOnlyHint=False, destructiveHint=True, idempotentHint=False, openWorldHint=False
            ),
        )
    )
    mcp.add_tool(
        FunctionTool.from_function(
            add_config_row,
            tags={COMPONENT_TOOLS_TAG},
            annotations=ToolAnnotations(
                readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=False
            ),
        )
    )
    mcp.add_tool(
        FunctionTool.from_function(
            update_config_row,
            tags={COMPONENT_TOOLS_TAG, CONFIG_DIFF_PREVIEW_TAG},
            annotations=ToolAnnotations(
                readOnlyHint=False, destructiveHint=True, idempotentHint=False, openWorldHint=False
            ),
        )
    )

    # Sync action tools
    mcp.add_tool(
        FunctionTool.from_function(
            run_sync_action,
            tags={COMPONENT_TOOLS_TAG},
            annotations=ToolAnnotations(
                readOnlyHint=False, destructiveHint=True, idempotentHint=False, openWorldHint=True
            ),
        )
    )

    # SQL transformation tools
    mcp.add_tool(
        FunctionTool.from_function(
            create_sql_transformation,
            tags={COMPONENT_TOOLS_TAG},
            annotations=ToolAnnotations(
                readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=False
            ),
        )
    )
    mcp.add_tool(
        FunctionTool.from_function(
            update_sql_transformation,
            tags={COMPONENT_TOOLS_TAG, CONFIG_DIFF_PREVIEW_TAG},
            annotations=ToolAnnotations(
                readOnlyHint=False, destructiveHint=True, idempotentHint=False, openWorldHint=False
            ),
        )
    )

    LOG.info('Component tools added to the MCP server.')


# ============================================================================
# Configuration LISTING TOOLS
# ============================================================================


@tool_errors()
async def get_configs(
    ctx: Context,
    component_types: Annotated[
        Sequence[ComponentType],
        Field(
            description=(
                'Filter by component types. Options: "application", "extractor", "transformation", "writer". '
                'Empty list [] means ALL component types will be returned. '
                'This parameter is IGNORED when configs is provided (non-empty) or component_ids is non-empty.'
            )
        ),
    ] = (),
    component_ids: Annotated[
        Sequence[str],
        Field(
            description=(
                'Filter by specific component IDs (e.g., ["keboola.ex-db-mysql", "keboola.wr-google-sheets"]). '
                'Empty list [] uses component_types filtering instead. '
                'When provided (non-empty) and configs is empty, lists summaries for these components. '
                'Ignored if configs is provided.'
            )
        ),
    ] = (),
    configs: Annotated[
        Sequence[FullConfigId],
        Field(
            description=(
                'List of specific configurations to retrieve full details for. '
                'Each dict must have "component_id" (str) and "configuration_id" (str). '
                'Example: [{"component_id": "keboola.ex-db-mysql", "configuration_id": "12345"}]. '
                'If provided (non-empty), ignores other filters and returns full details only for these configs, '
                'grouped by component. Use this for detailed retrieval.'
            )
        ),
    ] = (),
) -> GetConfigsOutput:
    """
    Retrieves component configurations in the project with optional filtering.

    Can list summaries of multiple configurations (grouped by component) or retrieve full details
    for specific configurations.

    Returns a list of components, each containing:
    - Component metadata (ID, name, type, description)
    - Configurations for that component (summaries by default, full details if requested)
    - Links to the Keboola UI

    PARAMETER BEHAVIOR:
    - If configs is provided (non-empty): Returns FULL details ONLY for those configs.
      Configs that cannot be retrieved are listed in `not_found` (missing) or `errors` (server-side, retryable);
      the call fails only if none of them can be retrieved.
    - Else if component_ids is provided (non-empty): Lists config summaries for those components.
    - Else: Lists configs based on component_types (all types if empty).

    WHEN TO USE:
    - For listing: Use component_types/component_ids.
    - For details: Use configs (can handle multiple).

    WHEN NOT TO USE:
    - Do NOT list all configs just to find a configuration by name. Use `search` with
      item_types=["configuration", "transformation"] instead.
    - Only use broad listing (empty component_types and component_ids) when you need
      a complete inventory of all configurations in the project.

    EXAMPLES:
    - List all configs (summaries): component_types=[], component_ids=[]
    - List extractors (summaries): component_types=["extractor"]
    - Get details for specific configs:
      configs=[{"component_id": "keboola.ex-db-mysql", "configuration_id": "12345"}]
    """
    client = KeboolaClient.from_state(ctx.session.state)
    links_manager = await ProjectLinksManager.from_client(client)

    # Case 1: specific configs provided - return full details for those configs
    if configs:

        async def fetch_config_detail(spec: FullConfigId) -> Configuration:
            component_id = spec.component_id
            configuration_id = spec.configuration_id

            raw_configuration = cast(
                JsonDict,
                await client.storage_client.configuration_detail(
                    component_id=component_id, configuration_id=configuration_id
                ),
            )

            api_config = ConfigurationAPIResponse.model_validate(raw_configuration | {'component_id': component_id})
            api_component = await fetch_component(client=client, component_id=component_id)
            component_summary = ComponentSummary.from_api_response(api_component)

            links = links_manager.get_configuration_links(
                component_id=component_id,
                configuration_id=configuration_id,
                configuration_name=str(raw_configuration.get('name', '')),
            )

            configuration = Configuration.from_api_response(
                api_config=api_config,
                component=component_summary,
                links=links,
            )

            # Handle transformation simplification
            if component_id in (SNOWFLAKE_TRANSFORMATION_ID, BIGQUERY_TRANSFORMATION_ID):
                original_parameters = TransformationConfiguration.Parameters.model_validate(
                    configuration.configuration_root.parameters
                )
                simplified_parameters: SimplifiedTfBlocks = await original_parameters.to_simplified_parameters()
                configuration.configuration_root.parameters = add_ids(simplified_parameters.model_dump())

            return configuration

        results = await process_concurrently(configs, fetch_config_detail)
        config_ids = [f'{spec.component_id}/{spec.configuration_id}' for spec in configs]
        lookup = unwrap_lookup_results(config_ids, results, 'get_configs', 'Failed to fetch the configurations')
        return GetConfigsDetailOutput(configs=lookup.found, **lookup.failure_fields())

    # Case 2: component_ids provided - list summaries by IDs
    if component_ids:
        components_with_configs = await list_configs_by_ids(client, component_ids, links_manager)
    # Case 3: use component_types filtering (or all types if empty)
    else:
        component_types = expand_component_types(component_types)
        components_with_configs = await list_configs_by_types(client, component_types, links_manager)

    links = [links_manager.get_used_components_link(), links_manager.get_transformations_dashboard_link()]
    return GetConfigsListOutput(components_with_configs=components_with_configs, links=links)


# ============================================================================
# COMPONENT DISCOVERY TOOLS
# ============================================================================


@tool_errors()
async def get_components(
    ctx: Context,
    component_ids: Annotated[Sequence[str], Field(description='IDs of the components')],
) -> GetComponentsOutput:
    """
    Retrieves detailed information about one or more components by their IDs.

    RETURNS FOR EACH COMPONENT:
    - Component metadata (name, type, description)
    - Documentation and usage instructions
    - Configuration JSON schema (required for creating/updating configurations)
    - Links to component dashboard in Keboola UI

    Components that cannot be retrieved are listed in `not_found` (missing) or `errors` (server-side, retryable);
    the call fails only if none of them can be retrieved.

    WHEN TO USE:
    - Before creating a new configuration: fetch the component to get its configuration schema
    - Before updating a configuration: fetch the component to understand valid configuration options
    - When user asks about component capabilities or documentation

    PREREQUISITES:
    - You must know the component_id(s). If unknown, first use `find_component_id` or `docs` tool to discover them.

    EXAMPLES:
    - User: "Create a generic extractor configuration"
      → First call `find_component_id` to get the component_id, then call this tool to get the schema
    - User: "What options does the Snowflake writer support?"
      → Call this tool with the Snowflake writer component_id to retrieve its documentation and schema
    """
    client = KeboolaClient.from_state(ctx.session.state)
    links_manager = await ProjectLinksManager.from_client(client)

    async def fetch_component_with_links(component_id: str) -> Component:
        api_component = await fetch_component(client=client, component_id=component_id)
        component = Component.from_api_response(api_component)
        component.links.append(
            links_manager.get_config_dashboard_link(component_id=component_id, component_name=component.component_name)
        )
        return component

    results = await process_concurrently(component_ids, fetch_component_with_links)
    lookup = unwrap_lookup_results(list(component_ids), results, 'get_components', 'Failed to fetch the components')
    return GetComponentsOutput(
        components=lookup.found, links=[links_manager.get_used_components_link()], **lookup.failure_fields()
    )


# ============================================================================
# CONFIGURATION MANAGEMENT TOOLS
# ============================================================================


@tool_errors()
async def create_sql_transformation(
    ctx: Context,
    name: Annotated[
        str,
        Field(
            description='A short, descriptive name summarizing the purpose of the SQL transformation.',
        ),
    ],
    description: Annotated[
        str,
        Field(
            description=(
                'The detailed description of the SQL transformation capturing the user intent, explaining the '
                'SQL query, and the expected output.'
            ),
        ),
    ],
    sql_code_blocks: Annotated[
        Sequence[SimplifiedTfBlocks.Block.Code],
        Field(
            description=(
                'The SQL query code blocks, each containing a descriptive name and an executable SQL script '
                'written in the current SQL dialect. The query will be automatically reformatted to be more readable.'
            ),
        ),
    ],
    created_table_names: Annotated[
        Sequence[str],
        Field(
            description=(
                'A list of created table names if they are generated within the SQL query statements '
                '(e.g., using `CREATE TABLE ...`).'
            ),
        ),
    ] = (),
    folder: Annotated[
        str,
        Field(description=folder_field_description('transformation', 'transformations')),
    ] = '',
    variables: Annotated[
        list[VariableDefinition] | None,
        Field(
            description=(
                'Variable definitions to attach to this transformation. '
                'Each entry specifies a name, type ("string" or "vault"), and an optional default value. '
                'On creation, both `None` (omitted) and `[]` (empty list) mean "do not attach variables" — '
                'no `keboola.variables` config is created. To remove variables from an existing transformation, '
                'use `update_sql_transformation` with `variables=[]`.'
            ),
        ),
    ] = None,
    project_id: ProjectIdArg = None,
) -> ConfigToolOutput:
    """
    Creates an SQL transformation using the specified name, SQL query following the current SQL dialect, a detailed
    description, and a list of created table names.

    CONSIDERATIONS:
    - By default, SQL transformation must create at least one table to produce a result; omit only if the user
      explicitly indicates that no table creation is needed.
    - Each SQL code block must include descriptive name that reflects its purpose and group one or more executable
      semantically related SQL statements.
    - Each SQL query statement within a code block must be executable and follow the current SQL dialect.
    - Use delimited identifiers for the current SQL dialect for all identifiers and FQN references.
    - When referring to the input tables within the SQL query, use fully qualified table names, which can be
      retrieved using appropriate tools.
    - When creating a new table within the SQL query (e.g. CREATE TABLE ...): use only the table name with
      delimited identifiers, without the fully qualified path; add the plain table name without delimiters
      to the `created_table_names` list.
    - BigQuery partitioning and clustering of an output table are not set here: after creating the transformation,
      set them in its output mapping with `update_sql_transformation` before the first run.
    - Unless otherwise specified by user, transformation name and description are generated based on the SQL query
      and user intent.
    - If there are 20 or more SQL transformations in the project, consider organizing them with a folder: existing
      folder names are surfaced in the response's change_summary — use one of them or create a new one.

    USAGE:
    - Use when you want to create a new SQL transformation.
    <!-- directory:omit -->
    - This is THE tool for creating `keboola.snowflake-transformation` and `keboola.google-bigquery-transformation`
      components (do NOT use `create_config` for these); the transformation ID is derived automatically from the
      workspace SQL dialect.
    - Snowflake/BigQuery only. For Python, R, or DuckDB transformations, use `create_config` with the appropriate
      `component_id` instead — this tool cannot create them.
    <!-- /directory:omit -->
    <!-- directory:only -->
    - This is THE tool for creating `keboola.snowflake-transformation` and `keboola.google-bigquery-transformation`
      components; the transformation ID is derived automatically from the workspace SQL dialect.
    - Snowflake/BigQuery only: this tool cannot create Python, R, or DuckDB transformations.
    <!-- /directory:only -->

    EXAMPLES:
    - user_input: `Can you create a new transformation out of this sql query?`
        - set the sql_code_blocks to the query, and set other parameters accordingly.
        - returns the created SQL transformation configuration if successful.
    - user_input: `Generate me an SQL transformation which [USER INTENT]`
        - set the sql_code_blocks to the query based on the [USER INTENT], and set other parameters accordingly.
        - returns the created SQL transformation configuration if successful.
    """

    # Get the SQL dialect to use the correct transformation ID (Snowflake or BigQuery). This is
    # project-level identity (which component the transformation runs under), not the session's
    # query target -- must not follow a `workspace_id` pin, same as `get_data_app_workspace_id()`.
    # This can raise an exception if workspace is not set or different backend than BigQuery or Snowflake is used
    sql_dialect = await WorkspaceManager.from_state(ctx.session.state).get_data_app_sql_dialect()
    component_id = get_sql_transformation_id_from_sql_dialect(sql_dialect)
    LOG.info(f'Creating transformation. SQL dialect: {sql_dialect}, using transformation ID: {component_id}')

    # Process the data to be stored in the transformation configuration - parameters(sql statements)
    # and storage (input and output tables)
    transformation_configuration_payload = await create_transformation_configuration(
        codes=sql_code_blocks, transformation_name=name, output_tables=created_table_names, sql_dialect=sql_dialect
    )

    client = KeboolaClient.from_state(ctx.session.state)
    links_manager = await ProjectLinksManager.from_client(client)

    LOG.info(f'Creating new transformation configuration: {name} for component: {component_id}.')

    new_raw_transformation_configuration = await client.storage_client.configuration_create(
        component_id=component_id,
        name=name,
        description=description,
        configuration=transformation_configuration_payload.model_dump(by_alias=True),
    )

    configuration_id = str(new_raw_transformation_configuration['id'])

    await set_cfg_creation_metadata(
        client=client,
        component_id=component_id,
        configuration_id=configuration_id,
    )

    folder = folder.strip()
    change_summary = None
    if folder:
        try:
            change_summary = await set_configuration_folder(client, component_id, configuration_id, folder)
        except Exception:
            LOG.warning(
                'Unable to set folder for component "%s", configuration "%s".',
                component_id,
                configuration_id,
            )
    else:
        try:
            total, existing_folders = await get_config_folders(client, component_id)
            change_summary = build_folder_hint(
                total, existing_folders, 'SQL transformations', 'update_sql_transformation'
            )
        except Exception:
            LOG.warning(
                'Unable to fetch transformation folders for component "%s" when creating configuration "%s".',
                component_id,
                configuration_id,
            )
            change_summary = None

    LOG.info(f'Created new transformation "{component_id}" with configuration id "{configuration_id}".')

    vars_result = None
    if variables:
        vars_result = await apply_configuration_variables(client, component_id, configuration_id, variables)
        if vars_result is not None:
            await set_cfg_update_metadata(client, component_id, configuration_id, vars_result['version'])

    links = links_manager.get_transformation_links(
        transformation_type=component_id,
        transformation_id=configuration_id,
        transformation_name=name,
    )

    return ConfigToolOutput(
        component_id=component_id,
        configuration_id=configuration_id,
        description=description,
        timestamp=datetime.now(timezone.utc),
        success=True,
        links=links,
        version=(vars_result or new_raw_transformation_configuration)['version'],
        change_summary=change_summary,
    )


@tool_errors()
async def update_sql_transformation(
    ctx: Context,
    change_description: Annotated[
        str,
        Field(
            description=(
                'A clear, human-readable summary of what changed in this transformation update. '
                'Be specific: e.g., "Added JOIN with customers table", "Updated WHERE clause to filter active records".'
            ),
        ),
    ],
    configuration_id: Annotated[str, Field(description='The ID of the transformation configuration to update.')],
    name: Annotated[
        str,
        Field(
            description=(
                'New name for the transformation. Only provide if changing the name. '
                'Name should be short (typically under 50 characters) and descriptive.'
            )
        ),
    ] = '',
    description: Annotated[
        str,
        Field(
            description=(
                'New detailed description for the transformation. Only provide if changing the description. '
                'Should explain what the transformation does, data sources, and business logic. '
                'Leave empty to preserve the original description.'
            ),
        ),
    ] = '',
    parameter_updates: Annotated[
        list[TfParamUpdate] | None,
        Field(
            description=(
                'List of operations to apply to the transformation structure (blocks, codes, SQL scripts). '
                'Each operation modifies specific elements using block_id and code_id identifiers. '
                'Only provide if updating SQL code or block structure - do not use for description or storage changes. '
                '\n\n'
                'IMPORTANT: Use get_configs first to retrieve the current transformation structure and identify '
                'the block_id and code_id values needed for your operations. IDs are automatically assigned.\n'
                '\n'
                'Available operations:\n'
                '1. add_block: Add a new block to the transformation\n'
                '   - Fields: op="add_block", block={name, codes}, position="start"|"end"\n'
                '2. remove_block: Remove an existing block\n'
                '   - Fields: op="remove_block", block_id (e.g., "b0")\n'
                '3. rename_block: Rename an existing block\n'
                '   - Fields: op="rename_block", block_id (e.g., "b0"), block_name\n'
                '4. add_code: Add a new code block to an existing block\n'
                '   - Fields: op="add_code", block_id (e.g., "b0"), code={name, script}, position="start"|"end"\n'
                '5. remove_code: Remove an existing code block\n'
                '   - Fields: op="remove_code", block_id (e.g., "b0"), code_id (e.g., "b0.c0")\n'
                '6. rename_code: Rename an existing code block\n'
                '   - Fields: op="rename_code", block_id (e.g., "b0"), code_id (e.g., "b0.c0"), code_name\n'
                '7. set_code: Replace the entire SQL script of a code block\n'
                '   - Fields: op="set_code", block_id (e.g., "b0"), code_id (e.g., "b0.c0"), script\n'
                '8. add_script: Append or prepend SQL to a code block\n'
                '   - Fields: op="add_script", block_id (e.g., "b0"), code_id (e.g., "b0.c0"), script,'
                '     position="start"|"end"\n'
                '9. str_replace: Replace substring in SQL scripts\n'
                '   - Fields: op="str_replace", search_for, replace_with, block_id (optional), code_id (optional)\n'
                '   - If block_id omitted: replaces in all blocks\n'
                '   - If code_id omitted: replaces in all codes of the specified block\n'
            ),
        ),
    ] = None,
    storage: Annotated[
        dict[str, Any] | None,
        Field(
            description=(
                'Complete storage configuration for transformation input/output table mappings. '
                'Only provide if updating storage mappings - this replaces the ENTIRE storage configuration. '
                '\n\n'
                'When to use:\n'
                '- Adding/removing input tables for the transformation\n'
                '- Modifying output table mappings and destinations\n'
                '- Changing table aliases used in SQL\n'
                '\n'
                'Important:\n'
                '- Must conform to transformation storage schema (input/output tables)\n'
                '- Replaces ALL existing storage config - include all mappings you want to keep\n'
                '- Use get_configs first to see current storage configuration\n'
                '- Leave unfilled to preserve existing storage configuration\n'
                '\n'
                'BigQuery partitioning and clustering:\n'
                '- The Storage table gets its layout from the output mapping, not from PARTITION BY / CLUSTER BY in the SQL\n'
                '- An output table accepts "time_partitioning": {"type": "DAY", "field": "<date column>"} or '
                '"range_partitioning", and "clustering": {"fields": ["<column>"]} (1 to 4 columns)\n'
                '- Set them before the first run: they apply only when output mapping creates the table'
            )
        ),
    ] = None,
    folder: Annotated[
        str | None,
        Field(description=folder_field_description('transformation', 'transformations')),
    ] = None,
    variables: Annotated[
        list[VariableDefinition] | None,
        Field(
            description=(
                'Variable definitions for this transformation. '
                'Provide a non-empty list to create or replace all variable definitions. '
                'Provide an empty list ([]) to remove all variables. '
                'Omit (None) to leave existing variables unchanged.'
            ),
        ),
    ] = None,
    project_id: ProjectIdArg = None,
) -> ConfigToolOutput:
    """
    Updates an existing SQL transformation configuration by modifying its SQL code, storage mappings,
    name or description.

    This tool allows PARTIAL parameter updates for transformation SQL blocks and code - you only need to provide
    the operations you want to perform. All other fields will remain unchanged.
    Use this for modifying SQL transformations created with create_sql_transformation.

    WHEN TO USE:
    <!-- directory:omit -->
    - SQL transformations only (Snowflake/BigQuery); use update_config for Python/R/DuckDB transformations
    <!-- /directory:omit -->
    <!-- directory:only -->
    - SQL transformations only (Snowflake/BigQuery); it cannot update Python/R/DuckDB transformations
    <!-- /directory:only -->
    - Modifying SQL queries in transformation (add/edit/remove SQL statements)
    - Updating transformation block or code block names
    - Changing input/output table mappings for the transformation
    - Updating the transformation name or description
    - Any combination of the above

    PREREQUISITES:
    - Transformation must already exist (use create_sql_transformation for new transformations)
    - You must know the configuration_id of the transformation
    - SQL dialect is determined automatically from the workspace
    - CRITICAL: Use get_configs first to see the current transformation structure and get block_id/code_id values

    TRANSFORMATION STRUCTURE:
    A transformation has this hierarchy:
      transformation
      └─ blocks[] - List of transformation blocks (each has a unique block_id)
         └─ block.name - Descriptive name for the block
         └─ block.codes[] - List of code blocks within the block (each has a unique code_id)
            └─ code.name - Descriptive name for the code block
            └─ code.script - SQL script (string with SQL statements)

    Example structure from get_configs:
    {
      "blocks": [
        {
          "id": "b0",  ← block_id needed for operations (format: b{index})
          "name": "Data Preparation",
          "codes": [
            {
              "id": "b0.c0",  ← code_id needed for operations (format: b{block_index}.c{code_index})
              "name": "Load customers",
              "script": "SELECT * FROM customers WHERE status = 'active';"
            }
          ]
        }
      ]
    }

    PARAMETER UPDATE OPERATIONS:
    All operations use block_id and code_id to identify elements (get these from get_configs first).

    ID Format:
    - block_id: "b0", "b1", "b2", etc. (format: b{index})
    - code_id: "b0.c0", "b0.c1", "b1.c0", etc. (format: b{block_index}.c{code_index})

    1. BLOCK OPERATIONS:
       - add_block: Create a new block in the transformation
         {"op": "add_block", "block": {"name": "New Block", "codes": []}, "position": "end"}

       - remove_block: Delete an entire block
         {"op": "remove_block", "block_id": "b0"}

       - rename_block: Change a block's name
         {"op": "rename_block", "block_id": "b2", "block_name": "Updated Name"}

    2. CODE BLOCK OPERATIONS:
       - add_code: Create a new code block within an existing block
         {"op": "add_code", "block_id": "b1", "code": {"name": "New Code", "script": "SELECT 1;"}, "position": "end"}

       - remove_code: Delete a code block
         {"op": "remove_code", "block_id": "b0", "code_id": "b0.c0"}

       - rename_code: Change a code block's name
         {"op": "rename_code", "block_id": "b1", "code_id": "b1.c2", "code_name": "Updated Name"}

    3. SQL SCRIPT OPERATIONS:
       - set_code: Replace the entire SQL script (overwrites existing)
         {"op": "set_code", "block_id": "b0", "code_id": "b0.c0", "script": "SELECT * FROM new_table;"}

       - add_script: Append or prepend SQL to existing script (preserves existing)
         {"op": "add_script", "block_id": "b2", "code_id": "b2.c1", "script": "WHERE date > '2024-01-01'",
          "position": "end"}

       - str_replace: Find and replace text in SQL scripts
         {"op": "str_replace", "search_for": "old_table", "replace_with": "new_table", "block_id": "b0",'
          "code_id": "b0.c0"}
         - Omit code_id to replace in all codes of a block
         - Omit both block_id and code_id to replace everywhere

    IMPORTANT CONSIDERATIONS:
    - Parameter updates are PARTIAL - only the operations you specify are applied
    - All other parts of the transformation remain unchanged
    - Each SQL script must be executable and follow the current SQL dialect:
      - Use delimited identifiers for the current SQL dialect.
      - Never mix delimiter styles within a single query.
    - Storage configuration is COMPLETE REPLACEMENT - include ALL mappings you want to keep
    - Leave updated_description empty to preserve the original description
    - SCHEMA CHANGES: Destructive schema changes (removing columns, changing types, renaming columns) require
      manually deleting the output table before running the updated transformation to avoid schema mismatch errors.
      Non-destructive changes (adding columns) typically do not require table deletion.
    - BIGQUERY PARTITIONING AND CLUSTERING: an output table accepts `time_partitioning`, `range_partitioning` and
      `clustering` (see Example 5). PARTITION BY / CLUSTER BY in the SQL only shape the workspace table; the Storage
      table gets its layout from these keys. They apply when output mapping creates the table, so set them before
      the first run; an existing table keeps its layout and its partitioning cannot be changed in place.
    <!-- directory:omit -->
    - To change the clustering of an existing BigQuery table use `update_table_clustering`.
    <!-- /directory:omit -->

    WORKFLOW:
    1. Call get_configs to retrieve current transformation structure and identify block_id/code_id values
    2. Identify what needs to change (SQL code, storage, description)
    3. For SQL changes: Prepare parameter_updates list with targeted operations
    4. For storage changes: Build complete storage configuration (include all mappings)
    5. Call update_sql_transformation with change_description and only the fields to change

    EXAMPLE WORKFLOWS:

    Example 1 - Update SQL script in existing code block:
    Step 1: Get current config
      result = get_configs(component_id="keboola.snowflake-transformation", configuration_id="12345")
      # Note the block_id (e.g., "b0") and code_id (e.g., "b0.c1") from result

    Step 2: Update the SQL
      update_sql_transformation(
        configuration_id="12345",
        change_description="Updated WHERE clause to filter active customers only",
        parameter_updates=[
          {
            "op": "set_code",
            "block_id": "b0",      # from step 1
            "code_id": "b0.c0",    # from step 1
            "script": "SELECT * FROM customers WHERE status = 'active' AND region = 'US';"
          }
        ]
      )

    Example 2 - Append a new code block to the second block of an existing transformation:
      update_sql_transformation(
        configuration_id="12345",
        change_description="Added aggregation step",
        parameter_updates=[
          {
            "op": "add_code",
            "block_id": "b1",  # second block
            "code": {
              "name": "Aggregate Sales",
              "script": "SELECT customer_id, SUM(amount) as total FROM orders GROUP BY customer_id;"
            },
            "position": "end"
          }
        ]
      )

    Example 3 - Replace table name across all SQL scripts:
      update_sql_transformation(
        configuration_id="12345",
        change_description="Renamed source table from old_customers to customers",
        parameter_updates=[
          {
            "op": "str_replace",
            "search_for": "old_customers",
            "replace_with": "customers"
            # No block_id or code_id = applies to all scripts
          }
        ]
      )

    Example 4 - Update storage mappings:
      update_sql_transformation(
        configuration_id="12345",
        change_description="Added new input table",
        storage={
          "input": {
            "tables": [
              {
                "source": "in.c-main.customers",
                "destination": "customers"
              },
              {
                "source": "in.c-main.orders",
                "destination": "orders"
              }
            ]
          },
          "output": {
            "tables": [
              {
                "source": "result",
                "destination": "out.c-main.customer_summary"
              }
            ]
          }
        }
      )

    Example 5 - Partition and cluster a BigQuery output table (storage is a COMPLETE REPLACEMENT: keep every
    existing input and output mapping unchanged and only add the layout keys to the output table):
      update_sql_transformation(
        configuration_id="12345",
        change_description="Partitioned the output by day and clustered it by deal",
        storage={
          "input": {
            "tables": [
              {
                "source": "in.c-main.orders",
                "destination": "orders"
              }
            ]
          },
          "output": {
            "tables": [
              {
                "source": "sales_daily",
                "destination": "out.c-main.sales_daily",
                "time_partitioning": {"type": "DAY", "field": "report_date"},
                "clustering": {"fields": ["deal_id"]}
              }
            ]
          }
        }
      )
    """
    client = KeboolaClient.from_state(ctx.session.state)
    workspace_manager = WorkspaceManager.from_state(ctx.session.state)
    # Project-level identity (which component the transformation runs under) -- must not follow a
    # `workspace_id` pin, same as `get_data_app_workspace_id()`.
    sql_dialect = await workspace_manager.get_data_app_sql_dialect()
    sql_transformation_id = get_sql_transformation_id_from_sql_dialect(sql_dialect)

    links_manager = await ProjectLinksManager.from_client(client)

    LOG.info(
        f'Updating transformation: {sql_transformation_id} with config ID: {configuration_id}. '
        f'SQL dialect: {sql_dialect}'
    )

    _, updated_configuration, msg, *_ = await update_sql_transformation_internal(
        client=client,
        workspace_manager=workspace_manager,
        change_description=change_description,
        configuration_id=configuration_id,
        name=name,
        description=description,
        parameter_updates=parameter_updates,
        storage=storage,
    )

    vars_config_id_to_delete: str | None = None
    if variables is not None:
        _, vars_config_id_to_delete = await _apply_vars_to_parent_cfg(
            client, sql_transformation_id, configuration_id, variables, updated_configuration
        )

    updated_raw_configuration = await client.storage_client.configuration_update(
        component_id=sql_transformation_id,
        configuration_id=configuration_id,
        configuration=updated_configuration,
        change_description=change_description,
        updated_name=name,
        updated_description=description,
    )

    if vars_config_id_to_delete:
        await client.storage_client.configuration_delete(
            component_id=VARIABLES_COMPONENT_ID,
            configuration_id=vars_config_id_to_delete,
            skip_trash=True,
        )

    folder_hint = None
    if folder is None:
        try:
            total, existing_folders = await get_config_folders(client, sql_transformation_id)
            folder_hint = build_folder_hint(total, existing_folders, 'SQL transformations', 'update_sql_transformation')
        except Exception:
            LOG.warning(
                'Unable to fetch transformation folders for component "%s" when updating configuration "%s".',
                sql_transformation_id,
                configuration_id,
            )
    else:
        try:
            folder_hint = await set_configuration_folder(client, sql_transformation_id, configuration_id, folder)
        except Exception as exc:
            LOG.warning(
                'Unable to set folder for component "%s", configuration "%s".',
                sql_transformation_id,
                configuration_id,
                exc_info=exc,
            )

    await set_cfg_update_metadata(
        client=client,
        component_id=sql_transformation_id,
        configuration_id=configuration_id,
        configuration_version=updated_raw_configuration.get('version'),
    )

    change_summary = ' '.join(filter(None, [msg, folder_hint])) or None

    links = links_manager.get_transformation_links(
        transformation_type=sql_transformation_id,
        transformation_id=configuration_id,
        transformation_name=updated_raw_configuration.get('name') or '',
    )

    LOG.info(
        f'Updated transformation configuration: {updated_raw_configuration["id"]} for '
        f'component: {sql_transformation_id}.'
    )

    return ConfigToolOutput(
        component_id=sql_transformation_id,
        configuration_id=configuration_id,
        description=updated_raw_configuration.get('description') or '',
        timestamp=datetime.now(timezone.utc),
        success=True,
        links=links,
        version=updated_raw_configuration['version'],
        change_summary=change_summary,
    )


# This function must use exactly the same parameters as update_sql_transformation() function.
# Except for the `ctx` and `client` parameters.
async def update_sql_transformation_internal(
    *,
    client: KeboolaClient,
    workspace_manager: WorkspaceManager,
    configuration_id: str,
    change_description: str,
    name: str = '',
    description: str = '',
    parameter_updates: list[TfParamUpdate] | None = None,
    storage: dict[str, Any] | None = None,
    folder: str | None = None,
) -> tuple[JsonDict, JsonDict, str, dict | None]:
    # Project-level identity (which component the transformation runs under) -- must not follow a
    # `workspace_id` pin, same as `get_data_app_workspace_id()`.
    sql_dialect = await workspace_manager.get_data_app_sql_dialect()
    sql_transformation_id = get_sql_transformation_id_from_sql_dialect(sql_dialect)
    try:
        config_details = await client.storage_client.configuration_detail(
            component_id=sql_transformation_id, configuration_id=configuration_id
        )
    except HTTPStatusError as e:
        if e.response.status_code == 404:
            not_found = (
                f"Configuration '{configuration_id}' was not found under SQL transformation component "
                f"'{sql_transformation_id}'."
            )
            if is_directory_session():
                # The Keboola plugin has no `update_config` (`mcp.DIRECTORY_TOOLS`).
                raise ToolError(
                    f'{not_found} Python, R, or DuckDB transformations cannot be updated in the Keboola plugin.'
                ) from e
            raise ToolError(
                f"{not_found} If this is a Python, R, or DuckDB transformation, use 'update_config' "
                f"with component_id 'keboola.python-transformation-v2', 'keboola.r-transformation-v2', or "
                f"'keboola.duckdb-transformation' instead of 'update_sql_transformation'."
            ) from e
        raise
    api_component = await fetch_component(client=client, component_id=sql_transformation_id)
    transformation = Component.from_api_response(api_component)

    updated_configuration = cast(JsonDict, config_details.get('configuration', {}))
    updated_configuration = copy.deepcopy(updated_configuration)

    msg: str = ''

    if parameter_updates:
        current_param_dict = updated_configuration.get('parameters', {})
        current_raw_parameters = TransformationConfiguration.Parameters.model_validate(current_param_dict)
        simplified_parameters = await current_raw_parameters.to_simplified_parameters()

        updated_params, msg = update_transformation_parameters(
            parameters=simplified_parameters,
            updates=parameter_updates,
            sql_dialect=sql_dialect,
        )
        updated_raw_parameters = await updated_params.to_raw_parameters()

        parameters_cfg = validate_root_parameters_configuration(
            component=transformation,
            parameters=updated_raw_parameters.model_dump(exclude_none=True),
            initial_message='Applying the "parameter_updates" resulted in an invalid configuration.',
            configuration_id=configuration_id,
        )
        updated_configuration['parameters'] = parameters_cfg

    if storage is not None:
        storage_cfg = validate_root_storage_configuration(
            component=transformation,
            storage=storage,
            initial_message='The "storage" field is not valid.',
            configuration_id=configuration_id,
        )
        updated_configuration['storage'] = storage_cfg

    folder_preview = build_folder_preview(config_details, folder)

    return config_details, updated_configuration, msg, folder_preview


@tool_errors()
async def create_config(
    ctx: Context,
    name: Annotated[
        str,
        Field(
            description='A short, descriptive name summarizing the purpose of the component configuration.',
        ),
    ],
    description: Annotated[
        str,
        Field(
            description=(
                'The detailed description of the component configuration explaining its purpose and functionality.'
            ),
        ),
    ],
    component_id: Annotated[str, Field(description='The ID of the component for which to create the configuration.')],
    parameters: Annotated[
        dict[str, Any],
        Field(description='The component configuration parameters, adhering to the configuration_schema'),
    ],
    storage: Annotated[
        dict[str, Any] | None,
        Field(
            description=(
                'The table and/or file input / output mapping of the component configuration. '
                'It is present only for components that have tables or file input mapping defined'
            ),
        ),
    ] = None,
    processors_before: Annotated[
        list[dict[str, Any]] | None,
        Field(description='The list of processors that will run before the configured component runs.'),
    ] = None,
    processors_after: Annotated[
        list[dict[str, Any]] | None,
        Field(description='The list of processors that will run after the configured component runs.'),
    ] = None,
    variables: Annotated[
        list[VariableDefinition] | None,
        Field(
            description=(
                'Variable definitions to attach to this configuration. '
                'Each entry specifies a name, type ("string" or "vault"), and an optional default value. '
                'On creation, both `None` (omitted) and `[]` (empty list) mean "do not attach variables" — '
                'no `keboola.variables` config is created. To remove variables from an existing configuration, '
                'use `update_config` with `variables=[]`.'
            ),
        ),
    ] = None,
    runtime: Annotated[
        dict[str, Any] | None,
        Field(
            description=(
                'Runtime settings such as "parallelism" (parallel row processing) and backend configuration. '
                'Only provide if the component supports it.'
            ),
        ),
    ] = None,
    project_id: ProjectIdArg = None,
) -> ConfigToolOutput:
    """
    Creates a root component configuration using the specified name, component ID, configuration JSON, and description.
    Not for SQL transformations (`keboola.snowflake-transformation` / `keboola.google-bigquery-transformation`),
    data apps (`keboola.data-apps`) or flows — use the dedicated tools (see WHEN NOT TO USE). This IS the tool for
    Python (`keboola.python-transformation-v2`), R (`keboola.r-transformation-v2`) and DuckDB
    (`keboola.duckdb-transformation`) transformations.

    BEFORE CALLING - REQUIRED STEPS:
    1. Call `get_components([component_id])` to retrieve the component's `configuration_schema`.
    2. Read `configuration_schema.required` to find ALL mandatory top-level fields.
    3. Call `get_config_examples(component_id)` to see real-world parameter examples.
    4. Populate `parameters` with every required field before calling this tool.
    Skipping these steps will cause a schema validation error.

    USAGE:
    - Use when you want to create a new root configuration for a specific component.

    WHEN NOT TO USE:
    - `keboola.orchestrator` / `keboola.flow` → use `create_flow` / `create_conditional_flow`
    <!-- directory:omit -->
    - `keboola.data-apps` → use `modify_python_js_data_app` / `modify_streamlit_data_app` / `deploy_data_app`
    <!-- /directory:omit -->
    <!-- directory:only -->
    - `keboola.data-apps` → use `modify_streamlit_data_app` / `deploy_data_app`
    <!-- /directory:only -->
    - `keboola.snowflake-transformation` / `keboola.google-bigquery-transformation` → use `create_sql_transformation`

    EXAMPLES:
    - user_input: `Create a new configuration for component X with these settings`
        - set the component_id and configuration parameters accordingly
        - returns the created component configuration if successful.
    """
    check_suitable('create_config', component_id)

    client = KeboolaClient.from_state(ctx.session.state)
    links_manager = await ProjectLinksManager.from_client(client)

    LOG.info(f'Creating new configuration: {name} for component: {component_id}.')

    api_component = await fetch_component(client=client, component_id=component_id)
    component = Component.from_api_response(api_component)

    storage_cfg = validate_root_storage_configuration(
        component=component,
        storage=storage,
        initial_message='The "storage" field is not valid.',
    )
    parameters = validate_root_parameters_configuration(
        component=component,
        parameters=parameters,
        initial_message='The "parameters" field is not valid.',
    )

    configuration_payload = {'storage': storage_cfg, 'parameters': parameters}

    if processors_before:
        processors_before = await validate_processors_configuration(
            client=client,
            processors=processors_before,
            initial_message='The "processors_before" field is not valid.',
        )
        set_nested_value(configuration_payload, 'processors.before', processors_before)

    if processors_after:
        processors_after = await validate_processors_configuration(
            client=client,
            processors=processors_after,
            initial_message='The "processors_after" field is not valid.',
        )
        set_nested_value(configuration_payload, 'processors.after', processors_after)

    if runtime:
        configuration_payload['runtime'] = runtime

    new_raw_configuration = cast(
        dict[str, Any],
        await client.storage_client.configuration_create(
            component_id=component_id,
            name=name,
            description=description,
            configuration=configuration_payload,
        ),
    )

    configuration_id = new_raw_configuration['id']

    LOG.info(f'Created new configuration for component "{component_id}" with configuration id "{configuration_id}".')

    await set_cfg_creation_metadata(client, component_id, configuration_id)

    vars_result = None
    if variables:
        vars_result = await apply_configuration_variables(client, component_id, configuration_id, variables)
        if vars_result is not None:
            await set_cfg_update_metadata(client, component_id, configuration_id, vars_result['version'])

    links = links_manager.get_configuration_links(
        component_id=component_id, configuration_id=configuration_id, configuration_name=name
    )

    return ConfigToolOutput(
        component_id=component_id,
        configuration_id=configuration_id,
        description=description,
        version=(vars_result or new_raw_configuration)['version'],
        timestamp=datetime.now(timezone.utc),
        success=True,
        links=links,
    )


@tool_errors()
async def add_config_row(
    ctx: Context,
    name: Annotated[
        str,
        Field(
            description='A short, descriptive name summarizing the purpose of the component configuration.',
        ),
    ],
    description: Annotated[
        str,
        Field(
            description=(
                'The detailed description of the component configuration explaining its purpose and functionality.'
            ),
        ),
    ],
    component_id: Annotated[str, Field(description='The ID of the component for which to create the configuration.')],
    configuration_id: Annotated[
        str,
        Field(
            description='The ID of the configuration for which to create the configuration row.',
        ),
    ],
    parameters: Annotated[
        dict[str, Any],
        Field(description='The component row configuration parameters, adhering to the configuration_row_schema'),
    ],
    storage: Annotated[
        dict[str, Any] | None,
        Field(
            description=(
                'The table and/or file input / output mapping of the component configuration. '
                'It is present only for components that have tables or file input mapping defined'
            ),
        ),
    ] = None,
    processors_before: Annotated[
        list[dict[str, Any]] | None,
        Field(description='The list of processors that will run before the configured component row runs.'),
    ] = None,
    processors_after: Annotated[
        list[dict[str, Any]] | None,
        Field(description='The list of processors that will run after the configured component row runs.'),
    ] = None,
    project_id: ProjectIdArg = None,
) -> ConfigToolOutput:
    """
    Creates a component configuration row in the specified configuration_id, using the specified name,
    component ID, configuration JSON, and description.

    BEFORE CALLING - REQUIRED STEPS:
    1. Call `get_components([component_id])` to retrieve the component's `configuration_row_schema`.
    2. Read `configuration_row_schema.required` to find ALL mandatory top-level fields.
    3. Call `get_config_examples(component_id)` to see real-world row parameter examples.
    4. Populate `parameters` with every required field before calling this tool.
    Skipping these steps will cause a schema validation error.

    USAGE:
    - Use when you want to create a new row configuration for a specific component configuration.

    WHEN NOT TO USE:
    - `keboola.orchestrator` / `keboola.flow` → use `create_flow` / `create_conditional_flow`
    <!-- directory:omit -->
    - `keboola.data-apps` → use `modify_python_js_data_app` / `modify_streamlit_data_app` / `deploy_data_app`
    <!-- /directory:omit -->
    <!-- directory:only -->
    - `keboola.data-apps` → use `modify_streamlit_data_app` / `deploy_data_app`
    <!-- /directory:only -->
    - `keboola.snowflake-transformation` / `keboola.google-bigquery-transformation` → use `create_sql_transformation`

    EXAMPLES:
    - user_input: `Create a new configuration row for component X with these settings`
        - set the component_id, configuration_id and configuration parameters accordingly
        - returns the created component configuration if successful.
    """
    check_suitable('add_config_row', component_id)

    client = KeboolaClient.from_state(ctx.session.state)
    links_manager = await ProjectLinksManager.from_client(client)

    LOG.info(
        f'Creating new configuration row: {name} for component: {component_id} and configuration {configuration_id}.'
    )

    api_component = await fetch_component(client=client, component_id=component_id)
    component = Component.from_api_response(api_component)

    storage_cfg = validate_row_storage_configuration(
        component=component,
        storage=storage,
        initial_message='The "storage" field is not valid.',
        configuration_id=configuration_id,
    )
    parameters = validate_row_parameters_configuration(
        component=component,
        parameters=parameters,
        initial_message='The "parameters" field is not valid.',
        configuration_id=configuration_id,
    )

    configuration_payload = {'storage': storage_cfg, 'parameters': parameters}

    if processors_before:
        processors_before = await validate_processors_configuration(
            client=client,
            processors=processors_before,
            initial_message='The "processors_before" field is not valid.',
        )
        set_nested_value(configuration_payload, 'processors.before', processors_before)

    if processors_after:
        processors_after = await validate_processors_configuration(
            client=client,
            processors=processors_after,
            initial_message='The "processors_after" field is not valid.',
        )
        set_nested_value(configuration_payload, 'processors.after', processors_after)

    new_raw_configuration = cast(
        dict[str, Any],
        await client.storage_client.configuration_row_create(
            component_id=component_id,
            config_id=configuration_id,
            name=name,
            description=description,
            configuration=configuration_payload,
        ),
    )

    LOG.info(f'Created new configuration for component "{component_id}" with configuration id "{configuration_id}".')

    await set_cfg_update_metadata(
        client=client,
        component_id=component_id,
        configuration_id=configuration_id,
        configuration_version=new_raw_configuration['version'],
    )

    links = links_manager.get_configuration_links(
        component_id=component_id,
        configuration_id=configuration_id,
        configuration_name=name,
    )

    return ConfigToolOutput(
        component_id=component_id,
        configuration_id=configuration_id,
        description=description,
        version=new_raw_configuration['version'],
        timestamp=datetime.now(timezone.utc),
        success=True,
        links=links,
    )


@tool_errors()
async def update_config(
    ctx: Context,
    change_description: Annotated[
        str,
        Field(
            description=(
                'A clear, human-readable summary of what changed in this update. '
                'Be specific: e.g., "Updated API key", "Added customers table to input mapping".'
            ),
        ),
    ],
    component_id: Annotated[str, Field(description='The ID of the component the configuration belongs to.')],
    configuration_id: Annotated[str, Field(description='The ID of the configuration to update.')],
    name: Annotated[
        str,
        Field(
            description=(
                'New name for the configuration. Only provide if changing the name. '
                'Name should be short (typically under 50 characters) and descriptive.'
            )
        ),
    ] = '',
    description: Annotated[
        str,
        Field(
            description=(
                'New detailed description for the configuration. Only provide if changing the description. '
                'Should explain the purpose, data sources, and behavior of this configuration. '
                'Leave empty to preserve the original description.'
            ),
        ),
    ] = '',
    parameter_updates: Annotated[
        list[ConfigParamUpdate] | None,
        Field(
            description=(
                'List of granular parameter update operations to apply. '
                'Each operation (set, str_replace, remove, list_append) modifies a specific '
                'value using JSONPath notation. Only provide if updating parameters -'
                ' do not use for changing description, storage or processors. '
                'Paths are relative to the `parameters` object, not the configuration root '
                '(e.g. use `tables`, not `parameters.tables`). '
                'Prefer simple JSONPaths (e.g., "array_param[1]", "object_param.key") '
                'and make the smallest possible updates - only change what needs changing. '
                'In case you need to replace the whole parameters section, you can use the `set` operation '
                'with `$` as path.'
            ),
        ),
    ] = None,
    storage: Annotated[
        dict[str, Any] | None,
        Field(
            description=(
                'Complete storage configuration containing input/output table and file mappings. '
                'Only provide if updating storage mappings - this replaces the ENTIRE storage configuration. '
                '\n\n'
                'When to use:\n'
                '- Adding/removing input or output tables\n'
                '- Modifying table/file mappings\n'
                '- Updating table destinations or sources\n'
                '\n'
                'Important:\n'
                '- Not applicable for row-based components (they use row-level storage)\n'
                '- Must conform to the Keboola storage schema\n'
                '- Replaces ALL existing storage config - include all mappings you want to keep\n'
                '- Use get_configs first to see current storage configuration\n'
                '- Leave unfilled to preserve existing storage configuration'
            )
        ),
    ] = None,
    processors_before: Annotated[
        list[dict[str, Any]] | None,
        Field(description='The list of processors that will run before the configured component row runs.'),
    ] = None,
    processors_after: Annotated[
        list[dict[str, Any]] | None,
        Field(description='The list of processors that will run after the configured component row runs.'),
    ] = None,
    folder: Annotated[
        str | None,
        Field(description=folder_field_description('configuration', 'configurations')),
    ] = None,
    variables: Annotated[
        list[VariableDefinition] | None,
        Field(
            description=(
                'Variable definitions for this configuration. '
                'Provide a non-empty list to create or replace all variable definitions. '
                'Provide an empty list ([]) to remove all variables. '
                'Omit (None) to leave existing variables unchanged.'
            ),
        ),
    ] = None,
    runtime: Annotated[
        dict[str, Any] | None,
        Field(
            description=(
                'Runtime settings such as "parallelism" (parallel row processing) and backend configuration. '
                'Only provide if updating runtime settings - this replaces the ENTIRE runtime configuration. '
                'Leave unfilled to preserve the existing runtime configuration.'
            ),
        ),
    ] = None,
    project_id: ProjectIdArg = None,
) -> ConfigToolOutput:
    """
    Updates an existing root component configuration by modifying its parameters, storage mappings, name or description.
    Not for SQL transformations (`keboola.snowflake-transformation` / `keboola.google-bigquery-transformation`),
    data apps (`keboola.data-apps`) or flows — use the dedicated tools (see WHEN NOT TO USE). This IS the tool for
    updating Python (`keboola.python-transformation-v2`), R (`keboola.r-transformation-v2`) and DuckDB
    (`keboola.duckdb-transformation`) transformations.

    This tool allows PARTIAL parameter updates - you only need to provide the fields you want to change.
    All other fields will remain unchanged.
    Use this tool when modifying existing configurations; for configuration rows, use update_config_row instead.

    WHEN TO USE:
    - Modifying configuration parameters (credentials, settings, API keys, etc.)
    - Updating storage mappings (input/output tables or files)
    - Changing configuration name or description
    - Any combination of the above

    WHEN NOT TO USE:
    - `keboola.orchestrator` / `keboola.flow` → use `update_flow`
    <!-- directory:omit -->
    - `keboola.data-apps` → use `modify_python_js_data_app` / `modify_streamlit_data_app` / `deploy_data_app`
    <!-- /directory:omit -->
    <!-- directory:only -->
    - `keboola.data-apps` → use `modify_streamlit_data_app` / `deploy_data_app`
    <!-- /directory:only -->
    - `keboola.snowflake-transformation` / `keboola.google-bigquery-transformation` → use `update_sql_transformation`

    PREREQUISITES:
    - Configuration must already exist (use create_config for new configurations)
    - You must know both component_id and configuration_id
    - For parameter updates: Review the component's root_configuration_schema using get_components.
    - For storage updates: Ensure mappings are valid for the component type

    IMPORTANT CONSIDERATIONS:
    - Parameter updates are PARTIAL - only specify fields you want to change
    - parameter_updates supports granular operations: set keys, replace strings, remove keys, or append to lists
    - Parameters must conform to the component's root_configuration_schema
    - Validate schemas before calling: use get_components to retrieve root_configuration_schema
    - For row-based components, this updates the ROOT only (use update_config_row for individual rows)

    WORKFLOW:
    1. Retrieve current configuration using get_configs (to understand current state)
    2. Identify specific parameters/storage mappings to modify
    3. Prepare parameter_updates list with targeted operations
    4. Call update_config with only the fields to change
    """
    client = KeboolaClient.from_state(ctx.session.state)

    links_manager = await ProjectLinksManager.from_client(client)

    LOG.info(f'Updating configuration for component: {component_id} and configuration ID {configuration_id}.')

    _, configuration_payload = await update_config_internal(
        client=client,
        change_description=change_description,
        component_id=component_id,
        configuration_id=configuration_id,
        name=name,
        description=description,
        parameter_updates=parameter_updates,
        storage=storage,
        processors_before=processors_before,
        processors_after=processors_after,
        runtime=runtime,
    )

    vars_config_id_to_delete: str | None = None
    if variables is not None:
        _, vars_config_id_to_delete = await _apply_vars_to_parent_cfg(
            client, component_id, configuration_id, variables, configuration_payload
        )

    updated_raw_configuration = await client.storage_client.configuration_update(
        component_id=component_id,
        configuration_id=configuration_id,
        configuration=configuration_payload,
        change_description=change_description,
        updated_name=name,
        updated_description=description,
    )

    if vars_config_id_to_delete:
        await client.storage_client.configuration_delete(
            component_id=VARIABLES_COMPONENT_ID,
            configuration_id=vars_config_id_to_delete,
            skip_trash=True,
        )

    LOG.info(f'Updated configuration for component "{component_id}" with configuration id "{configuration_id}".')

    folder_hint = (
        await apply_configuration_folder(
            client, component_id, configuration_id, folder, 'configurations', 'update_config'
        )
        if component_id in FOLDER_SUPPORTING_COMPONENT_IDS
        else None
    )

    await set_cfg_update_metadata(
        client=client,
        component_id=component_id,
        configuration_id=configuration_id,
        configuration_version=updated_raw_configuration.get('version'),
    )

    links = links_manager.get_configuration_links(
        component_id=component_id,
        configuration_id=configuration_id,
        configuration_name=updated_raw_configuration.get('name') or '',
    )

    return ConfigToolOutput(
        component_id=component_id,
        configuration_id=configuration_id,
        description=updated_raw_configuration.get('description') or '',
        timestamp=datetime.now(timezone.utc),
        success=True,
        links=links,
        version=updated_raw_configuration['version'],
        change_summary=folder_hint,
    )


# This function must use exactly the same parameters as update_config() function,
# except for `ctx`, `client`, and `folder` (folder is metadata-only, not a payload field).
async def update_config_internal(
    *,
    client: KeboolaClient,
    change_description: str,
    component_id: str,
    configuration_id: str,
    name: str = '',
    description: str = '',
    parameter_updates: list[ConfigParamUpdate] | None = None,
    storage: dict[str, Any] | None = None,
    processors_before: list[dict[str, Any]] | None = None,
    processors_after: list[dict[str, Any]] | None = None,
    runtime: dict[str, Any] | None = None,
) -> tuple[JsonDict, JsonDict]:
    check_suitable('update_config', component_id, runtime=runtime)

    current_config = await client.storage_client.configuration_detail(
        component_id=component_id, configuration_id=configuration_id
    )
    api_component = await fetch_component(client=client, component_id=component_id)
    component = Component.from_api_response(api_component)

    configuration_payload = cast(JsonDict, current_config.get('configuration', {}))
    configuration_payload = copy.deepcopy(configuration_payload)

    if storage is not None:
        storage_cfg = validate_root_storage_configuration(
            component=component,
            storage=storage,
            initial_message='The "storage" field is not valid.',
            configuration_id=configuration_id,
        )
        configuration_payload['storage'] = storage_cfg

    if processors_before is not None:
        processors_before = await validate_processors_configuration(
            client=client,
            processors=processors_before,
            initial_message='The "processors_before" field is not valid.',
        )
        set_nested_value(configuration_payload, 'processors.before', processors_before)

    if processors_after is not None:
        processors_after = await validate_processors_configuration(
            client=client,
            processors=processors_after,
            initial_message='The "processors_after" field is not valid.',
        )
        set_nested_value(configuration_payload, 'processors.after', processors_after)

    if runtime is not None:
        configuration_payload['runtime'] = runtime

    if parameter_updates:
        current_params = configuration_payload.get('parameters', {})
        updated_params = update_params(current_params, parameter_updates)

        parameters_cfg = validate_root_parameters_configuration(
            component=component,
            parameters=updated_params,
            initial_message='Applying the "parameter_updates" resulted in an invalid configuration.',
            configuration_id=configuration_id,
        )
        configuration_payload['parameters'] = parameters_cfg

    return current_config, configuration_payload


@tool_errors()
async def update_config_row(
    ctx: Context,
    change_description: Annotated[
        str,
        Field(description=('A clear, human-readable summary of what changed in this row update. Be specific.')),
    ],
    component_id: Annotated[str, Field(description='The ID of the component the configuration belongs to.')],
    configuration_id: Annotated[
        str,
        Field(description='The ID of the parent configuration containing the row to update.'),
    ],
    configuration_row_id: Annotated[str, Field(description='The ID of the specific configuration row to update.')],
    name: Annotated[
        str,
        Field(
            description=(
                'New name for the configuration row. Only provide if changing the name. '
                'Name should be short (typically under 50 characters) and descriptive of this specific row.'
            )
        ),
    ] = '',
    description: Annotated[
        str,
        Field(
            description=(
                'New detailed description for the configuration row. Only provide if changing the description. '
                'Should explain the specific purpose and behavior of this individual row.'
            )
        ),
    ] = '',
    parameter_updates: Annotated[
        list[ConfigParamUpdate] | None,
        Field(
            description=(
                'List of granular parameter update operations to apply to this row. '
                'Each operation (set, str_replace, remove, list_append) modifies a specific '
                'parameter using JSONPath notation. Only provide if updating parameters - '
                'do not use for changing description or storage. '
                "Paths are relative to the row's `parameters` object, not the row root "
                '(e.g. use `tables`, not `parameters.tables`). '
                'Prefer simple dot-delimited JSONPaths '
                'and make the smallest possible updates - only change what needs changing. '
                'In case you need to replace the whole parameters, you can use the `set` operation '
                'with `$` as path.'
            ),
        ),
    ] = None,
    storage: Annotated[
        dict[str, Any] | None,
        Field(
            description=(
                'Complete storage configuration for this row containing input/output table and file mappings. '
                'Only provide if updating storage mappings - this replaces the ENTIRE storage configuration '
                'for this row. '
                '\n\n'
                'When to use:\n'
                '- Adding/removing input or output tables for this specific row\n'
                '- Modifying table/file mappings for this row\n'
                '- Updating table destinations or sources for this row\n'
                '\n'
                'Important:\n'
                "- Must conform to the component's row storage schema\n"
                '- Replaces ALL existing storage config for this row - include all mappings you want to keep\n'
                '- Use get_configs first to see current row storage configuration\n'
                '- Leave unfilled to preserve existing storage configuration'
            )
        ),
    ] = None,
    processors_before: Annotated[
        list[dict[str, Any]] | None,
        Field(description='The list of processors that will run before the configured component row runs.'),
    ] = None,
    processors_after: Annotated[
        list[dict[str, Any]] | None,
        Field(description='The list of processors that will run after the configured component row runs.'),
    ] = None,
    is_disabled: Annotated[
        bool | None,
        Field(
            description=(
                "Enable or disable the configuration row. Set to True to disable execution (config row won't run), "
                'False to enable execution (config row will run). Only provide if changing the status, '
                'leave as null to preserve current state.'
            ),
        ),
    ] = None,
    project_id: ProjectIdArg = None,
) -> ConfigToolOutput:
    """
    Updates an existing component configuration row by modifying its parameters, storage mappings, name, or description.

    This tool allows PARTIAL parameter updates - you only need to provide the fields you want to change.
    All other fields will remain unchanged.
    Configuration rows are individual items within a configuration, often representing separate data sources,
    tables, or endpoints that share the same component type and parent configuration settings.

    WHEN TO USE:
    - Modifying row-specific parameters (table sources, filters, credentials, etc.)
    - Updating storage mappings for a specific row (input/output tables or files)
    - Changing row name or description
    - Any combination of the above

    WHEN NOT TO USE:
    - `keboola.orchestrator` / `keboola.flow` → use `update_flow`
    <!-- directory:omit -->
    - `keboola.data-apps` → use `modify_python_js_data_app` / `modify_streamlit_data_app` / `deploy_data_app`
    <!-- /directory:omit -->
    <!-- directory:only -->
    - `keboola.data-apps` → use `modify_streamlit_data_app` / `deploy_data_app`
    <!-- /directory:only -->
    - `keboola.snowflake-transformation` / `keboola.google-bigquery-transformation` → use `update_sql_transformation`

    PREREQUISITES:
    - The configuration row must already exist (use add_config_row for new rows)
    - You must know component_id, configuration_id, and configuration_row_id
    - For parameter updates: Review the component's row_configuration_schema using get_components
    - For storage updates: Ensure mappings are valid for row-level storage

    IMPORTANT CONSIDERATIONS:
    - Parameter updates are PARTIAL - only specify fields you want to change
    - parameter_updates supports granular operations: set individual keys, replace strings, or remove keys
    - Parameters must conform to the component's row_configuration_schema (not root schema)
    - Validate schemas before calling: use get_components to retrieve row_configuration_schema
    - Each row operates independently - changes to one row don't affect others
    - Row-level storage is separate from root-level storage configuration

    WORKFLOW:
    1. Retrieve current configuration using get_configs to see existing rows
    2. Identify the specific row to modify by its configuration_row_id
    3. Prepare parameter_updates list with targeted operations for this row
    4. Call update_config_row with only the fields to change
    """
    client = KeboolaClient.from_state(ctx.session.state)
    links_manager = await ProjectLinksManager.from_client(client)

    LOG.info(
        f'Updating configuration row for component: {component_id}, configuration id: {configuration_id}, '
        f'row id: {configuration_row_id}.'
    )

    _, configuration_payload = await update_config_row_internal(
        client=client,
        change_description=change_description,
        component_id=component_id,
        configuration_id=configuration_id,
        configuration_row_id=configuration_row_id,
        name=name,
        description=description,
        parameter_updates=parameter_updates,
        storage=storage,
        processors_before=processors_before,
        processors_after=processors_after,
        is_disabled=is_disabled,
    )
    updated_raw_configuration = await client.storage_client.configuration_row_update(
        component_id=component_id,
        config_id=configuration_id,
        configuration_row_id=configuration_row_id,
        configuration=configuration_payload,
        change_description=change_description,
        updated_name=name,
        updated_description=description,
        is_disabled=is_disabled,
    )

    LOG.info(
        f'Updated configuration row for component: {component_id}, configuration id: {configuration_id}, '
        f'row id: {configuration_row_id}.'
    )

    await set_cfg_update_metadata(
        client=client,
        component_id=component_id,
        configuration_id=configuration_id,
        configuration_version=updated_raw_configuration['version'],
    )

    links = links_manager.get_configuration_links(
        component_id=component_id,
        configuration_id=configuration_id,
        configuration_name=updated_raw_configuration.get('name') or '',
    )

    return ConfigToolOutput(
        component_id=component_id,
        configuration_id=configuration_id,
        description=updated_raw_configuration.get('description') or '',
        timestamp=datetime.now(timezone.utc),
        success=True,
        links=links,
        version=updated_raw_configuration['version'],
    )


# This function must use exactly the same parameters as update_config_row() function.
# Except for the `ctx` and `client` parameters.
async def update_config_row_internal(
    *,
    client: KeboolaClient,
    change_description: str,
    component_id: str,
    configuration_id: str,
    configuration_row_id: str,
    name: str = '',
    description: str = '',
    parameter_updates: list[ConfigParamUpdate] | None = None,
    storage: dict[str, Any] | None = None,
    processors_before: list[dict[str, Any]] | None = None,
    processors_after: list[dict[str, Any]] | None = None,
    is_disabled: bool | None = None,
) -> tuple[JsonDict, JsonDict]:
    check_suitable('update_config_row', component_id)

    current_row = await client.storage_client.configuration_row_detail(
        component_id=component_id, config_id=configuration_id, configuration_row_id=configuration_row_id
    )
    api_component = await fetch_component(client=client, component_id=component_id)
    component = Component.from_api_response(api_component)

    configuration_payload = cast(JsonDict, current_row.get('configuration', {}))
    configuration_payload = copy.deepcopy(configuration_payload)

    if storage is not None:
        storage_cfg = validate_row_storage_configuration(
            component=component,
            storage=storage,
            initial_message='The "storage" field is not valid.',
            configuration_id=configuration_id,
            configuration_row_id=configuration_row_id,
        )
        configuration_payload['storage'] = storage_cfg

    if processors_before is not None:
        processors_before = await validate_processors_configuration(
            client=client,
            processors=processors_before,
            initial_message='The "processors_before" field is not valid.',
        )
        set_nested_value(configuration_payload, 'processors.before', processors_before)

    if processors_after is not None:
        processors_after = await validate_processors_configuration(
            client=client,
            processors=processors_after,
            initial_message='The "processors_after" field is not valid.',
        )
        set_nested_value(configuration_payload, 'processors.after', processors_after)

    if parameter_updates:
        current_params = configuration_payload.get('parameters', {})
        updated_params = update_params(current_params, parameter_updates)

        parameters_cfg = validate_row_parameters_configuration(
            component=component,
            parameters=updated_params,
            initial_message='Applying the "parameter_updates" resulted in an invalid row configuration.',
            configuration_id=configuration_id,
            configuration_row_id=configuration_row_id,
        )
        configuration_payload['parameters'] = parameters_cfg

    return current_row, configuration_payload


@tool_errors()
async def get_config_examples(
    ctx: Context,
    component_id: Annotated[str, Field(description='The ID of the component to get configuration examples for.')],
) -> Annotated[
    str,
    Field(description='Markdown formatted string containing configuration examples for the component.'),
]:
    """
    Retrieves sample configuration examples for a specific component.

    USAGE:
    - Use before calling `create_config` or `add_config_row` to understand the expected parameters structure.
    - Use when you want to see example configurations for a specific component.

    EXAMPLES:
    - user_input: `Show me example configurations for component X`
        - set the component_id parameter accordingly
        - returns a markdown formatted string with configuration examples
    """
    client = KeboolaClient.from_state(ctx.session.state)
    try:
        raw_component = await client.ai_service_client.get_component_detail(component_id)
    except HTTPStatusError:
        LOG.exception(f'Error when getting component details: {component_id}')
        return ''

    root_examples = raw_component.get('rootConfigurationExamples') or []
    row_examples = raw_component.get('rowConfigurationExamples') or []
    assert isinstance(root_examples, list)  # pylance check
    assert isinstance(row_examples, list)  # pylance check

    markdown = f'# Configuration Examples for `{component_id}`\n\n'

    if root_examples:
        markdown += '## Root Configuration Examples\n\n'
        for i, example in enumerate(root_examples, start=1):
            markdown += f'{i}. Root Configuration:\n```json\n{json.dumps(example, indent=2)}\n```\n\n'

    if row_examples:
        markdown += '## Row Configuration Examples\n\n'
        for i, example in enumerate(row_examples, start=1):
            markdown += f'{i}. Row Configuration:\n```json\n{json.dumps(example, indent=2)}\n```\n\n'

    return markdown


# ============================================================================
# SYNC ACTION TOOLS
# ============================================================================


@tool_errors()
async def run_sync_action(
    ctx: Context,
    action_name: Annotated[
        str,
        Field(description='The sync action to execute (e.g., "testConnection", "getTables").'),
    ],
    component_id: Annotated[
        str,
        Field(description='The ID of the component (e.g., "keboola.ex-db-mysql").'),
    ],
    configuration_id: Annotated[
        str,
        Field(description='The ID of the configuration to use for the sync action.'),
    ],
    configuration_row_id: Annotated[
        str | None,
        Field(
            description=(
                'Optional row ID for row-level actions. When provided, '
                'the row parameters and storage are shallow-merged on top of root config.'
            ),
        ),
    ] = None,
    project_id: ProjectIdArg = None,
) -> dict[str, Any] | list[Any]:
    """
    Executes a synchronous action for a component configuration or a component row configuration.
    Effects depend on the component and action; execution can modify external resources.

    WHEN TO USE:
    - For finding available values of a configuration field
    - For validating already configured values (e.g. testing a database connection)
    - For listing remote resources such as endpoints, schemas or tables
    """
    client = KeboolaClient.from_state(ctx.session.state)

    config_detail = await client.storage_client.configuration_detail(component_id, configuration_id)
    config_response = ConfigurationAPIResponse.model_validate({**config_detail, 'componentId': component_id})
    root_configuration = config_response.configuration
    parameters = root_configuration.get('parameters') or {}
    storage = root_configuration.get('storage') or {}
    # `runtime` and `authorization` live only on the root configuration in the docker-runner's
    # contract — rows do not override them. `authorization.oauth_api.id` is a broker reference
    # that the sync-actions service resolves and decrypts before invoking the component; without
    # it, OAuth/Service-Account components reject the call with "Missing authorization data".
    runtime = root_configuration.get('runtime') or {}
    authorization = root_configuration.get('authorization') or {}

    if configuration_row_id:
        row_detail = await client.storage_client.configuration_row_detail(
            component_id, configuration_id, configuration_row_id
        )
        row_configuration = row_detail.get('configuration') or {}
        row_parameters = row_configuration.get('parameters') or {}
        row_storage = row_configuration.get('storage') or {}
        parameters = {**parameters, **row_parameters}
        storage = {**storage, **row_storage}

    config_data: dict[str, Any] = {
        'parameters': parameters,
        'storage': storage,
    }
    if runtime:
        config_data['runtime'] = runtime
    if authorization:
        config_data['authorization'] = authorization

    result = await client.sync_actions_client.execute_action(
        component_id=component_id,
        action=action_name,
        config_data=config_data,
    )
    return result
