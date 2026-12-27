import copy
import dataclasses
import logging
from typing import Any, cast

import httpx
import jsonschema
import pydantic
import yaml
from pydantic import AliasChoices, BaseModel, Field, TypeAdapter, field_validator
from starlette.requests import Request
from starlette.responses import JSONResponse, Response

from keboola_mcp_server.authorization import ToolAuthorizationMiddleware, get_authorization_config
from keboola_mcp_server.clients import KeboolaClient
from keboola_mcp_server.clients.auth_bridge import caller_credential, strip_bearer
from keboola_mcp_server.clients.client import DATA_APP_COMPONENT_ID
from keboola_mcp_server.mcp import (
    SESSION_EXPIRED_MESSAGE,
    ServerState,
    SessionStateMiddleware,
    ToolsFilteringMiddleware,
    WorkspaceScopeError,
    project_has_semantic_models,
)
from keboola_mcp_server.scope import (
    KaiScopeUnreadable,
    ensure_read_only_token,
    exchange_grant,
    renew_scoped_token,
    with_renewed_token,
)
from keboola_mcp_server.scope_renewal import NoProjectLeftError
from keboola_mcp_server.tools import data_apps as data_app_tools
from keboola_mcp_server.tools.components import tools as components_tools
from keboola_mcp_server.tools.components.model import ConfigParamUpdate, TfParamUpdate
from keboola_mcp_server.tools.components.utils import (
    build_folder_preview,
    get_sql_transformation_id_from_sql_dialect,
)
from keboola_mcp_server.tools.constants import (
    MODIFY_FLOW_TOOL_NAME,
    STRICT_WORKSPACE_SCOPE_TOOLS,
    UPDATE_FLOW_TOOL_NAME,
)
from keboola_mcp_server.tools.flow import tools as flow_tools
from keboola_mcp_server.tools.flow.scheduler_model import ScheduleRequest
from keboola_mcp_server.workspace import WorkspaceManager

LOG = logging.getLogger(__name__)

# The tools whose configuration change `/preview/configuration` can preview. All are on `mcp.DIRECTORY_TOOLS` (a test
# checks it), which is why the route does not apply the directory tool profile.
PREVIEW_TOOLS = frozenset(
    {
        'update_config',
        'update_config_row',
        'update_sql_transformation',
        UPDATE_FLOW_TOOL_NAME,
        MODIFY_FLOW_TOOL_NAME,
        'modify_streamlit_data_app',
    }
)


class PreviewConfigDiffRq(BaseModel):
    tool_name: str = Field(
        validation_alias=AliasChoices('toolName', 'tool_name', 'tool-name', 'ToolName'),
        serialization_alias='toolName',
    )
    tool_params: dict[str, Any] = Field(
        validation_alias=AliasChoices('toolParams', 'tool_params', 'tool-params', 'ToolParams'),
        serialization_alias='toolParams',
    )


class ConfigCoordinates(BaseModel):
    component_id: str | None = Field(
        default=None,
        validation_alias=AliasChoices('componentId', 'component_id', 'component-id', 'ComponentId'),
        serialization_alias='componentId',
    )
    configuration_id: str | None = Field(
        default=None,
        validation_alias=AliasChoices('configurationId', 'configuration_id', 'configuration-id', 'ConfigurationId'),
        serialization_alias='configurationId',
    )
    configuration_row_id: str | None = Field(
        default=None,
        validation_alias=AliasChoices(
            'configurationRowId', 'configuration_row_id', 'configuration-row-id', 'ConfigurationRowId'
        ),
        serialization_alias='configurationRowId',
    )

    @field_validator('component_id', 'configuration_id', 'configuration_row_id', mode='before')
    @classmethod
    def convert_to_string(cls, v):
        """Convert any value to string, preserving None."""
        return None if v is None else str(v)


class PreviewConfigDiffResp(BaseModel):
    coordinates: ConfigCoordinates = Field(
        validation_alias=AliasChoices('coordinates', 'Coordinates'),
        serialization_alias='coordinates',
    )
    original_config: dict[str, Any] | None = Field(
        validation_alias=AliasChoices('originalConfig', 'original_config', 'original-config', 'OriginalConfig'),
        serialization_alias='originalConfig',
    )
    updated_config: dict[str, Any] | None = Field(
        validation_alias=AliasChoices('updatedConfig', 'updated_config', 'updated-config', 'UpdatedConfig'),
        serialization_alias='updatedConfig',
    )
    is_valid: bool = Field(
        validation_alias=AliasChoices('isValid', 'is_valid', 'is-valid', 'IsValid'),
        serialization_alias='isValid',
    )
    validation_errors: list[str] | None = Field(
        default=None,
        validation_alias=AliasChoices('validationErrors', 'validation_errors', 'validation-errors', 'ValidationErrors'),
        serialization_alias='validationErrors',
    )


async def _extract_coordinates(
    tool_name: str, tool_params: dict[str, Any], workspace_manager: WorkspaceManager
) -> ConfigCoordinates:
    """Extract configuration coordinates from tool parameters."""
    if tool_name == 'update_config':
        return ConfigCoordinates(
            component_id=tool_params.get('component_id'),
            configuration_id=tool_params.get('configuration_id'),
        )
    elif tool_name == 'update_config_row':
        return ConfigCoordinates(
            component_id=tool_params.get('component_id'),
            configuration_id=tool_params.get('configuration_id'),
            configuration_row_id=tool_params.get('configuration_row_id'),
        )
    elif tool_name == 'update_sql_transformation':
        # The SQL-transformation component id is project-level identity (which component a
        # transformation runs under), not the session's query target -- must not follow a
        # `workspace_id` pin, same reasoning as `get_data_app_workspace_id()`.
        sql_dialect = await workspace_manager.get_data_app_sql_dialect()
        return ConfigCoordinates(
            component_id=get_sql_transformation_id_from_sql_dialect(sql_dialect),
            configuration_id=tool_params.get('configuration_id'),
        )
    elif tool_name in {UPDATE_FLOW_TOOL_NAME, MODIFY_FLOW_TOOL_NAME}:
        return ConfigCoordinates(
            component_id=tool_params.get('flow_type'),
            configuration_id=tool_params.get('configuration_id'),
        )
    elif tool_name == 'modify_streamlit_data_app':
        return ConfigCoordinates(
            component_id=DATA_APP_COMPONENT_ID,
            configuration_id=tool_params.get('configuration_id'),
        )
    else:
        raise ValueError(f'Invalid tool name: "{tool_name}"')


async def _validate_tool_params(
    tool_name: str,
    tool_params: dict[str, Any],
    tool_input_schema: dict[str, Any],
) -> tuple[bool, str | None]:
    """
    Validate tool parameters against the tool's input schema using JSON schema validation.

    This validates the parameters without executing the tool function.

    :param tool_name: Name of the MCP tool to validate against
    :param tool_params: Parameters to validate (raw user-provided params)
    :param tool_input_schema:
    :return: Tuple of (is_valid, validation_errors)
        - is_valid: True if validation passed, False otherwise
        - validation_errors: List of error messages if validation failed, None if successful
    """
    try:
        jsonschema.validate(instance=tool_params, schema=tool_input_schema)
        return True, None

    except jsonschema.ValidationError as e:
        # Format a validation error message similarly to errors.prettify_validation_error() function
        header = f'Found 1 validation error for {tool_name}:'
        formatted = {
            'errors': [
                {
                    'field': '.'.join(str(p) for p in e.path or []),
                    'message': e.message,
                    'extra': {
                        'schema': e.schema,
                    },
                }
            ]
        }
        try:
            yaml_str = yaml.dump(formatted, default_flow_style=False, sort_keys=False, allow_unicode=True)
        except Exception:
            yaml_str = str(formatted)

        return False, f'{header}\n{yaml_str}'

    except jsonschema.SchemaError:
        # Schema itself is invalid
        LOG.exception(f"[validate_tool_params] Invalid schema for tool '{tool_name}'")
        return False, 'Internal error: Invalid tool schema'

    except Exception as e:
        # Handle other unexpected errors
        LOG.exception('[validate_tool_params] Unexpected error')
        return False, f'Validation error: {e!s}'


def _prepare_mutator(
    preview_rq: PreviewConfigDiffRq, client: KeboolaClient, workspace_manager: WorkspaceManager
) -> tuple[Any, dict[str, Any]]:
    """
    Prepare mutator function and parameters for config diff preview.

    :param preview_rq: PreviewConfigDiffRq object containing tool parameters and name.
    :param client: KeboolaClient instance for API operations.
    :param workspace_manager: WorkspaceManager instance for workspace operations.
    :return: Tuple containing mutator function and parameters.
    """
    mutator_params: dict[str, Any] = {
        **preview_rq.tool_params,
        'client': client,
    }

    if preview_rq.tool_name == 'update_config':
        folder = mutator_params.pop(
            'folder', None
        )  # folder is set by a separate request; update_config_internal does not accept it
        if parameter_updates := mutator_params.get('parameter_updates'):
            type_adapter = TypeAdapter(list[ConfigParamUpdate])
            mutator_params['parameter_updates'] = type_adapter.validate_python(parameter_updates)

        if folder is None:
            mutator_fn = components_tools.update_config_internal
        else:
            _folder = folder

            async def _update_config_with_folder_preview(**kwargs: Any) -> tuple:
                orig, updated = await components_tools.update_config_internal(**kwargs)
                return orig, updated, build_folder_preview(orig, _folder)

            mutator_fn = _update_config_with_folder_preview

    elif preview_rq.tool_name == 'update_config_row':
        mutator_fn = components_tools.update_config_row_internal
        if parameter_updates := mutator_params.get('parameter_updates'):
            type_adapter = TypeAdapter(list[ConfigParamUpdate])
            mutator_params['parameter_updates'] = type_adapter.validate_python(parameter_updates)

    elif preview_rq.tool_name == 'update_sql_transformation':
        mutator_fn = components_tools.update_sql_transformation_internal
        mutator_params['workspace_manager'] = workspace_manager
        if parameter_updates := mutator_params.get('parameter_updates'):
            type_adapter = TypeAdapter(list[TfParamUpdate])
            mutator_params['parameter_updates'] = type_adapter.validate_python(parameter_updates)

    elif preview_rq.tool_name in {UPDATE_FLOW_TOOL_NAME, MODIFY_FLOW_TOOL_NAME}:
        mutator_fn = flow_tools.update_flow_internal
        if schedules := mutator_params.get('schedules'):
            type_adapter = TypeAdapter(list[ScheduleRequest])
            mutator_params['schedules'] = type_adapter.validate_python(schedules)

    elif preview_rq.tool_name == 'modify_streamlit_data_app':
        mutator_params['workspace_manager'] = workspace_manager

        # Validated inside the mutator so a bad `oidc` shows as a validation error in the preview.
        async def _modify_streamlit_data_app_preview(**kwargs: Any) -> tuple:
            if (oidc := kwargs.get('oidc')) is not None:
                kwargs['oidc'] = data_app_tools.OidcAuthConfig.model_validate(oidc)
            data_app_tools._validate_oidc_args(
                kwargs.get('authentication_type', 'default'),
                kwargs.get('oidc'),
                is_create=not kwargs.get('configuration_id'),
            )
            return await data_app_tools.modify_streamlit_data_app_internal(**kwargs)

        mutator_fn = _modify_streamlit_data_app_preview

    else:
        raise ValueError(f'Invalid tool name: "{preview_rq.tool_name}"')

    return mutator_fn, mutator_params


async def preview_config_diff(rq: Request) -> Response:
    preview_rq = PreviewConfigDiffRq.model_validate(await rq.json())

    # This route is a raw Starlette route outside the FastMCP middleware chain, so the tool
    # authorization that ToolAuthorizationMiddleware applies to MCP tool calls does not run here.
    # Enforce the same X-Allowed-Tools / X-Disallowed-Tools / X-Read-Only-Mode headers explicitly
    # so a restricted client cannot drive the mutator-preview path for a tool it cannot call.
    read_only_tools = getattr(rq.app.state, 'mcp_read_only_tools', set())
    is_read_only = preview_rq.tool_name in read_only_tools
    allowed, disallowed, read_only_mode = get_authorization_config(rq)
    if not ToolAuthorizationMiddleware._is_tool_name_authorized(
        preview_rq.tool_name, is_read_only, allowed, disallowed, read_only_mode
    ):
        LOG.info(f'[preview_config_diff] Tool authorization denied (headers): {preview_rq.tool_name}')
        return JSONResponse(
            status_code=403,
            content={'message': f'The tool "{preview_rq.tool_name}" is not authorized for this client.'},
        )

    # Log only non-sensitive metadata; tool_params can carry user-supplied secrets.
    LOG.info(f'[preview_config_diff] tool_name={preview_rq.tool_name} param_keys={sorted(preview_rq.tool_params)}')

    server_state = ServerState.from_starlette(rq.app)
    # This route builds its own session state, so it must pin the Storage API URL to the server's
    # own stack the same way the MCP middleware chain does.
    own_stack_storage_api_url = server_state.own_stack_storage_api_url
    try:
        config = SessionStateMiddleware.apply_request_config(
            rq, server_state.config, own_stack_storage_api_url=own_stack_storage_api_url
        )
    except WorkspaceScopeError as e:
        return JSONResponse(status_code=403, content={'message': str(e)})
    if config.is_strict_workspace_scope and preview_rq.tool_name not in STRICT_WORKSPACE_SCOPE_TOOLS:
        LOG.info(f'[preview_config_diff] Tool authorization denied (strict workspace scope): {preview_rq.tool_name}')
        return JSONResponse(
            status_code=403,
            content={'message': f'The tool "{preview_rq.tool_name}" is not available in a strict workspace scope.'},
        )
    # This route is outside the middleware chain, so it reads the session's persisted scope itself to
    # exchange the same credential a tool call of this session would.
    grant = None
    broker = server_state.assertion_broker(config.storage_api_url, rq) if config.storage_token else None
    if broker is not None:
        parent_token = caller_credential(cast(str, config.storage_token), config.bearer_token)
        try:
            scope = await SessionStateMiddleware.read_persisted_scope(config, rq, server_state, broker=broker)
        except KaiScopeUnreadable as e:
            return JSONResponse(status_code=403, content={'message': str(e)})
        except httpx.HTTPStatusError:
            # Only an expired or revoked token leaves the scope lookup as a status error.
            return JSONResponse(status_code=401, content={'message': SESSION_EXPIRED_MESSAGE})
        # As for a tool call, the confirmed scope bounds the project, not the caller's header.
        requested_project = config.project_id
        if scope is not None and scope.project_ids:
            if not config.project_id:
                config = dataclasses.replace(config, project_id=str(scope.active_project_id))
            elif config.project_id not in {str(p) for p in scope.project_ids}:
                return JSONResponse(
                    status_code=403,
                    content={'message': f'Project {config.project_id} is outside the confirmed scope of this session.'},
                )
        # A project the person has lost is dropped for this preview. The kept scope is not rewritten, as only a
        # tool call can tell the person.
        renewed = scope
        try:
            if scope is not None and not scope.read_only and scope.scoped_token and scope.is_near_expiry:
                try:
                    renewed = with_renewed_token(
                        scope,
                        await renew_scoped_token(
                            server_state.scope_renewals,
                            cast(str, config.storage_api_url),
                            credential=strip_bearer(cast(str, config.storage_token)),
                            project_ids=scope.project_ids,
                            read_only=scope.read_only,
                        ),
                    )
                except NoProjectLeftError:
                    raise
                except Exception as e:
                    # As for a tool call: the preview goes on with the credential of the caller.
                    LOG.warning(f'[preview_config_diff] Could not refresh the scoped token: {e}', exc_info=True)
            renewed = await ensure_read_only_token(
                renewed,
                parent_token=parent_token,
                storage_api_url=cast(str, config.storage_api_url),
                broker=broker,
                cache=server_state.read_only_tokens,
                conversation_id=(
                    config.conversation_id if SessionStateMiddleware._oauth_access_token(rq) is None else None
                ),
                renewals=server_state.scope_renewals,
            )
        except NoProjectLeftError as e:
            return JSONResponse(status_code=403, content={'message': str(e)})
        if scope is not None and renewed is not None and renewed.project_ids != scope.project_ids:
            if requested_project is None:
                config = dataclasses.replace(config, project_id=str(renewed.active_project_id))
            elif requested_project not in {str(p) for p in renewed.project_ids}:
                return JSONResponse(
                    status_code=403,
                    content={'message': f'Project {requested_project} is outside the confirmed scope of this session.'},
                )
        scope = renewed
        grant = exchange_grant(broker, scope, parent_token=parent_token)
        if grant.refusal is not None:
            return JSONResponse(status_code=403, content={'message': grant.refusal})
    state = await SessionStateMiddleware.create_session_state(
        config,
        server_state.runtime_info,
        readonly=True,
        own_stack_storage_api_url=own_stack_storage_api_url,
        token_resolver=server_state.storage_token_resolver(config.storage_api_url),
        assertion=grant,
    )
    client = KeboolaClient.from_state(state)
    workspace_manager = WorkspaceManager.from_state(state)

    # Apply the same project-feature / token-role / branch gating that ToolsFilteringMiddleware applies
    # to MCP tool calls. Header authorization above does not cover these, so without this a caller could
    # preview e.g. a data-app tool on a non-main branch, or a write tool with a read-only token.
    semantic_tools = getattr(rq.app.state, 'mcp_semantic_tools', set())
    is_semantic = preview_rq.tool_name in semantic_tools
    token_info = await client.storage_client.verify_token()
    has_semantic_models = await project_has_semantic_models(client) if is_semantic else False
    denial = ToolsFilteringMiddleware.authorize_tool_call(
        tool_name=preview_rq.tool_name,
        is_read_only=is_read_only,
        is_semantic=is_semantic,
        has_semantic_models=has_semantic_models,
        token_role=ToolsFilteringMiddleware.get_token_role(token_info),
        features=ToolsFilteringMiddleware.get_project_features(token_info),
        is_oauth=bool(client.bearer_token),
        is_main_branch=client.branch_id is None,
    )
    if denial:
        LOG.info(f'[preview_config_diff] Tool authorization denied (project/role/branch): {preview_rq.tool_name}')
        return JSONResponse(status_code=403, content={'message': denial})

    coordinates = await _extract_coordinates(preview_rq.tool_name, preview_rq.tool_params, workspace_manager)

    if tool_input_schema := rq.app.state.mcp_tools_input_schema.get(preview_rq.tool_name):
        is_valid, validation_errors = await _validate_tool_params(
            tool_name=preview_rq.tool_name,
            tool_params=preview_rq.tool_params,
            tool_input_schema=tool_input_schema,
        )

        if not is_valid:
            preview_resp = PreviewConfigDiffResp(
                coordinates=coordinates,
                original_config={},
                updated_config={},
                is_valid=False,
                validation_errors=[validation_errors],
            )
            return JSONResponse(preview_resp.model_dump(by_alias=True, exclude_none=True))
    else:
        LOG.warning(f'[preview_config_diff] No input schema found for tool "{preview_rq.tool_name}"')

    mutator_fn, mutator_params = _prepare_mutator(preview_rq, client, workspace_manager)

    try:
        original_config, new_config, *mutator_preview = await mutator_fn(**mutator_params)
        mutator_preview = next((x for x in mutator_preview if isinstance(x, dict)), None)
        if isinstance(original_config, BaseModel):
            original_config = original_config.model_dump()

        updated_config = copy.deepcopy(original_config)
        updated_config['configuration'] = new_config
        if name := preview_rq.tool_params.get('name'):
            updated_config['name'] = name
        description = preview_rq.tool_params.get('description')
        if description:
            updated_config['description'] = description
        if (is_disabled := preview_rq.tool_params.get('is_disabled')) is not None:
            updated_config['isDisabled'] = is_disabled
        if change_description := preview_rq.tool_params.get('change_description'):
            updated_config['changeDescription'] = change_description
        if mutator_preview is not None and isinstance(mutator_preview, dict):
            for key, value in mutator_preview.items():
                if key.startswith('original_'):
                    original_config[key.replace('original_', '')] = value
                elif key.startswith('updated_'):
                    updated_config[key.replace('updated_', '')] = value
                else:
                    raise ValueError(f'Invalid mutator preview key: "{key}"')

        preview_resp = PreviewConfigDiffResp(
            coordinates=coordinates,
            original_config=original_config,
            updated_config=updated_config,
            is_valid=True,
            validation_errors=None,
        )

    except (pydantic.ValidationError, jsonschema.ValidationError, ValueError) as ex:
        LOG.exception('[preview_config_diff]')
        preview_resp = PreviewConfigDiffResp(
            coordinates=coordinates,
            original_config={},
            updated_config={},
            is_valid=False,
            validation_errors=[str(ex)],
        )

    return JSONResponse(preview_resp.model_dump(by_alias=True, exclude_none=True))
