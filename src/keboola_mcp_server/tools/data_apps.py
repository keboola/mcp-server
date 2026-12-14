import asyncio
import copy
import logging
import re
import uuid
from collections.abc import Awaitable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from http import HTTPStatus
from importlib import resources
from typing import Annotated, Any, Literal, TypeVar, cast
from urllib.parse import quote, urlsplit, urlunsplit

import httpx
from fastmcp import Context, FastMCP
from mcp.types import ToolAnnotations
from pydantic import BaseModel, Field, PrivateAttr

from keboola_mcp_server.clients.base import NEVER_SENT_ERRORS, InvalidArgumentError, JsonDict
from keboola_mcp_server.clients.client import DATA_APP_COMPONENT_ID, KeboolaClient
from keboola_mcp_server.clients.data_science import (
    ORGANIZATION_GIT_AUTH,
    AppGitAccessTokenResponse,
    AppRunResponse,
    CodeDataAppConfig,
    DataAppConfig,
    DataAppResponse,
    DraftResponse,
    GitAuthType,
    GitRepositoryChangeResponse,
    RuntimeResponse,
    validate_organization_repository_url,
)
from keboola_mcp_server.clients.encryption import REDACTED_SECRET_VALUE, is_encrypted_value, is_secret_key
from keboola_mcp_server.clients.storage import ConfigurationAPIResponse
from keboola_mcp_server.elicitation import offer_url
from keboola_mcp_server.errors import is_caller_error, tool_errors
from keboola_mcp_server.links import Link, ProjectLinksManager
from keboola_mcp_server.mcp import PlainFunctionTool as FunctionTool
from keboola_mcp_server.mcp import ToonCompactFunctionTool, process_concurrently
from keboola_mcp_server.scope import ProjectIdArg
from keboola_mcp_server.tools.components.utils import (
    apply_configuration_folder,
    build_folder_preview,
    folder_field_description,
    set_cfg_creation_metadata,
    set_cfg_update_metadata,
)
from keboola_mcp_server.tools.constants import CONFIG_DIFF_PREVIEW_TAG
from keboola_mcp_server.tools.validation import ValidationContext, validate_storage_configuration_against_schema
from keboola_mcp_server.workspace import WorkspaceManager

LOG = logging.getLogger(__name__)

DATA_APP_TOOLS_TAG = 'data-apps'


def add_data_app_tools(mcp: FastMCP) -> None:
    """Add tools to the MCP server."""

    mcp.add_tool(
        FunctionTool.from_function(
            modify_streamlit_data_app,
            tags={DATA_APP_TOOLS_TAG, CONFIG_DIFF_PREVIEW_TAG},
            annotations=ToolAnnotations(
                readOnlyHint=False, destructiveHint=True, idempotentHint=False, openWorldHint=False
            ),
        )
    )
    mcp.add_tool(
        FunctionTool.from_function(
            modify_python_js_data_app,
            tags={DATA_APP_TOOLS_TAG},
            annotations=ToolAnnotations(
                readOnlyHint=False, destructiveHint=True, idempotentHint=False, openWorldHint=False
            ),
        )
    )
    mcp.add_tool(
        FunctionTool.from_function(
            change_data_app_git_repository,
            tags={DATA_APP_TOOLS_TAG},
            annotations=ToolAnnotations(
                readOnlyHint=False, destructiveHint=True, idempotentHint=True, openWorldHint=True
            ),
        )
    )
    mcp.add_tool(
        FunctionTool.from_function(
            check_data_app_git_repository,
            tags={DATA_APP_TOOLS_TAG},
            annotations=ToolAnnotations(
                readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=True
            ),
        )
    )
    mcp.add_tool(
        FunctionTool.from_function(
            create_python_js_data_app_git_credential,
            tags={DATA_APP_TOOLS_TAG},
            annotations=ToolAnnotations(
                readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=False
            ),
        )
    )
    mcp.add_tool(
        ToonCompactFunctionTool.from_function(
            get_data_apps,
            tags={DATA_APP_TOOLS_TAG},
            annotations=ToolAnnotations(
                readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False
            ),
        )
    )
    mcp.add_tool(
        FunctionTool.from_function(
            deploy_data_app,
            tags={DATA_APP_TOOLS_TAG},
            annotations=ToolAnnotations(
                readOnlyHint=False, destructiveHint=True, idempotentHint=False, openWorldHint=True
            ),
        )
    )
    mcp.add_tool(
        FunctionTool.from_function(
            create_python_js_data_app_draft,
            tags={DATA_APP_TOOLS_TAG},
            annotations=ToolAnnotations(
                readOnlyHint=False, destructiveHint=False, idempotentHint=False, openWorldHint=False
            ),
        )
    )
    mcp.add_tool(
        FunctionTool.from_function(
            delete_python_js_data_app_draft,
            tags={DATA_APP_TOOLS_TAG},
            annotations=ToolAnnotations(
                readOnlyHint=False, destructiveHint=True, idempotentHint=False, openWorldHint=False
            ),
        )
    )
    mcp.add_tool(
        FunctionTool.from_function(
            get_data_app_preview_link,
            tags={DATA_APP_TOOLS_TAG},
            annotations=ToolAnnotations(
                readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False
            ),
        )
    )
    LOG.info('Data app tools initialized.')


# State of the data app's production: `starting` also covers a deployment on its way to production
State = Literal['notDeployed', 'starting', 'running', 'suspended', 'disabled']
# Accepts known states or any string preventing from validation errors when receiving unknown states from the API
# LLM agent can still understand the state of the data app even if it is different from the known states
SafeState = State | str
# Type of the data app
Type = Literal['streamlit', 'python-js']
# Accepts known types or any string preventing from validation errors when receiving unknown types from the API
# LLM agent can still understand the type of the data app even if it is different from the known types
SafeType = Type | str

_DATA_APP_RESOURCES = resources.files('keboola_mcp_server.resources.data_app')
_QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE = _DATA_APP_RESOURCES.joinpath('qsapi_query_data_code.py').read_text(
    encoding='utf-8'
)
# The snippet that called the deprecated Storage API workspace query endpoint. It is never injected anymore; it is kept
# only to recognize and remove it from data apps generated before the move to the Query Service.
_LEGACY_STORAGE_QUERY_DATA_FUNCTION_CODE = _DATA_APP_RESOURCES.joinpath('sapi_query_data_code.py').read_text(
    encoding='utf-8'
)

_DEFAULT_STREAMLIT_THEME = (
    '[theme]\nfont = "sans serif"\ntextColor = "#222529"\nbackgroundColor = "#FFFFFF"\nsecondaryBackgroundColor = '
    '"#E6F2FF"\nprimaryColor = "#1F8FFF"'
)
_DEFAULT_PACKAGES = ['pandas', 'httpx']

# Username embedded in the HTTPS clone URL alongside the one-time token returned by the
# managed git-repo credentials endpoint. The git-service ignores the username portion of
# basic auth — only the password (token) is checked — but a non-empty username is required
# for `git clone` to accept the URL without prompting.
_MANAGED_GIT_REPO_USERNAME = 'kai'

# How much of an AppRun's diagnostics is surfaced in tool output. `failure_message` can embed the
# entire startup log (StartupProbeFailed duplicates it verbatim), so both are trimmed to keep the
# tool output bounded while preserving the error tail, which is where the actionable line lives.
_APP_RUN_LOG_LINES = 30
_APP_RUN_MESSAGE_LIMIT = 3000


_INJECTED_CODE_START_RE = re.compile(r'#\s*###\s*INJECTED_CODE\s*####')
_INJECTED_CODE_END_RE = re.compile(r'#\s*###\s*END_OF_INJECTED_CODE\s*####')
# The deprecated workspace query endpoint path inside an injected block (the Query Service one ends with
# `/queries`). The workspace id segment excludes `/`, so only a real `/workspaces/<id>/query` path matches.
_LEGACY_QUERY_PATH_RE = re.compile(r"/workspaces/[^\s/'\"/]*/query(?!\w)")


def _iter_injected_blocks(text: str) -> Iterator[tuple[int, int, int, int, bool]]:
    """Yield `(start, stop, content_start, content_stop, terminated)` of every `INJECTED_CODE` block.

    A block runs from its start marker to the earliest of the next `END_OF_INJECTED_CODE` marker, the
    next `INJECTED_CODE` start marker, or the end of the text -- so blocks never overlap and a stray
    start marker cannot pair with a later block's END marker and swallow the code in between.
    `terminated` is False when the block has no END marker of its own before that boundary.

    Scanning block by block keeps a crafted stored script with many unterminated start markers linear,
    instead of letting one big pattern backtrack quadratically over the whole text (this runs
    synchronously in `DataApp.from_api_responses`).
    """
    starts = list(_INJECTED_CODE_START_RE.finditer(text))
    ends = list(_INJECTED_CODE_END_RE.finditer(text))
    ei = 0
    for si, start in enumerate(starts):
        next_start = starts[si + 1].start() if si + 1 < len(starts) else len(text)
        while ei < len(ends) and ends[ei].start() < start.end():
            ei += 1
        end = ends[ei] if ei < len(ends) and ends[ei].start() < next_start else None
        content_start = start.end()
        if end is not None:
            yield start.start(), end.end(), content_start, end.start(), True
        else:
            yield start.start(), next_start, content_start, next_start, False


def _has_legacy_query_path_in_injected_blocks(text: str) -> bool:
    """Whether any `INJECTED_CODE` block (terminated or not) contains the deprecated workspace query
    endpoint path. Each block's content range is searched in place; the ranges never overlap, so the
    whole scan stays linear."""
    return any(
        _LEGACY_QUERY_PATH_RE.search(text, content_start, content_stop) is not None
        for _, _, content_start, content_stop, _terminated in _iter_injected_blocks(text)
    )


def _has_unterminated_legacy_query_block(text: str) -> bool:
    """Whether an `INJECTED_CODE` block without its own `END_OF_INJECTED_CODE` marker contains the
    deprecated workspace query endpoint path."""
    return any(
        not terminated and _LEGACY_QUERY_PATH_RE.search(text, content_start, content_stop) is not None
        for _, _, content_start, content_stop, terminated in _iter_injected_blocks(text)
    )


def _strip_legacy_injected_blocks(source_code: str) -> tuple[str, int | None]:
    """Remove every terminated `INJECTED_CODE` block that contains the deprecated workspace query endpoint
    path (edited legacy blocks included), so reinjecting the current snippet actually migrates the app
    instead of leaving a legacy `query_data` behind.

    A block whose END marker is missing is never stripped: its content runs to the end of the file (or to
    the next start marker), so removing it would silently delete the user's code. It is only detected, so
    the deprecation notice can ask for a manual fix.

    :return: the stripped source and the offset where the first block was removed (None when nothing was
        removed), so the new snippet can be inserted in place of the first removed block.
    """
    parts: list[str] = []
    last = 0
    removed_at: int | None = None
    for start, stop, content_start, content_stop, terminated in _iter_injected_blocks(source_code):
        if terminated and _LEGACY_QUERY_PATH_RE.search(source_code, content_start, content_stop) is not None:
            if removed_at is None:
                removed_at = start
            parts.append(source_code[last:start])
            last = stop
    parts.append(source_code[last:])
    return ''.join(parts), removed_at


DEPRECATED_QUERY_ENDPOINT_NOTICE = (
    'This data app still uses the deprecated Storage API workspace query endpoint '
    '(`POST /v2/storage/branch/{branch}/workspaces/{id}/query`) in its injected `query_data` function. '
    'Call `modify_streamlit_data_app` with the app source code to replace the injected function with the '
    'Query Service version: the whole injected block is replaced, so any edits made inside `query_data` '
    'are lost, and the app must be redeployed (`deploy_data_app`) for the change to take effect. '
    'Note that the Query Service returns SQL NULL as null (None in Python), where the legacy endpoint '
    'returned an empty string. Other values are stringified differently too: booleans arrive as '
    '"true"/"false" (the legacy endpoint returned "1"/""), and BYTES columns arrive as a Go byte list '
    'like "[104 105]".'
)

UNTERMINATED_LEGACY_BLOCK_NOTICE = (
    'This data app still uses the deprecated Storage API workspace query endpoint '
    '(`POST /v2/storage/branch/{branch}/workspaces/{id}/query`) in an injected `query_data` block whose '
    '`# ### END_OF_INJECTED_CODE ####` marker is missing. An update cannot migrate it automatically -- '
    'stripping the block would delete the rest of the file -- so add the missing END marker (or remove '
    'the block) manually first, then call `modify_streamlit_data_app` with the app source code to replace '
    'it with the Query Service version, and redeploy (`deploy_data_app`) for the change to take effect.'
)

# Type of the authentication used in the data app
AuthenticationType = Literal['no-auth', 'basic-auth', 'oidc', 'default']

OIDC_PROVIDER_ID = 'oidc-1'


class OidcAuthConfig(BaseModel):
    """OpenID Connect settings of a data app. The client secret is never part of it."""

    client_id: str = Field(description='The OIDC client ID registered at the identity provider.')
    issuer_url: str = Field(description='The URL of the OIDC issuer, for example https://login.example.com.')
    logout_url: str | None = Field(
        default=None,
        description=(
            'The URL where the user is sent after logout. '
            'Omit it or pass null to keep the stored value. Pass an empty string to remove it.'
        ),
    )
    allowed_roles: list[str] | None = Field(
        default=None,
        description=(
            'The identity provider groups that may open the app (the "Allowed Roles" field in the UI). '
            'The provider must send a `groups` claim (ID token or userinfo); a user in none of the groups '
            'gets 403. Values must match exactly; Entra ID sends group object IDs unless the app registration '
            'is set to emit names. Rejected for a Google issuer (no `groups` claim); leave empty on Auth0 '
            '(`groups` is a restricted claim there). '
            'Without roles (key absent), any user the provider logs in may open the app. '
            'Omit it or pass null to keep the stored value. Pass an empty list to remove it.'
        ),
    )


def _type_object_on_ref(schema: dict[str, Any]) -> None:
    """Add `type: object` to the `$ref` member of the schema, as some MCP clients need every member typed."""
    for member in schema.get('anyOf', []):
        if '$ref' in member:
            member['type'] = 'object'


_NO_AUTH_ON_DRAFT_MESSAGE = (
    "authentication_type='no-auth' is not allowed on draft data apps. A draft inherits the prod "
    'app\'s data access, so disabling its authentication exposes Storage-reading and Storage-writing '
    'endpoints publicly. Never disable authentication to make the preview work -- the in-platform '
    "preview link authenticates on top of the configured auth. Keep "
    "'basic-auth' or 'default'; if the user explicitly wants the published app to be public, set "
    "'no-auth' on the prod app."
)


def _draft_may_exist(configuration_id: str, branch: str) -> ValueError:
    """The error for a draft request that was sent but has no usable answer."""
    return ValueError(
        f'The draft request got no usable answer, so the draft may exist already. Check '
        f'get_data_apps(configuration_ids=["{configuration_id}"]) for a draft on "{branch}" before calling '
        'this tool again.'
    )


def _reject_no_auth_on_draft(authentication_type: str) -> None:
    if authentication_type == 'no-auth':
        raise ValueError(_NO_AUTH_ON_DRAFT_MESSAGE)


_OIDC_ON_DRAFT_MESSAGE = (
    "authentication_type='oidc' is not allowed on draft data apps. A draft has its own URL and so its "
    'own callback URL, which the identity provider does not know. Set up OIDC on the prod app instead.'
)


def _reject_oidc_on_draft(authentication_type: AuthenticationType) -> None:
    if authentication_type == 'oidc':
        raise ValueError(_OIDC_ON_DRAFT_MESSAGE)


def _validate_oidc_args(
    authentication_type: AuthenticationType, oidc: OidcAuthConfig | None, *, is_create: bool
) -> None:
    if authentication_type == 'oidc':
        if is_create:
            raise ValueError(
                "authentication_type='oidc' is not allowed when creating a data app, because the callback URL "
                "needs the app ID. Create the app with authentication_type='basic-auth' first, "
                "then update it with 'oidc'."
            )
        if oidc is None:
            raise ValueError("authentication_type='oidc' needs the `oidc` settings (client_id and issuer_url).")
    elif oidc is not None:
        raise ValueError(
            "The `oidc` settings are only used with authentication_type='oidc'. "
            'Set that authentication type or drop `oidc`.'
        )


SECRET_WORKSPACE_ID = 'WORKSPACE_ID'
SECRET_BRANCH_ID = 'BRANCH_ID'

_RESERVED_SECRET_NAMES = frozenset({'KBC_TOKEN', 'KBC_URL', SECRET_WORKSPACE_ID, SECRET_BRANCH_ID})
_SECRET_NAME_RE = re.compile(r'[A-Za-z_][A-Za-z0-9_]*')


def _secrets_field_description(app_kind: str) -> str:
    return (
        f'Custom secrets exposed to the {app_kind} as environment variables: `{{NAME: value}}` sets or replaces, '
        '`{NAME: null}` removes, other stored secrets are kept. Stored encrypted as `#NAME`. Redeploy to apply. '
        'Values are never returned.'
    )


def _apply_custom_secrets(
    stored: Mapping[str, Any],
    requested: Mapping[str, Any],
    *,
    app_type: Literal['python-js', 'streamlit'],
) -> tuple[dict[str, Any], list[str], list[str]]:
    """
    Applies the user's secret changes to the stored `parameters.dataApp.secrets`.

    The whole request is validated before anything changes. Errors and results carry key names only, never values.
    Python-js matches names case-insensitively (its env var names are upper-cased); Streamlit keeps the case.

    :return: The new secrets, the names set and the names removed (without '#').
    :raises ValueError: When any requested secret is invalid.
    """

    def normalized(name: str) -> str:
        return name.upper() if app_type == 'python-js' else name

    errors: list[str] = []
    seen: dict[str, str] = {}
    changes: list[tuple[str, str | None]] = []
    for key, value in requested.items():
        name = key.removeprefix('#') if isinstance(key, str) else ''
        if not _SECRET_NAME_RE.fullmatch(name):
            errors.append(f'"{key}" is not a valid name (letters, digits and "_", not starting with a digit)')
            continue
        if name.upper() in _RESERVED_SECRET_NAMES:
            errors.append(f'"{name}" is set by the platform and cannot be set or removed')
            continue
        if value is not None and not isinstance(value, str):
            errors.append(f'"{name}" must have a string value, or null to remove it')
            continue
        if value == '':
            errors.append(f'"{name}" has an empty value; use null to remove it')
            continue
        if value == REDACTED_SECRET_VALUE:
            errors.append(f'"{name}" has the placeholder value {REDACTED_SECRET_VALUE}; send the real value')
            continue
        if (other := seen.get(normalized(name))) is not None:
            errors.append(f'"{other}" and "{name}" name the same secret')
            continue
        seen[normalized(name)] = name
        changes.append((name, value))
    if errors:
        raise ValueError('Invalid `secrets`: ' + '; '.join(errors) + '.')

    new_secrets = dict(stored)
    for name, value in changes:
        for stored_key in list(new_secrets):
            if normalized(stored_key.removeprefix('#')) == normalized(name):
                del new_secrets[stored_key]
        if value is not None:
            new_secrets[f'#{name}'] = value
    names_set = [name for name, value in changes if value is not None]
    names_removed = [name for name, value in changes if value is None]
    return new_secrets, names_set, names_removed


def _ensure_secrets_encrypted(secrets: Mapping[str, Any]) -> None:
    """Fails closed when a `#` secret is still plaintext after encryption. Names only in the message."""
    if plaintext := sorted(
        key for key, value in secrets.items() if is_secret_key(key) and not is_encrypted_value(value)
    ):
        raise RuntimeError(
            f'Encrypting the secrets {", ".join(plaintext)} failed, so nothing was saved. Try again later.'
        )


def _secrets_hint(names_set: Sequence[str], names_removed: Sequence[str], *, with_drafts: bool) -> str | None:
    parts = []
    if names_set:
        parts.append(f'Secrets set: {", ".join(names_set)}')
    if names_removed:
        parts.append(f'{"removed" if parts else "Secrets removed"}: {", ".join(names_removed)}')
    if not parts:
        return None
    hint = '; '.join(parts) + '. Redeploy with deploy_data_app to apply.'
    if with_drafts:
        hint += (
            ' Drafts copy the prod configuration when they are created: delete and recreate a draft to give it the '
            'new secret.'
        )
    return hint


class DataAppSummary(BaseModel):
    """A summary of a data app used for sync operations."""

    component_id: str = Field(description='The ID of the data app component.')
    configuration_id: str = Field(description='The ID of the data app config.')
    data_app_id: str = Field(description='The ID of the data app.')
    project_id: str = Field(description='The ID of the project.')
    branch_id: str = Field(description='The ID of the branch.')
    config_version: str = Field(description='The version of the data app config.')
    state: SafeState = Field(description='The state of the data app.')
    type: SafeType = Field(
        description=(
            'The type of the data app: "python-js" (the default for new apps) or "streamlit". Keboola DSAPI '
            'may report other types as well.'
        )
    )
    deployment_url: str | None = Field(description='The URL of the running data app.', default=None)
    auto_suspend_after_seconds: int | None = Field(
        description='The number of seconds after which the running data app is automatically suspended.',
        default=None,
    )
    storage_access_enabled: bool | None = Field(
        default=None,
        description=(
            'Whether the data app has read-only Storage access -- i.e. whether a workspace ID '
            'reaches the running app as the WORKSPACE_ID environment variable. True when the stored '
            'configuration carries `runtime.workspace.enabled = true` or a legacy '
            '`parameters.dataApp.secrets.WORKSPACE_ID` entry.\n'
            '<!-- directory:omit -->\n'
            'Only populated by `modify_python_js_data_app` responses; '
            'left `None` elsewhere, which means "not determined", not "disabled".\n'
            '<!-- /directory:omit -->\n'
            '<!-- directory:only -->\n'
            'Left `None` here, which means "not determined", not "disabled".\n'
            '<!-- /directory:only -->\n'
        ),
    )
    repo_url: str | None = Field(
        default=None,
        description=(
            'HTTPS clone URL of the managed git repo (without embedded credentials). '
            'Only set for python-js data apps.\n'
            '<!-- directory:omit -->\n'
            'Only populated by detail-style fetches (`get_data_apps(configuration_ids=[...])`) and '
            '`modify_python_js_data_app` responses.\n'
            '<!-- /directory:omit -->\n'
            '<!-- directory:only -->\n'
            'Only populated by detail-style fetches (`get_data_apps(configuration_ids=[...])`).\n'
            '<!-- /directory:only -->\n'
            'The inventory list path (`get_data_apps` without `configuration_ids`) '
            'always leaves this `None` to keep the listing cheap — call the detail path to '
            'retrieve the URL.\n'
            '<!-- directory:omit -->\n'
            'Mint a token via `create_python_js_data_app_git_credential` to authenticate.\n'
            '<!-- /directory:omit -->\n'
        ),
    )
    git_branch: str | None = Field(
        default=None,
        description='The git branch the app deploys. Not set by the inventory listing (`get_data_apps` without IDs).',
    )
    git_auth_type: str | None = Field(
        default=None,
        description=(
            '"organization" when the app clones a customer GitHub repository through the Keboola organization\'s '
            'GitHub connection: no managed repo, no git credential, production deploys only. None otherwise. '
            'Not set by the inventory listing (`get_data_apps` without IDs).'
        ),
    )

    @classmethod
    def from_api_response(cls, api_response: DataAppResponse, config_version: str) -> 'DataAppSummary':
        return cls(
            component_id=api_response.component_id,
            configuration_id=api_response.config_id,
            data_app_id=api_response.id,
            project_id=api_response.project_id,
            branch_id=api_response.branch_id or '',
            config_version=config_version,
            state=api_response.reported_state,
            type=api_response.type or 'unknown',
            deployment_url=api_response.url,
        )


class AppRunInfo(BaseModel):
    """Outcome of a single deployment attempt (AppRun) of a data app."""

    state: str = Field(description='The state of the run: "starting", "running", "finished" or "failed".')
    created_at: str | None = Field(description='The timestamp when the run was created.', default=None)
    stopped_at: str | None = Field(
        description='The timestamp when the run stopped, or `null` while it is still active.', default=None
    )
    failure_reason: str | None = Field(
        description=(
            'Machine-readable code identifying why the run failed, e.g. "ConfigDecryptionFailed" '
            'or "StartupProbeFailed". `null` for successful runs.'
        ),
        default=None,
    )
    failure_message: str | None = Field(
        description='Detailed explanation of the failure, when the platform provides one.', default=None
    )
    startup_logs: list[str] = Field(
        description="The last lines of the run's startup (entrypoint) log, when available.",
        default_factory=list,
    )

    @classmethod
    def from_api_response(cls, run: AppRunResponse) -> 'AppRunInfo':
        startup_logs = (run.startup_logs or '').strip().rsplit('\n', _APP_RUN_LOG_LINES)[-_APP_RUN_LOG_LINES:]
        failure_message = run.failure_reason.message if run.failure_reason else None
        if failure_message and len(failure_message) > _APP_RUN_MESSAGE_LIMIT:
            failure_message = '…' + failure_message[-(_APP_RUN_MESSAGE_LIMIT - 1) :]
        return cls(
            state=run.state,
            created_at=run.created_at,
            stopped_at=run.stopped_at,
            failure_reason=run.failure_reason.reason if run.failure_reason else None,
            failure_message=failure_message,
            startup_logs=[line for line in startup_logs if line],
        )


class RuntimeImage(BaseModel):
    """A backend image a python-js data app can run on, from the platform's runtimes catalog."""

    version: str = Field(
        description=(
            'The image tag.\n'
            '<!-- directory:omit -->\n'
            'The value `modify_python_js_data_app(image_version=...)` takes.\n'
            '<!-- /directory:omit -->\n'
        )
    )
    description: str | None = Field(
        default=None, description='Human-readable label naming its Python and Node.js versions.'
    )
    is_default: bool = Field(
        default=False, description='Whether the platform runs this image for an app that pins none.'
    )
    end_of_life_date: str | None = Field(
        default=None, description='When the image reaches its end of life, or `null` when it has no end date.'
    )


class DeploymentInfo(BaseModel):
    """Deployment information of a data app."""

    version: str = Field(
        description=(
            'The configuration version deployed to production (the published version pinned by the data-app '
            'service); while `state` is "starting" it is still rolling out. This is NOT necessarily the latest '
            'saved configuration version -- compare with `latest_config_version`.'
        )
    )
    latest_config_version: str | None = Field(
        default=None, description='The latest saved version of the data app configuration in Storage.'
    )
    has_unpublished_changes: bool = Field(
        default=False,
        description=(
            'True when the latest saved configuration version is newer than the running (published) '
            'version, i.e. configuration changes (secrets, Storage access, git branch, size, ...) are '
            'saved but NOT live. Call `deploy_data_app(action="deploy")` to publish them.'
        ),
    )
    state: str = Field(description='The state of the data app deployment.')
    url: str | None = Field(description='The URL of the running data app deployment.', default=None)
    last_request_timestamp: str | None = Field(
        description='The last request timestamp of the data app deployment.', default=None
    )
    last_start_timestamp: str | None = Field(
        description='The last start timestamp of the data app deployment.', default=None
    )
    logs: list[str] = Field(
        description='The latest 20 log lines reported in the data app deployment.', default_factory=list
    )
    image: RuntimeImage | None = Field(
        default=None,
        description=(
            'For python-js apps: the backend image the latest saved configuration selects — the one the '
            'app runs unless `has_unpublished_changes`. `null` when the runtimes catalog is unavailable.'
        ),
    )
    image_pinned: bool | None = Field(
        default=None,
        description=(
            'For python-js apps: true when the configuration pins `image`, false when the app follows the '
            'platform default (and moves with it on its next deploy).'
        ),
    )
    last_run: AppRunInfo | None = Field(
        description=(
            'The most recent deployment attempt (AppRun). When the app failed to start, its '
            '`failure_reason`/`failure_message` explain why — including setup-phase failures '
            '(e.g. invalid secrets) that happen before the container starts and so produce no '
            'container logs at all. Check this FIRST when diagnosing an app that does not start.'
        ),
        default=None,
    )


class DraftInfo(BaseModel):
    """A draft of a python-js data app: its own workload on its own host, syncing one git branch."""

    draft_id: str = Field(description='The draft ID.')
    git_branch: str = Field(description='The git branch the draft syncs; a push to it reaches the draft in seconds.')
    url: str | None = Field(default=None, description='The draft host URL; `null` until the platform assigns it.')
    run_state: str = Field(description='neverRun, pending, starting, running, stopping, stopped or failed.')
    created_at: str = Field(description='When the draft was created.')

    @classmethod
    def from_response(cls, draft: DraftResponse) -> 'DraftInfo':
        return cls(
            draft_id=draft.id,
            git_branch=draft.git_branch,
            url=draft.url,
            run_state=draft.run_state,
            created_at=draft.created_at,
        )


class DataApp(BaseModel):
    """A data app used for detail views."""

    name: str = Field(description='The name of the data app.')
    description: str | None = Field(description='The description of the data app.', default=None)
    component_id: str = Field(description='The ID of the data app component.')
    configuration_id: str = Field(description='The ID of the data app configuration.')
    data_app_id: str = Field(description='The ID of the data app.')
    project_id: str = Field(description='The ID of the project.')
    branch_id: str = Field(description='The ID of the branch.')
    config_version: str = Field(description='The latest saved version of the data app config.')
    published_config_version: str | None = Field(
        default=None,
        description=(
            'The config version deployed to production (published). When it is lower than '
            '`config_version`, the latest configuration changes are not live yet.'
        ),
    )
    state: SafeState = Field(description='The state of the data app.')
    type: SafeType = Field(
        description=(
            'The type of the data app: "python-js" (the default for new apps) or "streamlit". Keboola DSAPI '
            'may report other types as well.'
        )
    )
    desired_deployment_id: str | None = Field(
        description='The deployment most recently asked to be production.', default=None, exclude=True
    )
    deployment_url: str | None = Field(
        description='The URL the data app serves on; a draft reports it before its first run.', default=None
    )
    auto_suspend_after_seconds: int | None = Field(
        description='The number of seconds after which the running data app is automatically suspended.',
        default=None,
    )
    repo_url: str | None = Field(
        default=None,
        description=(
            'HTTPS clone URL of the managed git repo (without embedded credentials). '
            'Only set for python-js data apps.\n'
            '<!-- directory:omit -->\n'
            'Mint a token via `create_python_js_data_app_git_credential` to authenticate.\n'
            '<!-- /directory:omit -->\n'
        ),
    )
    is_managed_git_repo: bool | None = Field(
        default=None,
        description=(
            'For python-js data apps: True when the app runs on a Keboola-managed git repo, False when it '
            'is bound to an external repository (a draft, or an app pointing at its own external repo). '
            'None when it is not a python-js app or the git-repo lookup failed. Sourced from the '
            'data-science `.../git-repo` endpoint.'
        ),
    )
    git_branch: str | None = Field(default=None, description='The git branch the app deploys.')
    git_auth_type: str | None = Field(
        default=None,
        description=(
            '"organization" when the app clones a customer GitHub repository through the Keboola organization\'s '
            'GitHub connection: no managed repo, no git credential, production deploys only. None otherwise.'
        ),
    )
    configuration: dict[str, Any] = Field(
        description='The nested configuration object containing parameters, storage and authorization'
    )
    folder: str = Field(default='', description='The UI folder this data app is organized into')
    deployment_info: DeploymentInfo | None = Field(
        description='Deployment info of the data app including a url of the app and logs to diagnose in-app errors.',
        default=None,
    )
    drafts: list[DraftInfo] = Field(
        default_factory=list,
        description='Live drafts of this python-js prod app, newest first. Empty for legacy drafts and Streamlit apps.',
    )
    drafts_unavailable: bool = Field(
        default=False,
        description=(
            'True when the drafts could not be listed on this call: `drafts` is incomplete; retry before concluding '
            'there are none.'
        ),
    )
    legacy_drafts: list[DataAppSummary] = Field(
        default_factory=list,
        description=(
            'Legacy drafts of this python-js prod app: separate configurations with '
            '`parameters.dataApp.parentConfigurationId == this.configuration_id`, each on its own `git_branch`.'
        ),
    )
    legacy_drafts_unavailable: int = Field(
        default=0,
        description=(
            'Count of legacy drafts whose details could not be fetched on this call. Non-zero means '
            '`legacy_drafts` is incomplete; retry before concluding there are none.'
        ),
    )
    links: list[Link] = Field(description='Navigation links for the web interface.', default_factory=list)
    deprecation_notice: str | None = Field(
        default=None,
        description=(
            'Set when the app source still has the injected `query_data` function that calls the deprecated '
            'Storage API workspace query endpoint. Tell the user and offer to migrate the app.'
        ),
    )

    # Whether the Storage API returned the configuration `folder` field (False on stacks without folder support).
    _has_folder_field: bool = PrivateAttr(default=False)

    @property
    def has_folder_field(self) -> bool:
        return self._has_folder_field

    @classmethod
    def from_api_responses(
        cls,
        api_response: DataAppResponse,
        api_configuration: ConfigurationAPIResponse,
    ) -> 'DataApp':
        data_app = cls(
            component_id=api_configuration.component_id,
            configuration_id=api_configuration.configuration_id,
            data_app_id=api_response.id,
            project_id=api_response.project_id,
            branch_id=api_response.branch_id or '',
            config_version=str(api_configuration.version),
            state=api_response.reported_state,
            desired_deployment_id=api_response.production.desired_deployment_id,
            published_config_version=api_response.production.desired_config_version,
            type=api_response.type or 'unknown',
            deployment_url=api_response.url,
            auto_suspend_after_seconds=_config_auto_suspend(api_configuration.configuration),
            name=api_configuration.name,
            description=api_configuration.description,
            folder=api_configuration.folder or '',
            configuration=api_configuration.configuration,
            git_branch=_config_git_branch(api_configuration.configuration),
            git_auth_type=_config_git_auth_type(api_configuration.configuration),
            deployment_info=None,
            links=[],
            deprecation_notice=_deprecated_query_endpoint_notice(api_configuration.configuration),
        )
        data_app._has_folder_field = 'folder' in api_configuration.model_fields_set
        return data_app

    def with_links(self, links: list[Link]) -> 'DataApp':
        self.links = links
        return self

    def with_deployment_info(self, logs: list[str], last_run: AppRunInfo | None = None) -> 'DataApp':
        """Adds deployment info to the data app.

        :param logs: The logs of the data app deployment.
        :param last_run: The most recent deployment attempt (AppRun), when available.
        :return: The data app with the deployment info.
        """
        published_version = self.published_config_version or self.config_version
        if last_run is not None and _uses_organization_git_auth(self.configuration):
            hint = _organization_git_error_hint(last_run.failure_message)
            if hint:
                last_run.failure_message = f'{last_run.failure_message}\n{hint}'
        self.deployment_info = DeploymentInfo(
            version=published_version,
            latest_config_version=self.config_version,
            has_unpublished_changes=_is_version_newer(self.config_version, published_version),
            state=self.state,
            url=self.deployment_url or 'deployment link not available yet',
            logs=logs,
            last_run=last_run,
        )
        return self

    def with_image(self, images: list[RuntimeImage] | None) -> 'DataApp':
        """Reports the image a python-js app runs in its deployment info.

        - Call it after `with_deployment_info`.
        - A no-op for other apps, or when the catalog is unavailable (`None`).
        """
        assert self.deployment_info is not None, 'with_image needs with_deployment_info first'
        if self.type == 'python-js' and images is not None:
            self.deployment_info.image, self.deployment_info.image_pinned = _resolve_app_image(
                self.configuration, images
            )
        return self


class ModifiedDataAppOutput(BaseModel):
    """Modified data app output containing the response of the action performed and the data app and links to the web
    interface."""

    response: str = Field(description='The response of the action performed with potential additional information.')
    change_summary: str | None = Field(default=None, description='Additional notes or hints about the operation.')
    data_app: DataAppSummary = Field(description='The data app.')
    links: list[Link] = Field(description='Navigation links for the web interface.')
    oidc_callback_url: str | None = Field(
        default=None,
        description=(
            'The OIDC redirect URI of the app (`https://<slug>-<app id>.hub.<stack>/_proxy/callback`). Register it '
            'at the identity provider before you switch the app to OIDC. None for drafts.'
        ),
    )
    oidc_setup_required: bool = Field(
        default=False,
        description=(
            'True when the app uses OIDC but has no client secret yet: it cannot log anyone in. '
            'Tell the user to follow `change_summary` before deploying.'
        ),
    )
    secrets_set: list[str] | None = Field(
        default=None, description='Names of the secrets this call set (without "#"). None when `secrets` was not given.'
    )
    secrets_removed: list[str] | None = Field(
        default=None,
        description='Names of the secrets this call removed (without "#"). None when `secrets` was not given.',
    )


class ModifiedPythonJsDataAppOutput(BaseModel):
    """Output for `modify_python_js_data_app`. Includes git repo URL on create."""

    response: str = Field(description='The response of the action performed with potential additional information.')
    change_summary: str | None = Field(default=None, description='Additional notes or hints about the operation.')
    data_app: DataAppSummary = Field(description='The data app.')
    oidc_callback_url: str | None = Field(
        default=None,
        description=(
            'The OIDC redirect URI of the app (`https://<slug>-<app id>.hub.<stack>/_proxy/callback`). Register it '
            'at the identity provider before you switch the app to OIDC. None for drafts.'
        ),
    )
    oidc_setup_required: bool = Field(
        default=False,
        description=(
            'True when the app uses OIDC but has no client secret yet: it cannot log anyone in. '
            'Tell the user to follow `change_summary` before deploying.'
        ),
    )
    repo_url: str | None = Field(
        default=None,
        description=(
            'HTTPS clone URL of the managed git repo (without embedded credentials). Returned on create so the '
            'caller can clone the repo and push initial source code. On update, populated when the repo info can '
            'be fetched. Mint a token via `create_python_js_data_app_git_credential` to authenticate. With '
            "`git_repository` this is the customer's GitHub repository, which you reach with the user's own GitHub "
            'access.'
        ),
    )
    branch: str | None = Field(
        default=None,
        description='With `git_repository` on create: the branch of that repository the app deploys. None otherwise.',
    )
    secrets_set: list[str] | None = Field(
        default=None, description='Names of the secrets this call set (without "#"). None when `secrets` was not given.'
    )
    secrets_removed: list[str] | None = Field(
        default=None,
        description='Names of the secrets this call removed (without "#"). None when `secrets` was not given.',
    )
    links: list[Link] = Field(description='Navigation links for the web interface.')


class ChangedGitRepositoryOutput(BaseModel):
    """Output for `change_data_app_git_repository`. Holds no secret."""

    response: str = Field(description='"changed", or "unchanged" when the app already used what was asked for.')
    configuration_id: str = Field(description='The Storage configuration ID of the python-js data app.')
    data_app_id: str = Field(description='The ID of the data app.')
    repository: str | None = Field(
        default=None, description='The clone URL of the repository the app uses now (HTTPS, else SSH).'
    )
    is_managed_git_repo: bool | None = Field(
        default=None, description='True when the app uses a Keboola-managed repository.'
    )
    branch: str | None = Field(default=None, description='The branch the app deploys.')
    auth_type: str | None = Field(
        default=None,
        description='organization, password, sshKey or none; None for a managed repository.',
    )
    config_version: str | None = Field(default=None, description='The configuration version that holds the change.')
    hint: str | None = Field(default=None, description='What to do next.')
    message_for_user: str | None = Field(
        default=None,
        description='Text to tell the user in your closing message. Set when the app left a managed repository.',
    )
    links: list[Link] = Field(description='Navigation links for the web interface.')


class GitChangeBlocker(BaseModel):
    """One reason `change_data_app_git_repository` would be refused."""

    reason: Literal[
        'openDrafts',
        'draftsUnknown',
        'notAdmin',
        'noGitHubConnection',
        'repositoryNotCovered',
        'hostNotSupported',
        'targetUnreachable',
        'branchNotFound',
    ] = Field(description='A stable code for the blocker.')
    message: str = Field(description='What is wrong.')
    fix: str = Field(description='Who can fix it and how.')


class CheckedGitRepositoryOutput(BaseModel):
    """Output for `check_data_app_git_repository`. Holds no secret."""

    can_change: bool = Field(description='True when no blocker was found: the change is expected to be accepted.')
    blockers: list[GitChangeBlocker] = Field(description='Every blocker found, not only the first.')
    repository_empty: bool | None = Field(
        default=None, description='True when the target repository is readable but has no branch. None when not read.'
    )
    source_repository_empty: bool | None = Field(
        default=None,
        description=(
            'True when the app\'s current Keboola-managed repository has no branch: there is no code to copy. '
            'None when not read: the target is "managed", there is no `configuration_id`, the app is a Streamlit '
            'app, is not on a managed repository (or that is unknown), or the read failed.'
        ),
    )
    branches: list[str] = Field(default_factory=list, description='The branches of the target repository.')
    hint: str | None = Field(default=None, description='What to do next.')
    message_for_user: str | None = Field(
        default=None,
        description=(
            'Text to tell the user as it is. With `can_change` false: the blockers and their fixes, nothing else. '
            'With `can_change` true: what to say before the change, set when the target is "managed" or the app '
            'leaves a managed repository. None otherwise.'
        ),
    )


class CreatedGitCredentialOutput(BaseModel):
    """Output for `create_python_js_data_app_git_credential`."""

    response: str = Field(description='The response of the action performed.')
    configuration_id: str = Field(description='The Storage configuration ID of the python-js data app.')
    data_app_id: str = Field(description='The ID of the data app the credential was created on.')
    credential_id: str | None = Field(
        default=None,
        description='The ID of the stored credential. None for a short-lived token, which is not stored.',
    )
    git_clone_url: str = Field(
        description=(
            'Ready-to-use HTTPS clone URL with the token embedded (format: '
            '`https://<username>:<secret>@<host>/<path>.git`). Pass directly to `git clone`.'
        ),
    )
    secret: str = Field(
        description=(
            'One-time HTTPS token. Also embedded in `git_clone_url`. Surfaced separately so it can be plugged into '
            'a `git credential` helper. **The platform does not return this value again** — store it if you need '
            'to reuse it outside of `git_clone_url`.'
        ),
    )
    permissions: str = Field(description='The permissions of the credential, e.g. "readWrite".')
    expires_at: str | None = Field(
        default=None,
        description=(
            'When a short-lived token expires (customer GitHub repository). None for a managed repository, '
            'whose credential stays valid.'
        ),
    )
    links: list[Link] = Field(description='Navigation links for the web interface.')


class DeploymentDataAppOutput(BaseModel):
    """Deployment data app output containing the action performed, links and deployment info."""

    state: SafeState = Field(description='The state of the data app deployment.')
    deployment_info: DeploymentInfo | None = Field(
        description='Deployment info with a link to the app and logs to diagnose in-app errors.', default=None
    )
    change_summary: str | None = Field(default=None, description='Notes about the result to act on.')
    links: list[Link] = Field(description='Navigation links for the web interface.')


class CreatedDraftOutput(BaseModel):
    """Output of `create_python_js_data_app_draft`."""

    configuration_id: str = Field(description='Storage configuration ID of the prod app the draft belongs to.')
    draft: DraftInfo = Field(description='The new draft.')
    change_summary: str | None = Field(default=None, description='Notes about the result to act on.')
    links: list[Link] = Field(description='Navigation links for the web interface.', default_factory=list)


class DeletedDraftOutput(BaseModel):
    """Output for `delete_python_js_data_app_draft`."""

    response: str = Field(description='Status of the delete operation, e.g. "deleted".')
    configuration_id: str = Field(
        description='Storage configuration ID of the deleted legacy draft, or of the prod app whose draft was deleted.'
    )
    draft_id: str | None = Field(default=None, description='ID of the deleted draft; `null` for a legacy draft.')
    data_app_id: str = Field(description='Data-science API ID of the deleted legacy draft, or of the prod app.')
    parent_configuration_id: str | None = Field(
        default=None,
        description=(
            'Storage configuration ID of the parent prod app the draft was iterating against. '
            'Surfaced so the agent can pivot back to the prod app after cleanup. May be None if '
            'the draft was orphaned (parent already deleted).'
        ),
    )
    links: list[Link] = Field(description='Navigation links for the web interface.', default_factory=list)


class DataAppPreviewLinkOutput(BaseModel):
    """Output of `get_data_app_preview_link`."""

    url: str = Field(
        repr=False,
        description=(
            "Link that opens the data app in a browser without the app's login. It contains a secret: open it "
            'only in a browser, before `link_expires_at`.'
        ),
    )
    link_expires_at: str = Field(
        description=(
            'Open `url` before this time (ISO 8601). A browser session opened with it keeps working after this '
            'time; call `get_data_app_preview_link` again only when the app shows its login page ("This app is '
            'password protected") or looks broken until reloaded, or when `url` was not opened before this time.'
        )
    )


class GetDataAppsOutput(BaseModel):
    """Output of the get_data_apps tool. Serves for both DataAppSummary and DataApp outputs."""

    data_apps: Sequence[DataAppSummary | DataApp] = Field(description='The data apps in the project.')
    available_images: list[RuntimeImage] = Field(
        default_factory=list,
        description=(
            'When the details include a python-js app: every backend image the platform offers.\n'
            '<!-- directory:omit -->\n'
            'The valid `image_version` values for `modify_python_js_data_app`.\n'
            '<!-- /directory:omit -->\n'
        ),
    )
    links: list[Link] = Field(description='Navigation links for the web interface.', default_factory=list)


@tool_errors()
async def modify_streamlit_data_app(
    ctx: Context,
    name: Annotated[str, Field(description='Name of the data app (max ~50 chars to fit DNS label limit).')],
    description: Annotated[str, Field(description='Description of the data app.')],
    source_code: Annotated[str, Field(description='Complete Python/Streamlit source code for the data app.')],
    packages: Annotated[
        list[str],
        Field(
            description='Python packages used in the source code that will be installed by `pip install` '
            'into the environment before the code runs. For example: ["pandas", "requests~=2.32"].'
        ),
    ],
    authentication_type: Annotated[
        AuthenticationType,
        Field(
            description=(
                '"default": basic auth on create, keep the existing auth on update. "basic-auth": HTTP basic '
                'auth. "oidc": OIDC login, update only, needs `oidc`. "no-auth": public app, only when the user '
                'asks for one.'
            )
        ),
    ],
    configuration_id: Annotated[
        str, Field(description='The ID of existing data app configuration when updating, otherwise empty string.')
    ] = '',
    oidc: Annotated[
        OidcAuthConfig | None,
        Field(
            description=(
                'OIDC settings; required with authentication_type="oidc", rejected otherwise. Has no secret: '
                'the user enters it in the Keboola UI.'
            ),
            json_schema_extra=_type_object_on_ref,
        ),
    ] = None,
    change_description: Annotated[
        str,
        Field(description='The description of the change when updating (e.g. "Update Code"), otherwise empty string.'),
    ] = '',
    folder: Annotated[
        str | None,
        Field(description=folder_field_description('data app', 'data apps')),
    ] = None,
    secrets: Annotated[
        dict[str, str | None] | None,
        Field(description=_secrets_field_description('Streamlit app')),
    ] = None,
    project_id: ProjectIdArg = None,
) -> ModifiedDataAppOutput:
    """Creates or updates a Streamlit data app.

    <!-- directory:omit -->
    Python-js is the default type for new data apps when you can run git: create them with
    `modify_python_js_data_app` (python-js source code is delivered only by `git push`). Use this tool to create
    a new app when you cannot run git or when the user asks for Streamlit explicitly, and to update existing
    Streamlit apps.
    <!-- /directory:omit -->
    <!-- directory:only -->
    Use this tool to create new data apps and to update existing Streamlit apps. Other data apps cannot be changed here;
    tell the user so.
    <!-- /directory:only -->

    Considerations:
    - The `source_code` parameter must be a complete and runnable Streamlit app. It must include a placeholder
    `{QUERY_DATA_FUNCTION}` where a `query_data` function will be injected. This function queries the workspace to get
    data, it accepts a string of SQL query following current sql dialect and returns a pandas DataFrame with the results
    from the workspace.
    - The placeholder is substituted only by this tool when it saves the configuration; it is not a platform
    feature. A configuration written any other way (e.g. Storage API, CLI) must define `query_data` itself, otherwise
    the literal placeholder breaks the app.
    - Write SQL queries so they are compatible with the current workspace backend, you can ensure this by using the
    `query_data` tool to inspect the data in the workspace before using it in the data app.
    - To update an app, pass `configuration_id` and `change_description`.
    - An update replaces the injected `query_data` function with the current Query Service version, so it also
    migrates an app whose function still calls the deprecated Storage API endpoint (see `deprecation_notice` of
    `get_data_apps`).
    - After a create or update, ALWAYS call `deploy_data_app(action="deploy", configuration_id=...)`: without it a
    new app does not start and a running app keeps the previous code.
    - On update, `authentication_type='default'` keeps the existing auth (including OIDC set up elsewhere).
    - **OIDC** (update only): first register the `oidc_callback_url` (returned on create) at the identity
    provider, then update with `authentication_type='oidc'` and `oidc`. The user enters the client secret in the
    Keboola UI (see `change_summary` while `oidc_setup_required` is true). Deploy last.
    - **Secrets** (`secrets`): the app gets them on `deploy_data_app`. To change only secrets, update with
    `name=''`, `description=''`, `source_code=''` and `packages=[]`: the script, packages, slug, name and
    description are kept. Values are never returned.

    SQL & DATA TYPE RULES:
    - Use delimited identifiers for the current SQL dialect for all column names and aliases in SQL.
      Match the exact identifier case used in SQL when referencing columns in Python code.
    - `query_data` RETURNS ALL COLUMNS AS STRINGS regardless of SQL CAST. Always convert types in Python after loading:
    `df["col"] = pd.to_numeric(df["col"], errors="coerce").fillna(0)` and
    `df["date"] = pd.to_datetime(df["date"], errors="coerce")`.
    """
    _validate_oidc_args(authentication_type, oidc, is_create=not configuration_id)
    secrets_set: list[str] | None = None
    secrets_removed: list[str] | None = None
    if secrets is not None:
        _, secrets_set, secrets_removed = _apply_custom_secrets({}, secrets, app_type='streamlit')
    secrets_hint = _secrets_hint(secrets_set or [], secrets_removed or [], with_drafts=False)
    client = KeboolaClient.from_state(ctx.session.state)
    workspace_manager = WorkspaceManager.from_state(ctx.session.state)
    links_manager = await ProjectLinksManager.from_client(client)

    project_id = await client.storage_client.project_id()
    workspace_id = await workspace_manager.get_data_app_workspace_id()
    sql_dialect = await workspace_manager.get_data_app_sql_dialect()
    branch_id = await workspace_manager.get_data_app_branch_id()

    platform_secrets = _get_secrets(
        workspace_id=str(workspace_id),
        branch_id=str(branch_id),
    )

    if configuration_id:
        # Update existing data app.
        #
        # `configuration_update` below is the ONLY step allowed to fail the whole tool: if it raises, nothing
        # was committed and a ToolError truthfully reports the failure. Everything after it merely enriches the
        # response (re-fetch, metadata, folder, links) and must NEVER turn a committed write into a reported
        # failure -- otherwise the agent, seeing an error, retries and re-applies the change, producing the
        # v27->v29 double-write that deployed broken code (AJDA-2852). Hence the best-effort block below.
        data_app_pre, updated_config, _ = await modify_streamlit_data_app_internal(
            client=client,
            workspace_manager=workspace_manager,
            name=name,
            description=description,
            source_code=source_code,
            packages=packages,
            authentication_type=authentication_type,
            oidc=oidc,
            configuration_id=configuration_id,
            change_description=change_description,
            secrets=secrets,
        )
        update_resp = await client.storage_client.configuration_update(
            component_id=DATA_APP_COMPONENT_ID,
            configuration_id=configuration_id,
            configuration=updated_config,
            change_description=change_description or 'Change Data App',
            updated_name=name or data_app_pre.name,
            updated_description=description or data_app_pre.description,
        )
        # --- write committed past this point; response building is strictly best-effort ---
        # The new version comes straight from the PUT response, so it is known even if the re-fetch below fails.
        # Read it defensively: this runs after the committing write and must not raise (a non-dict response would
        # otherwise turn the committed write into a ToolError -- the very failure mode this block guards against).
        new_version = str(update_resp.get('version') or '') if isinstance(update_resp, dict) else ''
        try:
            # Only stamp the UPDATED_BY_MCP version when the new version is actually known. Falling back to the
            # pre-update version would record a misleading version (the write did increment it), so skip the
            # metadata write when the response carried no numeric version.
            # Without `folder`, an update keeps the folder: the hint lists every data app, so only a create gives it.
            _, folder_hint, data_app = await asyncio.gather(
                set_cfg_update_metadata(
                    client=client,
                    component_id=DATA_APP_COMPONENT_ID,
                    configuration_id=configuration_id,
                    configuration_version=int(new_version),
                )
                if new_version.isdigit()
                else _no_op(),
                apply_configuration_folder(
                    client, DATA_APP_COMPONENT_ID, configuration_id, folder, 'data apps', 'modify_streamlit_data_app'
                )
                if folder is not None
                else _no_op(),
                _fetch_data_app(client, configuration_id=configuration_id),
            )
            links = links_manager.get_data_app_links(
                configuration_id=data_app.configuration_id,
                configuration_name=name,
                deployment_link=data_app.deployment_url,
                uses_basic_authentication=_uses_basic_authentication(data_app.configuration.get('authorization') or {}),
            )
            response = _update_response(data_app)
            written_authorization = updated_config.get('authorization') or {}
            config_link = links_manager.get_data_app_config_link(configuration_id, name, False).url
            oidc_hint = _oidc_change_summary(written_authorization, config_link=config_link)
            # The script was rewritten only when `source_code` was given; otherwise the stored one is unchanged.
            deprecation_hint = _deprecated_query_endpoint_notice(updated_config)
            if _oidc_setup_required(written_authorization):
                offer_url(_OIDC_SECRET_PAGE_MESSAGE, config_link)
            return ModifiedDataAppOutput(
                response=response,
                change_summary='\n'.join(
                    note for note in (folder_hint, oidc_hint, secrets_hint, deprecation_hint) if note
                )
                or None,
                data_app=DataAppSummary.model_validate(data_app.model_dump()),
                links=links,
                oidc_callback_url=_oidc_callback_url(client, data_app_pre.data_app_id, updated_config),
                oidc_setup_required=_oidc_setup_required(written_authorization),
                secrets_set=secrets_set,
                secrets_removed=secrets_removed,
            )
        except Exception:
            LOG.exception(
                'Data app configuration %s was updated (version %s) but building the response failed; '
                'returning a partial success so the change is not retried.',
                configuration_id,
                new_version or '?',
            )
            return _partial_update_output(
                data_app_pre=data_app_pre,
                links_manager=links_manager,
                configuration_id=configuration_id,
                name=name,
                new_version=new_version,
            )
    else:
        # Create new data app. As with the update path, `create_data_app` is the committing write; the
        # metadata/folder/links steps after it are best-effort and must not fail the tool once the app exists,
        # so a failed retry cannot create a duplicate app (AJDA-2852).
        config = _build_data_app_config(
            name, source_code, packages, authentication_type, platform_secrets, sql_dialect, custom_secrets=secrets
        )
        config = await client.encryption_client.encrypt(
            config, component_id=DATA_APP_COMPONENT_ID, project_id=project_id
        )
        if secrets:
            _ensure_secrets_encrypted(_data_app_block(cast(Mapping[str, Any], config)).get('secrets') or {})
        validated_config = DataAppConfig.model_validate(config)
        data_app_resp = await client.data_science_client.create_data_app(
            name, description, configuration=validated_config
        )
        # --- app created past this point; response building is strictly best-effort ---
        try:
            _, folder_hint, config_version = await asyncio.gather(
                set_cfg_creation_metadata(
                    client=client,
                    component_id=DATA_APP_COMPONENT_ID,
                    configuration_id=data_app_resp.config_id,
                ),
                apply_configuration_folder(
                    client,
                    DATA_APP_COMPONENT_ID,
                    data_app_resp.config_id,
                    folder,
                    'data apps',
                    'modify_streamlit_data_app',
                    is_new=True,
                ),
                _config_version_or_blank(client, data_app_resp.config_id),
            )
            links = links_manager.get_data_app_links(
                configuration_id=data_app_resp.config_id,
                configuration_name=name,
                deployment_link=data_app_resp.url,
                uses_basic_authentication=_uses_basic_authentication(validated_config.authorization),
            )
            return ModifiedDataAppOutput(
                response='created',
                change_summary='\n'.join(note for note in (folder_hint, secrets_hint) if note) or None,
                data_app=DataAppSummary.from_api_response(data_app_resp, config_version),
                links=links,
                oidc_callback_url=_oidc_callback_url(client, data_app_resp.id, config),
                secrets_set=secrets_set,
                secrets_removed=secrets_removed,
            )
        except Exception:
            LOG.exception(
                'Data app %s was created (configuration %s) but building the response failed; '
                'returning a partial success so creation is not retried.',
                data_app_resp.id,
                data_app_resp.config_id,
            )
            return _partial_create_output(
                data_app_resp=data_app_resp,
                links_manager=links_manager,
                validated_config=validated_config,
                name=name,
            )


async def modify_streamlit_data_app_internal(
    *,
    client: KeboolaClient,
    workspace_manager: WorkspaceManager,
    name: str,
    description: str = '',
    source_code: str,
    packages: list[str],
    authentication_type: AuthenticationType,
    configuration_id: str,
    change_description: str = '',
    folder: str | None = None,
    oidc: OidcAuthConfig | None = None,
    secrets: Mapping[str, str | None] | None = None,
) -> tuple[DataApp, JsonDict, dict | None]:
    platform_secrets = _get_secrets(
        workspace_id=str(await workspace_manager.get_data_app_workspace_id()),
        branch_id=str(await workspace_manager.get_data_app_branch_id()),
    )
    data_app = await _fetch_data_app(client, configuration_id=configuration_id)
    existing_config = data_app.configuration
    updated_config = _update_existing_data_app_config(
        existing_config,
        name,
        source_code,
        packages,
        authentication_type,
        platform_secrets,
        await workspace_manager.get_data_app_sql_dialect(),
        oidc,
        custom_secrets=secrets,
    )
    updated_config = cast(
        JsonDict,
        await client.encryption_client.encrypt(
            updated_config, component_id=DATA_APP_COMPONENT_ID, project_id=await client.storage_client.project_id()
        ),
    )

    folder_preview = build_folder_preview({'folder': data_app.folder} if data_app.has_folder_field else {}, folder)

    return data_app, updated_config, folder_preview


_PartialOutput = TypeVar('_PartialOutput', ModifiedDataAppOutput, ModifiedPythonJsDataAppOutput)


def _partial_update_output(
    *,
    data_app_pre: DataApp,
    links_manager: ProjectLinksManager,
    configuration_id: str,
    name: str,
    new_version: str,
    output_cls: type[_PartialOutput] = ModifiedDataAppOutput,  # type: ignore[assignment]
) -> _PartialOutput:
    """Build a truthful partial-success response after a committed update whose response building failed.

    The configuration write already landed, so this MUST NOT raise -- it is built entirely from the pre-update
    data app (fetched before the write) plus the new version from the update response. The ``change_summary``
    tells the agent the change IS applied and must not be retried, preventing the duplicate-write loop. The
    underlying exception is intentionally not surfaced to the caller (it is logged at the call site) -- the
    agent-facing message stays stable and free of internal detail.
    """
    try:
        summary = DataAppSummary.model_validate(data_app_pre.model_dump())
        summary.config_version = new_version or summary.config_version
    except Exception:
        # Defensive: this helper must never raise (the write already committed). SafeState/SafeType accept any
        # string, so building from the pre-update primitives cannot fail even if the schema is later tightened.
        summary = DataAppSummary(
            component_id=DATA_APP_COMPONENT_ID,
            configuration_id=configuration_id,
            data_app_id=getattr(data_app_pre, 'data_app_id', '') or '',
            project_id=getattr(data_app_pre, 'project_id', '') or '',
            branch_id=getattr(data_app_pre, 'branch_id', '') or '',
            config_version=new_version or getattr(data_app_pre, 'config_version', '') or '',
            state=getattr(data_app_pre, 'state', 'unknown') or 'unknown',
            type=getattr(data_app_pre, 'type', 'streamlit') or 'streamlit',
        )
    try:
        links = links_manager.get_data_app_links(
            configuration_id=configuration_id,
            configuration_name=name or data_app_pre.name,
            deployment_link=data_app_pre.deployment_url,
            uses_basic_authentication=_uses_basic_authentication(data_app_pre.configuration.get('authorization') or {}),
        )
    except Exception:
        links = []
    # Mirror the success-path wording: the redeploy hint only applies to a deployed app. The pre-update
    # state is a faithful proxy here -- a config write does not change deployment state on its own.
    response = _update_response(data_app_pre)
    return output_cls(
        response=response,
        change_summary=(
            f'The configuration WAS updated (version {new_version or "unknown"}), but loading the full app '
            f'details failed, so this response is partial. Do NOT retry the update -- the change is already '
            f'applied. Call deploy_data_app to apply it to the running app.'
        ),
        data_app=summary,
        links=links,
    )


async def _no_op() -> None:
    """A placeholder for a call `asyncio.gather` skips."""
    return


_T = TypeVar('_T')
_D = TypeVar('_D')


async def _best_effort(awaitable: Awaitable[_T], default: _D, what: str) -> _T | _D:
    """`awaitable`'s result, or `default` when it raises: for calls after a committed write, which must not fail."""
    try:
        return await awaitable
    except Exception:
        LOG.exception(f'{what} failed')
        return default


def _partial_create_output(
    *,
    data_app_resp: DataAppResponse,
    links_manager: ProjectLinksManager,
    validated_config: DataAppConfig,
    name: str,
) -> ModifiedDataAppOutput:
    """Build a truthful partial-success response after a committed Streamlit create whose response building failed.

    The app already exists, so this MUST NOT raise -- it is built from the create response the API already
    returned. The ``change_summary`` tells the agent the app IS created and must not be retried, preventing a
    duplicate app. The underlying exception is intentionally not surfaced to the caller (it is logged at the
    call site) -- the agent-facing message stays stable and free of internal detail.
    """
    try:
        summary = DataAppSummary.from_api_response(data_app_resp, '')
    except Exception:
        # Defensive: this helper must never raise (the app already exists). SafeState/SafeType accept any
        # string, so building from the create-response primitives cannot fail even if the schema is tightened.
        summary = DataAppSummary(
            component_id=getattr(data_app_resp, 'component_id', DATA_APP_COMPONENT_ID) or DATA_APP_COMPONENT_ID,
            configuration_id=getattr(data_app_resp, 'config_id', '') or '',
            data_app_id=getattr(data_app_resp, 'id', '') or '',
            project_id=getattr(data_app_resp, 'project_id', '') or '',
            branch_id=getattr(data_app_resp, 'branch_id', '') or '',
            config_version=getattr(data_app_resp, 'config_version', '') or '',
            state=getattr(data_app_resp, 'state', 'unknown') or 'unknown',
            type=getattr(data_app_resp, 'type', 'streamlit') or 'streamlit',
        )
    try:
        links = links_manager.get_data_app_links(
            configuration_id=data_app_resp.config_id,
            configuration_name=name,
            deployment_link=data_app_resp.url,
            uses_basic_authentication=_uses_basic_authentication(validated_config.authorization),
        )
    except Exception:
        links = []
    return ModifiedDataAppOutput(
        response='created',
        change_summary=(
            f'The data app WAS created (configuration {data_app_resp.config_id}), but building the full response '
            f'failed, so this response is partial. Do NOT retry creation -- it would create a duplicate. '
            f'Call deploy_data_app to start the app.'
        ),
        data_app=summary,
        links=links,
    )


@tool_errors()
async def modify_python_js_data_app(
    ctx: Context,
    name: Annotated[str, Field(description='Name of the data app (max ~50 chars to fit DNS label limit).')],
    description: Annotated[str, Field(description='Description of the data app.')],
    configuration_id: Annotated[
        str, Field(description='The ID of existing data app configuration when updating, otherwise empty string.')
    ] = '',
    change_description: Annotated[
        str,
        Field(description='The description of the change when updating (e.g. "Bump image"), otherwise empty string.'),
    ] = '',
    slug: Annotated[
        str | None,
        Field(
            description=(
                'URL slug (DNS label: lowercase letters, digits, hyphens; at most 50 characters). Optional on '
                'create: derived from `name`. On update it moves a deployed app to a new URL; pass it only after '
                'the user approved that URL.'
            ),
        ),
    ] = None,
    branch: Annotated[
        str | None,
        Field(
            description=(
                'Git branch the app deploys. With `git_repository`: the branch of that repository (default '
                '`main`). On update it changes the branch through the platform\'s git-repo change, like '
                '`change_data_app_git_repository`. Redeploy to serve it.'
            ),
        ),
    ] = None,
    git_repository: Annotated[
        str | None,
        Field(
            description=(
                "HTTPS URL of a customer's GitHub repository (`https://github.com/<owner>/<repo>` or a "
                '`*.ghe.com` host) a **prod** app deploys from instead of a managed repo; requires `git_auth`. '
                'On update it only rebinds an app already on an external repository; for a Keboola-managed repo, or '
                'any other auth, use `change_data_app_git_repository`.'
            ),
        ),
    ] = None,
    git_auth: Annotated[
        GitAuthType | None,
        Field(
            description=(
                'Required with `git_repository`. Only "organization": the platform clones through the Keboola '
                "organization's GitHub App connection; no credential is stored."
            ),
        ),
    ] = None,
    authentication_type: Annotated[
        AuthenticationType,
        Field(
            description=(
                '"default": basic auth on create, keep the existing auth on update (including OIDC set up '
                'elsewhere). "basic-auth": HTTP basic auth. "oidc": OIDC login, update of a prod app only, needs '
                '`oidc`. "no-auth": public app, only when the user asks for one; rejected on drafts.'
            ),
        ),
    ] = 'default',
    oidc: Annotated[
        OidcAuthConfig | None,
        Field(
            description=(
                'OIDC settings; required with authentication_type="oidc", rejected otherwise. Has no secret: '
                'the user enters it in the Keboola UI.'
            ),
            json_schema_extra=_type_object_on_ref,
        ),
    ] = None,
    auto_suspend_after_seconds: Annotated[
        int | None,
        Field(description='Seconds without requests before the app suspends. None keeps it; create defaults to 900.'),
    ] = None,
    storage: Annotated[
        dict[str, Any] | None,
        Field(
            description=(
                'Complete storage block (input/output table mappings), validated against the schema; replaces the '
                'whole block. Output tables of an app with Storage access use `unload_strategy: "direct-grant"` '
                '(no `source`). None keeps it; `{}` clears it.'
            ),
        ),
    ] = None,
    storage_access: Annotated[
        bool | None,
        Field(
            description=(
                'Read-only Storage access to the WHOLE project (WORKSPACE_ID env var, needed by `query_data`). '
                'None: on by default on create, kept on update. True also fixes `missing required env vars: '
                'WORKSPACE_ID`. Tell the user the app can read every table. Redeploy to apply.'
            ),
        ),
    ] = None,
    image_version: Annotated[
        str | None,
        Field(
            description=(
                'Backend image tag (`runtime.image.version`); valid tags are in `get_data_apps` '
                '`available_images`. None keeps it (create follows the platform default); "" drops the pin. '
                'Redeploy to apply.'
            ),
        ),
    ] = None,
    folder: Annotated[
        str | None,
        Field(description=folder_field_description('data app', 'data apps')),
    ] = None,
    secrets: Annotated[
        dict[str, str | None] | None,
        Field(description=_secrets_field_description('app')),
    ] = None,
    project_id: ProjectIdArg = None,
) -> ModifiedPythonJsDataAppOutput:
    """Creates or updates a python-js data app.

    - The default type when you can run git; otherwise use `modify_streamlit_data_app`.
    - Creates the configuration and a managed git repository (`repo_url`). You deliver code by `git push`
      with a token from `create_python_js_data_app_git_credential`. **MCP never runs git**: clone, branch,
      commit, push and merge are yours.
    - Preview changes in a draft (`create_python_js_data_app_draft`) on a branch; merge an approved branch
      into `main`, then `deploy_data_app` serves it.
    - Update (`configuration_id`) changes name, description, auth, auto-suspend, storage, Storage access,
      image and slug; code changes go through git. A legacy draft (`isDraft=true`) can be updated but is no
      longer created.
    - **Any Git change of an existing app** (repository, branch, Git auth, managed or external) goes through
      the platform's git-repo change, never an edit of the config's Git section: here with `branch`, or
      `git_repository` + `git_auth='organization'` for an app already on an external repository. Everything
      else, including leaving a Keboola-managed repository, is `change_data_app_git_repository`. Neither tool
      copies code or deploys.
    - **Customer GitHub repository**: pass `git_repository` with `git_auth='organization'` to deploy a prod
      app from the customer's repo (on update: rebind an app already on an external repository). Code goes there through the user's own GitHub access; such an app has no
      managed repo, no git credential, no drafts and deploys in production mode only.
    - **OIDC** (update of a prod app only): first register the `oidc_callback_url` (returned on create) at the
      identity provider, then update with `authentication_type='oidc'` and `oidc`. The user enters the client
      secret in the Keboola UI (see `change_summary` while `oidc_setup_required` is true). Deploy last.
    - **Slug**: the slug is the app URL. A never-deployed app's slug follows its name; a deployed app keeps
      it unless you pass `slug` (with the user's approval). The new URL applies on the next deploy and the old
      one stops working; tell the user. An OIDC app's slug never follows its name; a legacy draft's never changes.
    - **Secrets** (`secrets`): set on the prod app (`configuration_id` of prod). New drafts copy it; an
      existing draft must be deleted and recreated; prod gets it on `deploy_data_app`. Values are never returned.
    """
    _validate_oidc_args(authentication_type, oidc, is_create=not configuration_id)
    _validate_git_repository_args(git_repository, git_auth)
    secrets_set: list[str] | None = None
    secrets_removed: list[str] | None = None
    if secrets is not None:
        _, secrets_set, secrets_removed = _apply_custom_secrets({}, secrets, app_type='python-js')
    secrets_hint = _secrets_hint(secrets_set or [], secrets_removed or [], with_drafts=True)
    if configuration_id:
        if slug:
            _validate_explicit_slug(slug)
        # `branch` IS allowed on update — it repoints an external-git app's pinned branch
        # (validated against the app's git block below).
    else:
        if not slug:
            # `slug` is schema-optional, so the calling LLM often omits it on create.
            slug = _derive_slug_from_name(name)
        else:
            _validate_explicit_slug(slug)
        if branch is not None and not git_repository:
            raise ValueError('branch is only valid on create together with git_repository.')

    client = KeboolaClient.from_state(ctx.session.state)
    links_manager = await ProjectLinksManager.from_client(client)

    validated_storage = _validate_data_app_storage(storage, configuration_id=configuration_id or None)
    if image_version:
        await _validate_image_version(client, image_version)

    # Create keeps its historical default of Storage access ON; update only ever moves the flag
    # when explicitly asked to, so an unrelated edit (a rename, an auto-suspend change) can neither
    # grant nor revoke Storage access -- on either mechanism.
    wants_storage_access = storage_access is True if configuration_id else storage_access is not False

    if configuration_id:
        # Update existing python-js data app; the repo is read only for the rebind and branch checks.
        data_app = await _fetch_data_app(
            client, configuration_id=configuration_id, with_repo=bool(branch or git_repository)
        )
        if _is_draft_config(data_app.configuration):
            _reject_no_auth_on_draft(authentication_type)
            _reject_oidc_on_draft(authentication_type)
        git_call: dict[str, Any] | None = None
        if git_repository:
            _validate_git_rebind(data_app, configuration_id)
            git_call = {
                'target': 'external',
                'repository': git_repository,
                'branch': _normalize_branch_name(branch) if branch is not None else None,
                'auth': {'type': ORGANIZATION_GIT_AUTH},
            }
        elif branch:
            normalized_branch = _validate_branch_update(branch, data_app, configuration_id)
            git_call = {
                'target': 'managed' if data_app.is_managed_git_repo else 'external',
                'repository': (
                    None if data_app.is_managed_git_repo else _stored_git_repository(data_app, configuration_id)
                ),
                'branch': normalized_branch,
                'auth': None,
            }

        def build_update(app: DataApp) -> tuple[bool, str | None, dict[str, Any]]:
            oidc_app = authentication_type == 'oidc' or (
                authentication_type == 'default'
                and _oidc_provider(app.configuration.get('authorization') or {}) is not None
            )
            new_slug = _resolve_slug_update(app, name=name, explicit_slug=slug, oidc_app=oidc_app)
            config = _update_existing_code_data_app_config(
                existing_config=app.configuration,
                auto_suspend_after_seconds=auto_suspend_after_seconds,
                authentication_type=authentication_type,
                oidc=oidc,
                storage_access=storage_access,
                storage=validated_storage,
                slug=new_slug,
                image_version=image_version,
                secrets=secrets,
            )
            return oidc_app, new_slug, config

        # Built before the Git change as well, so input that cannot be saved fails with nothing changed.
        oidc_app, new_slug, updated_config = build_update(data_app)
        git_change: GitRepositoryChangeResponse | None = None
        if git_call is not None:
            git_change = await _change_git_repository(client, data_app, entrypoint=None, **git_call)
        try:
            if git_change is not None:
                # git-repo/change wrote a new configuration version: the update is built on top of it.
                data_app = await _fetch_data_app(client, configuration_id=configuration_id, with_repo=True)
                oidc_app, new_slug, updated_config = build_update(data_app)
            update_resp = await client.storage_client.configuration_update(
                component_id=DATA_APP_COMPONENT_ID,
                configuration_id=configuration_id,
                configuration=updated_config,
                change_description=change_description or 'Update python-js data app',
                updated_name=name or data_app.name,
                updated_description=description or data_app.description,
            )
        except Exception as e:
            if git_change is None:
                raise
            error_type = InvalidArgumentError if is_caller_error(e) else RuntimeError
            raise error_type(
                f'The Git change of data app "{configuration_id}" is done, but the other fields were not saved. '
                'Call this tool again without branch, git_repository and git_auth to save them, and redeploy to '
                f'serve the Git change. Cause: {e}'
            ) from e
        # --- write committed past this point: nothing below may turn it into an error ---
        new_version = str(update_resp.get('version') or '') if isinstance(update_resp, dict) else ''
        # Without `folder`, an update keeps the folder: the hint lists every data app, so only a create gives it.
        fetched, _, folder_hint = await asyncio.gather(
            _best_effort(
                _fetch_data_app(client, configuration_id=configuration_id, with_repo=True),
                None,
                f'Re-reading the updated data app {configuration_id}',
            ),
            _best_effort(
                set_cfg_update_metadata(
                    client=client,
                    component_id=DATA_APP_COMPONENT_ID,
                    configuration_id=configuration_id,
                    configuration_version=int(new_version),
                ),
                None,
                f'Setting the update metadata of data app {configuration_id}',
            )
            if new_version.isdigit()
            else _no_op(),
            apply_configuration_folder(
                client, DATA_APP_COMPONENT_ID, configuration_id, folder, 'data apps', 'modify_python_js_data_app'
            )
            if folder is not None
            else _no_op(),
        )
        if fetched is None:
            return _partial_update_output(
                data_app_pre=data_app,
                links_manager=links_manager,
                configuration_id=configuration_id,
                name=name or data_app.name,
                new_version=new_version,
                output_cls=ModifiedPythonJsDataAppOutput,
            )
        data_app = fetched
        written_authorization = updated_config.get('authorization') or {}
        oidc_callback_url = _oidc_callback_url(client, data_app.data_app_id, updated_config)
        # Without an explicit `slug`, a new slug is a never-deployed app's slug following its name.
        if new_slug is None:
            slug_hint = None
            # On a retry after URL elicitation the first round already wrote the explicit slug, so
            # nothing moves now, but the agent has not yet seen the IdP warning.
            if slug and oidc_app:
                slug_hint = (
                    f"The URL slug is '{slug}'. The app uses OIDC login: register the callback URL "
                    f'{oidc_callback_url} at the identity provider before you redeploy, or every login fails.'
                )
        elif slug:
            slug_hint = (
                f"Changed the URL slug to '{new_slug}'. The app keeps its current URL until it is redeployed "
                '(deploy_data_app); from then on it is served under the new slug and the old URL stops working. '
                'Tell the user both.'
            )
            if oidc_app:
                slug_hint += (
                    f' The app uses OIDC login: register the new callback URL {oidc_callback_url} at the '
                    'identity provider before you redeploy, or every login fails.'
                )
        else:
            slug_hint = (
                f"The URL slug followed the new name to '{new_slug}': the app has never been deployed, so its "
                'URL still tracks its name. Nothing to do or undo.'
            )
        branch_hint = _git_update_hint(git_change) if git_call is not None else None
        storage_access_hint = (
            f'Storage access {"enabled" if storage_access else "disabled"}. Redeploy the app '
            '(deploy_data_app) to apply it to the running app.'
            if storage_access is not None
            else None
        )
        config_link = links_manager.get_data_app_config_link(configuration_id, name or data_app.name, False).url
        oidc_hint = _oidc_change_summary(written_authorization, config_link=config_link)
        if _oidc_setup_required(written_authorization):
            offer_url(_OIDC_SECRET_PAGE_MESSAGE, config_link)
        change_summary = (
            '\n'.join(
                note
                for note in (
                    folder_hint,
                    slug_hint,
                    branch_hint,
                    storage_access_hint,
                    _image_version_hint(image_version),
                    oidc_hint,
                    secrets_hint,
                )
                if note
            )
            or None
        )
        repo_url = data_app.repo_url
        links = links_manager.get_data_app_links(
            configuration_id=data_app.configuration_id,
            configuration_name=name or data_app.name,
            deployment_link=data_app.deployment_url,
            uses_basic_authentication=_uses_basic_authentication(data_app.configuration.get('authorization') or {}),
        )
        response = _update_response(data_app)
        data_app_summary = DataAppSummary.model_validate(data_app.model_dump())
        data_app_summary.repo_url = repo_url
        # Read it back off the config we just wrote rather than the re-fetched app, so the answer
        # holds even when the fetch lags behind the write.
        data_app_summary.storage_access_enabled = _code_config_has_storage_access(updated_config)
        return ModifiedPythonJsDataAppOutput(
            response=response,
            change_summary=change_summary,
            data_app=data_app_summary,
            repo_url=repo_url,
            links=links,
            oidc_callback_url=oidc_callback_url,
            oidc_setup_required=_oidc_setup_required(written_authorization),
            secrets_set=secrets_set,
            secrets_removed=secrets_removed,
        )
    else:
        # Create a new python-js prod app: a managed repo, or a customer's repository with `git_repository`.
        # Narrowed by the validation block at the top of this function.
        assert slug is not None
        # On create, anything but an explicit 'no-auth' becomes 'basic-auth' (fail closed), to match
        # modify_streamlit_data_app.
        uses_basic_auth = authentication_type != 'no-auth'
        authorization_model = DataAppConfig.Authorization.model_validate(
            _build_authorization('basic-auth' if uses_basic_auth else 'no-auth')
        )

        git_block: CodeDataAppConfig.Parameters.DataApp.Git | None = None
        if git_repository:
            git_block = _organization_git_block(git_repository, branch)

        encrypted_secrets: dict[str, str] | None = None
        if secrets:
            new_secrets, _, _ = _apply_custom_secrets({}, secrets, app_type='python-js')
            if new_secrets:
                # The data-science create call does not encrypt `#` values, so encrypt them before sending.
                encrypted = await client.encryption_client.encrypt(
                    new_secrets,
                    component_id=DATA_APP_COMPONENT_ID,
                    project_id=await client.storage_client.project_id(),
                )
                returned = encrypted if isinstance(encrypted, dict) else {}
                checked = {key: returned.get(key) for key in new_secrets}
                _ensure_secrets_encrypted(checked)
                encrypted_secrets = cast(dict[str, str], checked)

        config = CodeDataAppConfig(
            parameters=CodeDataAppConfig.Parameters(
                auto_suspend_after_seconds=(
                    auto_suspend_after_seconds if auto_suspend_after_seconds is not None else 900
                ),
                data_app=CodeDataAppConfig.Parameters.DataApp(
                    slug=slug,
                    git=git_block,
                    secrets=encrypted_secrets,
                ),
            ),
            runtime=_new_code_data_app_runtime(workspace_enabled=wants_storage_access, image_version=image_version),
            authorization=authorization_model,
            # An empty (or all-empty) storage block prunes to `{}`; omit it entirely rather than
            # persisting an empty object that the backend would store as `[]` (AI-3135).
            storage=validated_storage or None,
        )
        data_app_resp = await client.data_science_client.create_data_app(
            name=name,
            description=description,
            configuration=config,
            app_type='python-js',
            # An app on a customer's repository brings its own git binding; any other gets a managed repo.
            use_managed_git_repo=git_block is None,
        )
        # --- app created past this point: nothing below may turn it into an error, or a retry duplicates it ---
        new_config_id = data_app_resp.config_id
        managed_repo, _, folder_hint, config_version = await asyncio.gather(
            _best_effort(
                client.data_science_client.get_app_git_repo(data_app_resp.id),
                None,
                f'Reading the git repo of the created data app {data_app_resp.id}',
            )
            if git_block is None
            else _no_op(),
            _best_effort(
                set_cfg_creation_metadata(
                    client=client, component_id=DATA_APP_COMPONENT_ID, configuration_id=new_config_id
                ),
                None,
                f'Setting the creation metadata of data app {new_config_id}',
            ),
            apply_configuration_folder(
                client,
                DATA_APP_COMPONENT_ID,
                new_config_id,
                folder,
                'data apps',
                'modify_python_js_data_app',
                is_new=True,
            ),
            _config_version_or_blank(client, new_config_id),
        )
        repo_hint = None
        if git_block is not None:
            repo_url = git_block.repository
        elif managed_repo is not None and managed_repo.https_url:
            repo_url = managed_repo.https_url
        else:
            LOG.error(f'Data app {data_app_resp.id} was created but its managed repo reports no HTTPS URL')
            repo_url = None
            repo_hint = (
                'The app WAS created, but its git repo URL could not be read. Do NOT create it again: read '
                f'`repo_url` from get_data_apps(configuration_ids=["{new_config_id}"]).'
            )
        links = links_manager.get_data_app_links(
            configuration_id=data_app_resp.config_id,
            configuration_name=name,
            deployment_link=data_app_resp.url,
            uses_basic_authentication=uses_basic_auth,
        )
        data_app_summary = DataAppSummary.from_api_response(data_app_resp, config_version)
        data_app_summary.repo_url = repo_url
        data_app_summary.storage_access_enabled = wants_storage_access
        app_branch = git_block.branch if git_block is not None else None
        data_app_summary.git_branch = app_branch
        data_app_summary.git_auth_type = git_block.auth_type if git_block is not None else None
        organization_hint = (
            _organization_git_hint(git_block, rebound=False) if git_block is not None and git_block.auth_type else None
        )
        change_summary = (
            '\n'.join(note for note in (repo_hint, folder_hint, organization_hint, secrets_hint) if note) or None
        )
        return ModifiedPythonJsDataAppOutput(
            response='created',
            change_summary=change_summary,
            data_app=data_app_summary,
            repo_url=repo_url,
            branch=app_branch,
            secrets_set=secrets_set,
            secrets_removed=secrets_removed,
            links=links,
            oidc_callback_url=_oidc_callback_url(
                client, data_app_resp.id, config.model_dump(by_alias=True, exclude_none=True)
            ),
        )


@tool_errors()
async def create_python_js_data_app_git_credential(
    ctx: Context,
    configuration_id: Annotated[str, Field(description='Storage configuration ID of the python-js data app.')],
    permissions: Annotated[
        Literal['readOnly', 'readWrite'],
        Field(
            description=(
                '"readWrite" (the default) to push code. "readOnly" to only read the repository, e.g. to copy its '
                'code elsewhere.'
            ),
        ),
    ] = 'readWrite',
    project_id: ProjectIdArg = None,
) -> CreatedGitCredentialOutput:
    """Mints an HTTPS token for the git repo of a python-js **prod** data app.

    - Returns `git_clone_url` (token embedded) and the raw `secret`.
    - To **copy** the code to another repository, pass `permissions="readOnly"`: copying needs no write access.
      Pass `readWrite` (the default) only to push to the app's repository.

    - Call it after creating a prod app, or when the token you had is gone. Always pass the prod app's
      `configuration_id`: drafts use branches of the prod app's repo.
    - Keboola-managed repo: the secret is shown only once. Each call mints another token of the requested
      `permissions`; existing ones stay valid. The token does not expire. It stops working when the app leaves
      the managed repository.
    - Customer GitHub repo (organization auth): the token expires at `expires_at`, in about an hour. On a push
      that fails with 401 or 403, call this tool again and `git remote set-url origin <new git_clone_url>`.
      Never ask the user for a GitHub token.
    - Rejected for Streamlit apps and for repos connected with a personal token or SSH key.
    """
    client = KeboolaClient.from_state(ctx.session.state)
    links_manager = await ProjectLinksManager.from_client(client)

    data_app = await _fetch_data_app(client, configuration_id=configuration_id)
    if data_app.type != 'python-js':
        raise ValueError(
            f'create_python_js_data_app_git_credential only supports python-js data apps, but configuration '
            f'"{configuration_id}" is type "{data_app.type}".'
        )
    if _is_draft_config(data_app.configuration):
        # Drafts have no repo of their own — they iterate against branches of the parent prod's repo.
        data_app_block = cast(Mapping[str, Any], data_app.configuration.get('parameters') or {}).get('dataApp') or {}
        parent_cfg_id = data_app_block.get('parentConfigurationId')
        hint = f' (parentConfigurationId="{parent_cfg_id}")' if isinstance(parent_cfg_id, str) else ''
        raise ValueError(
            f'Configuration "{configuration_id}" is a python-js **draft**, which has no git repo '
            f'of its own. Mint credentials against the parent prod app instead{hint}.'
        )

    repo_resp = await client.data_science_client.get_app_git_repo(data_app.data_app_id)
    if repo_resp.https_url is None:
        raise ValueError(
            f'Data app "{configuration_id}" has no HTTPS clone URL: its repository is connected over SSH, so the MCP '
            'cannot mint a git credential for it. Push with the user\'s own access to that repository.'
        )

    if repo_resp.is_managed_git_repo is None:
        raise ValueError(
            f'Data app {data_app.data_app_id}: the git-repo endpoint did not say whether its repository is '
            'Keboola-managed, so the MCP cannot tell which credential to mint. Retry later or contact Keboola support.'
        )

    expires_at: str | None = None
    if repo_resp.is_managed_git_repo:
        credential_resp = await client.data_science_client.create_app_git_credential(
            data_app_id=data_app.data_app_id,
            permissions=permissions,
        )
        if not credential_resp.secret:
            raise ValueError(
                f'Data app {data_app.data_app_id} credentials endpoint returned no `secret` for an http_token '
                f'credential. This indicates a platform-side bug — retry or contact support.'
            )
        username, secret = _MANAGED_GIT_REPO_USERNAME, credential_resp.secret
        credential_id, permissions = credential_resp.id, credential_resp.permissions
    elif repo_resp.supports_access_token:
        token_resp = await _create_access_token(client, data_app, permissions)
        username, secret = token_resp.username, token_resp.token
        credential_id, expires_at = None, token_resp.expires_at
    elif _uses_organization_git_auth(data_app.configuration):
        raise ValueError(
            f'Data app "{configuration_id}" uses the organization\'s GitHub connection, but this Keboola stack cannot '
            'issue push tokens for its repository. Tell the user to contact Keboola support; until then, change the '
            "code through the customer's own process and redeploy prod. " + _NO_GITHUB_APP_HINT
        )
    else:
        raise ValueError(
            f'Data app "{configuration_id}" deploys from a repository connected with a personal token or with no '
            "credentials, so the MCP cannot mint a git credential for it. Kai needs the Keboola organization's "
            'GitHub connection for this repository: switch the app to it with `modify_python_js_data_app` '
            "(`git_repository`, `git_auth='organization'`), or push with the user's own access. "
            + _ORGANIZATION_CONNECTION_HINT
        )

    git_clone_url = _build_authenticated_clone_url(repo_resp.https_url, username, secret)
    links = links_manager.get_data_app_links(
        configuration_id=data_app.configuration_id,
        configuration_name=data_app.name,
        deployment_link=data_app.deployment_url,
        uses_basic_authentication=False,
    )
    return CreatedGitCredentialOutput(
        response='created',
        configuration_id=data_app.configuration_id,
        data_app_id=data_app.data_app_id,
        credential_id=credential_id,
        git_clone_url=git_clone_url,
        secret=secret,
        permissions=permissions,
        expires_at=expires_at,
        links=links,
    )


GitChangeAuthType = Literal['organization', 'password', 'ssh_key', 'none']


@tool_errors()
async def change_data_app_git_repository(
    ctx: Context,
    configuration_id: Annotated[str, Field(description='Storage configuration ID of the **prod** data app.')],
    target: Annotated[
        Literal['managed', 'external'],
        Field(
            description=(
                '"external": deploy from the customer repository `repository`. "managed": deploy from the '
                "app's Keboola-managed repository (a new empty one when the app has none; it never takes back a "
                'repository the app left).'
            ),
        ),
    ],
    repository: Annotated[
        str | None,
        Field(
            description=(
                'HTTP(S) or SSH URL of the repository, without credentials. Required with target "external" when '
                'the app is on a Keboola-managed repository; an app already on an external repository keeps its '
                'stored one when this is None.'
            ),
        ),
    ] = None,
    branch: Annotated[
        str | None,
        Field(description='The branch to deploy; it must exist in the repository. None keeps the stored branch.'),
    ] = None,
    auth_type: Annotated[
        GitChangeAuthType | None,
        Field(
            description=(
                'How the platform reads the external repository. "organization": the Keboola organization\'s '
                'GitHub connection (HTTPS GitHub URL). "password": `username` + `password` (HTTPS URL). "ssh_key": '
                '`ssh_key` (SSH URL). "none": a public repository (HTTPS URL). None keeps the stored '
                'credentials; allowed only when `repository` is the stored one.'
            ),
        ),
    ] = None,
    entrypoint: Annotated[
        str | None,
        Field(description='Streamlit apps only: the entrypoint file in the repository. None keeps the stored one.'),
    ] = None,
    username: Annotated[str | None, Field(description='With auth_type "password" only.')] = None,
    password: Annotated[
        str | None, Field(description='With auth_type "password" only: a token or password the user gave you.')
    ] = None,
    ssh_key: Annotated[
        str | None, Field(description='With auth_type "ssh_key" only: the OpenSSH private key the user gave you.')
    ] = None,
    project_id: ProjectIdArg = None,
) -> ChangedGitRepositoryOutput:
    """Switches the git repository a **prod** data app (python-js or Streamlit) deploys from.

    - Managed to external, external to managed, or external to another external repository, with a check
      that the target repository and branch can be read.
    - **It does not copy code and does not deploy.** To leave a managed repository, copy the code first: push
      the app's code to the (existing) target repository, then call this tool, then `deploy_data_app`. Going
      back to "managed" gives a new empty repository: push the code with a token from
      `create_python_js_data_app_git_credential`, then deploy.
    - **Close all drafts first** (`delete_python_js_data_app_draft`): an app with open drafts is refused.
    - A Keboola-managed repository the app leaves is deleted with its credentials: tell the user
      `message_for_user` in your closing message.
    - Needs an admin token of the project. Give a secret (`password`, `ssh_key`) only when the user supplied
      it; it is sent once and never shown again. Prefer auth_type "organization" for GitHub.
    - Legacy drafts are rejected. `entrypoint` is for Streamlit apps only.
    """
    _validate_git_change_args(target, repository, auth_type, username, password, ssh_key)

    client = KeboolaClient.from_state(ctx.session.state)
    links_manager = await ProjectLinksManager.from_client(client)

    data_app = await _fetch_data_app(client, configuration_id=configuration_id, with_repo=True)
    if data_app.type not in ('python-js', 'streamlit'):
        raise ValueError(
            f'change_data_app_git_repository supports python-js or streamlit data apps, but configuration '
            f'"{configuration_id}" is type "{data_app.type}".'
        )
    if entrypoint is not None and data_app.type != 'streamlit':
        raise ValueError(
            f'entrypoint is for Streamlit apps only; configuration "{configuration_id}" is a {data_app.type} app.'
        )
    if _is_draft_config(data_app.configuration):
        parent = _data_app_block(data_app.configuration).get('parentConfigurationId')
        hint = f' ("{parent}")' if isinstance(parent, str) else ''
        raise ValueError(
            f'Configuration "{configuration_id}" is a draft. Change the repository of its prod app{hint}; a draft '
            "serves a branch of the prod app's repository."
        )

    if target == 'external' and not repository:
        if data_app.is_managed_git_repo is not False:
            raise ValueError(
                'repository is required with target "external": the app runs on a Keboola-managed repository, or '
                'the kind of its repository could not be read.'
            )
        repository = _stored_git_repository(data_app, configuration_id)
    result = await _change_git_repository(
        client,
        data_app,
        target=target,
        repository=repository if target == 'external' else None,
        branch=branch,
        entrypoint=entrypoint,
        auth=_git_change_auth(auth_type, username, password, ssh_key),
    )

    links = links_manager.get_data_app_links(
        configuration_id=data_app.configuration_id,
        configuration_name=data_app.name,
        deployment_link=data_app.deployment_url,
        uses_basic_authentication=False,
    )
    if result is None:
        return ChangedGitRepositoryOutput(
            response='unchanged',
            configuration_id=data_app.configuration_id,
            data_app_id=data_app.data_app_id,
            hint='The app already uses this repository, branch and credentials. Nothing was changed.',
            links=links,
        )
    left_managed = data_app.is_managed_git_repo is True and not result.is_managed_git_repo
    return ChangedGitRepositoryOutput(
        response='changed',
        configuration_id=data_app.configuration_id,
        data_app_id=data_app.data_app_id,
        repository=result.https_url or result.ssh_url,
        is_managed_git_repo=result.is_managed_git_repo,
        branch=result.branch,
        auth_type=result.auth_type,
        config_version=result.config_version,
        hint=_git_change_next_steps(result, left_managed=left_managed),
        message_for_user=_GIT_LEFT_MANAGED_CLOSING if left_managed else None,
        links=links,
    )


@tool_errors()
async def check_data_app_git_repository(
    ctx: Context,
    target: Annotated[
        Literal['managed', 'external'],
        Field(description='The target you would pass to `change_data_app_git_repository`.'),
    ],
    configuration_id: Annotated[
        str | None,
        Field(
            description=(
                'Storage configuration ID of the **prod** data app. Required with target "managed". None when the '
                'app does not exist yet (checks only the repository).'
            ),
        ),
    ] = None,
    repository: Annotated[
        str | None,
        Field(description='HTTP(S) or SSH URL of the target repository, without credentials. Required for "external".'),
    ] = None,
    branch: Annotated[
        str | None,
        Field(description='The branch you would deploy. Checked only when the repository already has branches.'),
    ] = None,
    auth_type: Annotated[
        GitChangeAuthType,
        Field(
            description=(
                'How the platform would read the repository, as in `change_data_app_git_repository`: "organization" '
                '(the default), "password", "ssh_key" or "none".'
            ),
        ),
    ] = 'organization',
    username: Annotated[str | None, Field(description='With auth_type "password" only.')] = None,
    password: Annotated[str | None, Field(description='With auth_type "password" only.')] = None,
    ssh_key: Annotated[str | None, Field(description='With auth_type "ssh_key" only.')] = None,
    project_id: ProjectIdArg = None,
) -> CheckedGitRepositoryOutput:
    """Checks, without changing anything, whether `change_data_app_git_repository` would be accepted.

    - **Call it before you ask the user to copy code or to confirm the deletion of a Keboola-managed repository**,
      and again after the user says a blocker is fixed. Do not ask for the copy or the confirmation while
      `can_change` is false.
    - It reports every blocker at once, each with who can fix it and how: open drafts (or drafts that could not be
      read), a user who is not a project
      admin, no GitHub connection for the repository owner, a repository the Keboola GitHub App does not cover, a
      host without a GitHub App, a repository that cannot be read, a missing branch.
    - An empty target repository is not a blocker when there is code to copy: it is the normal state before the
      copy. The branch is then checked when you call `change_data_app_git_repository`. It is a blocker when the
      app's own managed repository is empty too: the change is refused until the target has a branch.
    - **Tell the user `message_for_user` as it is**: with `can_change` false it holds only the blockers and fixes, so
      stop there and do not describe the later steps; with `can_change` true it is what to say before the change
      (to a managed repository, or when leaving one).
    - With target "external" on a python-js app in a Keboola-managed repository, `source_repository_empty` is true
      when that repository has no branch: there is no code to copy, so do not ask the user to copy anything. It is
      never set for a Streamlit app: the tool cannot tell whether a Streamlit app is on a managed repository. The
      `message_for_user` says what happens instead.
    - It cannot see whether the GitHub App has write access: that shows only when the first draft pushes.
    - Read-only. A secret (`password`, `ssh_key`) is sent once to the platform and never shown.
    """
    _validate_git_change_args(
        target, repository, auth_type if target == 'external' else None, username, password, ssh_key
    )
    if target == 'managed' and not configuration_id:
        raise ValueError('configuration_id is required with target "managed": the check reads the app\'s drafts.')
    if target == 'external':
        if not repository:
            raise ValueError('repository is required with target "external".')
        if auth_type == 'organization' and not repository.lower().startswith('https://'):
            raise ValueError('auth_type "organization" needs an HTTPS GitHub repository URL.')

    client = KeboolaClient.from_state(ctx.session.state)
    blockers: list[GitChangeBlocker] = []
    hint_parts: list[str] = []
    app_is_managed: bool | None = None

    if configuration_id:
        data_app = await _fetch_data_app(client, configuration_id=configuration_id, with_repo=True)
        if data_app.type not in ('python-js', 'streamlit'):
            raise ValueError(
                f'check_data_app_git_repository supports python-js or streamlit data apps, but configuration '
                f'"{configuration_id}" is type "{data_app.type}".'
            )
        if _is_draft_config(data_app.configuration):
            raise ValueError(
                f'Configuration "{configuration_id}" is a draft. Check its prod app: a draft serves a branch of the '
                "prod app's repository."
            )
        app_is_managed = data_app.is_managed_git_repo
        if not (target == 'managed' and data_app.is_managed_git_repo is True):
            drafts = await _list_drafts_or_none(client, data_app.data_app_id)
            if drafts:
                blockers.append(_open_drafts_blocker(configuration_id, drafts))
            elif drafts is None:
                blockers.append(
                    GitChangeBlocker(
                        reason='draftsUnknown',
                        message='The app\'s drafts could not be read, so open drafts cannot be ruled out.',
                        fix=(
                            'Retry the check. If it keeps failing, look at the app\'s drafts in the Keboola UI and '
                            'delete any open one with delete_python_js_data_app_draft.'
                        ),
                    )
                )

    branches: list[str] = []
    repository_empty: bool | None = None
    source_repository_empty: bool | None = None
    if target == 'external' and configuration_id and app_is_managed is True:
        try:
            source_repository_empty = not await client.data_science_client.list_app_git_branches(data_app.data_app_id)
        except Exception as e:
            LOG.warning(f'Could not read the branches of the managed repository of app "{configuration_id}": {e}')
    if target == 'external':
        secrets = [form for value in (password, ssh_key) if value for form in (value, quote(value, safe=''))]
        try:
            branches = await client.data_science_client.check_git_repository(
                cast(str, repository),
                branch=branch,
                auth=cast(dict[str, str], _git_change_auth(auth_type, username, password, ssh_key)),
            )
        except httpx.HTTPStatusError as e:
            blocker = _git_check_blocker(e.response, repository=cast(str, repository), secrets=secrets)
            if blocker is None:
                raise
            blockers.append(blocker)
        else:
            repository_empty = not branches
            if repository_empty and source_repository_empty:
                blockers.append(
                    GitChangeBlocker(
                        reason='branchNotFound',
                        message=(
                            'The current Keboola-managed repository has no code on any branch, and the new repository '
                            'has no branch either. The switch is refused until the new repository has a branch.'
                        ),
                        fix=(
                            'Push a first commit to a branch of the new repository (there is no code to copy, so any '
                            'initial commit will do), then check again.'
                        ),
                    )
                )
            elif repository_empty:
                hint_parts.append(
                    'The repository is readable and empty. The branch is checked when you call '
                    '`change_data_app_git_repository`, after the code is copied.'
                )
            elif branch and branch not in branches:
                blockers.append(
                    GitChangeBlocker(
                        reason='branchNotFound',
                        message=f'The repository has no branch "{branch}". It has: {", ".join(branches)}.',
                        fix='Push the branch to the repository, or pass one of the existing branches.',
                    )
                )

    can_change = not blockers
    message_for_user: str | None = None
    if not can_change:
        message_for_user = '\n'.join([*(f'- {b.message} {b.fix}' for b in blockers), 'Nothing has changed.'])
        hint_parts.insert(
            0,
            'Tell the user `message_for_user` as it is, then stop. Do not describe the later steps (copy, switch, '
            'deletion) and do not ask for the copy or the confirmation yet. Check again after the user says a '
            'blocker is fixed.',
        )
    else:
        hint_parts.insert(0, 'No blocker found.')
        if target == 'managed' and app_is_managed is False:
            message_for_user = _GIT_TO_MANAGED_NOTICE
        elif target == 'external' and app_is_managed is True:
            if source_repository_empty:
                message_for_user = _GIT_SOURCE_EMPTY_NOTICE
            else:
                message_for_user = _GIT_LEAVING_MANAGED_WARNING
        if message_for_user:
            hint_parts.append(
                'Tell the user `message_for_user` before the change'
                + (', and before you ask for the confirmation.' if target == 'external' else '.')
            )
    return CheckedGitRepositoryOutput(
        can_change=can_change,
        blockers=blockers,
        repository_empty=repository_empty,
        source_repository_empty=source_repository_empty,
        branches=branches,
        hint=' '.join(hint_parts),
        message_for_user=message_for_user,
    )


_GIT_TO_MANAGED_NOTICE = (
    'The app gets a new, empty Keboola-managed repository. No code is copied to it. The external repository stays '
    'as it is. The app keeps its branch and keeps running until the next deploy.'
)
_GIT_LEAVING_MANAGED_WARNING = (
    'The Keboola-managed repository is deleted when the app switches, and its tokens stop working at once. Copy '
    'the code to the new repository first, with all branches and tags.'
)
_GIT_SOURCE_EMPTY_NOTICE = (
    'The current Keboola-managed repository has no code on any branch, so there is nothing to copy. The app keeps '
    'its current deployment, if any. The empty repository is deleted when the app switches. After the switch, the '
    'next deploy builds from the new repository.'
)
_GIT_LEFT_MANAGED_CLOSING = (
    'The Keboola-managed repository is deleted and its tokens stopped working. Update every clone, remote, CI job '
    'and link that used it.'
)


_FIX_ORGANIZATION_CONNECTION = (
    'Someone who is both a Keboola organization admin and an owner of the GitHub organization installs the Keboola '
    'GitHub App on the GitHub organization, then connects it to the Keboola organization: '
    'https://help.keboola.com/management/organization/#connect-github'
)


def _open_drafts_blocker(configuration_id: str, drafts: Sequence[DraftInfo]) -> GitChangeBlocker:
    listed = ', '.join(f'{d.draft_id} (branch {d.git_branch})' for d in drafts)
    return GitChangeBlocker(
        reason='openDrafts',
        message=f'The app has open drafts, which serve the current repository: {listed}.',
        fix=(
            f'Delete each with delete_python_js_data_app_draft(configuration_id="{configuration_id}", '
            'draft_id=...). Any project member who may edit the app can do it.'
        ),
    )


def _git_check_blocker(response: httpx.Response, *, repository: str, secrets: Sequence[str]) -> GitChangeBlocker | None:
    """The blocker for a refusal of `POST /git/repository`, or None for a status that is not a blocker.

    Mapped by status and text; the 400 texts of oauth-service are documented, so a reworded one falls to
    `targetUnreachable` with the platform's own text.
    """
    status = response.status_code
    message = _api_error_text(response)
    for secret in secrets:
        message = message.replace(secret, '[redacted]')
    lowered = message.lower()
    if status == HTTPStatus.FORBIDDEN:
        return GitChangeBlocker(
            reason='notAdmin',
            message='Organization Git authentication is available only to project administrators.',
            fix=(
                'A project administrator (a role other than read-only) must run the check and the change. '
                'Ask the user to ask one.'
            ),
        )
    if status != HTTPStatus.BAD_REQUEST:
        return None
    if 'no github connection for' in lowered or 'found no github connection' in lowered:
        return GitChangeBlocker(
            reason='noGitHubConnection',
            message=f'The Keboola organization has no GitHub connection for the owner of {repository}. {message}',
            fix=_FIX_ORGANIZATION_CONNECTION,
        )
    if 'no github connection in this organization covers' in lowered or 'not covered by this github' in lowered:
        return GitChangeBlocker(
            reason='repositoryNotCovered',
            message=f'The Keboola GitHub App does not cover {repository}. {message}',
            fix=(
                'An owner of the GitHub organization adds the repository to the Keboola GitHub App installation '
                '(GitHub organization settings, GitHub Apps, Configure). '
                'https://help.keboola.com/management/organization/#connect-github'
            ),
        )
    if (
        any(fragment in lowered for fragment in _NO_GITHUB_APP_ERRORS)
        or 'cannot use "authtype: organization"' in lowered
    ):
        return GitChangeBlocker(
            reason='hostNotSupported',
            message=f'Organization git authentication is not available for the host of {repository}. {message}',
            fix=(
                'For a host other than the ones named in the message, use auth_type "password" (username and '
                'password) or "ssh_key". If the host is a GitHub host this stack has no GitHub App for, '
                'contact Keboola support.'
            ),
        )
    return GitChangeBlocker(
        reason='targetUnreachable',
        message=f'The platform could not read {repository}. {message}',
        fix=(
            'Check the URL and the credentials with the user. For a private GitHub repository use '
            'auth_type "organization" with the Keboola GitHub App installed on the owner.'
        ),
    )


async def _change_git_repository(
    client: KeboolaClient,
    data_app: DataApp,
    *,
    target: Literal['managed', 'external'],
    repository: str | None,
    branch: str | None,
    entrypoint: str | None,
    auth: dict[str, str] | None,
) -> GitRepositoryChangeResponse | None:
    """Call git-repo/change; a 400, 403 or 409 says what to do, any other error passes through."""
    try:
        return await client.data_science_client.change_app_git_repository(
            data_app.data_app_id,
            target=target,
            repository=repository,
            branch=branch,
            entrypoint=entrypoint,
            auth=auth,
        )
    except httpx.HTTPStatusError as e:
        if e.response.status_code == HTTPStatus.CONFLICT:
            raise InvalidArgumentError(await _git_change_conflict_message(client, data_app, e.response)) from e
        if e.response.status_code == HTTPStatus.BAD_REQUEST:
            raise InvalidArgumentError(
                f'Could not change the repository of data app "{data_app.configuration_id}": '
                f'{_api_error_text(e.response)}'
            ) from e
        if e.response.status_code == HTTPStatus.FORBIDDEN:
            raise InvalidArgumentError(
                f'Could not change the repository of data app "{data_app.configuration_id}": it needs the admin '
                "token of a project member whose role is not read-only, or Storage refused the write to this "
                f"configuration's branch. API message: {_api_error_text(e.response)}"
            ) from e
        raise


def _validate_git_change_args(
    target: str,
    repository: str | None,
    auth_type: str | None,
    username: str | None,
    password: str | None,
    ssh_key: str | None,
) -> None:
    """Check the arguments of `change_data_app_git_repository`; messages never carry a secret."""
    if target == 'managed':
        if any(value is not None for value in (repository, auth_type, username, password, ssh_key)):
            raise ValueError(
                'target "managed" takes no repository or auth: it uses the app\'s Keboola-managed repository.'
            )
        return
    if repository:
        parts = urlsplit(repository)
        if parts.password is not None or (parts.scheme in ('http', 'https') and parts.username):
            raise ValueError(
                'The repository URL must not contain credentials: pass them as username/password or ssh_key.'
            )
    if auth_type == 'password' and not (username and password):
        raise ValueError('auth_type "password" needs both username and password.')
    if auth_type == 'ssh_key' and not ssh_key:
        raise ValueError('auth_type "ssh_key" needs ssh_key (the OpenSSH private key).')
    if (username or password) and auth_type != 'password':
        raise ValueError('username and password are accepted only with auth_type "password".')
    if ssh_key and auth_type != 'ssh_key':
        raise ValueError('ssh_key is accepted only with auth_type "ssh_key".')


def _git_change_auth(
    auth_type: str | None, username: str | None, password: str | None, ssh_key: str | None
) -> dict[str, str] | None:
    if auth_type is None:
        return None
    if auth_type == 'password':
        return {'type': 'password', 'username': cast(str, username), 'password': cast(str, password)}
    if auth_type == 'ssh_key':
        return {'type': 'sshKey', 'sshKey': cast(str, ssh_key)}
    return {'type': auth_type}


def _git_change_next_steps(result: GitRepositoryChangeResponse, *, left_managed: bool = False) -> str:
    if result.is_managed_git_repo:
        where = (
            f"The app now uses its Keboola-managed repository (branch '{result.branch}'). A repository the app had "
            'just got is new and empty: push the code (python-js apps: with a token from '
            'create_python_js_data_app_git_credential; the first push creates the branch).'
        )
    else:
        where = f"The app now uses {result.https_url or result.ssh_url} (branch '{result.branch}')."
        if left_managed:
            where += (
                ' The Keboola-managed repository the app left will be deleted, with its credentials: tell the user '
                'to update every reference to it (clones, remotes, CI, links).'
            )
    return (
        f'{where} It did not copy any code and did not deploy: the code must already be in the repository. '
        'Call deploy_data_app to serve it.'
        + (' Tell the user `message_for_user`.' if left_managed and not result.is_managed_git_repo else '')
    )


async def _git_change_conflict_message(client: KeboolaClient, data_app: DataApp, response: httpx.Response) -> str:
    """An agent-actionable message for a 409 of the git-repo change; the reason is the platform's `context.reason`."""
    try:
        body = response.json()
    except ValueError:
        body = None
    context = body.get('context') if isinstance(body, Mapping) else None
    reason = context.get('reason') if isinstance(context, Mapping) else None
    cfg = data_app.configuration_id
    api_error = _api_error_text(response)
    if reason == 'openDrafts':
        drafts = await _list_drafts_or_none(client, data_app.data_app_id)
        listed = (
            ' Open drafts: ' + ', '.join(f'{d.draft_id} (branch {d.git_branch})' for d in drafts) + '.'
            if drafts
            else ''
        )
        return (
            f'Data app "{cfg}" still has open drafts, which serve the current repository.{listed} Delete each with '
            f'delete_python_js_data_app_draft(configuration_id="{cfg}", draft_id=...), then call this tool again.'
        )
    messages = {
        'targetUnreachable': (
            'The platform could not read the target repository with these credentials. Check the URL and the '
            'credentials with the user (for GitHub with auth_type "organization", the Keboola GitHub App must be '
            'installed on the repository owner), then try again.'
        ),
        'branchNotFound': (
            'The branch does not exist in the target repository. Push it there first, or pass another branch.'
        ),
        'appBusy': (
            'The app is still busy after several tries: another request is changing it. Wait a minute and call '
            'this tool again.'
        ),
        'configurationChanged': (
            'The app configuration changed while the repository was being switched. Nothing was lost: call this '
            'tool again.'
        ),
        'configurationNotFound': f'The configuration "{cfg}" of the app does not exist in Storage.',
        'managedRepositoryNotFound': (
            'The managed repository of the app does not exist in the Git service. Switch the app to an external '
            'repository instead: target="external" with a repository.'
        ),
    }
    if isinstance(reason, str) and reason in messages:
        return f'Could not change the repository of data app "{cfg}": {messages[reason]}'
    return (
        f'Could not change the repository of data app "{cfg}": the app has no git repository configured, or its '
        f'stored git secrets belong to another host. Send auth_type with the credentials. API error: {api_error}'
    )


async def _create_access_token(
    client: KeboolaClient, data_app: DataApp, permissions: str = 'readWrite'
) -> AppGitAccessTokenResponse:
    """A token with the given permissions for an app cloned through the organization's GitHub connection.

    - 400 about unapproved permissions: the GitHub organization owner must approve the GitHub App's access.
    - 400 otherwise: the caller lacks the permission (a read-only role cannot push) or the organization connection
      is broken.
    - 502/503: the stack cannot issue the token, or GitHub did not confirm the access.
    """
    write = permissions == 'readWrite'
    kind = 'push' if write else 'read'
    try:
        return await client.data_science_client.create_app_git_access_token(
            data_app.data_app_id, permissions=permissions
        )
    except httpx.HTTPStatusError as e:
        api_error = _api_error_text(e.response)
        status = e.response.status_code
        cfg = data_app.configuration_id
        if status == HTTPStatus.BAD_REQUEST:
            if _WRITE_NOT_APPROVED in api_error.lower():
                hint = (
                    f"Kai cannot {'push to' if write else 'read'} it yet: the Keboola GitHub App's "
                    f"{'write ' if write else ''}access is waiting for approval. An owner of the GitHub organization "
                    'approves it in the GitHub organization settings under GitHub Apps.'
                )
            else:
                hint = _organization_git_error_hint(api_error) or (
                    'The user may lack the permission to change this app: a read-only role cannot push.'
                    if write
                    else 'The user may lack the permission to read the repository of this app.'
                )
            raise InvalidArgumentError(
                f'Could not get a {kind} token for data app "{cfg}". {hint} Tell the user. API error: {api_error}'
            ) from e
        if status >= HTTPStatus.INTERNAL_SERVER_ERROR:
            hint = _organization_git_error_hint(api_error) or (
                f"This stack may not support {'pushing to' if write else 'reading'} customer GitHub repositories yet. "
                'Tell the user to contact Keboola support; do not retry in a loop.'
            )
            raise ValueError(f'Could not get a {kind} token for data app "{cfg}". {hint} API error: {api_error}') from e
        raise


def _build_authenticated_clone_url(https_url: str, username: str, secret: str) -> str:
    """Embed `username` and `secret` into the bare HTTPS URL so the LLM can pass it straight to `git clone`."""
    parts = urlsplit(https_url)
    if not parts.scheme or not parts.netloc:
        raise ValueError(f'Could not parse HTTPS clone URL: {https_url!r}')
    # Strip any pre-existing userinfo (the GET /git-repo endpoint already strips credentials,
    # but be defensive).
    host = parts.hostname or ''
    if parts.port is not None:
        host = f'{host}:{parts.port}'
    netloc = f'{quote(username, safe="")}:{quote(secret, safe="")}@{host}'
    return urlunsplit((parts.scheme, netloc, parts.path, parts.query, parts.fragment))


def _prune_empty_storage_objects(value: Any) -> Any:
    """Recursively drop empty-object (``{}``) values from a data-app ``storage`` block.

    The Keboola backend (PHP/SAPI) cannot tell an empty JSON object from an empty array and
    serializes ``{}`` as ``[]``. The UI's Input/Output Mapping editor (Writable Tables) then
    silently refuses to add or save entries when ``storage`` — or one of its ``input``/``output``
    containers — is an array instead of an object (AI-3135). We therefore never persist an empty
    object inside the storage block; the platform recreates a correctly shaped one when the user
    adds the first mapping. Empty *arrays* (e.g. the canonical ``{"output": {"tables": []}}``) are
    intentionally preserved.
    """
    if isinstance(value, dict):
        pruned: dict[str, Any] = {}
        for key, sub_value in value.items():
            pruned_sub = _prune_empty_storage_objects(sub_value)
            if isinstance(pruned_sub, dict) and not pruned_sub:
                continue
            pruned[key] = pruned_sub
        return pruned
    if isinstance(value, list):
        return [_prune_empty_storage_objects(item) for item in value]
    return value


def _normalize_config_storage(config: dict[str, Any]) -> None:
    """Normalize the ``storage`` block of a data-app config dict in place before persisting.

    Drops empty mapping containers and removes the ``storage`` key entirely when it carries no
    mappings (or is a non-object leftover such as ``[]``), so the broken array shape that breaks
    the Writable Tables editor is never written or left behind (AI-3135).
    """
    if 'storage' not in config:
        return
    storage = config['storage']
    pruned = _prune_empty_storage_objects(storage) if isinstance(storage, dict) else None
    if pruned:
        config['storage'] = pruned
    else:
        config.pop('storage', None)


def _validate_data_app_storage(
    storage: dict[str, Any] | None,
    *,
    configuration_id: str | None = None,
) -> dict[str, Any] | None:
    """Validate a caller-provided storage block for a data app.

    Returns the validated `storage` dict, or None when no storage was provided (caller
    should preserve the existing storage configuration).

    The storage component-type rules in `validate_root_storage_configuration` (writer / SQL
    transformation special cases) don't apply to data apps — we just run the JSON-schema check.
    """
    if storage is None:
        return None
    # Accept both raw `storage` dict and pre-wrapped {'storage': storage}, mirroring the
    # behavior of validate_root_storage_configuration.
    storage_cfg = cast(dict[str, Any], storage.get('storage', storage)) if storage else {}
    normalized = cast(dict[str, Any], {'storage': storage_cfg})
    validation_context = ValidationContext(
        component_id=DATA_APP_COMPONENT_ID,
        configuration_id=configuration_id,
        scope='storage',
    )
    validated = validate_storage_configuration_against_schema(
        normalized,
        initial_message='The "storage" field is not valid.',
        validation_context=validation_context,
    )
    # Strip empty mapping containers so we never persist an empty object that the backend would
    # serialize as `[]`, which silently breaks the Writable Tables editor (AI-3135). An all-empty
    # block prunes down to `{}` (treated as a wipe by the callers).
    return cast(dict[str, Any], _prune_empty_storage_objects(validated['storage']))


def _config_legacy_workspace_id(config: Mapping[str, Any]) -> str | None:
    """The `parameters.dataApp.secrets.WORKSPACE_ID` entry of a data app config, if it has one."""
    secrets = ((config.get('parameters') or {}).get('dataApp') or {}).get('secrets') or {}
    workspace_id = secrets.get(SECRET_WORKSPACE_ID)
    return str(workspace_id) if workspace_id else None


def _code_config_has_storage_access(config: Mapping[str, Any]) -> bool:
    """Whether a python-js data app config grants read-only Storage access.

    Either marker counts. `parameters.dataApp.secrets` reach the app as environment variables
    regardless of `runtime.workspace`, so an older app still carrying a legacy `WORKSPACE_ID`
    secret has Storage access even when its `runtime.workspace.enabled` is false. Reporting the union is the safe
    direction to err: telling a caller Storage access is off while the app can still read Storage is the dangerous
    answer.
    """
    workspace = (config.get('runtime') or {}).get('workspace') or {}
    return bool(workspace.get('enabled')) or _config_legacy_workspace_id(config) is not None


def _update_existing_code_data_app_config(
    existing_config: Mapping[str, Any],
    auto_suspend_after_seconds: int | None = None,
    authentication_type: AuthenticationType = 'default',
    storage_access: bool | None = None,
    storage: dict[str, Any] | None = None,
    slug: str | None = None,
    image_version: str | None = None,
    oidc: OidcAuthConfig | None = None,
    secrets: Mapping[str, str | None] | None = None,
) -> dict[str, Any]:
    """Apply requested updates to the existing python-js data app storage configuration.

    `auto_suspend_after_seconds` rewrites `parameters.autoSuspendAfterSeconds` (None leaves it
    untouched, so a rename keeps the app's suspend timeout).
    `slug` rewrites `parameters.dataApp.slug` (None leaves it untouched); `_resolve_slug_update`
    decides whether it may change.
    `image_version` pins `runtime.image.version`; '' drops the pin (both it and the legacy
    `parameters.imageVersion`) so the app follows the platform default; None leaves the stored pin as is.
    `authentication_type='default'` preserves the existing `authorization` block (including OIDC
    setups configured outside the MCP); 'no-auth' / 'basic-auth' overwrite it; 'oidc' rewrites the
    OIDC provider from `oidc` and keeps the stored client secret.
    `storage_access` moves the app's read-only Storage access through `runtime.workspace.enabled`.
    Disabling also removes a legacy `parameters.dataApp.secrets.WORKSPACE_ID` entry; enabling keeps
    one that is already there. `None` is the no-op: the stored config keeps whatever it has, so an
    update that only renames an app never grants or revokes Storage access. Any other pre-existing
    secrets are preserved verbatim by the deepcopy either way.
    `secrets` sets or removes custom secrets after that (see `_apply_custom_secrets`); None leaves them as they are.
    `storage` replaces the entire `storage` block when provided (None preserves the existing one;
    an empty dict — or one that prunes down to nothing — is an explicit wipe that removes the
    `storage` key entirely). Whatever storage ends up in the config is normalized so empty mapping
    containers never persist as `[]` and break the Writable Tables editor (AI-3135).
    The `parameters.dataApp.git` block is never written here: a Git change of an existing app goes through
    git-repo/change (`_change_git_repository`).
    """
    new_config = cast(dict[str, Any], copy.deepcopy(existing_config))
    new_config.setdefault('parameters', {})
    if auto_suspend_after_seconds is not None:
        new_config['parameters']['autoSuspendAfterSeconds'] = auto_suspend_after_seconds
    if authentication_type != 'default':
        new_config['authorization'] = _build_authorization(
            authentication_type, oidc, existing_config.get('authorization')
        )
    if slug is not None:
        new_config['parameters'].setdefault('dataApp', {})['slug'] = slug
    if storage_access is not None:
        # Write the flag either way rather than dropping the block on disable: an explicit
        # `enabled: false` records the decision, where an absent block is indistinguishable
        # from an app that never set it.
        new_config.setdefault('runtime', {})['workspace'] = {'enabled': storage_access}
        data_app = new_config['parameters'].setdefault('dataApp', {})
        updated_secrets = dict(data_app.get('secrets') or {})
        if not storage_access:
            # `secrets` reach the app as environment variables regardless of `runtime.workspace`, so
            # an older app's legacy WORKSPACE_ID secret would keep Storage access flowing into an app
            # we just reported as having none.
            updated_secrets.pop(SECRET_WORKSPACE_ID, None)
        if updated_secrets:
            data_app['secrets'] = updated_secrets
        else:
            # Don't leave an empty `secrets` object behind when the disable emptied it.
            data_app.pop('secrets', None)
    if secrets is not None:
        data_app = new_config['parameters'].setdefault('dataApp', {})
        updated_secrets, _, _ = _apply_custom_secrets(data_app.get('secrets') or {}, secrets, app_type='python-js')
        if updated_secrets:
            data_app['secrets'] = updated_secrets
        else:
            data_app.pop('secrets', None)
    if image_version is not None:
        new_config['parameters'].pop('imageVersion', None)
        if image_version:
            new_config.setdefault('runtime', {})['image'] = {'version': image_version}
        elif runtime := new_config.get('runtime'):
            runtime.pop('image', None)
            if not runtime:
                new_config.pop('runtime')
    if storage is not None:
        new_config['storage'] = storage
    _normalize_config_storage(new_config)
    return new_config


@tool_errors()
async def get_data_apps(
    ctx: Context,
    configuration_ids: Annotated[Sequence[str], Field(description='The IDs of the data app configurations.')] = (),
    limit: Annotated[int, Field(description='The limit of the data apps to fetch.')] = 100,
    offset: Annotated[int, Field(description='The offset of the data apps to fetch.')] = 0,
) -> GetDataAppsOutput:
    """Lists summaries of data apps in the project given the limit and offset or gets details of a data apps by
    providing their configuration IDs.

    WHEN NOT TO USE:
    - Do NOT list all data apps just to find one by name. Use `search` with
      item_types=["data-app"] instead.
    - Only list all data apps when you need a complete inventory.

    Considerations:
    - If configuration_ids are provided, the tool will return details of the data apps by their configuration IDs.
    - If no configuration_ids are provided, the tool will list all data apps in the project given the limit and offset.
    - Data App detail contains configuration, metadata, source code, links, and deployment info along with the latest
    data app logs to investigate in-app errors. The logs may be updated after opening the data app URL.
    - `deployment_info.last_run` carries the outcome of the most recent deployment attempt. For an app
      that fails to start, check its `failure_reason`/`failure_message` FIRST — they cover setup-phase
      failures (e.g. invalid secrets, git clone errors, failing setup scripts) that happen before the
      container starts and therefore never appear in the regular logs.
    - `deprecation_notice` (detail path) is set when the app still calls the deprecated Storage API workspace query
      endpoint; relay it to the user.
    - `repo_url` is set only on the detail path (`configuration_ids`), never in the inventory list.
    - For a python-js **prod** app the detail also lists its `drafts` (with `draft_id`, `git_branch`, `url`,
      `run_state`) and its `legacy_drafts` (separate draft configurations).
    """
    client = KeboolaClient.from_state(ctx.session.state)
    links_manager = await ProjectLinksManager.from_client(client)

    if configuration_ids:
        # Get details of the data apps by their configuration IDs using 10 parallel requests at a time to not overload
        # the API
        async def fetch_data_app_detail(configuration_id: str) -> DataApp | str:
            return await _fetch_data_app_details_task(client, links_manager, configuration_id)

        data_app_details, images = await asyncio.gather(
            process_concurrently(configuration_ids, fetch_data_app_detail, max_concurrency=10),
            _fetch_python_js_images(client),
        )
        found_data_apps: list[DataApp] = [
            dap.with_image(images) for dap in data_app_details if isinstance(dap, DataApp)
        ]
        not_found_ids: list[str] = [dap for dap in data_app_details if isinstance(dap, str)]
        if not_found_ids:
            LOG.error(f'Could not find Data Apps Configurations for IDs: {not_found_ids}')
        has_python_js = any(dap.type == 'python-js' for dap in found_data_apps)
        return GetDataAppsOutput(data_apps=found_data_apps, available_images=images if has_python_js and images else [])
    else:
        # List all data apps in the project
        data_apps, configs = await asyncio.gather(
            client.data_science_client.list_data_apps(limit=limit, offset=offset),
            client.storage_client.configuration_list(DATA_APP_COMPONENT_ID),
        )
        # The /v2 record carries no config version; one Storage listing has them all.
        versions = {str(cfg.get('id')): str(cfg.get('version', '')) for cfg in configs}
        links = [links_manager.get_data_app_dashboard_link()]
        return GetDataAppsOutput(
            data_apps=[
                DataAppSummary.from_api_response(data_app, versions.get(data_app.config_id, ''))
                for data_app in data_apps
                if data_app.component_id == DATA_APP_COMPONENT_ID
            ],
            links=links,
        )


@tool_errors()
async def deploy_data_app(
    ctx: Context,
    action: Annotated[Literal['deploy', 'stop'], Field(description='The action to perform.')],
    configuration_id: Annotated[str, Field(description='The ID of the data app configuration.')],
    mode: Annotated[
        Literal['dev', 'production'] | None,
        Field(
            description=(
                'Leave None (default). "dev" is rejected: an app never runs in dev mode by a deploy.\n'
                '<!-- directory:omit -->\n'
                'A draft from `create_python_js_data_app_draft` runs in dev mode by itself and needs no deploy.\n'
                '<!-- /directory:omit -->\n'
            ),
        ),
    ] = None,
    wait: Annotated[
        bool,
        Field(
            description=(
                'With action="deploy": wait (up to about 4 minutes) until the new deployment runs or fails. '
                'False returns at once with state "starting".'
            ),
        ),
    ] = True,
    project_id: ProjectIdArg = None,
) -> DeploymentDataAppOutput:
    """Deploys (or redeploys) a data app, or stops it.

    - A deploy publishes the latest saved configuration; a python-js app also pulls the current `main` of its
      repo (git is yours: merge first). A draft needs no deploy, and a legacy draft cannot be deployed:
      convert it to a draft on its branch.
    - A deploy returns when the new deployment serves production (`state="running"`), when it failed to start
      (`change_summary` says so; `deployment_info.last_run` and `logs` say why), or after about 4 minutes with
      `state="starting"`. Act on the result; do not sleep or poll before reading it.
    - `state`: `notDeployed`, `starting`, `running`, `suspended` (wakes on the next visit) or `disabled`
      (failed to start; only a deploy brings it back).
    - `deployment_info.has_unpublished_changes` true: the configuration changed after the deploy; deploy again.
    - To start an app on a schedule or after other jobs, add a `keboola.data-app-control` task to a flow.
    """
    client = KeboolaClient.from_state(ctx.session.state)
    if action == 'deploy':
        links_manager, data_app = await asyncio.gather(
            ProjectLinksManager.from_client(client), _fetch_data_app(client, configuration_id=configuration_id)
        )
        if _is_draft_config(data_app.configuration):
            raise ValueError(_legacy_draft_convert_message(data_app))
        if mode == 'dev':
            raise ValueError(
                f'Data app "{configuration_id}" cannot be deployed in dev mode. Deploy it without `mode`; to preview '
                'a change, create a draft with `create_python_js_data_app_draft`.'
            )
        if _uses_organization_git_auth(data_app.configuration):
            # An app keeps the mode of its last deploy, and the platform refuses organization auth in dev
            # mode: an external-repo app once deployed in dev mode would stay there on a deploy without
            # `mode`, so switch it to production explicitly.
            mode = 'production'
        # The detail read gives the current (latest) version; pin it (python-js included): without
        # `configVersion` the data-app service keeps the previously published version, so config-only changes
        # (secrets, Storage access, git branch, ...) would never go live.
        deployment_id = await _trigger_deploy(client, data_app, data_app.config_version, mode)
        # --- deploy committed past this point: waiting and reporting must not turn it into an error ---
        waited = await _wait_for_deployment(client, data_app, deployment_id, _DEPLOY_WAIT_SECONDS) if wait else None
        change_summary = await _apply_deploy_outcome(client, data_app, waited)
        links = links_manager.get_data_app_links(
            configuration_id=data_app.configuration_id,
            configuration_name=data_app.name,
            deployment_link=data_app.deployment_url,
            uses_basic_authentication=_uses_basic_authentication(data_app.configuration.get('authorization') or {}),
        )
        return DeploymentDataAppOutput(
            state=data_app.state,
            links=links,
            deployment_info=data_app.deployment_info,
            change_summary=change_summary,
        )
    elif action == 'stop':
        links_manager, data_app = await asyncio.gather(
            ProjectLinksManager.from_client(client), _fetch_data_app(client, configuration_id=configuration_id)
        )
        if data_app.state == 'starting':
            raise ValueError('Data app is currently "starting", could not be stopped at the moment.')
        if data_app.state != 'suspended':
            try:
                await client.data_science_client.suspend_data_app(data_app.data_app_id)
            except httpx.HTTPStatusError as e:
                if e.response.status_code == HTTPStatus.CONFLICT:
                    raise ValueError(
                        f'Data app "{data_app.configuration_id}" has no running deployment to stop '
                        f'(state "{data_app.state}"). API error: {_api_error_text(e.response)}'
                    ) from e
                raise
        data_app = await _fetch_data_app(client, configuration_id=configuration_id)
        links = links_manager.get_data_app_links(
            configuration_id=data_app.configuration_id,
            configuration_name=data_app.name,
            deployment_link=None,
            uses_basic_authentication=_uses_basic_authentication(data_app.configuration.get('authorization') or {}),
        )
        return DeploymentDataAppOutput(state=data_app.state, links=links, deployment_info=None)
    else:
        raise ValueError(f'Invalid action: {action}')


async def _trigger_deploy(
    client: KeboolaClient, data_app: DataApp, config_version: str, mode: Literal['production'] | None
) -> str | None:
    """Ask the data-science API to deploy `config_version`, mapping known refusals to actionable errors.

    :return: The new deployment's ID; None for a `mode` deploy, whose `/v1` endpoint returns none.
    """
    try:
        if mode is not None:
            await client.data_science_client.deploy_data_app_in_mode(data_app.data_app_id, config_version, 'prod')
            return None
        deployment = await client.data_science_client.deploy_data_app(data_app.data_app_id, config_version)
        return deployment.id
    except httpx.HTTPStatusError as e:
        api_error = _api_error_text(e.response)
        if mode is None and e.response.status_code == HTTPStatus.CONFLICT and _LEGACY_WORKLOAD in api_error:
            raise ValueError(_legacy_workload_message(data_app)) from e
        hint = _organization_git_error_hint(api_error) if _uses_organization_git_auth(data_app.configuration) else None
        if hint:
            # Keep the original classification: a 4xx stays a caller error, a 5xx an internal one.
            error_class = InvalidArgumentError if is_caller_error(e) else ValueError
            raise error_class(
                f'Deploying data app "{data_app.configuration_id}" failed with HTTP {e.response.status_code}: '
                f'{api_error} {hint}'
            ) from e
        raise


# A prod deploy is a cold image build (2-4 min). The budget stays under every hard limit on the hosted path
# (Kai's tool-call limit is 12 min, the platform blocks a promotion after 10 min); the 60 s idle timeout of
# the ingress never fires because a streamable-HTTP response pings every 15 s while the tool runs.
_DEPLOY_WAIT_SECONDS = 240
# (elapsed seconds, poll interval): poll every 2 s for the first 10 s, every 5 s up to a minute, then every 10 s.
_DEPLOY_POLL_STEPS = ((10, 2), (60, 5))
_DEPLOY_POLL_MAX_SECONDS = 10


def _deploy_poll_interval(elapsed: float) -> float:
    return next((interval for until, interval in _DEPLOY_POLL_STEPS if elapsed < until), _DEPLOY_POLL_MAX_SECONDS)


@dataclass
class _DeployWait:
    """How the deploy wait ended, and the app record it read last (None when it never read the app).

    - `outcome` is None when there was nothing to wait on or a read failed.
    - `failed_run` is set only with `outcome='failed'`.
    """

    record: DataAppResponse | None = None
    outcome: Literal['running', 'failed', 'timeout'] | None = None
    failed_run: AppRunResponse | None = None


async def _wait_for_deployment(
    client: KeboolaClient, data_app: DataApp, deployment_id: str | None, budget: float
) -> _DeployWait:
    """Poll the app until the new deployment serves production, its run fails, or `budget` runs out.

    - Done when `production.actualDeploymentId` is the new deployment and the app is `running`: during a
      rollout of a running app, `state` stays `running` while the previous deployment still serves.
    - Failed when the newest run of the new deployment failed.
    - A `mode` deploy (`/v1`) returns no ID: the new one is the desired deployment once it differs from the
      one before the deploy. Without it (an app still on a /v1 workload) there is nothing to wait on.
    - Never raises: the deploy is committed, so a failed read only ends the wait.
    """
    app_id = data_app.data_app_id
    seen = _DeployWait()
    loop = asyncio.get_running_loop()
    started = loop.time()
    try:
        async with asyncio.timeout(budget):
            if deployment_id is None:
                seen.record = await client.data_science_client.get_data_app(app_id)
                desired = seen.record.production.desired_deployment_id
                if not desired or desired == data_app.desired_deployment_id:
                    return seen
                deployment_id = desired
            while True:
                await asyncio.sleep(_deploy_poll_interval(loop.time() - started))
                seen.record, runs = await asyncio.gather(
                    client.data_science_client.get_data_app(app_id),
                    client.data_science_client.list_app_runs(app_id, limit=1, deployment_id=deployment_id),
                )
                if seen.record.production.actual_deployment_id == deployment_id and seen.record.state == 'running':
                    seen.outcome = 'running'
                    return seen
                if runs and runs[0].state == 'failed':
                    seen.outcome, seen.failed_run = 'failed', runs[0]
                    return seen
    except TimeoutError:
        LOG.info(f'Deployment {deployment_id} of data app {app_id} is not running after {budget} s')
        seen.outcome = 'timeout'
    except Exception:
        LOG.exception(f'Failed to read data app {app_id} while waiting for deployment {deployment_id}')
    return seen


async def _apply_deploy_outcome(client: KeboolaClient, data_app: DataApp, waited: _DeployWait | None) -> str | None:
    """Set the app's state and deployment info as the deploy leaves it; return the `change_summary`.

    - Logs and the failed run are read only when the new deployment failed.
    """
    waited = waited or _DeployWait()
    record = waited.record
    # The deploy published the latest version; the record says so once it was read.
    data_app.published_config_version = data_app.config_version
    if record is not None:
        data_app.deployment_url = record.url or data_app.deployment_url
        data_app.published_config_version = record.production.desired_config_version or data_app.config_version
    if waited.outcome == 'running':
        data_app.state = 'running'
        data_app.with_deployment_info([])
        return None
    if waited.outcome == 'failed' and waited.failed_run is not None:
        # A failed rollout of a running app reads `starting` (the previous deployment still serves), never
        # `running`: the new code is not live.
        data_app.state = record.reported_state if record is not None else 'disabled'
        logs = await _fetch_logs(client, data_app.data_app_id)
        data_app.with_deployment_info(logs, last_run=AppRunInfo.from_api_response(waited.failed_run))
        serving = (
            ' Production still serves the previous deployment.'
            if record is not None and record.production.actual_deployment_id
            else ''
        )
        return (
            'The new deployment failed to start; `deployment_info.last_run` and `logs` say why.'
            f'{serving} Fix the cause, then deploy again.'
        )
    data_app.state = 'starting'
    data_app.with_deployment_info([])
    check = f'Check it with get_data_apps(configuration_ids=["{data_app.configuration_id}"]); do not deploy again.'
    if waited.outcome == 'timeout':
        return f'The app is still starting after {_DEPLOY_WAIT_SECONDS} s. {check}'
    return f'The deploy started. {check}'


_DRAFT_URL_WAIT_SECONDS = 30
_DRAFT_URL_POLL_SECONDS = 2
_DRAFT_BRANCH_MISSING = 'does not exist'


async def _draft_on_branch(client: KeboolaClient, data_app_id: str, branch: str) -> DraftResponse | None:
    """The app's draft that already serves `branch`, if any.

    - The API accepts several drafts on one branch, so this is the only guard against a duplicate.
    - A failed listing returns `None`: it must not block creating a draft.
    """
    try:
        drafts = await client.data_science_client.list_drafts(data_app_id)
    except Exception:
        LOG.exception(f'Failed to list drafts of data app {data_app_id} before creating one on branch {branch}')
        return None
    return next((draft for draft in drafts if draft.git_branch == branch), None)


@tool_errors()
async def create_python_js_data_app_draft(
    ctx: Context,
    configuration_id: Annotated[
        str, Field(description='Storage configuration ID of the python-js prod app the draft belongs to.')
    ],
    git_branch: Annotated[
        str,
        Field(description="Branch of the app's git repository the draft serves. It must already exist on the remote."),
    ],
    project_id: ProjectIdArg = None,
) -> CreatedDraftOutput:
    """Creates a draft of a python-js data app: its own workload on its own host, serving `git_branch`.

    - A push to `git_branch` reaches the running draft within seconds; it needs no deploy.
    - The draft runs in dev mode with a copy of the prod app's configuration from this moment. It never takes
      production traffic.
    - It suspends itself after 15 minutes without requests and wakes on the next one.
    - It outlives a prod deployment. Delete it with `delete_python_js_data_app_draft` when the work is done.
    - The tool waits until the draft has a `url`; `run_state` reaches `running` 1–2 minutes later.
    - Not idempotent: every call starts another draft. When a call fails or times out, look for the draft in
      `get_data_apps` before calling again.

    Errors:
    - branch "does not exist": push the branch first, then call again.
    - "already serves branch": continue that draft instead; a closed preview pane never means it is gone.
    - "not available on this Keboola stack": tell the user.
    """
    client = KeboolaClient.from_state(ctx.session.state)
    links_manager = await ProjectLinksManager.from_client(client)

    data_app = await _fetch_data_app(client, configuration_id=configuration_id)
    if data_app.type != 'python-js':
        raise ValueError(f'Data app "{configuration_id}" is type "{data_app.type}"; only python-js apps have drafts.')
    if _is_draft_config(data_app.configuration):
        parent = _data_app_block(data_app.configuration).get('parentConfigurationId')
        if not isinstance(parent, str):
            raise ValueError(_legacy_draft_convert_message(data_app))
        raise ValueError(
            f'Configuration "{configuration_id}" is a legacy draft, not a prod app. Pass the prod app\'s '
            f'configuration_id ("{parent}").'
        )
    branch = _normalize_branch_name(git_branch)
    if existing := await _draft_on_branch(client, data_app.data_app_id, branch):
        raise ValueError(
            f'Draft "{existing.id}" already serves branch "{branch}" (run_state: {existing.run_state}), and a second '
            'draft would serve every push to it as well. Continue that draft: push to the branch and show its `url` '
            'in the preview; a stopped draft wakes on the next request. To recreate it after a config change, '
            f'delete it first: delete_python_js_data_app_draft(configuration_id="{configuration_id}", '
            f'draft_id="{existing.id}").'
        )
    try:
        draft = await client.data_science_client.create_draft(data_app.data_app_id, branch)
    except NEVER_SENT_ERRORS:
        raise  # never sent: no draft exists
    except httpx.HTTPStatusError as e:
        api_error = _api_error_text(e.response)
        if e.response.status_code == HTTPStatus.BAD_REQUEST and _DRAFT_BRANCH_MISSING in api_error:
            raise ValueError(f'{api_error} Push the branch first, then call this tool again.') from e
        if e.response.status_code == HTTPStatus.NOT_FOUND and _PREVIEW_LINK_NO_ROUTE in api_error:
            raise ValueError(_DRAFTS_NOT_AVAILABLE_MESSAGE) from e
        if e.response.status_code < HTTPStatus.INTERNAL_SERVER_ERROR:
            raise
        raise _draft_may_exist(configuration_id, branch) from e
    except (httpx.TransportError, ValueError) as e:
        # Unanswered, or answered with a body that does not read as a draft.
        raise _draft_may_exist(configuration_id, branch) from e

    try:
        # One budget for the whole wait, so a stalled read (timeouts, retries) cannot outlast it.
        async with asyncio.timeout(_DRAFT_URL_WAIT_SECONDS):
            while draft.url is None:
                await asyncio.sleep(_DRAFT_URL_POLL_SECONDS)
                draft = await client.data_science_client.get_draft(data_app.data_app_id, draft.id)
    except TimeoutError:
        LOG.info(f'Draft {draft.id} of data app {data_app.data_app_id} has no URL after {_DRAFT_URL_WAIT_SECONDS} s')
    except Exception:
        # The draft exists already: a failed read must not make the caller create another one.
        LOG.exception(f'Failed to read draft {draft.id} of data app {data_app.data_app_id} while waiting for its URL')

    change_summary = (
        None
        if draft.url
        else f'The draft has no URL yet. Read it from get_data_apps(configuration_ids=["{configuration_id}"]) '
        'in a moment; do not create another draft.'
    )
    links = links_manager.get_data_app_links(
        configuration_id=configuration_id,
        configuration_name=data_app.name,
        deployment_link=None,
        uses_basic_authentication=False,
    )
    return CreatedDraftOutput(
        configuration_id=configuration_id,
        draft=DraftInfo.from_response(draft),
        change_summary=change_summary,
        links=links,
    )


@tool_errors()
async def delete_python_js_data_app_draft(
    ctx: Context,
    configuration_id: Annotated[
        str,
        Field(
            description=(
                'With `draft_id`: Storage configuration ID of the prod app the draft belongs to. Without it: '
                'Storage configuration ID of the legacy draft to delete.'
            )
        ),
    ],
    draft_id: Annotated[
        str | None,
        Field(
            description='ID of the draft to delete (`drafts[].draft_id` in `get_data_apps`). None for a legacy draft.'
        ),
    ] = None,
    project_id: ProjectIdArg = None,
) -> DeletedDraftOutput:
    """Deletes a draft of a python-js data app. It never touches the prod app or the git repository.

    - With `draft_id`: stops and removes that draft. Its branch stays.
    - Without `draft_id`: deletes the legacy draft `configuration_id` (its data app and its configuration).
      Refuses prod apps and Streamlit apps.
    - It runs no git: deleting the branch on the remote is up to you.
    """
    if draft_id is not None:
        _validate_draft_id(draft_id)
    client = KeboolaClient.from_state(ctx.session.state)
    links_manager = await ProjectLinksManager.from_client(client)

    data_app = await _fetch_data_app(client, configuration_id=configuration_id)
    if draft_id is not None:
        try:
            await client.data_science_client.delete_draft(data_app.data_app_id, draft_id)
        except httpx.HTTPStatusError as e:
            if e.response.status_code != HTTPStatus.NOT_FOUND:
                raise
            raise ValueError(
                f'Data app "{configuration_id}" has no draft "{draft_id}"; it may be deleted already. '
                f'Check get_data_apps(configuration_ids=["{configuration_id}"]).'
            ) from e
        return DeletedDraftOutput(
            response='deleted',
            configuration_id=configuration_id,
            draft_id=draft_id,
            data_app_id=data_app.data_app_id,
            links=links_manager.get_data_app_links(
                configuration_id=configuration_id,
                configuration_name=data_app.name,
                deployment_link=None,
                uses_basic_authentication=False,
            ),
        )
    if data_app.type != 'python-js':
        raise ValueError(
            f'delete_python_js_data_app_draft only supports python-js data apps, but configuration '
            f'"{configuration_id}" is type "{data_app.type}".'
        )
    if not _is_draft_config(data_app.configuration):
        raise ValueError(
            f'Configuration "{configuration_id}" is a python-js **prod** app, not a draft '
            '(parameters.dataApp.isDraft is not true). This tool only deletes drafts — '
            'prod apps must be deleted from the Keboola UI.'
        )

    data_app_block = cast(Mapping[str, Any], data_app.configuration.get('parameters') or {}).get('dataApp') or {}
    parent_cfg_id = data_app_block.get('parentConfigurationId')
    parent_configuration_id: str | None = parent_cfg_id if isinstance(parent_cfg_id, str) else None

    # DSAPI deletes the data app and moves its Storage config to the trash. Don't delete the config
    # via Storage API on top of that — deleting an already-trashed config purges it from the trash
    # (even with skip_trash=False), making the draft unrestorable.
    await client.data_science_client.delete_data_app(data_app.data_app_id)

    # When a parent prod app is known, the links pivot to it. We don't have the parent's name here,
    # so label it explicitly as the parent rather than reusing the (now-deleted) draft's name, which
    # would mislabel a link that points at a different configuration.
    links = links_manager.get_data_app_links(
        configuration_id=parent_configuration_id or configuration_id,
        configuration_name='parent prod app' if parent_configuration_id else data_app.name,
        deployment_link=None,
        uses_basic_authentication=False,
    )
    return DeletedDraftOutput(
        response='deleted',
        configuration_id=configuration_id,
        data_app_id=data_app.data_app_id,
        parent_configuration_id=parent_configuration_id,
        links=links,
    )


@tool_errors()
async def get_data_app_preview_link(
    ctx: Context,
    configuration_id: Annotated[
        str,
        Field(
            description=(
                'With `draft_id`: Storage configuration ID of the prod app the draft belongs to. Without it: '
                'Storage configuration ID of a legacy draft running in dev mode.'
            )
        ),
    ],
    draft_id: Annotated[
        str | None,
        Field(description='ID of the draft to open (`drafts[].draft_id` in `get_data_apps`). None for a legacy draft.'),
    ] = None,
    project_id: ProjectIdArg = None,
) -> DataAppPreviewLinkOutput:
    """Creates a short-lived link that opens a python-js draft in a browser without the app's login.

    - With `draft_id` it opens that draft; without it, a legacy draft running in dev mode.
    - Open `url` in a real browser before `link_expires_at` (about 60 s): a browser tool, or
      a headless browser CLI run from your shell. Do not fetch it with an HTTP client or curl: only a browser
      can turn it into a session.
    - The browser session then keeps working for hours, so do not call this tool before every check. Call it
      again only when the app shows its login page or the link expired unopened.
    - Never type a password into the app's login page, and never ask the user for one.
    - Do not share `url`: do not show it to the user and do not put it into files, commits, messages, or any
      tool or any command other than the one that opens the browser.
    - Errors say what to do; never switch a production app to dev mode.
    """
    if draft_id is not None:
        _validate_draft_id(draft_id)
    client = KeboolaClient.from_state(ctx.session.state)
    try:
        data_app = await _fetch_data_app(client, configuration_id=configuration_id)
    except httpx.HTTPStatusError as e:
        api_error = _api_error_text(e.response)
        if e.response.status_code in (HTTPStatus.BAD_REQUEST, HTTPStatus.FORBIDDEN) and (
            _PREVIEW_LINK_NOT_AUTHORIZED in api_error
        ):
            raise _not_authorized_error(configuration_id, api_error) from e
        raise
    if draft_id is not None:
        try:
            link = await client.data_science_client.create_draft_preview_link(data_app.data_app_id, draft_id)
        except httpx.HTTPStatusError as e:
            mapped = _draft_preview_link_error(e, configuration_id, draft_id)
            if mapped is None:
                raise
            raise mapped from e
        return DataAppPreviewLinkOutput(url=link.url, link_expires_at=link.link_expires_at)
    try:
        link = await client.data_science_client.create_app_preview_link(data_app.data_app_id)
    except httpx.HTTPStatusError as e:
        mapped = _preview_link_error(e, data_app)
        if mapped is None:
            raise
        raise mapped from e
    return DataAppPreviewLinkOutput(url=link.url, link_expires_at=link.link_expires_at)


_LEGACY_WORKLOAD = 'still running as a /v1 workload'
_PREVIEW_LINK_NOT_DEV = 'is not in dev mode'
_PREVIEW_LINK_NO_URL = 'has no URL yet'
_PREVIEW_LINK_NOT_AUTHORIZED = 'is not authorized to manage app'
_PREVIEW_LINK_NOT_CONFIGURED = 'not configured'
_PREVIEW_LINK_NO_ROUTE = 'No route found'


def _api_error_text(response: httpx.Response) -> str:
    """The `error` field of a Keboola API error body, or the raw body text when it is not that JSON shape."""
    try:
        body = response.json()
    except ValueError:
        return response.text
    if isinstance(body, Mapping) and isinstance(body.get('error'), str):
        return body['error']
    return response.text


def _preview_link_error(exc: httpx.HTTPStatusError, data_app: DataApp) -> ValueError | None:
    """An agent-actionable error for a known preview-link refusal, or None to re-raise `exc` unchanged."""
    status = exc.response.status_code
    api_error = _api_error_text(exc.response)
    cfg = data_app.configuration_id
    if status == HTTPStatus.BAD_REQUEST and _PREVIEW_LINK_NOT_DEV in api_error:
        return ValueError(_not_in_dev_mode_message(data_app))
    if status == HTTPStatus.BAD_REQUEST and _PREVIEW_LINK_NO_URL in api_error:
        if _is_draft_config(data_app.configuration):
            return ValueError(_legacy_draft_convert_message(data_app))
        return ValueError(
            f'Data app "{cfg}" has no URL yet, so it has no preview link. Wait until `get_data_apps` reports it '
            f'running, then call this tool again.'
        )
    if status == HTTPStatus.FORBIDDEN or (
        status == HTTPStatus.BAD_REQUEST and _PREVIEW_LINK_NOT_AUTHORIZED in api_error
    ):
        return _not_authorized_error(cfg, api_error)
    if status == HTTPStatus.NOT_FOUND and _PREVIEW_LINK_NO_ROUTE in api_error:
        return ValueError(
            'Preview links are not available on this Keboola stack yet (the data-science service does not know '
            "the endpoint). Tell the user. Do not try the app's password login instead."
        )
    if status == HTTPStatus.NOT_FOUND:
        return ValueError(
            f'Data app "{cfg}" (data app ID "{data_app.data_app_id}") was not found by the data-science '
            f'service when minting the link. It may have just been deleted; check with `get_data_apps`. '
            f'API error: {api_error}'
        )
    if status == HTTPStatus.SERVICE_UNAVAILABLE and _PREVIEW_LINK_NOT_CONFIGURED in api_error:
        return ValueError(
            'Preview links are not configured on this Keboola stack, so the app cannot be opened through a '
            "preview link. Tell the user. Do not try the app's password login instead."
        )
    return None


def _validate_draft_id(draft_id: str) -> None:
    """A draft id is a UUID: anything else would turn the draft path into another endpoint."""
    try:
        valid = str(uuid.UUID(draft_id)) == draft_id.lower()
    except ValueError:
        valid = False
    if not valid:
        raise ValueError(
            f'"{draft_id}" is not a draft id. Pass the `draft_id` of an entry in `drafts` from `get_data_apps`.'
        )


_DRAFTS_NOT_AVAILABLE_MESSAGE = (
    'Drafts are not available on this Keboola stack yet (the data-science service does not know the endpoint). '
    'Tell the user.'
)


def _draft_preview_link_error(exc: httpx.HTTPStatusError, configuration_id: str, draft_id: str) -> ValueError | None:
    """An agent-actionable error for a known draft preview-link refusal, or None to re-raise `exc` unchanged."""
    status = exc.response.status_code
    api_error = _api_error_text(exc.response)
    if status == HTTPStatus.BAD_REQUEST and _PREVIEW_LINK_NO_URL in api_error:
        return ValueError(
            f'Draft "{draft_id}" has no URL yet: it is still starting. Call this tool again in a few seconds.'
        )
    if status == HTTPStatus.NOT_FOUND and _PREVIEW_LINK_NO_ROUTE in api_error:
        return ValueError(_DRAFTS_NOT_AVAILABLE_MESSAGE)
    if status == HTTPStatus.NOT_FOUND:
        return ValueError(
            f'Data app "{configuration_id}" has no draft "{draft_id}". '
            f'Check get_data_apps(configuration_ids=["{configuration_id}"]).'
        )
    if status == HTTPStatus.FORBIDDEN or (
        status == HTTPStatus.BAD_REQUEST and _PREVIEW_LINK_NOT_AUTHORIZED in api_error
    ):
        return _not_authorized_error(configuration_id, api_error)
    return None


def _legacy_draft_convert_message(data_app: DataApp) -> str:
    """How to move on from a legacy draft, which is never deployed again: convert it to a draft on its branch."""
    block = _data_app_block(data_app.configuration)
    parent = block.get('parentConfigurationId')
    branch = _config_git_branch(data_app.configuration)
    if not isinstance(parent, str) or branch is None:
        return (
            f'Configuration "{data_app.configuration_id}" is a legacy draft with no prod app or branch recorded, so '
            'it cannot be converted. Tell the user; delete it (`delete_python_js_data_app_draft(configuration_id='
            f'"{data_app.configuration_id}")`) only once they agree: the delete cannot be undone.'
        )
    return (
        f'Configuration "{data_app.configuration_id}" is a legacy draft, which is no longer deployed. Convert it: '
        f'`create_python_js_data_app_draft(configuration_id="{parent}", git_branch="{branch}")`; the branch keeps '
        f'the work. Delete the legacy draft (`delete_python_js_data_app_draft(configuration_id='
        f'"{data_app.configuration_id}")`) only once its configuration holds nothing the prod app lacks, or the user '
        'agreed to lose it: the delete cannot be undone.'
    )


def _legacy_workload_message(data_app: DataApp) -> str:
    timeout = data_app.auto_suspend_after_seconds
    after = f'after {timeout} seconds without visitors' if timeout else 'once it has no visitors'
    return (
        f'Data app "{data_app.configuration_id}" still runs on the old platform and cannot be redeployed while it '
        f'runs. It falls asleep on its own {after}; deploy it again then. Tell the user; do not retry in a loop.'
    )


def _not_authorized_error(configuration_id: str, api_error: str) -> ValueError:
    return ValueError(
        f'The token cannot manage data app "{configuration_id}", so it cannot get a preview link for it. '
        f'Tell the user. API error: {api_error}'
    )


def _not_in_dev_mode_message(data_app: DataApp) -> str:
    cfg = data_app.configuration_id
    if data_app.type != 'python-js':
        return (
            f'Data app "{cfg}" ({data_app.type}) is not in dev mode, so it has no preview link. '
            f'Tell the user; do not change its deploy mode.'
        )
    if _is_draft_config(data_app.configuration):
        return _legacy_draft_convert_message(data_app)
    return (
        f'Data app "{cfg}" is a production app and is not in dev mode, so it has no preview link. Do not switch '
        f'it to dev mode. Preview a draft instead: find one with `get_data_apps` (configuration_ids=["{cfg}"]) '
        f'or create one with `create_python_js_data_app_draft`, then call this tool with its `draft_id`.'
    )


def _build_data_app_config(
    name: str,
    source_code: str,
    packages: list[str],
    authentication_type: AuthenticationType,
    platform_secrets: dict[str, Any],
    sql_dialect: str,
    *,
    custom_secrets: Mapping[str, str | None] | None = None,
) -> dict[str, Any]:
    secrets = dict(platform_secrets)
    if custom_secrets is not None:
        secrets, _, _ = _apply_custom_secrets(secrets, custom_secrets, app_type='streamlit')
    packages = sorted(set(packages + _DEFAULT_PACKAGES))
    slug = _get_data_app_slug(name) or 'Data-App'
    parameters = {
        'size': 'tiny',
        'autoSuspendAfterSeconds': 900,
        'dataApp': {
            'slug': slug,
            'streamlit': {
                'config.toml': _DEFAULT_STREAMLIT_THEME,
            },
            'secrets': secrets,
        },
        'script': [_inject_query_to_source_code(source_code, sql_dialect)],
        'packages': packages,
    }
    # By default secure with basic authorization
    authorization = _build_authorization('no-auth' if authentication_type == 'no-auth' else 'basic-auth')
    return {'parameters': parameters, 'authorization': authorization}


def _update_existing_data_app_config(
    existing_config: Mapping[str, Any],
    name: str,
    source_code: str,
    packages: list[str],
    authentication_type: AuthenticationType,
    platform_secrets: dict[str, Any],
    sql_dialect: str,
    oidc: OidcAuthConfig | None = None,
    *,
    custom_secrets: Mapping[str, str | None] | None = None,
) -> dict[str, Any]:
    new_config = cast(dict[str, Any], copy.deepcopy(existing_config))
    if authentication_type != 'default':
        new_config['authorization'] = _build_authorization(
            authentication_type, oidc, existing_config.get('authorization')
        )
    # The OIDC callback URL contains the slug, so a rename must not move it.
    if _oidc_provider(new_config.get('authorization') or {}) is None:
        new_config['parameters']['dataApp']['slug'] = (
            _get_data_app_slug(name) or existing_config['parameters']['dataApp']['slug']
        )
    if source_code:
        new_config['parameters']['script'] = [_inject_query_to_source_code(source_code, sql_dialect)]
    new_config['parameters']['packages'] = (
        sorted(list[str](set[str](packages + _DEFAULT_PACKAGES)))
        if packages
        else sorted(list[str](set[str](existing_config['parameters'].get('packages', []) + _DEFAULT_PACKAGES)))
    )

    updated_secrets = existing_config['parameters']['dataApp'].get('secrets', {}).copy()
    # Add new secrets, do not overwrite existing secrets
    for key, value in platform_secrets.items():
        if key not in updated_secrets:
            updated_secrets[key] = value
    # Apps created by releases that stored BRANCH_ID='default' fail every Query Service query after the
    # migration (the Query Service parses the branch id with strconv.ParseInt, the legacy endpoint
    # accepted 'default'), so a non-numeric stored BRANCH_ID is overwritten with the current branch id.
    stored_branch_id = updated_secrets.get(SECRET_BRANCH_ID)
    current_branch_id = platform_secrets.get(SECRET_BRANCH_ID)
    if stored_branch_id is not None and current_branch_id is not None and not str(stored_branch_id).isdigit():
        updated_secrets[SECRET_BRANCH_ID] = current_branch_id
    if custom_secrets is not None:
        updated_secrets, _, _ = _apply_custom_secrets(updated_secrets, custom_secrets, app_type='streamlit')

    new_config['parameters']['dataApp']['secrets'] = updated_secrets

    # Clean up any empty/array-shaped storage left behind by earlier MCP/CLI/KAI writes so the
    # Writable Tables editor keeps working after a re-save (AI-3135).
    _normalize_config_storage(new_config)
    return new_config


def _python_js_images(runtimes: Sequence[RuntimeResponse]) -> list[RuntimeImage]:
    """The python-js entries of the runtimes catalog, one per image tag.

    - The catalog can list one tag twice (the default and a "pinned" twin); the default entry wins.
    """
    images: dict[str, RuntimeImage] = {}
    for runtime in runtimes:
        if runtime.type != 'python-js' or not runtime.image_tag:
            continue
        if runtime.image_tag in images and not runtime.is_type_default:
            continue
        images[runtime.image_tag] = RuntimeImage(
            version=runtime.image_tag,
            description=runtime.description,
            is_default=runtime.is_type_default,
            end_of_life_date=runtime.end_of_life_date,
        )
    return list(images.values())


async def _fetch_python_js_images(client: KeboolaClient) -> list[RuntimeImage] | None:
    """The python-js image catalog for read paths; `None` when it cannot be fetched."""
    try:
        return _python_js_images(await client.data_science_client.list_runtimes())
    except Exception as exc:
        LOG.warning(f'Could not fetch the runtimes catalog: {exc}')
        return None


async def _fetch_app_images(client: KeboolaClient, data_app: DataApp) -> list[RuntimeImage] | None:
    """The python-js image catalog for a python-js app; `None` for other apps, without fetching it."""
    return await _fetch_python_js_images(client) if data_app.type == 'python-js' else None


async def _validate_image_version(client: KeboolaClient, image_version: str) -> None:
    """Raise unless `image_version` is a python-js image the platform catalog offers.

    - Fails closed when the catalog is unavailable: an unverified tag would only fail at deploy.
    """
    images = await _fetch_python_js_images(client)
    if images is None:
        raise ValueError(
            f'Could not verify image_version "{image_version}": the platform runtimes catalog is unavailable. '
            "Retry, or leave image_version unset to keep the app's current image."
        )
    if any(image.version == image_version for image in images):
        return
    offered = '; '.join(
        f'`{image.version}` ({image.description}{", default" if image.is_default else ""})' for image in images
    )
    raise ValueError(
        f'Unknown image_version "{image_version}". The platform offers these python-js images: '
        f'{offered or "none"}. Pass one of them, or "" to follow the platform default.'
    )


def _resolve_app_image(
    configuration: Mapping[str, Any], images: Sequence[RuntimeImage]
) -> tuple[RuntimeImage | None, bool]:
    """The image a python-js app's configuration selects, and whether it pins it.

    1. A pin the catalog offers → that catalog entry.
    2. A pin the catalog no longer offers → the bare tag, flagged in its description.
    3. No pin → the catalog default (`None` when the catalog has none).
    """
    runtime = configuration.get('runtime') or {}
    pinned = (runtime.get('image') or {}).get('version') or (configuration.get('parameters') or {}).get('imageVersion')
    if not pinned:
        return next((image for image in images if image.is_default), None), False
    match = next((image for image in images if image.version == pinned), None)
    return match or RuntimeImage(version=pinned, description='no longer offered by the platform'), True


def _new_code_data_app_runtime(
    *, workspace_enabled: bool, image_version: str | None
) -> CodeDataAppConfig.Runtime | None:
    """The `runtime` block of a new python-js app; `None` when it overrides nothing."""
    if not workspace_enabled and not image_version:
        return None
    return CodeDataAppConfig.Runtime(
        image=CodeDataAppConfig.Runtime.Image(version=image_version) if image_version else None,
        workspace=CodeDataAppConfig.Runtime.Workspace(enabled=True) if workspace_enabled else None,
    )


def _image_version_hint(image_version: str | None) -> str | None:
    """The `change_summary` note for an `image_version` update."""
    if image_version is None:
        return None
    target = f"image '{image_version}'" if image_version else 'the platform default image'
    return f'Backend set to {target}. Redeploy the app (deploy_data_app) to run on it.'


async def _fetch_data_app(client: KeboolaClient, *, configuration_id: str, with_repo: bool = False) -> DataApp:
    """
    Fetches a data app from the Storage API and the data-science API by its configuration ID.

    - `with_repo` also reads the git repo of a python-js prod app (`repo_url`, `is_managed_git_repo`);
      only the paths that return or check those fields pass it. A legacy draft has no repo of its own.
    """
    raw_configuration = await client.storage_client.configuration_detail(
        component_id=DATA_APP_COMPONENT_ID, configuration_id=configuration_id
    )
    api_config = ConfigurationAPIResponse.model_validate(raw_configuration | {'component_id': DATA_APP_COMPONENT_ID})
    data_app_id = cast(str, api_config.configuration['parameters']['id'])
    # The repo read needs only the app ID, so it runs alongside the app read. A Streamlit config (it embeds its
    # code) has no repo to read; any other non-python-js answer is dropped below.
    data_app_block = _data_app_block(api_config.configuration)
    read_repo = with_repo and not _is_draft_config(api_config.configuration) and 'streamlit' not in data_app_block
    data_app_science, repo_resp = await asyncio.gather(
        client.data_science_client.get_data_app(data_app_id),
        _best_effort(
            client.data_science_client.get_app_git_repo(data_app_id), None, f'Reading the git repo of {data_app_id}'
        )
        if read_repo
        else _no_op(),
    )
    if data_app_science.component_id != DATA_APP_COMPONENT_ID:
        raise ValueError(
            f'Data app tools only support {DATA_APP_COMPONENT_ID} component, but the data app '
            f'"{data_app_id}" has component_id "{data_app_science.component_id}".'
        )
    data_app = DataApp.from_api_responses(data_app_science, api_config)
    data_app.deployment_url = data_app.deployment_url or _app_url(client, data_app_science.id, api_config.configuration)
    if repo_resp is not None and data_app_science.type == 'python-js':
        data_app.repo_url = repo_resp.https_url
        data_app.is_managed_git_repo = repo_resp.is_managed_git_repo
    return data_app


async def _config_version_or_blank(client: KeboolaClient, configuration_id: str) -> str:
    """The latest version of a just-created app's configuration; blank when Storage does not answer.

    - A blank version must not fail a create that already committed.
    """
    try:
        return str(await client.storage_client.configuration_version_latest(DATA_APP_COMPONENT_ID, configuration_id))
    except Exception:
        LOG.exception(f'Could not read the config version of the created data app {configuration_id}')
        return ''


async def _fetch_data_app_details_task(
    client: KeboolaClient, links_manager: ProjectLinksManager, configuration_id: str
) -> DataApp | str:
    """Task fetching data app details with logs and links by configuration ID.
    :param client: The Keboola client
    :param configuration_id: The ID of the data app configuration
    :return: The data app details or the configuration ID if the data app is not found
    """
    try:
        data_app = await _fetch_data_app(client, configuration_id=configuration_id, with_repo=True)
        links = links_manager.get_data_app_links(
            configuration_id=data_app.configuration_id,
            configuration_name=data_app.name,
            deployment_link=data_app.deployment_url,
            uses_basic_authentication=_uses_basic_authentication(data_app.configuration.get('authorization') or {}),
        )
        logs, last_run = await asyncio.gather(
            _fetch_logs(client, data_app.data_app_id),
            _fetch_latest_run(client, data_app),
        )
        data_app = data_app.with_links(links).with_deployment_info(logs, last_run=last_run)
        # Legacy drafts and Streamlit apps have no drafts of their own.
        if data_app.type == 'python-js' and not _is_draft_config(data_app.configuration):
            (data_app.legacy_drafts, data_app.legacy_drafts_unavailable), drafts = await asyncio.gather(
                _fetch_prod_drafts(client, prod_configuration_id=data_app.configuration_id),
                _list_drafts_or_none(client, data_app.data_app_id),
            )
            data_app.drafts = drafts or []
            data_app.drafts_unavailable = drafts is None
        return data_app
    except Exception:
        LOG.exception(f'Failed to fetch data app by configuration ID: {configuration_id}')
        return configuration_id


def _is_draft_config(configuration: Mapping[str, Any]) -> bool:
    """True iff the data app's stored configuration carries `parameters.dataApp.isDraft = true`.

    Shape-safe: a malformed/corrupted config whose `parameters` or `dataApp` is not a mapping is
    simply "not a draft" rather than an `AttributeError` (this helper runs in the detail-fetch path).
    """
    return _data_app_block(configuration).get('isDraft') is True


def _parameters_block(configuration: Mapping[str, Any]) -> Mapping[str, Any]:
    """The `parameters` mapping of a stored configuration; empty when it is missing or malformed."""
    parameters = configuration.get('parameters')
    return parameters if isinstance(parameters, Mapping) else {}


def _data_app_block(configuration: Mapping[str, Any]) -> Mapping[str, Any]:
    """The `parameters.dataApp` mapping of a stored configuration; empty when it is missing or malformed."""
    data_app = _parameters_block(configuration).get('dataApp')
    return data_app if isinstance(data_app, Mapping) else {}


def _validate_branch_update(branch: str, data_app: 'DataApp', configuration_id: str) -> str:
    """Validate a `branch` change requested on the update path and return the normalized name.

    The `target` of git-repo/change depends on whether the app is on a Keboola-managed repository. The
    authoritative signal is `is_managed_git_repo` from the data-science `.../git-repo` endpoint, NOT the
    presence of a `parameters.dataApp.git` block. When it could not be determined (`None` — the lookup
    failed, the app is not python-js, or it is a legacy draft), the change is refused rather than guessed.
    """
    if data_app.is_managed_git_repo is None:
        raise ValueError(
            f'Cannot change branch on configuration "{configuration_id}": could not determine whether it '
            'runs on a Keboola-managed git repo (the git-repo lookup failed, it is a draft, or it is not a '
            'python-js app). Not changing the branch — retry, or verify the configuration.'
        )
    return _normalize_branch_name(branch)


def _stored_git_repository(data_app: 'DataApp', configuration_id: str) -> str:
    """The repository stored in the config's Git section, which git-repo/change needs to keep the repository."""
    git = _data_app_block(data_app.configuration).get('git')
    repository = git.get('repository') if isinstance(git, Mapping) else None
    if not isinstance(repository, str) or not repository:
        raise ValueError(
            f'Cannot keep the repository of configuration "{configuration_id}": the configuration stores none. '
            'Use change_data_app_git_repository(target="external", repository=..., auth_type=...).'
        )
    return repository


def _git_update_hint(result: GitRepositoryChangeResponse | None) -> str:
    if result is None:
        return 'The Git settings were already as requested. Nothing was changed.'
    hint = _git_change_next_steps(result)
    if result.auth_type == ORGANIZATION_GIT_AUTH:
        hint += ' ' + _ORGANIZATION_CONNECTION_HINT
    return hint


def _validate_git_repository_args(git_repository: str | None, git_auth: GitAuthType | None) -> None:
    """Check the `git_repository` / `git_auth` pair of `modify_python_js_data_app` before any API call."""
    if git_repository is None and git_auth is None:
        return
    if not git_repository or git_auth is None:
        raise ValueError('git_repository and git_auth must be passed together.')
    validate_organization_repository_url(git_repository)


def _validate_git_rebind(data_app: 'DataApp', configuration_id: str) -> None:
    """Allow a `git_repository` rebind only for a prod app that is already on an external repository.

    Leaving a Keboola-managed repository deletes it, so only `change_data_app_git_repository` does that.
    """
    if _is_draft_config(data_app.configuration):
        raise ValueError(
            f'Cannot set git_repository on configuration "{configuration_id}": it is a draft. Set it on the prod app; '
            "a draft serves a branch of the prod app's repository."
        )
    if data_app.is_managed_git_repo is None:
        raise ValueError(
            f'Cannot set git_repository on configuration "{configuration_id}": could not determine whether it '
            'runs on a Keboola-managed git repo (the git-repo lookup failed or it is not a python-js app). '
            'Retry, or verify the configuration.'
        )
    if data_app.is_managed_git_repo:
        raise ValueError(
            f'Cannot set git_repository on configuration "{configuration_id}": it runs on a Keboola-managed git '
            'repo, and this tool only rebinds an app already on an external repository. Switch it with '
            'change_data_app_git_repository(target="external", repository=..., auth_type=...): it does not copy '
            'code and it deletes the managed repository, so push the code to the target repository first, and '
            'deploy afterwards.'
        )


def _organization_git_block(repository: str, branch: str | None) -> CodeDataAppConfig.Parameters.DataApp.Git:
    """The `parameters.dataApp.git` block of an app cloned through the organization's GitHub App connection.

    Same shape as the Keboola UI writes: no credential, `private: true`, the branch defaulting to `main`.
    """
    return CodeDataAppConfig.Parameters.DataApp.Git(
        repository=repository,
        branch=_normalize_branch_name(branch) if branch is not None else 'main',
        auth_type=ORGANIZATION_GIT_AUTH,
        private=True,
    )


def _normalize_branch_name(branch: str) -> str:
    normalized = branch.strip()
    if not normalized or any(c.isspace() for c in normalized):
        raise ValueError(f'branch "{branch}" is not a valid git branch name.')
    return normalized


def _organization_git_hint(git: CodeDataAppConfig.Parameters.DataApp.Git, *, rebound: bool) -> str:
    action = 'Rebound the app to' if rebound else 'The app deploys from'
    return (
        f"{action} {git.repository} (branch '{git.branch}') through the Keboola organization's GitHub "
        "connection; no credential is stored. Get a push token with create_python_js_data_app_git_credential and "
        'work in a draft (create_python_js_data_app_draft) like on a Keboola-managed repo. '
        + _ORGANIZATION_CONNECTION_HINT
    )


_ORGANIZATION_CONNECTION_HINT = (
    'If the deploy fails because the GitHub organization is not connected or the GitHub App is not installed '
    'on the repository owner, someone who is both a Keboola organization admin and an owner of the GitHub '
    'organization installs the Keboola GitHub App on the GitHub organization first, then connects that '
    'organization to the Keboola organization. Give the user '
    'https://help.keboola.com/management/organization/#connect-github, not a menu path: most customer admins '
    'do not see the menu link to that page.'
)
_NO_GITHUB_APP_HINT = (
    "This Keboola stack has no GitHub App registered for the repository's host, so organization git auth is "
    'not available for it on this stack yet. Neither the user nor an organization admin can fix that: tell the '
    'user to contact Keboola support. Until then the app can only run from a Keboola-managed repository.'
)
# Fragments of the platform's refusals to mint an organization git token (see `_organization_git_error_hint`).
_WRITE_NOT_APPROVED = 'not approved'
_NO_GITHUB_APP_ERRORS = ('no github app is registered', 'cannot issue git tokens')
_ORGANIZATION_CONNECTION_ERRORS = (
    'github connection',
    'not covered by this github installation',
    'github app is not installed',
)


def _organization_git_error_hint(message: str | None) -> str | None:
    """An actionable hint for a platform error about the organization's GitHub connection, or None."""
    lowered = (message or '').lower()
    if any(fragment in lowered for fragment in _NO_GITHUB_APP_ERRORS):
        return _NO_GITHUB_APP_HINT
    if any(fragment in lowered for fragment in _ORGANIZATION_CONNECTION_ERRORS):
        return _ORGANIZATION_CONNECTION_HINT
    return None


def _config_git_auth_type(configuration: Mapping[str, Any]) -> str | None:
    """The `parameters.dataApp.git.authType` of a stored data-app configuration, or None when it has none."""
    git = _data_app_block(configuration).get('git')
    auth_type = git.get('authType') if isinstance(git, Mapping) else None
    return auth_type if isinstance(auth_type, str) and auth_type else None


def _uses_organization_git_auth(configuration: Mapping[str, Any]) -> bool:
    return _config_git_auth_type(configuration) == ORGANIZATION_GIT_AUTH


async def _fetch_prod_drafts(client: KeboolaClient, *, prod_configuration_id: str) -> tuple[list[DataAppSummary], int]:
    """List the legacy drafts (configs with `parentConfigurationId == prod_configuration_id`) of a python-js
    prod app, built from two listings: the component's configurations and the project's apps.

    - Returns the summaries plus the count of drafts whose app could not be read (missing from the app
      listing, or the listing failed), so the caller can tell "temporarily unreachable" from "deleted".
    - Drafts in trash are not returned by `configuration_list` and so do not appear here.
    """
    configs = await client.storage_client.configuration_list(DATA_APP_COMPONENT_ID)
    draft_cfgs: list[tuple[str, Mapping[str, Any]]] = []
    for cfg in configs:
        cfg_body = cast(Mapping[str, Any], cfg.get('configuration') or {})
        # A draft must satisfy BOTH halves of the contract: `isDraft=true` AND `parentConfigurationId`
        # pointing at this prod. Checking only the parent pointer would surface a misconfigured
        # non-draft (e.g. a clone that kept the pointer but lost the flag) as a draft.
        if not _is_draft_config(cfg_body):
            continue
        if _data_app_block(cfg_body).get('parentConfigurationId') == prod_configuration_id:
            draft_cfgs.append((cast(str, cfg.get('id')), cfg))

    if not draft_cfgs:
        return [], 0

    try:
        apps = {app.id: app for app in await client.data_science_client.list_all_data_apps()}
    except Exception:
        LOG.exception(f'Failed to list the apps of the legacy drafts of {prod_configuration_id}')
        return [], len(draft_cfgs)

    drafts: list[DataAppSummary] = []
    for cfg_id, cfg in draft_cfgs:
        cfg_body = cast(Mapping[str, Any], cfg.get('configuration') or {})
        app = apps.get(str(_parameters_block(cfg_body).get('id')))
        if app is None:
            LOG.warning(f'Legacy draft {cfg_id} has no app in the app listing')
            continue
        summary = DataAppSummary.from_api_response(app, str(cfg.get('version', '')))
        summary.configuration_id = cfg_id
        summary.deployment_url = app.url or _app_url(client, app.id, cfg_body)
        summary.auto_suspend_after_seconds = _config_auto_suspend(cfg_body)
        summary.git_branch = _config_git_branch(cfg_body)
        summary.git_auth_type = _config_git_auth_type(cfg_body)
        drafts.append(summary)
    return drafts, len(draft_cfgs) - len(drafts)


async def _list_drafts_or_none(client: KeboolaClient, data_app_id: str) -> list[DraftInfo] | None:
    """The app's drafts, or None when the listing fails (e.g. a stack without the drafts API)."""
    try:
        drafts = await client.data_science_client.list_drafts(data_app_id)
    except Exception:
        LOG.exception(f'Failed to list drafts of data app {data_app_id}')
        return None
    return [DraftInfo.from_response(draft) for draft in drafts]


async def _fetch_logs(client: KeboolaClient, data_app_id: str) -> list[str]:
    """Fetches the logs of a data app if it is running otherwise returns empty list."""
    try:
        str_logs = await client.data_science_client.tail_app_logs(data_app_id, since=None, lines=20)
        logs = str_logs.split('\n')
        return logs
    except httpx.HTTPStatusError:
        # The data app is not running, return empty list
        return []


async def _fetch_latest_run(client: KeboolaClient, data_app: DataApp) -> AppRunInfo | None:
    """The most recent run of the app's latest deployment, or None when there is none.

    - Runs of the app's drafts are listed under the app too; filtering on the deployment leaves them out.
    - A prod app with no `/v2` deployment has no run of its own: None.
    - A legacy draft reads its newest run, which is always its own.
    - Diagnostics must not break the detail fetch: any error is logged and reported as "no run info".
    """
    is_legacy_draft = _is_draft_config(data_app.configuration)
    if not is_legacy_draft and not data_app.desired_deployment_id:
        return None
    deployment_id = None if is_legacy_draft else data_app.desired_deployment_id
    try:
        runs = await client.data_science_client.list_app_runs(
            data_app.data_app_id, limit=1, deployment_id=deployment_id
        )
    except Exception:
        LOG.exception(f'Failed to fetch app runs for data app: {data_app.data_app_id}')
        return None
    return AppRunInfo.from_api_response(runs[0]) if runs else None


def _oidc_provider(authorization: Mapping[str, Any]) -> Mapping[str, Any] | None:
    providers = (authorization.get('app_proxy') or {}).get('auth_providers') or []
    return next((p for p in providers if p.get('type') == 'oidc'), None)


def _oidc_setup_required(authorization: Mapping[str, Any]) -> bool:
    provider = _oidc_provider(authorization)
    return provider is not None and not str(provider.get('#client_secret') or '').strip()


def _build_authorization(
    authentication_type: Literal['no-auth', 'basic-auth', 'oidc'],
    oidc: OidcAuthConfig | None = None,
    existing: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    if authentication_type == 'basic-auth':
        provider_id, providers = 'simpleAuth', [{'id': 'simpleAuth', 'type': 'password'}]
    elif authentication_type == 'oidc':
        if oidc is None:
            raise ValueError('The OIDC settings are required for the OIDC authentication.')
        # keep the stored secret and unknown keys, so an update does not wipe them
        provider = dict(_oidc_provider(existing or {}) or {})
        provider.update(id=OIDC_PROVIDER_ID, type='oidc', client_id=oidc.client_id, issuer_url=oidc.issuer_url)
        for key, value in (('logout_url', oidc.logout_url), ('allowed_roles', oidc.allowed_roles)):
            if value is None:
                continue
            if value in ('', []):
                provider.pop(key, None)
            else:
                provider[key] = value
        # Same issuer test the UI uses to pick its Google form.
        if 'google.com' in oidc.issuer_url and provider.get('allowed_roles'):
            raise ValueError(
                '`allowed_roles` cannot be used with Google: Google sends no `groups` claim, so the roles would '
                'deny every user. Leave `allowed_roles` out, or pass allowed_roles=[] to remove stored roles.'
            )
        provider_id, providers = OIDC_PROVIDER_ID, [provider]
    else:
        return {
            'app_proxy': {
                'auth_providers': [],
                'auth_rules': [{'type': 'pathPrefix', 'value': '/', 'auth_required': False}],
            }
        }
    return {
        'app_proxy': {
            'auth_providers': providers,
            'auth_rules': [{'type': 'pathPrefix', 'value': '/', 'auth_required': True, 'auth': [provider_id]}],
        },
    }


# Maximum length for DNS labels per RFC 1035
MAX_DNS_LABEL_LENGTH = 63

# Maximum length for a data-app URL prefix (`parameters.dataApp.slug`). The data-app UI enforces
# this 50-char limit on the same field, so it is tighter than the 63-char DNS-label max — a slug
# capped at 50 is valid under both limits and won't be rejected at deploy.
MAX_DATA_APP_SLUG_LENGTH = 50


class DataAppSlugTooLongError(ValueError):
    """Raised when the generated data app slug exceeds the DNS label length limit."""


_DNS_LABEL_PATTERN = re.compile(r'^[a-z0-9]([a-z0-9-]*[a-z0-9])?$')


def _validate_explicit_slug(slug: str) -> None:
    """Reject a caller-supplied slug that is not a DNS label.

    - The hard length limit is the DNS-label max (63), not the 50-char UI limit, so a slug of 51-63
      characters is accepted but may still be rejected at deploy time.
    - Allowed characters are lowercase letters, digits and inner hyphens.
    """
    if len(slug) > MAX_DNS_LABEL_LENGTH:
        raise ValueError(
            f'slug must be at most {MAX_DNS_LABEL_LENGTH} characters (got {len(slug)}); '
            f'note the data-app URL-prefix UI limit is {MAX_DATA_APP_SLUG_LENGTH} characters.'
        )
    if not _DNS_LABEL_PATTERN.match(slug):
        raise ValueError(
            f'slug "{slug}" must contain only lowercase letters, digits and hyphens, '
            'and must not start or end with a hyphen.'
        )


def _is_never_deployed(data_app: 'DataApp') -> bool:
    """Whether the data app has never been deployed.

    - No deployment was ever asked to be production.
    - A first deploy names one at once, while the app is still coming up; that app counts as deployed.
    """
    return data_app.desired_deployment_id is None


def _config_auto_suspend(configuration: Mapping[str, Any]) -> int | None:
    """The `parameters.autoSuspendAfterSeconds` of a stored data-app configuration, or None without one."""
    value = _parameters_block(configuration).get('autoSuspendAfterSeconds')
    return value if isinstance(value, int) else None


def _config_slug(configuration: Mapping[str, Any]) -> str | None:
    """The `parameters.dataApp.slug` of a stored data-app configuration, or None when it has none."""
    slug = _data_app_block(configuration).get('slug')
    return slug if isinstance(slug, str) and slug else None


def _update_response(data_app: 'DataApp') -> str:
    """The response of a config update: a deployed app runs its old config until it is redeployed."""
    if _is_never_deployed(data_app):
        return 'updated'
    return 'updated (redeploy required to apply changes in the running app)'


def _hub_url(client: KeboolaClient, data_app_id: str, slug: str) -> str:
    """The app address `https://<slug>-<app id>.hub.<stack>`. The formula is the operator's."""
    return f'https://{slug}-{data_app_id}.hub.{client.hostname_suffix}'


def _app_url(client: KeboolaClient, data_app_id: str, configuration: Mapping[str, Any]) -> str | None:
    """A draft's address, `https://<slug>-<app id>.hub.<stack>`; None for a prod app or without a slug.

    - The data-science API reports no URL until the app's first run; the formula is the operator's.
    - Drafts only: their slug never changes, while a prod app's explicit slug is editable at any time.
    """
    slug = _config_slug(configuration)
    if not slug or not _is_draft_config(configuration):
        return None
    return _hub_url(client, data_app_id, slug)


def _oidc_callback_url(client: KeboolaClient, data_app_id: str, configuration: Mapping[str, Any]) -> str | None:
    """The OIDC redirect URI of a prod app; None for a draft (drafts cannot use OIDC) or without a slug."""
    slug = _config_slug(configuration)
    if not slug or _is_draft_config(configuration):
        return None
    return f'{_hub_url(client, data_app_id, slug)}/_proxy/callback'


_OIDC_SECRET_PAGE_MESSAGE = (
    "Open the data app's configuration page, go to the Authentication section, enter the OIDC client secret and save."
)


def _oidc_change_summary(authorization: Mapping[str, Any], config_link: str) -> str | None:
    """The next steps for an OIDC app, or None when there is nothing to tell."""
    if _oidc_setup_required(authorization):
        return (
            'OIDC login is set, but the app cannot log anyone in yet: the client secret is missing. '
            f'Ask the user to open {config_link}, go to the Authentication section, enter the client secret '
            'and save. Deploy the app (deploy_data_app) only as the last step.'
        )
    return None


def _config_git_branch(configuration: Mapping[str, Any]) -> str | None:
    """The `parameters.dataApp.git.branch` of a stored data-app configuration, or None when it has none."""
    git = _data_app_block(configuration).get('git')
    branch = git.get('branch') if isinstance(git, Mapping) else None
    return branch if isinstance(branch, str) and branch else None


def _resolve_slug_update(data_app: 'DataApp', *, name: str, explicit_slug: str | None, oidc_app: bool) -> str | None:
    """The slug a python-js update writes, or None to keep the stored one.

    1. An explicit slug on a draft raises — draft slugs never change.
    2. An explicit slug on a prod app is written as given.
    3. An app whose written authorization has an OIDC provider (`oidc_app`) keeps its slug, because
       the callback URL registered at the IdP contains it.
    4. A rename of a prod app that was never deployed moves the slug to `_derive_slug_from_name(name)`
       when the stored slug still follows the current name.
    5. Anything else keeps the stored slug.

    - "Follows the name" compares both through `_derive_slug_from_name`, so a slug the UI derived
      (`prepareSlug`, which keeps repeated hyphens) counts as well.
    - Returns None when the resulting slug equals the stored one.
    """
    if _is_draft_config(data_app.configuration):
        if explicit_slug:
            raise ValueError('slug cannot be changed on a draft data app; change the prod app instead.')
        return None
    current_slug = _config_slug(data_app.configuration)
    if explicit_slug:
        return None if explicit_slug == current_slug else explicit_slug
    if oidc_app or not name or name == data_app.name or current_slug is None or not _is_never_deployed(data_app):
        return None
    if _derive_slug_from_name(current_slug) != _derive_slug_from_name(data_app.name):
        return None
    new_slug = _derive_slug_from_name(name)
    return None if new_slug == current_slug else new_slug


def _get_data_app_slug(name: str) -> str:
    """Generate a URL-safe slug from the data app name.

    The slug is used as part of the data app URL prefix, which is a DNS label.
    DNS labels have a maximum length of 63 characters per RFC 1035.

    :param name: The name of the data app
    :return: A URL-safe slug
    :raises DataAppSlugTooLongError: If the generated slug exceeds 63 characters
    """
    slug = re.sub(r'[^a-z0-9\-]', '', name.strip().lower().replace(' ', '-'))
    if len(slug) > MAX_DNS_LABEL_LENGTH:
        raise DataAppSlugTooLongError(
            f'Data app name "{name}" generates a URL slug that is {len(slug)} characters long, '
            f'which exceeds the maximum DNS label length of {MAX_DNS_LABEL_LENGTH} characters. '
            f'Please use a shorter name (the slug "{slug[:20]}..." is too long). '
            f'The name should generate a slug of at most {MAX_DNS_LABEL_LENGTH} characters after '
            f'converting to lowercase, replacing spaces with hyphens, and removing special characters.'
        )
    return slug


def _derive_slug_from_name(name: str) -> str:
    """Derive a DNS-label-safe slug from a data app name when the caller omits one.

    Used on the create path to fill in `slug` for a python-js data app: the tool schema marks
    `slug` optional, so the calling LLM frequently omits it — deriving from `name` lets the create
    succeed instead of raising.

    Lowercases the name, collapses every run of non `[a-z0-9]` characters into a single hyphen,
    strips leading/trailing hyphens, and truncates to fit the data-app URL-prefix length limit
    (``MAX_DATA_APP_SLUG_LENGTH``). Falls back to ``'data-app'`` when the name slugifies to empty.

    :param name: The name of the data app
    :return: A URL-safe slug (lowercase letters, digits, hyphens, <=50 chars)
    """
    base = re.sub(r'[^a-z0-9]+', '-', name.strip().lower()).strip('-')
    return base[:MAX_DATA_APP_SLUG_LENGTH].strip('-') or 'data-app'


def _is_version_newer(latest: str, published: str) -> bool:
    """True iff the `latest` config version is newer than the `published` one. Config versions are numeric
    strings; anything non-numeric is compared for inequality only."""
    try:
        return int(latest) > int(published)
    except ValueError:
        return latest != published


def _uses_basic_authentication(authorization: dict[str, Any]) -> bool:
    try:
        return any(
            auth_rule['auth_required'] and 'simpleAuth' in auth_rule.get('auth', [])
            for auth_rule in authorization['app_proxy']['auth_rules']
        )
    except Exception:
        return False


def _get_query_function_code(sql_dialect: str) -> str:
    """
    Selects the query function code for the given SQL dialect. The Query Service is backend-agnostic, so Snowflake
    and BigQuery use the same snippet.
    """
    sql_dialect = sql_dialect.lower()
    if sql_dialect in ('snowflake', 'bigquery'):
        return _QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE
    else:
        raise ValueError(f'Unsupported SQL dialect: {sql_dialect}')


def _uses_deprecated_query_endpoint(configuration: Mapping[str, Any]) -> bool:
    """Whether the data app script still has the injected `query_data` calling the deprecated Storage endpoint."""
    return _has_legacy_query_path_in_injected_blocks(_script_text(configuration))


def _script_text(configuration: Mapping[str, Any]) -> str:
    """The data app script lines joined into one text."""
    parameters = configuration.get('parameters')
    script = parameters.get('script') if isinstance(parameters, Mapping) else None
    if not isinstance(script, list):
        return ''
    return '\n'.join(line for line in script if isinstance(line, str))


def _deprecated_query_endpoint_notice(configuration: Mapping[str, Any]) -> str | None:
    """The deprecation notice for the stored script, or None when no injected block uses the deprecated
    Storage endpoint. A legacy block whose END marker is missing is never stripped on update (that
    would delete the user's code up to the end of the file), so its notice asks for a manual fix instead
    of promising that an update migrates the app."""
    text = _script_text(configuration)
    if not _has_legacy_query_path_in_injected_blocks(text):
        return None
    if _has_unterminated_legacy_query_block(text):
        return UNTERMINATED_LEGACY_BLOCK_NOTICE
    return DEPRECATED_QUERY_ENDPOINT_NOTICE


def _strip_injected_query_code(source_code: str) -> tuple[str, int | None]:
    """
    Removes injected query_data function code to keep the generated source consistent when reinjecting the code.

    Besides the exact current snippet, this removes every terminated INJECTED_CODE block that still
    contains the deprecated workspace query path (edited legacy blocks included), so the migration
    actually removes what the deprecation detection flags. Unterminated blocks are never removed (see
    `_strip_legacy_injected_blocks`).

    :param source_code: The source code of the data app
    :return: The source code with the injected query_data function code removed, and the offset where
        the first block was removed (None when nothing was removed)
    """
    source_code, removed_at = _strip_legacy_injected_blocks(source_code)
    if _QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE in source_code:
        if removed_at is None:
            removed_at = source_code.index(_QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE)
        source_code = source_code.replace(_QUERY_SERVICE_QUERY_DATA_FUNCTION_CODE, '')
    return source_code, removed_at


def _inject_query_to_source_code(source_code: str, sql_dialect: str) -> str:
    """
    Injects the query_data function into the source code based on the SQL dialect, while removing the
    existing injected code for consistency.

    :param source_code: The source code of the data app
    :param sql_dialect: The SQL dialect of the workspace
    :return: The source code with the query_data function injected
    """
    if not source_code:
        return ''

    query_function_code = _get_query_function_code(sql_dialect)
    if query_function_code in source_code and '{QUERY_DATA_FUNCTION}' not in source_code:
        # Keep the current Query Service function, but still drop any terminated legacy injected block the
        # deprecation detection flags, so an update migrates instead of looping on the notice.
        stripped, _removed_at = _strip_legacy_injected_blocks(source_code)
        return stripped

    # remove existing injected code to keep the code in sync with the current SQL dialect
    source_code, removed_at = _strip_injected_query_code(source_code)

    if '{QUERY_DATA_FUNCTION}' in source_code:
        return source_code.replace('{QUERY_DATA_FUNCTION}', query_function_code)

    if removed_at is not None:
        # Insert the snippet where the first removed block was, so code above the block (e.g. a
        # `from __future__ import`) stays at the top of the file instead of ending up behind the snippet.
        before = source_code[:removed_at].rstrip()
        after = source_code[removed_at:].lstrip()
        return f'{before}\n\n{query_function_code}\n\n{after}'

    for start, stop, _content_start, _content_stop, terminated in _iter_injected_blocks(source_code):
        if terminated:
            before = source_code[:start].rstrip()
            after = source_code[stop:].lstrip()
            return f'{before}\n\n{query_function_code}\n\n{after}'

    return f'{query_function_code}\n\n{source_code.lstrip()}'


def _get_secrets(workspace_id: str, branch_id: str) -> dict[str, Any]:
    """
    Generates secrets for the data app for querying the tables in the given workspace QS or SAPI.
    """
    secrets: dict[str, Any] = {
        SECRET_WORKSPACE_ID: workspace_id,
        SECRET_BRANCH_ID: branch_id,
    }
    return secrets
