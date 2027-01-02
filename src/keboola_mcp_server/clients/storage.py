import asyncio
import logging
import math
import time
from collections.abc import AsyncIterator, Iterable, Mapping, Sequence
from contextlib import asynccontextmanager
from datetime import datetime
from http import HTTPStatus
from typing import Any, Literal, cast
from urllib.parse import parse_qs, urlsplit

import httpx
from pydantic import AliasChoices, BaseModel, Field, field_validator

from keboola_mcp_server.clients.base import (
    RETRY_UNPROCESSED,
    InvalidArgumentError,
    JsonDict,
    KeboolaServiceClient,
    RawKeboolaClient,
    UnknownOutcomeError,
    unclear_outcome,
)
from keboola_mcp_server.clients.encryption import (
    REDACTED_SECRET_VALUE,
    EncryptionClient,
    is_encrypted_value,
    iter_secret_items,
)

LOG = logging.getLogger(__name__)


ComponentResource = Literal['configuration', 'rows', 'state']
StorageEventType = Literal['info', 'success', 'warn', 'error']

# Project features that can be checked with the is_enabled method
ProjectFeature = Literal['global-search', 'storage-branches', 'branches-merge-requests']

ItemType = Literal[
    'flow',
    'bucket',
    'table',
    'transformation',
    'configuration',
    'configuration-row',
    'workspace',
    'shared-code',
    'rows',
    'state',
]

ComponentType = Literal['application', 'extractor', 'transformation', 'writer']


class GlobalSearchResponse(BaseModel):
    """The SAPI global search response."""

    class Item(BaseModel):
        id: str = Field(description='The id of the item.')
        name: str = Field(description='The name of the item.')
        type: ItemType = Field(description='The type of the item.')
        full_path: dict[str, Any] = Field(
            description=(
                'The full path of the item containing project, branch and other information depending on the '
                'type of the item.'
            ),
            alias='fullPath',
        )
        component_id: str | None = Field(
            default=None, description='The id of the component the item belongs to.', alias='componentId'
        )
        organization_id: int = Field(
            description='The id of the organization the item belongs to.', alias='organizationId'
        )
        project_id: int = Field(description='The id of the project the item belongs to.', alias='projectId')
        project_name: str = Field(description='The name of the project the item belongs to.', alias='projectName')
        created: datetime = Field(description='The date and time the item was created in ISO format.')

        @property
        def branch_id(self) -> str | None:
            """The id of the branch the item belongs to, extracted from the full path."""
            branch = self.full_path.get('branch')
            if isinstance(branch, dict) and branch.get('id') is not None:
                return str(branch['id'])
            return None

        @property
        def branch_name(self) -> str | None:
            """The name of the branch the item belongs to, extracted from the full path."""
            branch = self.full_path.get('branch')
            if isinstance(branch, dict) and branch.get('name'):
                return str(branch['name'])
            return None

    all: int = Field(description='Total number of found results.')
    items: list[Item] = Field(description='List of search results of the GlobalSearchType.')
    by_type: dict[str, int] = Field(
        description='Mapping of found types to the number of corresponding results.', alias='byType'
    )
    by_project: dict[str, str] = Field(description='Mapping of project id to project name.', alias='byProject')

    @field_validator('by_type', 'by_project', mode='before')
    @classmethod
    def validate_dict_fields(cls, current_value: Any) -> Any:
        # If the value is empty-list/None, return an empty dictionary, otherwise return the value
        if not current_value:
            return {}
        return current_value


class APIFlowResponse(BaseModel):
    """
    Raw API response for configuration endpoints.

    Note: will be removed soon due to removal of flow specific client methods.
    """

    # Core identification fields
    configuration_id: str = Field(
        description='The ID of the flow configuration',
        validation_alias=AliasChoices('id', 'configuration_id', 'configurationId', 'configuration-id'),
        serialization_alias='id',
    )
    name: str = Field(description='The name of the flow configuration')
    description: str | None = Field(default=None, description='The description of the flow configuration')

    # Versioning and state
    version: int = Field(description='The version of the flow configuration')
    is_disabled: bool = Field(
        default=False,
        description='Whether the flow configuration is disabled',
        validation_alias=AliasChoices('isDisabled', 'is_disabled', 'is-disabled'),
        serialization_alias='isDisabled',
    )
    is_deleted: bool = Field(
        default=False,
        description='Whether the flow configuration is deleted',
        validation_alias=AliasChoices('isDeleted', 'is_deleted', 'is-deleted'),
        serialization_alias='isDeleted',
    )

    # Flow-specific configuration data (as returned by API)
    configuration: dict[str, Any] = Field(
        description='The nested flow configuration object containing phases and tasks'
    )

    # Change tracking
    change_description: str | None = Field(
        default=None,
        description='The description of the latest changes',
        validation_alias=AliasChoices('changeDescription', 'change_description', 'change-description'),
        serialization_alias='changeDescription',
    )

    folder: str | None = Field(default=None, description='The UI folder of the flow configuration, None if none')

    # Metadata
    metadata: list[dict[str, Any]] = Field(
        default_factory=list,
        description='Flow configuration metadata',
        validation_alias=AliasChoices('metadata', 'configuration_metadata', 'configurationMetadata'),
    )

    # Timestamps
    created: str | None = Field(None, description='Creation timestamp')
    updated: str | None = Field(None, description='Last update timestamp')


class ComponentAPIResponse(BaseModel):
    """
    Raw component response that can handle both Storage API and AI Service API responses.

    Storage API (/v2/storage/components/{id}) returns just the core fields.
    AI Service API (/docs/components/{id}) returns core fields + optional documentation metadata.

    The optional fields will be None when parsing Storage API responses.
    """

    # Core fields present in both APIs (SAPI and AI service)
    component_id: str = Field(
        description='The ID of the component',
        validation_alias=AliasChoices('component_id', 'id', 'componentId', 'component-id'),
    )
    component_name: str = Field(
        description='The name of the component',
        validation_alias=AliasChoices(
            'name',
            'component_name',
            'componentName',
            'component-name',
        ),
    )
    type: str = Field(
        description='Component type (extractor, writer, application)',
        validation_alias=AliasChoices('type', 'component_type', 'componentType', 'component-type'),
    )
    flags: list[str] = Field(
        default_factory=list,
        description='Developer portal flags',
        validation_alias=AliasChoices('flags', 'component_flags', 'componentFlags', 'component-flags'),
    )
    categories: list[str] = Field(
        default_factory=list,
        description='Component categories',
        validation_alias=AliasChoices(
            'categories',
            'component_categories',
            'componentCategories',
            'component-categories',
        ),
    )

    # Optional metadata fields only present in AI Service API responses
    documentation_url: str | None = Field(
        default=None,
        description='Documentation URL',
        validation_alias=AliasChoices('documentationUrl', 'documentation_url', 'documentation-url'),
    )
    documentation: str | None = Field(
        default=None,
        description='Component documentation',
        validation_alias=AliasChoices('documentation'),
    )
    configuration_schema: dict[str, Any] | None = Field(
        default=None,
        description='Configuration schema',
        validation_alias=AliasChoices('configurationSchema', 'configuration_schema', 'configuration-schema'),
    )
    configuration_row_schema: dict[str, Any] | None = Field(
        default=None,
        description='Configuration row schema',
        validation_alias=AliasChoices('configurationRowSchema', 'configuration_row_schema', 'configuration-row-schema'),
    )
    data: dict[str, Any] | None = Field(
        default=None,
        description='Additional component metadata',
        validation_alias=AliasChoices('data'),
    )


class ConfigurationAPIResponse(BaseModel):
    """
    Raw API response for configuration endpoints.

    Mirrors the actual JSON structure returned by Keboola Storage API for:
    - configuration_detail()
    - configuration_list()
    - configuration_create()
    - configuration_update()
    """

    component_id: str = Field(
        description='The ID of the component',
        validation_alias=AliasChoices('component_id', 'componentId', 'component-id'),
    )
    configuration_id: str = Field(
        description='The ID of the configuration',
        validation_alias=AliasChoices('configuration_id', 'id', 'configurationId', 'configuration-id'),
    )
    name: str = Field(description='The name of the configuration')
    description: str | None = Field(default=None, description='The description of the configuration')
    version: int = Field(description='The version of the configuration')
    is_disabled: bool = Field(
        default=False,
        description='Whether the configuration is disabled',
        validation_alias=AliasChoices('isDisabled', 'is_disabled', 'is-disabled'),
    )
    is_deleted: bool = Field(
        default=False,
        description='Whether the configuration is deleted',
        validation_alias=AliasChoices('isDeleted', 'is_deleted', 'is-deleted'),
    )
    configuration: dict[str, Any] = Field(
        description='The nested configuration object containing parameters and storage'
    )
    rows: list[dict[str, Any]] | None = Field(
        default=None, description='The row configurations within this configuration'
    )
    change_description: str | None = Field(
        default=None,
        description='The description of the latest changes',
        validation_alias=AliasChoices('changeDescription', 'change_description', 'change-description'),
    )
    folder: str | None = Field(default=None, description='The UI folder of the configuration, None if none')
    metadata: list[dict[str, Any]] = Field(
        default_factory=list,
        description='Configuration metadata',
        validation_alias=AliasChoices('metadata', 'configuration_metadata', 'configurationMetadata'),
    )


class CreateConfigurationAPIResponse(BaseModel):
    id: str = Field(description='Unique identifier of the newly created configuration.')
    name: str = Field(description='Human-readable name of the configuration.')
    description: str | None = Field(default='', description='Optional description of the configuration.')
    created: datetime = Field(description='Timestamp when the configuration was created (ISO 8601).')
    creator_token: dict[str, Any] = Field(
        description='Metadata about the token that created the configuration.', alias='creatorToken'
    )
    version: int = Field(description='Version number of the configuration.')
    change_description: str | None = Field(
        description='Optional description of the change that introduced this configuration version.',
        alias='changeDescription',
    )
    is_disabled: bool = Field(
        description='Indicates whether the configuration is currently disabled.', alias='isDisabled'
    )
    is_deleted: bool = Field(
        description='Indicates whether the configuration has been marked as deleted.', alias='isDeleted'
    )
    configuration: dict[str, Any] | None = Field(
        description='User-defined configuration payload (key-value structure).'
    )
    state: dict[str, Any] | None = Field(description='Internal runtime state data associated with the configuration.')
    current_version: dict[str, Any] | None = Field(
        description='Metadata about the currently deployed version of the configuration.', alias='currentVersion'
    )


_MR_TRANSITION_UNKNOWN_ADVICE = (
    "the change may or may not have been applied. Read the merge request's current state with get_merge_requests "
    'before repeating it.'
)


@asynccontextmanager
async def _unknown_outcome(action: str, advice: str) -> AsyncIterator[None]:
    """Turns an unclear answer to a sent write into an UnknownOutcomeError that tells the agent what to do next."""
    try:
        yield
    except (httpx.HTTPStatusError, httpx.TransportError) as e:
        if (reason := unclear_outcome(e)) is None:
            raise
        raise UnknownOutcomeError(f'The outcome of {action} is unknown ({reason}): {advice}') from e


class AsyncStorageClient(KeboolaServiceClient):
    JOB_TIMEOUT_SECONDS = 120.0
    JOB_POLL_INTERVAL_SECONDS = 0.5
    JOB_FINAL_STATUSES = frozenset({'success', 'warning', 'error', 'cancelled'})
    JOB_SUCCESS_STATUSES = frozenset({'success', 'warning'})
    DEFINITION_VALIDATION_ERROR_CODE = 'storage.tables.definitionUpdateValidationFailed'
    # The largest page the table list accepts; a larger `page[limit]` is rejected, not clamped.
    TABLE_LIST_PAGE_LIMIT = 200

    def __init__(
        self,
        raw_client: RawKeboolaClient,
        branch_id: str | None = None,
        encryption_client: EncryptionClient | None = None,
    ) -> None:
        """
        Creates an AsyncStorageClient from a RawKeboolaClient and a branch id.

        :param raw_client: The raw client to use
        :param branch_id: The id of the Keboola project branch to work on
        :param encryption_client: The encryption service client used to encrypt '#'-prefixed secret values
            before they are written to the Storage API. If None, writing a configuration that contains
            plaintext secrets raises an error (fail-closed).
        """
        super().__init__(raw_client=raw_client)
        self._branch_id: str = branch_id or 'default'
        self._encryption_client = encryption_client

    @classmethod
    def create(
        cls,
        *,
        root_url: str,
        token: str | None,
        version: str = 'v2',
        branch_id: str | None = None,
        headers: dict[str, Any] | None = None,
        readonly: bool | None = None,
        encryption_client: EncryptionClient | None = None,
    ) -> 'AsyncStorageClient':
        """
        Creates an AsyncStorageClient from a Keboola Storage API token.

        :param root_url: The root URL of the service API
        :param token: The Keboola Storage API token, If None, the client will not send any authorization header.
        :param version: The version of the API to use (default: 'v2')
        :param branch_id: The id of the Keboola project branch to work on
        :param headers: Additional headers for the requests
        :param readonly: If True, the client will only use HTTP GET, HEAD operations.
        :param encryption_client: The encryption service client used to encrypt '#'-prefixed secret values
            before they are written to the Storage API.
        :return: A new instance of AsyncStorageClient
        """
        return cls(
            raw_client=RawKeboolaClient(
                base_api_url=f'{root_url}/{version}/storage',
                api_token=token,
                headers=headers,
                readonly=readonly,
            ),
            branch_id=branch_id,
            encryption_client=encryption_client,
        )

    async def _encrypt_secrets(self, component_id: str, configuration: dict[str, Any]) -> dict[str, Any]:
        """
        Encrypts plaintext '#'-prefixed secret values in the configuration using the Encryption API
        before the configuration is written to the Storage API. The Storage API does not encrypt
        '#'-values server-side, so without this step the secrets would be stored in plaintext.

        Fail-closed: if the configuration contains plaintext secrets and they cannot be encrypted,
        this raises an error rather than letting the plaintext be stored.

        :param component_id: The id of the component the configuration belongs to.
        :param configuration: The configuration definition as a dictionary.
        :return: The configuration with all '#'-prefixed values encrypted.
        """
        plaintext_keys = [key for key, value in iter_secret_items(configuration) if not is_encrypted_value(value)]
        if not plaintext_keys:
            return configuration

        redacted_keys = [key for key, value in iter_secret_items(configuration) if value == REDACTED_SECRET_VALUE]
        if redacted_keys:
            raise ValueError(
                f'The configuration contains redacted secret values for keys: {sorted(set(redacted_keys))}. '
                f'These are placeholders returned on configuration reads, not the actual secret values. '
                f'Either leave the existing secret values untouched or ask the user to provide new ones.'
            )

        if self._encryption_client is None:
            raise ValueError(
                f'The configuration contains plaintext secret values for keys: {sorted(set(plaintext_keys))}, '
                f'but no encryption client is available. Refusing to store secrets in plaintext.'
            )

        project_id = await self.project_id()
        encrypted = await self._encryption_client.encrypt(
            configuration, component_id=component_id, project_id=project_id
        )
        return cast(dict[str, Any], encrypted)

    async def branches_list(self) -> list[JsonDict]:
        """
        Gets the list of branches in a project.
        """
        return cast(list[JsonDict], await self.get(endpoint='dev-branches'))

    async def dev_branch_detail(self, branch_id: str | int) -> JsonDict:
        """
        Gets details for a development branch.
        """
        return cast(JsonDict, await self.get(endpoint=f'dev-branches/{branch_id}'))

    async def branch_metadata_get(self) -> list[JsonDict]:
        """
        Retrieves metadata for the current branch.

        :return: Branch metadata as a list of dictionaries. Each dictionary contains the 'key' and 'value' keys.
        """
        return cast(list[JsonDict], await self.get(endpoint=f'branch/{self._branch_id}/metadata'))

    async def branch_metadata_update(self, metadata: dict[str, Any]) -> list[JsonDict]:
        """
        Updates metadata for the current branch.

        :param metadata: The metadata to update.
        :return: The SAPI call response - updated metadata or raise an error.
        """
        payload = {
            'metadata': [{'key': key, 'value': value} for key, value in metadata.items()],
        }
        return cast(list[JsonDict], await self.post(endpoint=f'branch/{self._branch_id}/metadata', data=payload))

    async def bucket_detail(self, bucket_id: str, branch_id: str | None = None) -> JsonDict:
        """
        Retrieves information about a given bucket.

        :param bucket_id: The id of the bucket
        :param branch_id: Optional branch ID override (uses client's branch_id if not specified)
        :return: Bucket details as dictionary
        """
        bid = branch_id or self._branch_id
        return cast(JsonDict, await self.get(endpoint=f'branch/{bid}/buckets/{bucket_id}'))

    async def bucket_list(self, include: list[str] | None = None, branch_id: str | None = None) -> list[JsonDict]:
        """
        Lists all buckets.

        :param include: List of fields to include in the response ('metadata' or 'linkedBuckets')
        :param branch_id: Optional branch ID override (uses client's branch_id if not specified)
        :return: List of buckets as dictionary
        """
        bid = branch_id or self._branch_id
        params = {}
        if include is not None and isinstance(include, list):
            params['include'] = ','.join(include)
        return cast(list[JsonDict], await self.get(endpoint=f'branch/{bid}/buckets', params=params))

    async def bucket_metadata_delete(self, bucket_id: str, metadata_id: str) -> None:
        """
        Deletes metadata for a given bucket.

        :param bucket_id: The id of the bucket
        :param metadata_id: The id of the metadata
        """
        await self.delete(endpoint=f'buckets/{bucket_id}/metadata/{metadata_id}')

    async def shared_bucket_list(self, branch_id: str | None = None) -> list[JsonDict]:
        """
        Lists buckets shared with this project (the Data Catalog "Shared with me" view) that
        are not necessarily linked into the project yet.

        :param branch_id: Optional branch ID override (uses client's branch_id if not specified)
        :return: List of shared buckets as dictionaries
        """
        bid = branch_id or self._branch_id
        return cast(list[JsonDict], await self.get(endpoint=f'branch/{bid}/shared-buckets'))

    async def bucket_link(
        self,
        name: str,
        stage: str,
        source_project_id: str,
        source_bucket_id: str,
        display_name: str | None = None,
        branch_id: str | None = None,
    ) -> JsonDict:
        """
        Links a shared bucket (from `shared_bucket_list`) into this project as a new local bucket.

        :param name: The name the linked bucket should have in this project.
        :param stage: The stage ('in' or 'out') the linked bucket should have in this project.
        :param source_project_id: The id of the project the shared bucket belongs to.
        :param source_bucket_id: The id of the shared bucket to link.
        :param display_name: Optional display name for the linked bucket.
        :param branch_id: Optional branch ID override (uses client's branch_id if not specified)
        :return: The newly linked bucket's details as a dictionary
        """
        bid = branch_id or self._branch_id
        data: JsonDict = {
            'name': name,
            'stage': stage,
            'sourceProjectId': source_project_id,
            'sourceBucketId': source_bucket_id,
        }
        if display_name is not None:
            data['displayName'] = display_name
        return cast(JsonDict, await self.post(endpoint=f'branch/{bid}/buckets', data=data))

    async def bucket_metadata_get(self, bucket_id: str) -> list[JsonDict]:
        """
        Retrieves metadata for a given bucket.

        :param bucket_id: The id of the bucket
        :return: Bucket metadata as a list of dictionaries. Each dictionary contains the 'key' and 'value' keys.
        """
        return cast(list[JsonDict], await self.get(endpoint=f'buckets/{bucket_id}/metadata'))

    async def bucket_metadata_update(
        self,
        bucket_id: str,
        metadata: dict[str, Any],
        provider: str = 'user',
    ) -> list[JsonDict]:
        """
        Updates metadata for a given bucket.

        :param bucket_id: The id of the bucket
        :param metadata: The metadata to update.
        :param provider: The provider of the metadata ('user' by default).
        :return: Bucket metadata as a list of dictionaries. Each dictionary contains the 'key' and 'value' keys.
        """
        payload = {
            'provider': provider,
            'metadata': [{'key': key, 'value': value} for key, value in metadata.items()],
        }
        return cast(list[JsonDict], await self.post(endpoint=f'buckets/{bucket_id}/metadata', data=payload))

    async def column_metadata_delete(self, column_id: str, metadata_id: str) -> None:
        """
        Deletes metadata for a given column.

        :param column_id: The id of the column
        :param metadata_id: The id of the metadata
        """
        await self.delete(endpoint=f'columns/{column_id}/metadata/{metadata_id}')

    async def column_metadata_get(self, column_id: str) -> list[JsonDict]:
        """
        Retrieves metadata for a given column.

        :param column_id: The id of the column
        :return: Column metadata as a list of dictionaries. Each dictionary contains the 'key' and 'value' keys.
        """
        return cast(list[JsonDict], await self.get(endpoint=f'columns/{column_id}/metadata'))

    async def component_detail(self, component_id: str) -> JsonDict:
        """
        Retrieves information about a given component.

        :param component_id: The id of the component
        :return: Component details as a dictionary
        """
        return cast(JsonDict, await self.get(endpoint=f'branch/{self._branch_id}/components/{component_id}'))

    async def component_list(
        self, component_type: str | None = None, include: list[ComponentResource] | None = None
    ) -> list[JsonDict]:
        """
        Lists all components of a given type.

        :param component_type: The type of the component (extractor, writer, application, etc.)
        :param include: Comma separated list of resources to include.
            Available resources: configuration, rows and state.
        :return: List of components as dictionary
        """
        endpoint = f'branch/{self._branch_id}/components'
        params: dict[str, Any] = {}
        if component_type:
            params['componentType'] = component_type
        if include is not None and isinstance(include, list):
            params['include'] = ','.join(include)

        return cast(list[JsonDict], await self.get(endpoint=endpoint, params=params))

    async def configuration_create(
        self,
        component_id: str,
        name: str,
        description: str,
        configuration: dict[str, Any],
        configuration_id: str | None = None,
    ) -> JsonDict:
        """
        Creates a new configuration for a component.

        :param component_id: The id of the component for which to create the configuration.
        :param name: The name of the configuration.
        :param description: The description of the configuration.
        :param configuration: The configuration definition as a dictionary.

        :return: The SAPI call response - created configuration or raise an error.
        """
        endpoint = f'branch/{self._branch_id}/components/{component_id}/configs'

        payload = {
            'name': name,
            'description': description,
            'configuration': await self._encrypt_secrets(component_id, configuration),
        }
        if configuration_id:
            payload['configurationId'] = configuration_id
        return cast(JsonDict, await self.post(endpoint=endpoint, data=payload))

    async def configuration_delete(self, component_id: str, configuration_id: str, skip_trash: bool = False) -> None:
        """
        Deletes a configuration.

        :param component_id: The id of the component.
        :param configuration_id: The id of the configuration.
        :param skip_trash: If True, the configuration is deleted without moving to the trash.
            (Technically it means the API endpoint is called twice.)
        :raises httpx.HTTPStatusError: If the (component_id, configuration_id) is not found.
        :raises UnknownOutcomeError: When a delete may or may not have been applied (502/503/504, lost response).
        """
        endpoint = f'branch/{self._branch_id}/components/{component_id}/configs/{configuration_id}'
        label = f'{component_id}/{configuration_id}'
        # Repeated only when Connection provably did not process it (429, never sent): deleting a configuration that is
        # already in the trash purges it, so repeating a delete whose response was lost would turn "move to the trash"
        # into a permanent deletion.
        async with _unknown_outcome(
            f'deleting configuration {label}',
            'the delete may or may not have been applied. Read the configuration\'s current state with get_configs '
            'before repeating it: repeating a delete that already went through removes the configuration permanently '
            'instead of moving it to the trash.',
        ):
            await self.delete(endpoint=endpoint, retry=RETRY_UNPROCESSED)
        if skip_trash:
            async with _unknown_outcome(
                f'removing configuration {label} from the trash',
                'it may or may not have been removed. Read the configuration\'s current state with get_configs before '
                'repeating it.',
            ):
                await self.delete(endpoint=endpoint, retry=RETRY_UNPROCESSED)

    async def configuration_detail(self, component_id: str, configuration_id: str) -> JsonDict:
        """
        Retrieves information about a given configuration.

        :param component_id: The id of the component.
        :param configuration_id: The id of the configuration.
        :return: The parsed json from the HTTP response.
        :raises ValueError: If the component_id or configuration_id is invalid.
        """
        if not isinstance(component_id, str) or component_id == '':
            raise InvalidArgumentError(f"Invalid component_id '{component_id}'.")
        if not isinstance(configuration_id, str) or configuration_id == '':
            raise InvalidArgumentError(f"Invalid configuration_id '{configuration_id}'.")
        endpoint = f'branch/{self._branch_id}/components/{component_id}/configs/{configuration_id}'

        return cast(JsonDict, await self.get(endpoint=endpoint))

    async def configuration_list(self, component_id: str) -> list[JsonDict]:
        """
        Lists configurations of the given component.

        :param component_id: The id of the component.
        :return: List of configurations.
        :raises ValueError: If the component_id is invalid.
        """
        if not isinstance(component_id, str) or component_id == '':
            raise InvalidArgumentError(f"Invalid component_id '{component_id}'.")
        endpoint = f'branch/{self._branch_id}/components/{component_id}/configs'

        return cast(list[JsonDict], await self.get(endpoint=endpoint))

    async def configuration_metadata_get(self, component_id: str, configuration_id: str) -> list[JsonDict]:
        """
        Retrieves metadata for a given configuration.

        :param component_id: The id of the component.
        :param configuration_id: The id of the configuration.
        :return: Configuration metadata as a list of dictionaries. Each entry contains at minimum 'id', 'key',
            'value', and 'provider' fields, plus timestamp fields ('timestamp', 'created', etc.).
        """
        endpoint = f'branch/{self._branch_id}/components/{component_id}/configs/{configuration_id}/metadata'
        return cast(list[JsonDict], await self.get(endpoint=endpoint))

    async def configuration_metadata_update(
        self,
        component_id: str,
        configuration_id: str,
        metadata: dict[str, Any],
    ) -> list[JsonDict]:
        """
        Updates metadata for the given configuration.

        :param component_id: The id of the component.
        :param configuration_id: The id of the configuration.
        :param metadata: The metadata to update.
        :return: Updated configuration metadata as a list of dictionaries. Each entry contains at minimum 'id',
            'key', 'value', and 'provider' fields, plus timestamp fields ('timestamp', 'created', etc.).
        """
        endpoint = f'branch/{self._branch_id}/components/{component_id}/configs/{configuration_id}/metadata'
        payload = {
            'metadata': [{'key': key, 'value': value} for key, value in metadata.items()],
        }
        return cast(list[JsonDict], await self.post(endpoint=endpoint, data=payload))

    async def configuration_metadata_delete(self, component_id: str, configuration_id: str, metadata_id: str) -> None:
        """Deletes a single metadata entry for a configuration."""
        endpoint = (
            f'branch/{self._branch_id}/components/{component_id}/configs/{configuration_id}/metadata/{metadata_id}'
        )
        await self.delete(endpoint=endpoint)

    async def configuration_update(
        self,
        component_id: str,
        configuration_id: str,
        configuration: dict[str, Any],
        change_description: str,
        updated_name: str | None = None,
        updated_description: str | None = None,
        is_disabled: bool | None = None,
    ) -> JsonDict:
        """
        Updates a component configuration.

        :param component_id: The id of the component.
        :param configuration_id: The id of the configuration.
        :param configuration: The updated configuration dictionary.
        :param change_description: The description of the modification to the configuration.
        :param updated_name: The updated name of the configuration, if None, the original
            name is preserved.
        :param updated_description: The entire description of the updated configuration, if None, the original
            description is preserved.
        :param is_disabled: Whether the configuration should be disabled.
        :return: The SAPI call response - updated configuration or raise an error.
        """
        endpoint, payload = await self._configuration_update_request(
            component_id,
            configuration_id,
            configuration,
            change_description,
            updated_name,
            updated_description,
            is_disabled,
        )
        return cast(JsonDict, await self.put(endpoint=endpoint, data=payload))

    async def configuration_update_with_job(
        self,
        component_id: str,
        configuration_id: str,
        configuration: dict[str, Any],
        change_description: str,
        workspace_id: int | None = None,
    ) -> tuple[JsonDict, str | None]:
        """
        Updates a component configuration and, with a workspace named, makes Connection synchronise its direct grants.

        :return: The updated configuration and the ID of the synchronisation job, None when no job was started.
        """
        endpoint, payload = await self._configuration_update_request(
            component_id, configuration_id, configuration, change_description
        )
        body, job_id = await self.put_reading_header(
            endpoint=endpoint,
            data=payload,
            params=None if workspace_id is None else {'workspaceId': workspace_id},
            header='X-StorageApi-Job-Id',
        )
        return cast(JsonDict, body), job_id

    async def _configuration_update_request(
        self,
        component_id: str,
        configuration_id: str,
        configuration: dict[str, Any],
        change_description: str,
        updated_name: str | None = None,
        updated_description: str | None = None,
        is_disabled: bool | None = None,
    ) -> tuple[str, dict[str, Any]]:
        endpoint = f'branch/{self._branch_id}/components/{component_id}/configs/{configuration_id}'

        payload: dict[str, Any] = {
            'configuration': await self._encrypt_secrets(component_id, configuration),
            'changeDescription': change_description,
        }
        if updated_name:
            payload['name'] = updated_name

        if updated_description:
            payload['description'] = updated_description

        if is_disabled is not None:
            payload['isDisabled'] = is_disabled

        return endpoint, payload

    async def configuration_folder_update(self, component_id: str, configuration_id: str, folder: str) -> JsonDict:
        """
        Sets the UI folder of a configuration. Updating only the folder does not create a new configuration version.

        :param component_id: The id of the component.
        :param configuration_id: The id of the configuration.
        :param folder: The folder name; an empty (or whitespace-only) string removes the configuration from its folder.
        :return: The SAPI call response - updated configuration or raise an error.
        """
        endpoint = f'branch/{self._branch_id}/components/{component_id}/configs/{configuration_id}'
        return cast(JsonDict, await self.put(endpoint=endpoint, data={'folder': folder}))

    async def configuration_row_create(
        self,
        component_id: str,
        config_id: str,
        name: str,
        description: str,
        configuration: dict[str, Any],
    ) -> JsonDict:
        """
        Creates a new row configuration for a component configuration.

        :param component_id: The ID of the component.
        :param config_id: The ID of the configuration.
        :param name: The name of the row configuration.
        :param description: The description of the row configuration.
        :param configuration: The configuration data to create row configuration.
        :return: The SAPI call response - created row configuration or raise an error.
        """
        payload = {
            'name': name,
            'description': description,
            'configuration': await self._encrypt_secrets(component_id, configuration),
        }

        return cast(
            JsonDict,
            await self.post(
                endpoint=f'branch/{self._branch_id}/components/{component_id}/configs/{config_id}/rows',
                data=payload,
            ),
        )

    async def configuration_row_update(
        self,
        component_id: str,
        config_id: str,
        configuration_row_id: str,
        configuration: dict[str, Any],
        change_description: str,
        updated_name: str | None = None,
        updated_description: str | None = None,
        is_disabled: bool | None = None,
    ) -> JsonDict:
        """
        Updates a row configuration for a component configuration.

        :param configuration: The configuration data to update row configuration.
        :param component_id: The ID of the component.
        :param config_id: The ID of the configuration.
        :param configuration_row_id: The ID of the row.
        :param change_description: The description of the changes made.
        :param updated_name: The updated name of the configuration, if None, the original
            name is preserved.
        :param updated_description: The updated description of the configuration, if None, the original
            description is preserved.
        :param is_disabled: Whether the configuration row should be disabled.
        :return: The SAPI call response - updated row configuration or raise an error.
        """

        payload: dict[str, Any] = {
            'configuration': await self._encrypt_secrets(component_id, configuration),
            'changeDescription': change_description,
        }
        if updated_name:
            payload['name'] = updated_name

        if updated_description:
            payload['description'] = updated_description

        if is_disabled is not None:
            payload['isDisabled'] = is_disabled

        return cast(
            JsonDict,
            await self.put(
                endpoint=f'branch/{self._branch_id}/components/{component_id}/configs/{config_id}'
                f'/rows/{configuration_row_id}',
                data=payload,
            ),
        )

    async def configuration_row_detail(self, component_id: str, config_id: str, configuration_row_id: str) -> JsonDict:
        """
        Retrieves details of a specific configuration row.

        :param component_id: The id of the component.
        :param config_id: The id of the configuration.
        :param configuration_row_id: The id of the configuration row.
        :return: Configuration row details.
        """
        endpoint = f'branch/{self._branch_id}/components/{component_id}/configs/{config_id}/rows/{configuration_row_id}'
        return cast(JsonDict, await self.get(endpoint=endpoint))

    async def configuration_versions(self, component_id: str, config_id: str) -> list[JsonDict]:
        """
        Retrieves details of a specific configuration version.
        """
        endpoint = f'branch/{self._branch_id}/components/{component_id}/configs/{config_id}/versions'
        return cast(list[JsonDict], await self.get(endpoint=endpoint))

    async def configuration_version_latest(self, component_id: str, config_id: str) -> int:
        """
        Retrieves details of the last configuration version.
        """
        versions = await self.configuration_versions(component_id, config_id)
        latest_version = 0
        for data in versions:
            assert isinstance(data, dict)
            assert isinstance(data['version'], int)
            if latest_version is None or data['version'] > latest_version:
                latest_version = data['version']
        return latest_version

    async def job_detail(self, job_id: str | int) -> JsonDict:
        """
        NOTE: To get info for regular jobs, use the Job Queue API.
        Retrieves information about a given job.

        :param job_id: The id of the job
        :return: Job details as dictionary
        """
        return cast(JsonDict, await self.get(endpoint=f'jobs/{job_id}'))  # TODO: no branch support

    # ---- Merge requests -----------------------------------------------------------------------------
    # Project-level endpoints (`isAvailableInBranch: false`): the paths are never branch-prefixed.

    async def merge_requests_list(self) -> list[JsonDict]:
        """Lists all merge requests of the project (the endpoint takes no filters)."""
        return cast(list[JsonDict], await self.get(endpoint='merge-request'))

    async def merge_request_detail(
        self, merge_request_id: int | str, *, include_activity_log: bool = False
    ) -> JsonDict:
        """
        Retrieves a merge request. The response carries `changeLog`; `activityLog` only when requested.

        :param merge_request_id: The merge request id
        :param include_activity_log: Whether to include the `activityLog` list in the response
        """
        params = {'include': 'activityLog'} if include_activity_log else None
        return cast(JsonDict, await self.get(endpoint=f'merge-request/{merge_request_id}', params=params))

    async def merge_request_conflicts(self, merge_request_id: int | str) -> list[JsonDict]:
        """Returns the live list of conflicting configurations of a merge request (empty when mergeable)."""
        return cast(list[JsonDict], await self.get(endpoint=f'merge-request/{merge_request_id}/conflicts'))

    async def branch_table_changes(self, branch_id: int | str) -> JsonDict:
        """Storage Changes of a development branch: its tables compared with production, plus `tablesTrackedSince`."""
        return cast(JsonDict, await self.get(endpoint=f'branch/{branch_id}/changes/tables'))

    async def merge_request_create(
        self,
        *,
        branch_from_id: int | str,
        branch_into_id: int | str,
        title: str,
        description: str | None = None,
        reviewer_ids: Sequence[int] = (),
        auto_merge_strategy: str = 'none',
        auto_merge_at: str | None = None,
    ) -> JsonDict:
        """Creates a merge request from a development branch into the default branch."""
        payload: JsonDict = {
            'branchFromId': int(branch_from_id),
            'branchIntoId': int(branch_into_id),
            'title': title,
            'autoMergeStrategy': auto_merge_strategy,
        }
        if description is not None:
            payload['description'] = description
        if reviewer_ids:
            payload['reviewerIds'] = list(reviewer_ids)
        if auto_merge_at is not None:
            payload['autoMergeAt'] = auto_merge_at
        return cast(JsonDict, await self.post(endpoint='merge-request', data=payload))

    async def merge_request_update(self, merge_request_id: int | str, payload: JsonDict) -> JsonDict:
        """
        Updates a merge request. Only the keys present in `payload` are changed
        (`title`, `description`, `reviewerIds`, `autoMergeStrategy`, `autoMergeAt`).
        """
        return cast(JsonDict, await self.put(endpoint=f'merge-request/{merge_request_id}', data=payload))

    async def merge_request_request_review(self, merge_request_id: int | str) -> JsonDict:
        """Sends the merge request for review (`development` -> `in_review`, or `approved` when 0 approvals are required)."""
        # Repeated only when Connection provably did not process it (here and in the two transitions below): when the
        # first attempt succeeds but its response is lost, a repeat is refused from the new state and the successful
        # transition would be reported as refused.
        async with _unknown_outcome(
            f'requesting a review of merge request {merge_request_id}',
            _MR_TRANSITION_UNKNOWN_ADVICE,
        ):
            return cast(
                JsonDict,
                await self.put(endpoint=f'merge-request/{merge_request_id}/request-review', retry=RETRY_UNPROCESSED),
            )

    async def merge_request_approve(self, merge_request_id: int | str) -> JsonDict:
        """Adds the caller's approval (valid only in `in_review`)."""
        async with _unknown_outcome(
            f'approving merge request {merge_request_id}',
            _MR_TRANSITION_UNKNOWN_ADVICE,
        ):
            return cast(
                JsonDict, await self.put(endpoint=f'merge-request/{merge_request_id}/approve', retry=RETRY_UNPROCESSED)
            )

    async def merge_request_request_changes(self, merge_request_id: int | str, reason: str | None = None) -> JsonDict:
        """Sends the merge request back to `development`; the optional reason lands in the activity log."""
        payload: JsonDict | None = {'reason': reason} if reason is not None else None
        async with _unknown_outcome(
            f'requesting changes on merge request {merge_request_id}',
            _MR_TRANSITION_UNKNOWN_ADVICE,
        ):
            return cast(
                JsonDict,
                await self.put(
                    endpoint=f'merge-request/{merge_request_id}/request-changes', data=payload, retry=RETRY_UNPROCESSED
                ),
            )

    async def merge_request_merge(self, merge_request_id: int | str) -> JsonDict:
        """
        Starts the merge; returns the Storage job (`{id, ...}`) to await. On a 409 the raised
        `httpx.HTTPStatusError` carries the body with `code`, `error` and (for conflicts) `params.errors`.
        """
        # Repeated only when Connection provably did not process it: the first attempt may start the (irreversible)
        # merge job and then time out; a repeat would get a 409 "not ready" and the started merge would be misreported
        # as refused.
        return cast(
            JsonDict, await self.put(endpoint=f'merge-request/{merge_request_id}/merge', retry=RETRY_UNPROCESSED)
        )

    # Branch-scoped endpoints of the conflict-resolution flow (the current session branch).

    async def configuration_diff(self, component_id: str, configuration_id: str) -> JsonDict:
        """
        Returns the three-way diff `{base, ours, theirs}` of a configuration on the current branch
        against the default branch; each side is `{version, isDeleted, diff: {...}}` or null.
        """
        endpoint = f'branch/{self._branch_id}/components/{component_id}/configs/{configuration_id}/diff'
        return cast(JsonDict, await self.get(endpoint=endpoint))

    async def configuration_rebase(
        self, component_id: str, configuration_id: str, *, version: int, diff: JsonDict
    ) -> JsonDict:
        """
        Re-anchors the branch configuration onto default-branch `version` with the resolved content `diff`
        (`{name, description, changeDescription, isDisabled, configuration, rows}`); an empty `diff` ({})
        is the delete resolution. The wire envelope is always exactly `{version, diff}`.
        """
        endpoint = f'branch/{self._branch_id}/components/{component_id}/configs/{configuration_id}/rebase'
        return cast(JsonDict, await self.post(endpoint=endpoint, data={'version': version, 'diff': diff}))

    async def global_search(
        self,
        query: str,
        limit: int = 100,
        offset: int = 0,
        types: Sequence[ItemType] = (),
        branch_scope: Literal['current', 'all'] = 'current',
    ) -> GlobalSearchResponse:
        """
        Searches for items in the storage by name. The search is conducted only through entity names to ensure
        confidentiality. The request is always scoped to the current project via `projectIds[]`.

        :param query: The query to search for.
        :param limit: The maximum number of items to return.
        :param offset: The offset to start from, pagination parameter.
        :param types: The types of items to search for.
        :param branch_scope: 'current' restricts the search to the branch this client operates on
            (production branches on the default branch, the specific dev branch otherwise);
            'all' searches the whole project across all branches.
        """
        params: dict[str, Any] = {
            'query': query,
            'projectIds[]': [await self.project_id()],
            'types[]': types,
            'limit': limit,
            'offset': offset,
        }
        if branch_scope == 'current':
            if self._branch_id == 'default':
                params['branchTypes[]'] = 'production'
            else:
                params['branchTypes[]'] = 'development'
                params['branchIds[]'] = self._branch_id
        params = {k: v for k, v in params.items() if v}
        raw_resp = await self.get(endpoint='global-search', params=params)
        return GlobalSearchResponse.model_validate(raw_resp)

    async def table_detail(self, table_id: str, branch_id: str | None = None) -> JsonDict:
        """
        Retrieves information about a given table.

        :param table_id: The id of the table
        :param branch_id: Optional branch ID override (uses client's branch_id if not specified)
        :return: Table details as dictionary
        """
        bid = branch_id or self._branch_id
        return cast(JsonDict, await self.get(endpoint=f'branch/{bid}/tables/{table_id}'))

    async def table_list_with_buckets(self) -> list[JsonDict]:
        """The tables of the branch with their bucket and, for an alias, whether its source is an alias too."""
        return cast(
            list[JsonDict],
            await self.get(
                endpoint=f'branch/{self._branch_id}/tables', params={'include': 'bucketsWithoutSourceTables'}
            ),
        )

    async def table_list(
        self,
        include: Sequence[str] = (),
        bucket_id: str | None = None,
        inherit_production: bool | None = None,
        branch_id: str | None = None,
    ) -> list[JsonDict]:
        """
        Lists the tables of a branch through the table list V2, walking all its pages.

        A development branch with storage branches is listed over production: its own tables and the production
        tables it has no table of the same ID for. Each item carries the native table `description`.

        :param include: Item fields to add: 'columns', 'metadata' (table-level metadata) and 'definition' (the native
            table definition, `null` for a typed table whose column types are not all on the native fields).
        :param bucket_id: Only the tables of this bucket.
        :param inherit_production: False lists only the development branch's own tables; ignored on production.
        :param branch_id: Optional branch ID override (uses client's branch_id if not specified)
        :return: List of tables as dictionary
        """
        bid = branch_id or self._branch_id
        params: dict[str, Any] = {'page[limit]': self.TABLE_LIST_PAGE_LIMIT}
        if include:
            params['include'] = ','.join(include)
        if bucket_id is not None:
            params['filter[bucketId]'] = bucket_id
        if inherit_production is not None:
            params['filter[inheritProduction]'] = 'true' if inherit_production else 'false'

        tables: list[JsonDict] = []
        while True:
            page = cast(JsonDict, await self.get(endpoint=f'branch/{bid}/table-list', params=params))
            tables.extend(cast(list[JsonDict], page.get('data') or []))
            next_link = cast(str | None, cast(JsonDict, page.get('links') or {}).get('next'))
            if not next_link:
                return tables
            # `links.next` is an absolute URL of the API host; only its cursor is taken, the request stays relative.
            after = parse_qs(urlsplit(next_link).query).get('page[after]')
            if not after:
                raise ValueError(f'The next page link of the table list has no cursor: {next_link}')
            params = params | {'page[after]': after[0]}

    async def table_metadata_delete(self, table_id: str, metadata_id: str) -> None:
        """
        Deletes metadata for a given table.

        :param table_id: The id of the table
        :param metadata_id: The id of the metadata
        """
        await self.delete(endpoint=f'tables/{table_id}/metadata/{metadata_id}')

    async def table_metadata_get(self, table_id: str) -> list[JsonDict]:
        """
        Retrieves metadata for a given table.

        :param table_id: The id of the table
        :return: Table metadata as a list of dictionaries. Each dictionary contains the 'key' and 'value' keys.
        """
        return cast(list[JsonDict], await self.get(endpoint=f'tables/{table_id}/metadata'))

    async def table_metadata_update(
        self,
        table_id: str,
        metadata: dict[str, Any] | None = None,
        columns_metadata: dict[str, list[dict[str, Any]]] | None = None,
        provider: str = 'user',
    ) -> JsonDict:
        """
        Updates metadata for a given table. At least one of the `metadata` or `columns_metadata` arguments
        must be provided.

        :param table_id: The id of the table
        :param metadata: The metadata to update.
        :param columns_metadata: The column metadata to update. Mapping of column names to a list of dictionaries.
            Each dictionary contains the 'key' and 'value' keys.
        :param provider: The provider of the metadata ('user' by default).
        :return: Dictionary with 'metadata' key under which the table metadata is stored as a list of dictionaries.
            Each dictionary contains the 'key' and 'value' keys. Under 'columnsMetadata' key, the column metadata
            is stored as a mapping of column names to a list of dictionaries.
        """
        if not metadata and not columns_metadata:
            raise ValueError('At least one of the `metadata` or `columns_metadata` arguments must be provided.')

        payload: dict[str, Any] = {'provider': provider}
        if metadata:
            payload['metadata'] = [{'key': key, 'value': value} for key, value in metadata.items()]
        if columns_metadata:
            payload['columnsMetadata'] = columns_metadata

        return cast(JsonDict, await self.post(endpoint=f'tables/{table_id}/metadata', data=payload))

    async def table_definition_update(
        self,
        table_id: str,
        description: str | None = None,
        column_descriptions: Mapping[str, str] | None = None,
        is_description_system_managed: bool = False,
        clustering_fields: Sequence[str] | None = None,
        remove_clustering: bool = False,
        branch_id: str | None = None,
    ) -> JsonDict:
        """
        Updates the native description of a table and/or its columns and/or its clustering and waits for the Storage
        job to finish.

        :param table_id: The id of the table
        :param description: The new table description; None leaves it unchanged.
        :param column_descriptions: Mapping of column names to their new descriptions.
        :param is_description_system_managed: Whether the table description is managed by the system. User edits
            keep it False so that Output Mapping never overwrites them.
        :param clustering_fields: BigQuery only: 1 to 4 existing columns to cluster the table by, in clustering order.
        :param remove_clustering: Sends `clustering: null`, which removes the clustering of the table.
        :param branch_id: Optional branch ID override (uses client's branch_id if not specified)
        :return: The finished Storage job as a dictionary; empty if the values already matched the stored ones.
        """
        if clustering_fields is not None and remove_clustering:
            raise ValueError('The `clustering_fields` and `remove_clustering` arguments cannot be used together.')
        if description is None and not column_descriptions and clustering_fields is None and not remove_clustering:
            raise ValueError(
                'At least one of the `description`, `column_descriptions`, `clustering_fields` or `remove_clustering` '
                'arguments must be provided.'
            )

        payload: dict[str, Any] = {}
        if description is not None:
            payload['description'] = description
            payload['isDescriptionSystemManaged'] = is_description_system_managed
        if column_descriptions:
            payload['columns'] = [{'name': name, 'description': desc} for name, desc in column_descriptions.items()]
        if clustering_fields is not None:
            payload['clustering'] = {'fields': list(clustering_fields)}
        elif remove_clustering:
            payload['clustering'] = None

        bid = branch_id or self._branch_id
        try:
            job = cast(JsonDict, await self.put(endpoint=f'branch/{bid}/tables/{table_id}/definition', data=payload))
        except httpx.HTTPStatusError as e:
            # Storage answers a request whose values equal the stored ones with a validation error that shares its
            # code with other validation failures, so the stored values are compared before treating it as a no-op.
            # A request with clustering always creates a job in Storage, so its validation error is never a no-op.
            if 'clustering' not in payload and await self._is_unchanged_rejection(
                e, table_id, bid, description, column_descriptions
            ):
                return {}
            raise
        return await self._wait_for_job(job)

    async def _is_unchanged_rejection(
        self,
        error: httpx.HTTPStatusError,
        table_id: str,
        branch_id: str,
        description: str | None,
        column_descriptions: Mapping[str, str] | None,
    ) -> bool:
        """Whether a rejected definition update was rejected because the stored descriptions already match."""
        if error.response.status_code != HTTPStatus.BAD_REQUEST:
            return False
        try:
            code = error.response.json().get('code')
        except (ValueError, AttributeError):
            return False
        if code != self.DEFINITION_VALIDATION_ERROR_CODE:
            return False

        definition = cast(JsonDict, (await self.table_detail(table_id, branch_id=branch_id)).get('definition') or {})
        if description is not None and (definition.get('description') or '') != description:
            return False
        stored = {
            col.get('name'): (cast(JsonDict, col.get('definition') or {}).get('description') or '')
            for col in cast(list[JsonDict], definition.get('columns') or [])
        }
        return all(stored.get(name) == (desc or '') for name, desc in (column_descriptions or {}).items())

    async def _wait_for_job(self, job: JsonDict) -> JsonDict:
        """Polls an asynchronous Storage job until it reaches a final status; raises if it did not succeed."""
        job_id = job['id']
        deadline = time.monotonic() + self.JOB_TIMEOUT_SECONDS
        while job.get('status') not in self.JOB_FINAL_STATUSES:
            if time.monotonic() > deadline:
                raise TimeoutError(
                    f'Storage job "{job_id}" did not finish in time. It is not cancelled and may still complete; '
                    'check the current values before retrying.'
                )
            await asyncio.sleep(self.JOB_POLL_INTERVAL_SECONDS)
            job = await self.job_detail(job_id)
        if job.get('status') not in self.JOB_SUCCESS_STATUSES:
            error = cast(JsonDict, job.get('error') or {})
            raise RuntimeError(
                f'Storage job "{job_id}" ended with status "{job.get("status")}": '
                f'{error.get("message") or "unknown error"}'
            )
        return job

    # TODO: no branch support
    async def trigger_event(
        self,
        message: str,
        component_id: str,
        configuration_id: str | None = None,
        event_type: StorageEventType | None = None,
        params: Mapping[str, Any] | None = None,
        results: Mapping[str, Any] | None = None,
        duration: float | None = None,
        run_id: str | None = None,
    ) -> JsonDict:
        """
        Sends a Storage API event.

        :param message: The event message.
        :param component_id: The ID of the component triggering the event.
        :param configuration_id: The ID of the component configuration triggering the event.
        :param event_type: The type of event.
        :param params: The component parameters. The structure of the params object must follow the JSON schema
            registered for the component_id.
        :param results: The component results. The structure of the results object must follow the JSON schema
            registered for the component_id.
        :param duration: The component processing duration in seconds.
        :param run_id: The ID of the associated component job.

        :return: Dictionary with the new event ID.
        """
        payload: dict[str, Any] = {
            'message': message,
            'component': component_id,
        }
        if configuration_id:
            payload['configurationId'] = configuration_id
        if event_type:
            payload['type'] = event_type
        if params:
            payload['params'] = params
        if results:
            payload['results'] = results
        if duration is not None:
            # The events API ignores floats, so we round up to the nearest integer.
            payload['duration'] = math.ceil(duration)
        if run_id:
            payload['runId'] = run_id

        LOG.info(f'[trigger_event] payload={payload}')

        return cast(JsonDict, await self.post(endpoint='events', data=payload))

    async def list_events(
        self,
        job_id: str,
        limit: int | None = None,
        offset: int | None = None,
    ) -> list[JsonDict]:
        """
        Lists Storage API events for a job. Used to retrieve job execution logs.

        Note: The Storage API ``runId`` query parameter matches the **job's id**, not the
        job's hierarchical ``runId`` field (e.g. ``"parent.child"``).

        :param job_id: The job ID to fetch events for.
        :param limit: Maximum number of events to return (default 50, API max 10000).
        :param offset: Offset for pagination (default 0).
        :return: List of event dictionaries.
        """
        params: dict[str, Any] = {
            'runId': job_id,
            'limit': limit or 50,
            'offset': offset or 0,
            'forceUuid': 'true',
        }
        return cast(list[JsonDict], await self.get(endpoint='events', params=params))

    async def workspace_create_for_config(
        self,
        component_id: str,
        config_id: str,
        login_type: str,
        backend: str,
        async_run: bool = True,
        read_only_storage_access: bool = False,
        configuration_version: int | None = None,
    ) -> JsonDict:
        """Thin wrapper for POST /branch/{branch_id}/components/{component_id}/configs/{config_id}/workspaces."""
        data: dict[str, Any] = {
            'readOnlyStorageAccess': read_only_storage_access,
            'loginType': login_type,
            'backend': backend,
        }
        if configuration_version is not None:
            data['configurationVersion'] = configuration_version
        return cast(
            JsonDict,
            await self.post(
                endpoint=f'branch/{self._branch_id}/components/{component_id}/configs/{config_id}/workspaces',
                params={'async': async_run},
                data=data,
            ),
        )

    async def workspace_detail(self, workspace_id: int) -> JsonDict:
        """
        Retrieves information about a given workspace.

        :param workspace_id: The id of the workspace
        :return: Workspace details as dictionary
        """
        return cast(JsonDict, await self.get(endpoint=f'branch/{self._branch_id}/workspaces/{workspace_id}'))

    async def workspace_list(self) -> list[JsonDict]:
        """
        Lists all workspaces in the project.

        :return: List of workspaces
        """
        return cast(list[JsonDict], await self.get(endpoint=f'branch/{self._branch_id}/workspaces'))

    async def workspace_list_for_config(self, component_id: str, config_id: str) -> list[JsonDict]:
        """
        Lists the workspaces belonging to a single component configuration.

        Thin wrapper for GET /branch/{branch_id}/components/{component_id}/configs/{config_id}/workspaces.
        Scoped to one config, so it needs only that config's read access — no project-wide
        workspace listing.

        :param component_id: The id of the component.
        :param config_id: The id of the configuration.
        :return: List of workspaces for the configuration.
        """
        return cast(
            list[JsonDict],
            await self.get(
                endpoint=f'branch/{self._branch_id}/components/{component_id}/configs/{config_id}/workspaces'
            ),
        )

    async def verify_token(self) -> JsonDict:
        """
        Checks the token privileges and returns information about the project to which the token belongs.

        :return: Token and project information
        """
        return cast(JsonDict, await self.get(endpoint='tokens/verify'))

    async def project_id(self) -> str:
        """
        Retrieves the project id.
        :return: Project id.
        """
        raw_data = cast(JsonDict, await self.get(endpoint='tokens/verify'))
        assert isinstance(raw_data['owner'], dict)
        return str(raw_data['owner']['id'])

    async def is_enabled(self, features: ProjectFeature | Iterable[ProjectFeature]) -> bool:
        """
        Checks if the features are enabled in the project - conjunction of features.
        :param features: The features to check.
        :return: True if the features are enabled, False otherwise.
        """
        features = [features] if isinstance(features, str) else features
        verified_info = await self.verify_token()
        project_data = cast(JsonDict, verified_info['owner'])
        project_features = cast(list[str], project_data.get('features', []))
        return all(feature in project_features for feature in features)

    async def token_create(
        self,
        description: str,
        component_access: list[str] | None = None,
        expires_in: int | None = None,
    ) -> JsonDict:
        """
        Creates a new Storage API token.

        :param description: Description of the token
        :param component_access: List of component IDs the token should have access to
        :param expires_in: Token expiration time in seconds
        :return: Token creation response containing the token and its details
        """
        token_data: dict[str, Any] = {'description': description}

        if component_access:
            token_data['componentAccess'] = component_access

        if expires_in:
            token_data['expiresIn'] = expires_in

        return cast(JsonDict, await self.post(endpoint='tokens', data=token_data))
