"""Storage-related tools for the MCP server (buckets, tables, etc.)."""

import logging
from collections import defaultdict
from collections.abc import Iterable, Sequence
from datetime import datetime
from typing import Annotated, Any, Literal, cast

from fastmcp import Context
from mcp.types import ToolAnnotations
from pydantic import AliasChoices, BaseModel, Field, SerializeAsAny, field_serializer, model_validator

from keboola_mcp_server.clients.base import JsonDict
from keboola_mcp_server.clients.client import KeboolaClient, get_metadata_property
from keboola_mcp_server.config import MetadataField
from keboola_mcp_server.errors import tool_errors
from keboola_mcp_server.links import Link, ProjectLinksManager
from keboola_mcp_server.mcp import (
    KeboolaMcpServer,
    ToonCompactFunctionTool,
    ToonFunctionTool,
    is_admin_own_token,
    process_concurrently,
    unwrap_results,
)
from keboola_mcp_server.scope import ProjectIdArg
from keboola_mcp_server.tools.components.utils import get_nested
from keboola_mcp_server.tools.storage.usage import (
    ComponentUsageReference,
    find_id_usage,
    get_created_by,
    get_last_updated_by,
)
from keboola_mcp_server.tools.storage_helpers import (
    has_storage_branches,
    merged_bucket_detail,
    merged_bucket_list,
    merged_table_detail,
    prod_storage_id,
)
from keboola_mcp_server.utils import parse_iso_timestamp
from keboola_mcp_server.workspace import TABLES_HIDDEN_BY_POLICY_DESCRIPTION, WorkspaceManager

LOG = logging.getLogger(__name__)

STORAGE_TOOLS_TAG = 'storage'

BUCKET_ID_PARTS = 2
TABLE_ID_PARTS = 3
COLUMN_ID_PARTS = 4

# Backends whose tables accept the native table definition update; other backends take descriptions as KBC.description
# metadata, which Storage mirrors into the native description fields.
DEFINITION_WRITE_BACKENDS = frozenset({'snowflake', 'bigquery'})


def add_storage_tools(mcp: KeboolaMcpServer) -> None:
    """Adds tools to the MCP server."""
    mcp.add_tool(
        ToonCompactFunctionTool.from_function(
            get_buckets,
            annotations=ToolAnnotations(
                readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False
            ),
            tags={STORAGE_TOOLS_TAG},
        )
    )
    mcp.add_tool(
        ToonCompactFunctionTool.from_function(
            get_tables,
            annotations=ToolAnnotations(
                readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False
            ),
            tags={STORAGE_TOOLS_TAG},
        )
    )
    mcp.add_tool(
        ToonFunctionTool.from_function(
            update_descriptions,
            annotations=ToolAnnotations(
                readOnlyHint=False, destructiveHint=True, idempotentHint=True, openWorldHint=False
            ),
            tags={STORAGE_TOOLS_TAG},
        )
    )
    mcp.add_tool(
        ToonFunctionTool.from_function(
            update_table_clustering,
            annotations=ToolAnnotations(
                readOnlyHint=False, destructiveHint=True, idempotentHint=True, openWorldHint=False
            ),
            tags={STORAGE_TOOLS_TAG},
        )
    )

    LOG.info('Storage tools added to the MCP server.')


def _sum(a: int | None, b: int | None) -> int | None:
    if a is None and b is None:
        return None
    else:
        return (a or 0) + (b or 0)


def _max_timestamp(*timestamps: str | None) -> str | None:
    """Return the most recent timestamp from the given ISO 8601 strings, or None if all are None."""
    valid = [ts for ts in timestamps if ts]
    if not valid:
        return None

    def _parse(ts: str) -> tuple:
        try:
            return (1, parse_iso_timestamp(ts))
        except ValueError:
            return (0, ts)

    return max(valid, key=_parse)


class BucketDetail(BaseModel):
    id: str = Field(description='Unique identifier for the bucket.')
    name: str = Field(description='Name of the bucket.')
    display_name: str = Field(
        description='The display name of the bucket.',
        validation_alias=AliasChoices('displayName', 'display_name', 'display-name'),
        serialization_alias='displayName',
    )
    description: str | None = Field(None, description='Description of the bucket.')
    stage: str = Field(description='Stage of the bucket (in for input stage, out for output stage).')
    created: str = Field(description='Creation timestamp of the bucket.')
    updated: str | None = Field(default=None, description='Timestamp of the most recent change to the bucket.')
    data_size_bytes: int | None = Field(
        None,
        description='Total data size of the bucket in bytes.',
        validation_alias=AliasChoices('dataSizeBytes', 'data_size_bytes', 'data-size-bytes'),
        serialization_alias='dataSizeBytes',
    )
    tables_count: int | None = Field(
        default=None,
        description='Number of tables in the bucket.',
        validation_alias=AliasChoices('tablesCount', 'tables_count', 'tables-count'),
        serialization_alias='tablesCount',
    )
    links: list[Link] | None = Field(default=None, description='The links relevant to the bucket.')
    source_project: str | None = Field(
        default=None, description='The source Keboola project of the linked bucket, None otherwise.'
    )
    created_by: ComponentUsageReference | None = Field(
        default=None, description='Configuration that created the bucket (component/config ID and timestamp).'
    )
    last_updated_by: ComponentUsageReference | None = Field(
        default=None, description='Configuration that last updated the bucket (component/config ID and timestamp).'
    )

    # these are internal fields not meant to be exposed to LLMs
    branch_id: str | None = Field(default=None, exclude=True, description='The ID of the branch the bucket belongs to.')
    prod_id: str = Field(default='', exclude=True, description='The ID of the production branch bucket.')
    # TODO: add prod_name too to strip the '{branch_id}-' prefix from the name'
    backend_path: list[str] | None = Field(default=None, exclude=True)

    def shade_by(
        self,
        other: 'BucketDetail',
        branch_id: str | None,
        links: list[Link] | None = None,
        storage_branches: bool = False,
    ) -> 'BucketDetail':
        if self.branch_id:
            raise ValueError(
                f'Dev branch buckets cannot be shaded: bucket.id={self.id}, bucket.branch_id={self.branch_id}'
            )
        if not other.branch_id:
            raise ValueError(
                f'Prod branch buckets cannot shade others: bucket.id={other.id}, bucket.branch_id={other.branch_id}'
            )
        if other.branch_id != branch_id:
            raise ValueError(
                f'Dev branch mismatch: bucket.id={other.id}, bucket.branch_id={other.branch_id}, branch_id={branch_id}'
            )
        if other.prod_id != self.id:
            raise ValueError(f'Prod and dev buckets mismatch: prod_bucket.id={self.id}, dev_bucket.id={other.id}')
        if storage_branches:
            # With storage-branches the branched bucket is independent; use its values directly
            changes: dict[str, int | None | list[Link] | str] = {
                'data_size_bytes': other.data_size_bytes,
                'tables_count': _sum(self.tables_count, other.tables_count),
            }
        else:
            changes = {
                # TODO: These bytes and counts are approximated by summing the values of the two buckets.
                'data_size_bytes': _sum(self.data_size_bytes, other.data_size_bytes),
                'tables_count': _sum(self.tables_count, other.tables_count),
            }
        if links is not None:
            changes['links'] = links if links else None
        return self.model_copy(update=changes)

    def with_lineage_metadata(self, values: dict[str, Any]) -> 'BucketDetail':
        metadata = values.get('metadata', [])
        if not metadata or not isinstance(metadata, list):
            return self
        last_updated_by = get_last_updated_by(metadata)
        return self.model_copy(
            update={
                'created_by': get_created_by(metadata),
                'last_updated_by': last_updated_by,
                'updated': _max_timestamp(
                    self.updated,
                    last_updated_by.timestamp if last_updated_by else None,
                ),
            }
        )

    @model_validator(mode='before')
    @classmethod
    def set_updated(cls, values: dict[str, Any]) -> dict[str, Any]:
        if not values.get('updated'):
            values['updated'] = _max_timestamp(values.get('lastChangeDate'))
        return values

    @model_validator(mode='before')
    @classmethod
    def set_table_count(cls, values: dict[str, Any]) -> dict[str, Any]:
        if isinstance(values.get('tables'), list):
            values['tables_count'] = len(values['tables'])
        else:
            values['tables_count'] = None
        return values

    @model_validator(mode='before')
    @classmethod
    def set_description(cls, values: dict[str, Any]) -> dict[str, Any]:
        # KBC metadata holds the curated, user-editable description (update_descriptions writes here).
        # The legacy top-level `description` field is auto-generated (e.g. "Bucket created by
        # Transformation API") and stale for linked/shared buckets, so metadata must take precedence.
        metadata = values.get('metadata', [])
        description = (
            get_metadata_property(metadata, MetadataField.SHARED_DESCRIPTION)
            or get_metadata_property(metadata, MetadataField.DESCRIPTION)
            or values.get('description')
        )
        values['description'] = description or None
        return values

    @model_validator(mode='before')
    @classmethod
    def set_branch_id(cls, values: dict[str, Any]) -> dict[str, Any]:
        branch_id = get_metadata_property(values.get('metadata', []), MetadataField.FAKE_DEVELOPMENT_BRANCH)
        if branch_id:
            values['branch_id'] = branch_id
            values['prod_id'] = prod_storage_id(values['id'], branch_id)
        else:
            values['branch_id'] = None
            values['prod_id'] = values['id']
        return values

    @model_validator(mode='before')
    @classmethod
    def set_source_project(cls, values: dict[str, Any]) -> dict[str, Any]:
        if source_project_raw := cast(dict[str, Any], get_nested(values, 'sourceBucket.project')):
            values['source_project'] = f'{source_project_raw["name"]} (ID: {source_project_raw["id"]})'
        return values

    @model_validator(mode='before')
    @classmethod
    def set_backend_path(cls, values: dict[str, Any]) -> dict[str, Any]:
        raw = values.get('backendPath')
        values['backend_path'] = raw if isinstance(raw, list) else None
        return values


class BucketCounts(BaseModel):
    total_buckets: int = Field(description='Total number of buckets.')
    input_buckets: int = Field(description='Number of input stage buckets.')
    output_buckets: int = Field(description='Number of output stage buckets.')


class GetBucketsOutput(BaseModel):
    buckets: list[BucketDetail] = Field(description='List of buckets.')
    links: list[Link] = Field(description='Links relevant to the bucket listing.')
    buckets_not_found: list[str] | None = Field(default=None, description='List of bucket IDs that were not found.')
    bucket_counts: BucketCounts | None = Field(default=None, description='Bucket counts by stage.')

    def pack_links(self) -> 'GetBucketsOutput':
        """Move links from particular BucketDetail objects to GetBucketsOutput object to optimize TOON serialization."""
        buckets: list[BucketDetail] = []
        links: set[Link] = set()
        for bucket in self.buckets:
            links.update(bucket.links or [])
            buckets.append(bucket.model_copy(update={'links': None}))
        links.update(self.links)

        return self.model_copy(update={'buckets': buckets, 'links': sorted(links, key=lambda x: (x.type, x.title))})


def _supports_definition_write(raw_table: dict[str, Any]) -> bool:
    """Whether the table lives on a backend that accepts the native table definition update."""
    backend = get_nested(raw_table, 'bucket.backend')
    return isinstance(backend, str) and backend.lower() in DEFINITION_WRITE_BACKENDS


class TableColumnInfo(BaseModel):
    name: str = Field(description='Plain name of the column.')
    quoted_name: str = Field(
        description='The properly quoted name of the column.',
        validation_alias=AliasChoices('quotedName', 'quoted_name', 'quoted-name'),
        serialization_alias='quotedName',
    )
    database_native_type: str = Field(description='The native, backend-specific data type.')
    nullable: bool = Field(description='Whether the column can contain null values.')
    keboola_base_type: str | None = Field(default=None, description='The storage backend agnostic data type.')
    description: str | None = Field(default=None, description='Description of the column.')


class TableSummary(BaseModel):
    """A table as listed in a bucket (`bucket_ids`). It has no columns and no fully qualified name: get the table by
    its ID (`table_ids`) for those."""

    id: str = Field(description='Unique identifier for the table.')
    name: str = Field(description='Name of the table.')
    display_name: str = Field(
        description='The display name of the table.',
        validation_alias=AliasChoices('displayName', 'display_name', 'display-name'),
        serialization_alias='displayName',
    )
    description: str | None = Field(default=None, description='Description of the table.')
    primary_key: list[str] | None = Field(
        default=None,
        description='The primary key columns, separated by `|`.',
        validation_alias=AliasChoices('primaryKey', 'primary_key', 'primary-key'),
        serialization_alias='primaryKey',
    )
    created: str | None = Field(default=None, description='Creation timestamp of the table.')
    updated: str | None = Field(default=None, description='Timestamp of the most recent change to the table.')
    rows_count: int | None = Field(
        default=None,
        description='Number of rows in the table.',
        validation_alias=AliasChoices('rowsCount', 'rows_count', 'rows-count'),
        serialization_alias='rowsCount',
    )
    data_size_bytes: int | None = Field(
        default=None,
        description='Total data size of the table in bytes.',
        validation_alias=AliasChoices('dataSizeBytes', 'data_size_bytes', 'data-size-bytes'),
        serialization_alias='dataSizeBytes',
    )
    links: list[Link] | None = Field(default=None, description='The links relevant to the table.')
    source_project: str | None = Field(
        default=None, description='The source Keboola project of the linked table, None otherwise.'
    )

    # these are internal fields not meant to be exposed to LLMs
    branch_id: str | None = Field(default=None, exclude=True, description='The ID of the branch the bucket belongs to.')
    prod_id: str = Field(default='', exclude=True, description='The ID of the production branch bucket.')

    @model_validator(mode='before')
    @classmethod
    def set_updated(cls, values: dict[str, Any]) -> dict[str, Any]:
        if not values.get('updated'):
            values['updated'] = _max_timestamp(
                values.get('lastChangeDate'),
                values.get('lastImportDate'),
            )
        return values

    @model_validator(mode='before')
    @classmethod
    def set_description(cls, values: dict[str, Any]) -> dict[str, Any]:
        # The table list V2 item holds the native description, resolved along the source chain of an alias.
        values['description'] = values.get('description') or None
        return values

    @model_validator(mode='before')
    @classmethod
    def set_branch_id(cls, values: dict[str, Any]) -> dict[str, Any]:
        branch_id = get_metadata_property(values.get('metadata', []), MetadataField.FAKE_DEVELOPMENT_BRANCH)
        if branch_id:
            values['branch_id'] = branch_id
            values['prod_id'] = prod_storage_id(values['id'], branch_id)
        else:
            values['branch_id'] = None
            values['prod_id'] = values['id']
        return values

    @model_validator(mode='before')
    @classmethod
    def set_source_project(cls, values: dict[str, Any]) -> dict[str, Any]:
        if source_project_raw := cast(dict[str, Any], get_nested(values, 'sourceTable.project')):
            values['source_project'] = f'{source_project_raw["name"]} (ID: {source_project_raw["id"]})'
        return values

    @field_serializer('primary_key')
    # Serialize the primary key as a string so the whole table is serialized
    # as tabular data in Toon format.
    def serialize_primary_key(self, primary_key: list[str] | None) -> str | None:
        return '|'.join(primary_key) if primary_key else None


class TableDetail(TableSummary):
    """A table requested by its ID (`table_ids`): the listed fields plus its columns, the fully qualified name to use
    in SQL queries, the components that use it and the configurations that created and last updated it."""

    columns: list[TableColumnInfo] | None = Field(
        default=None,
        description='List of column information including database identifiers.',
    )
    fully_qualified_name: str | None = Field(
        default=None,
        description='Fully qualified name of the table.',
        validation_alias=AliasChoices('fullyQualifiedName', 'fully_qualified_name', 'fully-qualified-name'),
        serialization_alias='fullyQualifiedName',
    )
    used_by: list[ComponentUsageReference] | None = Field(
        default=None, description='The components / transformations that use the table.'
    )
    created_by: ComponentUsageReference | None = Field(
        default=None, description='Configuration that created the table (component/config ID and timestamp).'
    )
    last_updated_by: ComponentUsageReference | None = Field(
        default=None, description='Configuration that last updated the table (component/config ID and timestamp).'
    )
    clustering_fields: list[str] | None = Field(
        default=None,
        description='Columns the BigQuery table is clustered by, in clustering order, separated by `|`; absent when '
        'the table is not clustered.',
        validation_alias=AliasChoices('clusteringFields', 'clustering_fields', 'clustering-fields'),
        serialization_alias='clusteringFields',
    )
    time_partitioning: dict[str, Any] | None = Field(
        default=None,
        description='Time partitioning of the BigQuery table (`type`, `field`, `expirationMs`); absent when the '
        'table is not partitioned by time.',
        validation_alias=AliasChoices('timePartitioning', 'time_partitioning', 'time-partitioning'),
        serialization_alias='timePartitioning',
    )
    range_partitioning: dict[str, Any] | None = Field(
        default=None,
        description='Integer range partitioning of the BigQuery table (`field`, `range` with `start`, `end`, '
        '`interval`); absent when the table is not partitioned by range.',
        validation_alias=AliasChoices('rangePartitioning', 'range_partitioning', 'range-partitioning'),
        serialization_alias='rangePartitioning',
    )
    require_partition_filter: bool | None = Field(
        default=None,
        description='Whether queries of the partitioned BigQuery table must filter on the partitioning column.',
        validation_alias=AliasChoices('requirePartitionFilter', 'require_partition_filter', 'require-partition-filter'),
        serialization_alias='requirePartitionFilter',
    )

    @model_validator(mode='before')
    @classmethod
    def set_description(cls, values: dict[str, Any]) -> dict[str, Any]:
        # The native table definition is the source the UI shows on every backend; Storage resolves alias
        # inheritance there.
        values['description'] = get_nested(values, 'definition.description') or None
        return values

    def with_lineage_metadata(self, values: dict[str, Any]) -> 'TableDetail':
        metadata = values.get('metadata', [])
        if not metadata or not isinstance(metadata, list):
            return self
        last_updated_by = get_last_updated_by(metadata)
        return self.model_copy(
            update={
                'created_by': get_created_by(metadata),
                'last_updated_by': last_updated_by,
                'updated': _max_timestamp(
                    self.updated,
                    last_updated_by.timestamp if last_updated_by else None,
                ),
            }
        )

    @field_serializer('clustering_fields')
    # Serialized as a string like the primary key, so the table stays tabular data in Toon format.
    def serialize_clustering_fields(self, clustering_fields: list[str] | None) -> str | None:
        return '|'.join(clustering_fields) if clustering_fields else None


class GetTablesOutput(BaseModel):
    # A summary has no fully_qualified_name rather than a null one, which would mean "not queryable". SerializeAsAny
    # keeps each table's own field set; TableSummary goes first, so a dict without detail fields validates as one.
    tables: list[SerializeAsAny[TableSummary | TableDetail]] = Field(
        description='The tables: summaries for `bucket_ids`, full details for `table_ids`.'
    )
    links: list[Link] = Field(description='Links relevant to the table listing.')
    tables_not_found: list[str] | None = Field(default=None, description='List of table IDs that were not found.')
    tables_hidden_by_policy: list[str] | None = Field(default=None, description=TABLES_HIDDEN_BY_POLICY_DESCRIPTION)

    def pack_links(self) -> 'GetTablesOutput':
        """Move links from particular table objects to GetTablesOutput object to optimize TOON serialization."""
        tables: list[TableDetail | TableSummary] = []
        links: set[Link] = set()
        for table in self.tables:
            links.update(table.links or [])
            tables.append(table.model_copy(update={'links': None}))
        links.update(self.links)

        return self.model_copy(update={'tables': tables, 'links': sorted(links, key=lambda x: (x.type, x.title))})


class UpdateItemResult(BaseModel):
    item_id: str = Field(description='The storage item identifier that was updated.')
    success: bool = Field(description='Whether the update succeeded.')
    error: str | None = Field(default=None, description='Error message if the update failed.')
    timestamp: datetime | None = Field(default=None, description='Timestamp of the update if successful.')


class UpdateDescriptionsOutput(BaseModel):
    results: list[UpdateItemResult] = Field(description='Results for each update attempt.')
    total_processed: int = Field(description='Total number of items processed.')
    successful: int = Field(description='Number of successful updates.')
    failed: int = Field(description='Number of failed updates.')


class UpdateTableClusteringOutput(BaseModel):
    table_id: str = Field(description='The ID of the updated table.')
    clustering_fields: list[str] | None = Field(
        default=None,
        description='Columns the table is clustered by as stored after the change, in clustering order; '
        'null when the table is not clustered.',
    )
    job_id: str = Field(description='The ID of the Storage job that changed the clustering.')
    job_status: str = Field(description='The final status of the Storage job.')
    timestamp: datetime | None = Field(default=None, description='When the Storage job finished.')
    links: list[Link] = Field(description='Links relevant to the table.')


class DescriptionUpdate(BaseModel):
    """Structured update describing a storage item and its new description."""

    item_id: str = Field(
        description='Storage item name: "bucket_id", "bucket_id.table_id", "bucket_id.table_id.column_name"'
    )
    description: str = Field(description='New description to set for the storage item.')


class StorageItemId(BaseModel):
    """Represents a parsed storage item ID."""

    item_type: Literal['bucket', 'table', 'column'] = Field(description='Type of storage item.')
    bucket_id: str | None = Field(default=None, description='Bucket identifier.')
    table_id: str | None = Field(default=None, description='Table identifier.')
    column_name: str | None = Field(default=None, description='Column name.')


class DescriptionUpdateGroups(BaseModel):
    """Groups description updates by type."""

    bucket_updates: dict[str, str] = Field(description='Bucket description updates by bucket ID.')
    table_updates: dict[str, str] = Field(description='Table description updates by table ID.')
    column_updates_by_table: dict[str, dict[str, str]] = Field(description='Column updates by table ID.')


async def _find_buckets(client: KeboolaClient, bucket_id: str) -> tuple[BucketDetail | None, BucketDetail | None]:
    prod_raw, dev_raw = await merged_bucket_detail(client, bucket_id)

    prod_bucket: BucketDetail | None = None
    dev_bucket: BucketDetail | None = None

    if prod_raw:
        bucket = BucketDetail.model_validate(prod_raw).with_lineage_metadata(prod_raw)
        if not bucket.branch_id:
            prod_bucket = bucket
        elif bucket.branch_id == client.branch_id:
            dev_bucket = bucket

    if dev_raw:
        bucket = BucketDetail.model_validate(dev_raw).with_lineage_metadata(dev_raw)
        if bucket.branch_id == client.branch_id:
            dev_bucket = bucket
        elif not bucket.branch_id and not prod_bucket:
            prod_bucket = bucket

    # Legacy: if user passed a dev-style bucket_id, try to find the prod version
    if not prod_bucket and client.branch_id and f'.c-{client.branch_id}-' in bucket_id:
        from keboola_mcp_server.tools.storage_helpers import _safe_bucket_detail

        prod_id = prod_storage_id(bucket_id, client.branch_id)
        if raw := await _safe_bucket_detail(client, prod_id, branch_id='default'):
            bucket = BucketDetail.model_validate(raw).with_lineage_metadata(raw)
            if not bucket.branch_id:
                prod_bucket = bucket

    return prod_bucket, dev_bucket


async def _combine_buckets(
    client: KeboolaClient,
    links_manager: ProjectLinksManager | None,
    prod_bucket: BucketDetail | None,
    dev_bucket: BucketDetail | None,
    storage_branches: bool = False,
) -> BucketDetail:
    def _links(_id: str, name: str) -> list[Link] | None:
        if links_manager:
            return [links_manager.get_bucket_detail_link(_id, name)]
        else:
            return None

    if prod_bucket and dev_bucket:
        # generate a URL link to the dev bucket but with the prod bucket's name
        links = _links(dev_bucket.id, prod_bucket.name or prod_bucket.id)
        bucket = prod_bucket.shade_by(dev_bucket, client.branch_id, links or [], storage_branches=storage_branches)
    elif prod_bucket:
        links = _links(prod_bucket.id, prod_bucket.name or prod_bucket.id)
        bucket = prod_bucket.model_copy(update={'links': links})
    elif dev_bucket:
        links = _links(dev_bucket.id, dev_bucket.name or dev_bucket.id)
        bucket = dev_bucket.model_copy(update={'id': dev_bucket.prod_id, 'branch_id': None, 'links': links})
    else:
        raise ValueError('No buckets specified.')

    return bucket


@tool_errors()
async def get_buckets(
    ctx: Context, bucket_ids: Annotated[Sequence[str], Field(description='Filter by specific bucket IDs.')] = ()
) -> GetBucketsOutput:
    """
    Lists buckets or retrieves full details of specific buckets, including descriptions,
    lineage references (created/updated by), and links.

    WHEN NOT TO USE:
    - Do NOT call with `bucket_ids=[]` just to find a bucket by name. Use `search` with
      item_types=["bucket"] instead.
    - Only use `bucket_ids=[]` when you need a complete inventory of all buckets in the project.

    EXAMPLES:
    - `bucket_ids=[]` → summaries of all buckets in the project
    - `bucket_ids=["id1", ...]` → full details of the buckets with the specified IDs
    """
    client = KeboolaClient.from_state(ctx.session.state)
    links_manager = await ProjectLinksManager.from_client(client)

    output = await _get_buckets(client, links_manager, bucket_ids)
    if await WorkspaceManager.from_state(ctx.session.state).is_governed():
        # The number of tables and their size count the tables that the reader may not read, too.
        output = output.model_copy(
            update={
                'buckets': [
                    bucket.model_copy(update={'tables_count': None, 'data_size_bytes': None})
                    for bucket in output.buckets
                ]
            }
        )

    return output.pack_links()


async def _get_buckets(
    client: KeboolaClient, links_manager: ProjectLinksManager, bucket_ids: Sequence[str]
) -> GetBucketsOutput:
    if bucket_ids:
        has_sb = await has_storage_branches(client)

        async def _fetch_bucket_detail(bucket_id: str) -> BucketDetail | str:
            prod_bucket, dev_bucket = await _find_buckets(client, bucket_id)
            if prod_bucket or dev_bucket:
                return await _combine_buckets(client, links_manager, prod_bucket, dev_bucket, storage_branches=has_sb)
            else:
                return bucket_id

        results = await process_concurrently(bucket_ids, _fetch_bucket_detail)
        buckets: list[BucketDetail] = []
        missing_ids: list[str] = []

        for bucket_detail_or_id in unwrap_results(results, 'Failed to fetch one or more buckets'):
            if isinstance(bucket_detail_or_id, BucketDetail):
                buckets.append(bucket_detail_or_id)
            elif isinstance(bucket_detail_or_id, str):
                missing_ids.append(bucket_detail_or_id)

        output = GetBucketsOutput(
            buckets=buckets,
            buckets_not_found=missing_ids if missing_ids else None,
            links=[links_manager.get_bucket_dashboard_link()],
        )

    else:
        output = await _list_buckets(client, links_manager)

    return output


async def _list_buckets(client: KeboolaClient, links_manager: ProjectLinksManager) -> GetBucketsOutput:
    """Retrieves information about all buckets in the project."""
    has_sb = await has_storage_branches(client)
    raw_bucket_data = await merged_bucket_list(client, include=['metadata', 'linkedBuckets'])

    # group buckets by their ID as it would appear on the production branch
    buckets_by_prod_id: dict[str, list[BucketDetail]] = defaultdict(list)
    for raw in raw_bucket_data:
        bucket = BucketDetail.model_validate(raw)
        if bucket.branch_id and bucket.branch_id != client.branch_id:
            # a dev branch bucket from a different branch
            continue
        buckets_by_prod_id[bucket.prod_id].append(bucket)

    buckets: list[BucketDetail] = []
    for prod_id, group in buckets_by_prod_id.items():
        prod_bucket: BucketDetail | None = None
        dev_buckets: list[BucketDetail] = []
        for b in group:
            if b.branch_id:
                dev_buckets.append(b)
            else:
                prod_bucket = b

        if not prod_bucket and not dev_buckets:
            # should not happen
            raise RuntimeError(f'No buckets in the group: prod_id={prod_id}')

        else:
            bucket = await _combine_buckets(
                client, links_manager, prod_bucket, next(iter(dev_buckets), None), storage_branches=has_sb
            )
            buckets.append(bucket)

    # Count buckets by stage (only count input, derive output)
    total_count = len(buckets)
    input_count = sum(1 for bucket in buckets if bucket.stage == 'in')
    output_count = total_count - input_count

    bucket_counts = BucketCounts(total_buckets=total_count, input_buckets=input_count, output_buckets=output_count)

    return GetBucketsOutput(
        buckets=buckets, bucket_counts=bucket_counts, links=[links_manager.get_bucket_dashboard_link()]
    )


@tool_errors()
async def get_tables(
    ctx: Context,
    bucket_ids: Annotated[Sequence[str], Field(description='Filter by specific bucket IDs.')] = (),
    table_ids: Annotated[Sequence[str], Field(description='Filter by specific table IDs.')] = (),
    include_usage: Annotated[
        bool,
        Field(description=('Show components / transformations where each table is used.')),
    ] = False,
) -> GetTablesOutput:
    """
    Lists tables in buckets or retrieves full details of specific tables, including fully qualified database name,
    column definitions, lineage references (created/updated by) and links.

    WHEN NOT TO USE:
    - Do NOT list tables across buckets just to find a table by name. Use `search` with
      item_types=["table"] instead — it also matches column names and descriptions.
    - Only use `bucket_ids` listing when you need all tables in specific known buckets.

    RETURNS:
    - With `bucket_ids`: Summaries of tables (ID, name, description, primary key).
    - With `table_ids`: Full details including columns, data types, and fully qualified database names.
    - With `table_ids` and `include_usage`: Full details plus components / transformations that use the tables
      in their input / output mappings. Use only when explicitly needed or evident from context; usage calculation
      might be demanding in big projects.
    - `tables_hidden_by_policy`: In a project with row-level security, tables that exist but no security policy
      grants to the current user. Only their IDs are shown. Tell the user that a project administrator can grant
      them in Project settings > Data access.

    COLUMN DATA TYPES:
    - database_native_type: The actual type in the storage backend (Snowflake, BigQuery, etc.)
      with precision, scale, and other implementation details
    - keboola_base_type: Standardized type indicating the semantic data type. May not always be
      available. When present, it reveals the actual type of data stored in the column - for example,
      a column with database_native_type VARCHAR might have keboola_base_type INTEGER, indicating
      it stores integer values despite being stored as text in the backend.

    QUERYABILITY RULE:
    - A table is directly queryable via query_data tool only if `fully_qualified_name` is present and non-null
      in the response.
    - If `fully_qualified_name` is absent or null (e.g. for linked/alias tables from other projects),
      the table cannot be queried via SQL from this workspace.
    - Do not attempt to construct or guess the FQN — it will not work. In that case,
      inform the user of the limitation immediately.

    EXAMPLES:
    - `bucket_ids=["id1", ...]` → summary info of the tables in the buckets with the specified IDs
    - `table_ids=["id1", ...]` → detailed info of the tables specified by their IDs
    - `bucket_ids=[]` and `table_ids=[]` → empty list; you have to specify at least one filter

    """
    client = KeboolaClient.from_state(ctx.session.state)
    workspace_manager = WorkspaceManager.from_state(ctx.session.state)
    links_manager = await ProjectLinksManager.from_client(client)

    tables_by_id: dict[str, TableDetail | TableSummary] = {}
    missing_ids: list[str] = []
    requested_as: dict[str, str] = {}  # production table id -> the id the caller asked for

    if bucket_ids:
        for table in await _list_tables(bucket_ids, client, links_manager):
            tables_by_id[table.id] = table

    if table_ids:

        async def _fetch_table_detail(_table_id: str) -> TableDetail | str:
            if _table := await _get_table(_table_id, client, workspace_manager, links_manager):
                requested_as[_table.id] = _table_id
                return _table
            else:
                return _table_id

        # Touch the WorkspaceManager to initialize the workspace before launching the concurrent tasks
        # to prevent race condition and initializing multiple database backend workspaces.
        _ = await workspace_manager.get_workspace_id()
        results = await process_concurrently(table_ids, _fetch_table_detail)

        for table_detail_or_id in unwrap_results(results, 'Failed to fetch one or more tables'):
            if isinstance(table_detail_or_id, TableDetail):
                tables_by_id[table_detail_or_id.id] = table_detail_or_id
            elif isinstance(table_detail_or_id, str):
                missing_ids.append(table_detail_or_id)

    # A governed project shows only what Query Service lets the reader read, with the columns of its column policy.
    # An administrator learns which tables are hidden (by ID only), as the same token lists them through the Storage
    # API anyway. Any other token has no identified reader that a policy could grant, so for it a hidden table is
    # reported exactly as a table that does not exist.
    hidden_ids: list[str] = []
    if tables_by_id and (scope := await workspace_manager.get_rls_scope(list(tables_by_id))) is not None:
        hidden_table_ids = [table_id for table_id in tables_by_id if not scope.is_readable(table_id)]
        report_hidden = bool(hidden_table_ids) and await is_admin_own_token(client)
        for table_id in hidden_table_ids:
            del tables_by_id[table_id]
            if report_hidden:
                hidden_ids.append(requested_as.get(table_id, table_id))
            elif table_id in requested_as:
                missing_ids.append(requested_as[table_id])
        for table_id, table in tables_by_id.items():
            tables_by_id[table_id] = _limit_to_policy(table, scope.visible_columns(table_id))

    # Add the component usage to the table detail
    if table_ids and include_usage:
        prod_ids_to_ids = {table.prod_id: table.id for table in tables_by_id.values()}
        usage_by_ids = await find_id_usage(
            client,
            list(prod_ids_to_ids.keys()),
            ['configuration', 'configuration-row', 'transformation'],
            ['storage.input', 'storage.output'],
        )
        # Initialize the used_by list for all tables to avoid None values which could confuse the model.
        # Usage only applies to full table details; summaries (from bucket listing) carry no used_by.
        for table in tables_by_id.values():
            if isinstance(table, TableDetail):
                table.used_by = []
        for id_usage in usage_by_ids:
            table_id = prod_ids_to_ids.get(id_usage.target_id)
            if table_id and isinstance(table := tables_by_id[table_id], TableDetail):
                table.used_by = id_usage.usage_references
            elif not table_id:
                LOG.error(f'Target ID has changed during searching for usage: prod_id={id_usage.target_id}.')

    return GetTablesOutput(
        tables=list(tables_by_id.values()),
        tables_not_found=missing_ids if missing_ids else None,
        tables_hidden_by_policy=hidden_ids if hidden_ids else None,
        links=[links_manager.get_bucket_dashboard_link()],
    ).pack_links()


def _limit_to_policy(table: TableDetail | TableSummary, allowed: Sequence[str] | None) -> TableDetail | TableSummary:
    """Limits a readable table of a governed workspace to what the policies let the reader see.

    The number of rows and the size count the rows that a row policy hides, so they are never shown. Of the column
    names that the table carries, its column list, its primary key and its clustering, only the columns of the column
    policy (`allowed`, None means every column) are kept; a partitioning on a hidden column is dropped.
    """
    update: dict[str, Any] = {'rows_count': None, 'data_size_bytes': None}
    if allowed is not None:
        allowed_set = set(allowed)
        if table.primary_key:
            update['primary_key'] = [column for column in table.primary_key if column in allowed_set] or None
        if isinstance(table, TableDetail):
            if table.columns is not None:
                update['columns'] = [column for column in table.columns if column.name in allowed_set]
            if table.clustering_fields:
                update['clustering_fields'] = [c for c in table.clustering_fields if c in allowed_set] or None
            for name in ('time_partitioning', 'range_partitioning'):
                partitioning = cast(dict[str, Any] | None, getattr(table, name))
                if partitioning and partitioning.get('field') and partitioning['field'] not in allowed_set:
                    update[name] = None
    return table.model_copy(update=update)


def _copy_keys(source: Any, keys: Iterable[str]) -> dict[str, Any] | None:
    """Copies the given keys of a Storage definition object; None when the object is absent or has none of them."""
    if not isinstance(source, dict):
        return None
    return {key: source[key] for key in keys if key in source} or None


async def _get_table(
    table_id: str,
    client: KeboolaClient,
    workspace_manager: WorkspaceManager,
    links_manager: ProjectLinksManager,
) -> TableDetail | None:
    prod_table, dev_table = await merged_table_detail(client, table_id)

    # Validate metadata: prod should not have branch metadata, dev should match our branch
    if prod_table:
        branch_id = get_metadata_property(prod_table.get('metadata', []), MetadataField.FAKE_DEVELOPMENT_BRANCH)
        if branch_id:
            prod_table = None

    if dev_table:
        branch_id = get_metadata_property(dev_table.get('metadata', []), MetadataField.FAKE_DEVELOPMENT_BRANCH)
        if branch_id != client.branch_id:
            dev_table = None

    raw_table = dev_table or prod_table
    if not raw_table:
        return None

    raw_columns = cast(list[str], raw_table.get('columns', []))
    raw_column_metadata = cast(dict[str, list[dict[str, Any]]], raw_table.get('columnMetadata', {}))
    raw_source_column_metadata = cast(
        dict[str, list[dict[str, Any]]], get_nested(raw_table, 'sourceTable.columnMetadata', default={})
    )
    is_typed = bool(raw_table.get('isTyped'))
    definition_columns = {
        cast(str, col['name']): cast(dict[str, Any], col)
        for col in cast(list[dict[str, Any]], get_nested(raw_table, 'definition.columns', default=[]) or [])
        if 'name' in col
    }

    sql_dialect = await workspace_manager.get_sql_dialect()
    db_table_info = await workspace_manager.get_table_info(raw_table)

    column_info = []
    for col_name in raw_columns:
        definition_column = definition_columns.get(col_name, {})
        column_definition = cast(dict[str, Any], definition_column.get('definition') or {})

        col_meta = raw_column_metadata.get(col_name, [])
        source_col_meta = raw_source_column_metadata.get(col_name, [])

        description: str | None = column_definition.get('description') or None

        if is_typed and column_definition.get('type'):
            base_type: str | None = definition_column.get('basetype')
            native_type: str | None = column_definition.get('type')
            nullable = bool(column_definition.get('nullable', False))
        else:
            # Untyped tables and columns without a native type carry the type only in the KBC.datatype.* metadata.
            base_type = get_metadata_property(col_meta, MetadataField.DATATYPE_BASETYPE, preferred_providers=['user'])
            if not base_type:
                base_type = get_metadata_property(
                    source_col_meta, MetadataField.DATATYPE_BASETYPE, preferred_providers=['user']
                )

            native_type = get_metadata_property(col_meta, MetadataField.DATATYPE_TYPE)
            if not native_type:
                native_type = get_metadata_property(source_col_meta, MetadataField.DATATYPE_TYPE)

            nullable_str: str | None = get_metadata_property(col_meta, MetadataField.DATATYPE_NULLABLE)
            if not nullable_str:
                nullable_str = get_metadata_property(source_col_meta, MetadataField.DATATYPE_NULLABLE)

            # KBC.datatype.nullable is stored as '1'/'true' for nullable, '0'/'false' (or absent) for non-nullable
            nullable = str(nullable_str).lower() in ('1', 'true') if nullable_str is not None else False

        if native_type is None:
            native_type = 'STRING' if sql_dialect == 'BigQuery' else 'VARCHAR'
            LOG.warning(
                f'No native column type: col_name={col_name}, sql_dialect={sql_dialect}, '
                f'table_id={table_id}, is_typed={is_typed}'
            )

        column_info.append(
            TableColumnInfo(
                name=col_name,
                quoted_name=await workspace_manager.get_quoted_name(col_name),
                database_native_type=native_type,
                nullable=nullable,
                keboola_base_type=base_type,
                description=description,
            )
        )

    bucket_info = cast(dict[str, Any], raw_table.get('bucket', {}))
    bucket_id = cast(str, bucket_info.get('id', ''))

    table_name = cast(str, raw_table.get('name', ''))
    links = [links_manager.get_table_detail_link(bucket_id, table_name)]
    table = TableDetail.model_validate(
        raw_table
        | {
            'columns': column_info,
            'fully_qualified_name': db_table_info.fqn.identifier if db_table_info else None,
            'links': links,
            'clustering_fields': get_nested(raw_table, 'definition.clustering.fields') or None,
            # definition.partitions is never copied: it has one entry per partition.
            'time_partitioning': _copy_keys(
                get_nested(raw_table, 'definition.timePartitioning'), ('type', 'field', 'expirationMs')
            ),
            'range_partitioning': _copy_keys(get_nested(raw_table, 'definition.rangePartitioning'), ('field', 'range')),
            'require_partition_filter': get_nested(raw_table, 'definition.requirePartitionFilter'),
        }
    ).with_lineage_metadata(raw_table)
    return table.model_copy(update={'id': table.prod_id, 'branch_id': None})


async def _list_tables(
    bucket_ids: Sequence[str],
    client: KeboolaClient,
    links_manager: ProjectLinksManager,
) -> Iterable[TableSummary]:
    """Retrieves all tables in a specific bucket with their basic (summary) information.

    Listing does not resolve the warehouse FQN or column details, so this returns
    ``TableSummary`` objects, which omit ``fully_qualified_name`` and ``columns`` rather than
    emitting them as null. Fetch a specific table by ID (``_get_table``) for the full detail.
    """
    has_sb = await has_storage_branches(client)
    tables_by_prod_id: dict[str, TableSummary] = {}
    # The metadata carries the legacy branch marker that maps a table of a legacy branch bucket to its production ID.
    sapi_includes = ['metadata']

    for bucket_id in bucket_ids:
        prod_bucket, dev_bucket = await _find_buckets(client, bucket_id)

        if prod_bucket:
            raw_table_data = await client.storage_client.table_list(
                include=sapi_includes, bucket_id=prod_bucket.id, branch_id='default'
            )
            for raw in raw_table_data:
                table_name = cast(str, raw.get('name', ''))
                table = TableSummary.model_validate(
                    raw | {'links': [links_manager.get_table_detail_link(prod_bucket.id, table_name)]}
                )
                assert table.id == table.prod_id, f'Table ID mismatch: {table.id} != {table.prod_id}'
                tables_by_prod_id[table.id] = table

        if dev_bucket:
            if has_sb:
                # Only the branch's own tables: the production ones come from the production bucket above.
                raw_table_data = await client.storage_client.table_list(
                    include=sapi_includes, bucket_id=dev_bucket.id, inherit_production=False, branch_id=client.branch_id
                )
            else:
                raw_table_data = await client.storage_client.table_list(
                    include=sapi_includes, bucket_id=dev_bucket.id, branch_id='default'
                )
            for raw in raw_table_data:
                table = TableSummary.model_validate(raw)
                tables_by_prod_id[table.prod_id] = table.model_copy(
                    update={
                        'id': table.prod_id,
                        'branch_id': None,
                        'links': [links_manager.get_table_detail_link(dev_bucket.id, table.name)],
                    }
                )

    return tables_by_prod_id.values()


def _parse_item_id(item_id: str) -> StorageItemId:
    """
    Parse an item_id string to extract item type and identifiers.

    :param item_id: Item ID (e.g., "in.c-bucket", "in.c-bucket.table", "in.c-bucket.table.column")
    :return: StorageItemId object with structured data
    """
    if not item_id.startswith(('in.', 'out.')):
        raise ValueError(f'Invalid item_id format: {item_id} - must start with in. or out.')

    parts = item_id.split('.')

    if len(parts) == BUCKET_ID_PARTS:
        return StorageItemId(item_type='bucket', bucket_id=item_id)
    elif len(parts) == TABLE_ID_PARTS:
        bucket_id = f'{parts[0]}.{parts[1]}'
        return StorageItemId(item_type='table', bucket_id=bucket_id, table_id=item_id)
    elif len(parts) == COLUMN_ID_PARTS:
        bucket_id = f'{parts[0]}.{parts[1]}'
        table_id = f'{parts[0]}.{parts[1]}.{parts[2]}'
        return StorageItemId(item_type='column', bucket_id=bucket_id, table_id=table_id, column_name=parts[3])
    else:
        raise ValueError(f'Invalid item_id format: {item_id}')


def _group_updates_by_type(updates: list[DescriptionUpdate]) -> DescriptionUpdateGroups:
    """Group updates by type for efficient processing."""
    bucket_updates: dict[str, str] = {}
    table_updates: dict[str, str] = {}
    column_updates_by_table: dict[str, dict[str, str]] = defaultdict(dict)

    for update in updates:
        parsed = _parse_item_id(update.item_id)

        if parsed.item_type == 'bucket':
            bucket_updates[parsed.bucket_id] = update.description
        elif parsed.item_type == 'table':
            table_updates[parsed.table_id] = update.description
        elif parsed.item_type == 'column':
            column_updates_by_table[parsed.table_id][parsed.column_name] = update.description

    return DescriptionUpdateGroups(
        bucket_updates=bucket_updates,
        table_updates=table_updates,
        column_updates_by_table=dict(column_updates_by_table),
    )


async def _update_bucket_description(client: KeboolaClient, bucket_id: str, description: str) -> UpdateItemResult:
    """Update a bucket description."""
    try:
        response = await client.storage_client.bucket_metadata_update(
            bucket_id=bucket_id,
            metadata={MetadataField.DESCRIPTION: description},
        )
        description_entry = next(entry for entry in response if entry.get('key') == MetadataField.DESCRIPTION)
        return UpdateItemResult(item_id=bucket_id, success=True, timestamp=description_entry['timestamp'])
    except Exception as e:
        return UpdateItemResult(item_id=bucket_id, success=False, error=str(e))


def _job_timestamp(job: JsonDict) -> datetime | None:
    raw = job.get('endTime') or job.get('createdTime')
    return parse_iso_timestamp(raw) if isinstance(raw, str) else None


async def _resolve_write_target(client: KeboolaClient, table_id: str) -> tuple[str, bool]:
    """
    Resolve where a table description is written.

    Returns the branch ID and whether the native table definition update is used (otherwise the KBC.description
    metadata, which Storage mirrors into the native fields).
    The dev branch is written only when the table exists in it; legacy dev branches and production-only tables are
    written in the default branch.
    """
    prod_table, dev_table = await merged_table_detail(client, table_id)
    table = dev_table or prod_table
    if not table:
        raise ValueError(f'Table "{table_id}" not found.')
    branch_id = cast(str, client.branch_id) if dev_table and await has_storage_branches(client) else 'default'
    return branch_id, _supports_definition_write(table)


async def _update_table_descriptions(
    client: KeboolaClient, table_id: str, description: str | None, column_updates: dict[str, str]
) -> list[UpdateItemResult]:
    """
    Update the description of a table and the descriptions of its columns in one write.

    The write target is resolved once per table. The native table definition takes the table and column descriptions
    in a single Storage job; backends without the definition update take them in a single metadata request.
    """
    item_ids = ([table_id] if description is not None else []) + [f'{table_id}.{name}' for name in column_updates]
    try:
        branch_id, definition_write = await _resolve_write_target(client, table_id)
        if definition_write:
            job = await client.storage_client.table_definition_update(
                table_id=table_id, description=description, column_descriptions=column_updates, branch_id=branch_id
            )
            timestamp = _job_timestamp(job)
            return [UpdateItemResult(item_id=item_id, success=True, timestamp=timestamp) for item_id in item_ids]

        response = await client.storage_client.table_metadata_update(
            table_id=table_id,
            metadata={MetadataField.DESCRIPTION: description} if description is not None else None,
            columns_metadata={
                name: [{'key': MetadataField.DESCRIPTION, 'value': desc, 'columnName': name}]
                for name, desc in column_updates.items()
            },
        )
    except Exception as e:
        # The table and its columns are written together, so a failure applies to every item of the table.
        return [UpdateItemResult(item_id=item_id, success=False, error=str(e)) for item_id in item_ids]

    results = []
    table_metadata = cast(list[JsonDict], response.get('metadata', []))
    columns_metadata = cast(dict[str, list[JsonDict]], response.get('columnsMetadata', {}))
    entries = ([(table_id, table_metadata)] if description is not None else []) + [
        (f'{table_id}.{name}', columns_metadata.get(name, [])) for name in column_updates
    ]
    for item_id, metadata in entries:
        try:
            entry = next(m for m in metadata if m.get('key') == MetadataField.DESCRIPTION)
            results.append(UpdateItemResult(item_id=item_id, success=True, timestamp=entry['timestamp']))
        except Exception as e:
            results.append(UpdateItemResult(item_id=item_id, success=False, error=str(e)))
    return results


@tool_errors()
async def update_descriptions(
    ctx: Context,
    updates: Annotated[
        list[DescriptionUpdate],
        Field(
            description='List of DescriptionUpdate objects with storage item_id and new description. '
            'Examples: "bucket_id", "bucket_id.table_id", "bucket_id.table_id.column_name"'
        ),
    ],
    project_id: ProjectIdArg = None,
) -> UpdateDescriptionsOutput:
    """Updates the description for a Keboola storage item.

    This tool supports three item types, inferred from the provided item_id:

    - bucket: item_id = "in.c-bucket"
    - table: item_id = "in.c-bucket.table"
    - column: item_id = "in.c-bucket.table.column"

    Usage examples (payload uses a list of DescriptionUpdate objects):
    - Update a bucket:
      updates=[DescriptionUpdate(item_id="in.c-my-bucket", description="New bucket description")]
    - Update a table:
      updates=[DescriptionUpdate(item_id="in.c-my-bucket.my-table", description="New table description")]
    - Update a column:
      updates=[DescriptionUpdate(item_id="in.c-my-bucket.my-table.my_column", description="New column description")]
    """
    client = KeboolaClient.from_state(ctx.session.state)
    results: list[UpdateItemResult] = []
    valid_updates: list[DescriptionUpdate] = []

    # Handle invalid item_ids first and filter valid ones
    for update in updates:
        try:
            _parse_item_id(update.item_id)
            valid_updates.append(update)
        except ValueError as e:
            results.append(
                UpdateItemResult(item_id=update.item_id, success=False, error=f'Invalid item_id format: {e}')
            )

    # Process valid updates
    grouped_updates = _group_updates_by_type(valid_updates)
    for bucket_id, description in grouped_updates.bucket_updates.items():
        result = await _update_bucket_description(client, bucket_id, description)
        results.append(result)

    for table_id in dict.fromkeys([*grouped_updates.table_updates, *grouped_updates.column_updates_by_table]):
        results.extend(
            await _update_table_descriptions(
                client,
                table_id,
                grouped_updates.table_updates.get(table_id),
                grouped_updates.column_updates_by_table.get(table_id, {}),
            )
        )

    successful = sum(1 for r in results if r.success)
    failed = len(results) - successful

    return UpdateDescriptionsOutput(results=results, total_processed=len(results), successful=successful, failed=failed)


@tool_errors()
async def update_table_clustering(
    ctx: Context,
    table_id: Annotated[str, Field(description='The ID of the table, e.g. "in.c-bucket.table".')],
    clustering_fields: Annotated[
        list[str] | None,
        Field(
            description='Columns to cluster the table by, 1 to 4 existing column names in clustering order. '
            '`null` removes the clustering.'
        ),
    ],
    project_id: ProjectIdArg = None,
) -> UpdateTableClusteringOutput:
    """Sets or removes the clustering of one typed BigQuery table.

    Runs a Storage job and waits for it to finish. BigQuery applies a new clustering only to data written after the
    change; rows already in the table keep their order until they are rewritten (for example by a full load).
    Storage rejects the change for other backends, aliases, tables in external buckets, unknown or repeated columns
    and more than 4 columns. Read the current clustering with `get_tables` (`table_ids`).
    """
    if clustering_fields is not None and not clustering_fields:
        raise ValueError('clustering_fields must list 1 to 4 columns; pass null to remove the clustering.')

    client = KeboolaClient.from_state(ctx.session.state)
    branch_id, _ = await _resolve_write_target(client, table_id)
    job = await client.storage_client.table_definition_update(
        table_id=table_id,
        clustering_fields=clustering_fields,
        remove_clustering=clustering_fields is None,
        branch_id=branch_id,
    )
    # The job result has no clustering, so the stored value is read back from the table detail.
    raw_table = await client.storage_client.table_detail(table_id, branch_id=branch_id)
    links_manager = await ProjectLinksManager.from_client(client)
    bucket_id = cast(str, get_nested(raw_table, 'bucket.id', default=''))
    return UpdateTableClusteringOutput(
        table_id=table_id,
        clustering_fields=get_nested(raw_table, 'definition.clustering.fields') or None,
        job_id=str(job.get('id', '')),
        job_status=str(job.get('status', '')),
        timestamp=_job_timestamp(job),
        links=[links_manager.get_table_detail_link(bucket_id, cast(str, raw_table.get('name', '')))],
    )
