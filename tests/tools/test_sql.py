import asyncio
import contextlib
import json
import logging
import time
from typing import Any
from unittest.mock import AsyncMock, MagicMock, Mock, call

import httpx
import pytest
from fastmcp import Context
from mcp.types import ProgressNotification

from keboola_mcp_server.clients.base import InvalidArgumentError
from keboola_mcp_server.clients.client import KeboolaClient
from keboola_mcp_server.clients.query import QueryServiceClient
from keboola_mcp_server.tools.sql import (
    MAX_SQL_QUERY_LENGTH,
    QueryDataOutput,
    _watch_for_http_disconnect,
    query_data,
    validate_read_only_statement,
)
from keboola_mcp_server.workspace import (
    JobSubmittedInfo,
    QueryResult,
    SqlSelectData,
    TableFqn,
    WorkspaceManager,
    _BigQueryWorkspace,
    _SnowflakeWorkspace,
)


def _truncate_data(qr: QueryResult, max_rows: int | None, max_chars: int | None) -> QueryResult:
    rows = []
    total_chars = 0
    for row in qr.data.rows[: (max_rows or len(qr.data.rows))]:
        chars = sum(len(str(v)) for v in row.values() if v is not None)
        if max_chars is not None and total_chars + chars > max_chars:
            break
        total_chars += chars
        rows.append(row)

    return QueryResult(
        status=qr.status,
        data=SqlSelectData(columns=qr.data.columns, rows=rows),
        message=_SnowflakeWorkspace._SELECTED_ROWS_MSG.format(rows=len(rows), total=len(qr.data.rows)),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ('query', 'query_name', 'result', 'expected_csv'),
    [
        (
            'select 1;',
            'Simple Count Query',
            QueryResult(status='ok', data=SqlSelectData(columns=['a'], rows=[{'a': 1}]), message=None),
            'a\r\n1\r\n',  # CSV
        ),
        (
            'select id, name, email from user;',
            'User Details List',
            QueryResult(
                status='ok',
                data=SqlSelectData(
                    columns=['id', 'name', 'email'],
                    rows=[
                        {'id': 1, 'name': 'John', 'email': 'john@foo.com'},
                        {'id': 2, 'name': 'Joe', 'email': 'joe@bar.com'},
                    ],
                ),
                message=None,
            ),
            'id,name,email\r\n1,John,john@foo.com\r\n2,Joe,joe@bar.com\r\n',  # CSV
        ),
        (
            'show tables;',
            'Table List',
            QueryResult(status='ok', data=None, message='no result set'),
            'message\r\nno result set\r\n',  # CSV
        ),
    ],
)
async def test_query_data(
    query: str, query_name: str, result: QueryResult, expected_csv: str, mcp_context_client: Context, mocker
):
    manager = mocker.AsyncMock(WorkspaceManager)
    manager.get_sql_dialect.return_value = 'Snowflake'
    manager.execute_query.return_value = result
    mcp_context_client.session.state[WorkspaceManager.STATE_KEY] = manager

    result = await query_data(query, query_name, mcp_context_client)
    assert isinstance(result, QueryDataOutput)
    assert result.query_name == query_name
    assert result.csv_data == expected_csv


_READ_ONLY_STATEMENTS = [
    'SELECT 1',
    'select * from "in.c-main"."orders" limit 10;',
    'WITH "a" AS (SELECT 1 AS "x") SELECT "x" FROM "a"',
    'SELECT 1 UNION ALL SELECT 2',
    '(SELECT 1)',
    'SHOW TABLES',
    'DESCRIBE TABLE "in.c-main"."orders"',
    'DESC TABLE "orders"',
    'EXPLAIN SELECT 1',
    'EXPLAIN USING TEXT SELECT 1',
    'EXPLAIN SELECT comment, load FROM "t"',  # keyword-named columns are not write keywords
    "SELECT ';DROP TABLE t;' AS \"s\"",
    'SELECT 1 /* ; DROP TABLE t */',
    'SELECT 1 -- ; DROP TABLE t',
    '-- leading comment\nSELECT 1;;',
    'SELECT 1; -- trailing comment',
    'SHOW TABLES; /* trailing comment */',
    'SELECT FROM WHERE',  # unparseable, left to the backend's syntax error
]
_REJECTED_STATEMENTS = [
    '',
    ';',
    '-- only a comment',
    'INSERT INTO "t" VALUES (1)',
    'UPDATE "t" SET "a" = 1',
    'DELETE FROM "t"',
    'MERGE INTO "t" USING "s" ON "t"."a" = "s"."a" WHEN MATCHED THEN DELETE',
    'DROP TABLE "t"',
    'TRUNCATE TABLE "t"',
    'CREATE TABLE "t" AS SELECT 1',
    'ALTER TABLE "t" ADD COLUMN "c" INT',
    'GRANT SELECT ON TABLE "t" TO ROLE "r"',
    'CALL "p"()',
    "EXECUTE IMMEDIATE 'DROP TABLE t'",
    'SELECT * INTO "t2" FROM "t"',
    'WITH "a" AS (SELECT 1) INSERT INTO "t" SELECT * FROM "a"',
    'SELECT 1; DROP TABLE "t"',
    'SELECT 1; SELECT 2',
    'SHOW TABLES; DROP TABLE "t"',
    'EXPLAIN; DROP TABLE "t"',
    '/* SELECT 1 */ DROP TABLE "t"',
    '-- SELECT 1\nDELETE FROM "t"',
    "SELECT 'unterminated",
    'SELECT FROM WHERE; DELETE FROM "t"',
    'SELECT x FROM (DELETE FROM "t")',
    'WITH "d" AS (DELETE FROM "t" RETURNING *) SELECT * FROM "d"',
    'BEGIN; DROP TABLE "t"; END',
    'SET x = 1',
    'SELECT 1 -- x\u2028; DROP TABLE "t"',
    'EXPLAIN DELETE FROM "t"',
    # The Snowflake pipe operator `->>` chains statements: parsed, command and fallback paths.
    'SELECT 1 ->> DELETE FROM "t"',
    'SHOW GRANTS ->> DROP TABLE "t"',
    'EXPLAIN SELECT 1 ->> DROP TABLE "t"',
    'SELECT 1 ->> SELECT 2 ->> UNDROP TABLE "t"',
    'DESCRIBE TABLE "t" ->> REVOKE ROLE "r" FROM USER "u"',
    # Unparseable statements that start like a read but carry a state change.
    'SELECT FROM WHERE COMMENT ON TABLE "t" IS \'x\'',
    'SELECT FROM WHERE USE ROLE "accountadmin"',
    'SELECT FROM WHERE COMMIT',
]


_DIALECTS = ['Snowflake', 'BigQuery']


@pytest.mark.parametrize(
    ('sql_query', 'dialect'),
    [(sql_query, dialect) for sql_query in _READ_ONLY_STATEMENTS for dialect in _DIALECTS]
    + [
        # Dialect-specific quoting keeps the smuggled statement inside one literal or identifier.
        ('SELECT $$; DROP TABLE t$$', 'Snowflake'),
        ("SELECT $1 FROM @s/dir/file.csv (FILE_FORMAT => 'csv')", 'Snowflake'),
        ('SELECT $1 FROM @"my st"/dir/f.csv', 'Snowflake'),
        ("SELECT $1 FROM @s/f.csv(FILE_FORMAT => 'x')", 'Snowflake'),
        ('SELECT $1 FROM @db."my schema".st/f.csv', 'Snowflake'),
        ('SELECT $1 FROM @%"My Table"/f.csv', 'Snowflake'),
        ('SELECT $1 FROM @~/f.csv, @s/g.csv', 'Snowflake'),
        ('SELECT ' + 'REPLACE(' * 60 + '"c"' + ", 'a', 'b')" * 60 + ' FROM "t"', 'Snowflake'),
        ('SELECT ' + '(' * 200 + '1' + ')' * 200, 'Snowflake'),  # too deep to parse, left to the backend
        ('SELECT * FROM (SELECT $1 FROM @s/a)', 'Snowflake'),
        ('SELECT * FROM `project.dataset.t;DROP TABLE t`', 'BigQuery'),
    ],
)
def test_validate_read_only_statement_allows(sql_query: str, dialect: str):
    validate_read_only_statement(sql_query, dialect)


@pytest.mark.parametrize(
    ('sql_query', 'dialect'),
    [(sql_query, dialect) for sql_query in _REJECTED_STATEMENTS for dialect in _DIALECTS]
    + [
        ('SELECT FROM WHERE UNDROP TABLE "t"', 'Snowflake'),
        # Snowflake reads an unquoted stage path up to whitespace.
        ('SELECT $1 FROM @s/a//b; DROP TABLE "t"', 'Snowflake'),
        ('SELECT $1 FROM @~/a--b; DROP TABLE "t"', 'Snowflake'),
        ('SELECT $1 FROM @s/a/*b; DROP TABLE "t"; */', 'Snowflake'),
        ('SELECT $1 FROM @"my st"/a//b; DROP TABLE "t"', 'Snowflake'),
        ('SELECT $1 FROM @db."my schema".st/a--b; DROP TABLE "t"', 'Snowflake'),
        ('SELECT $1 FROM @s/{#a//b; DROP TABLE "t"', 'Snowflake'),
        ('SELECT $1 FROM @s/a(//b; DROP TABLE "t"', 'Snowflake'),
        ('SELECT $1 FROM @s/a" ; DROP TABLE "t"; SELECT " --"', 'Snowflake'),
        ("SELECT $1 FROM @s/a' ; DROP TABLE \"t\"; SELECT ' --'", 'Snowflake'),
        ('SELECT $1 FROM @s" ; DROP TABLE "t"; SELECT " --"', 'Snowflake'),
        ('SELECT $1 FROM @s/f." ; DROP TABLE "t"; SELECT " --"', 'Snowflake'),
        ('SELECT $1 FROM @~/a." ; DROP TABLE "t"; SELECT " --"', 'Snowflake'),
        ('SELECT $1 FROM @s/a\xa0--b; DROP TABLE "t"', 'Snowflake'),  # non-ASCII whitespace is part of the path
        ("SELECT $1 FROM @s/f.csv(FILE_FORMAT=>'x')", 'Snowflake'),  # a quote needs whitespace before it
        ('EXPLAIN EXPLAIN SELECT 1', 'Snowflake'),
        ('SELECT $1 FROM @s/$$ ; DROP TABLE "t"; $$', 'Snowflake'),
        # Too deep to parse: the keyword fallback still applies.
        ('SELECT ' + '(' * 200 + '1' + ')' * 200 + ' FROM "t" WHERE x IN (DELETE FROM "t")', 'Snowflake'),
        ('SELECT ' + '(' * 200 + '1' + ')' * 200 + ' INTO "t2" FROM "t"', 'Snowflake'),
        ('SELECT 1 INTO "t" UNION SELECT 2', 'Snowflake'),
        ('(SELECT 1 INTO "t")', 'Snowflake'),
        ('SELECT * FROM (SELECT 1 INTO "t")', 'Snowflake'),
        ('SELECT $1 FROM @s/a;/* ; DROP TABLE "t"; */', 'Snowflake'),
        # sqlglot reads `{# ... #}` as a comment; Snowflake does not, BigQuery reads `#` as a line comment.
        ('SELECT 1 {# ; DROP TABLE "t"; #}', 'Snowflake'),
        ('SELECT 1 {# ->> DROP TABLE "t" #}', 'Snowflake'),
        ("SELECT 1 {# '\n; DROP TABLE d.t; SELECT '' --'", 'BigQuery'),
        ("SELECT 1 EXPORT DATA OPTIONS (uri = 'gs://b/*') AS SELECT 1", 'BigQuery'),
        # BigQuery escapes a backtick in a quoted identifier with a backslash.
        ('SELECT 1 AS `\\``; DROP TABLE d.t; SELECT 1 #`', 'BigQuery'),
        ('SELECT * FROM `p.d.t` WHERE `\\`` = 1; DELETE FROM d.t WHERE TRUE; SELECT 1 #`', 'BigQuery'),
        ('SELECT `\\``\n; TRUNCATE TABLE d.t --`', 'BigQuery'),
    ],
)
def test_validate_read_only_statement_rejects(sql_query: str, dialect: str):
    with pytest.raises(InvalidArgumentError):
        validate_read_only_statement(sql_query, dialect)


def test_validate_read_only_statement_does_not_log_sql(caplog):
    # sqlglot's unsupported-syntax warning quotes the SQL; BigQuery SHOW takes that path.
    with caplog.at_level(logging.DEBUG, logger='sqlglot'):
        validate_read_only_statement('SHOW TABLES', 'BigQuery')
    assert not [record for record in caplog.records if record.name.startswith('sqlglot')]


@pytest.mark.parametrize('dialect', _DIALECTS)
def test_validate_read_only_statement_rejects_long_query(dialect: str):
    with pytest.raises(InvalidArgumentError, match='at most'):
        validate_read_only_statement('SELECT 1' + ' ' * MAX_SQL_QUERY_LENGTH, dialect)


def test_validate_read_only_statement_is_linear():
    # 90 KB of stage references, rejected after the stage scan and before parsing: rescanning the path at each
    # reference took seconds here.
    sql_query = 'SELECT ' + ','.join(['@a'] * 30000) + '; SELECT 1'
    start = time.perf_counter()
    with pytest.raises(InvalidArgumentError, match='exactly one SQL statement'):
        validate_read_only_statement(sql_query, 'Snowflake')
    assert time.perf_counter() - start < 5


@pytest.mark.parametrize('dialect', ['Redshift', None])
def test_validate_read_only_statement_unknown_dialect(dialect: str | None):
    with pytest.raises(ValueError, match='unsupported SQL dialect'):
        validate_read_only_statement('SELECT 1', dialect)


@pytest.mark.asyncio
async def test_query_data_rejects_write_before_workspace_call(mcp_context_client: Context, mocker):
    manager = mocker.AsyncMock(WorkspaceManager)
    manager.get_sql_dialect.return_value = 'Snowflake'
    mcp_context_client.session.state[WorkspaceManager.STATE_KEY] = manager

    with pytest.raises(InvalidArgumentError, match='exactly one read-only statement'):
        await query_data('SELECT 1; DROP TABLE "t"', 'Smuggled Drop', mcp_context_client)
    manager.execute_query.assert_not_called()


@pytest.mark.asyncio
async def test_query_data_emits_progress_notification_with_job_id(mcp_context_client: Context, mocker):
    """When the client supplied a progressToken in the original tools/call, query_data must surface
    the backend job id to the client by sending a `notifications/progress` whose `params._meta`
    carries `keboola.queryJobId`, the backend name, and the absolute cancel URL. Without this,
    clients cannot cancel a long-running query out-of-band against Query Service directly.
    """
    info = JobSubmittedInfo(
        job_id='job-xyz',
        cancellation_url='https://query.keboola.com/api/v1/queries/job-xyz/cancel',
        backend='snowflake',
    )

    async def fake_execute_query(sql_query, *, max_rows, max_chars, on_job_submitted=None):
        if on_job_submitted is not None:
            await on_job_submitted(info)
        return QueryResult(status='ok', data=SqlSelectData(columns=['a'], rows=[{'a': 1}]), message=None)

    manager = mocker.AsyncMock(WorkspaceManager)
    manager.get_sql_dialect.return_value = 'Snowflake'
    manager.execute_query.side_effect = fake_execute_query
    mcp_context_client.session.state[WorkspaceManager.STATE_KEY] = manager

    mcp_context_client.request_context.meta = mocker.MagicMock()
    mcp_context_client.request_context.meta.progressToken = 'tkn-1'
    mcp_context_client.request_context.request_id = 'req-99'
    mcp_context_client.session.send_notification = AsyncMock()

    await query_data('select 1;', 'q', mcp_context_client)

    # We bypass FastMCP's ctx.send_notification() because it does not set
    # `related_request_id` -- and without that, the streamable_http router (mcp/server/
    # streamable_http.py:~1004) cannot route the notification to the originating
    # tools/call SSE stream in stateless_http mode. The notification gets silently
    # dropped onto GET_STREAM_KEY. Call the low-level session API with the request id
    # so the notification reaches the correct response stream.
    mcp_context_client.session.send_notification.assert_awaited_once()
    call_args = mcp_context_client.session.send_notification.await_args
    sent = call_args.args[0]
    assert call_args.kwargs.get('related_request_id') == 'req-99', (
        f'related_request_id missing or wrong: {call_args.kwargs!r}'
    )
    progress = sent.root if hasattr(sent, 'root') else sent
    assert isinstance(progress, ProgressNotification)
    assert progress.params.progress_token == 'tkn-1'
    on_wire = json.loads(progress.model_dump_json(by_alias=True, exclude_none=True))
    assert on_wire['method'] == 'notifications/progress'
    assert on_wire['params']['_meta'] == {
        'keboola.queryJobId': 'job-xyz',
        'keboola.backend': 'snowflake',
        'keboola.cancellationUrl': 'https://query.keboola.com/api/v1/queries/job-xyz/cancel',
    }


@pytest.mark.asyncio
async def test_query_data_skips_progress_when_no_token(mcp_context_client: Context, mocker):
    """Per MCP spec, the server must only emit progress notifications when the client provided a
    progressToken. Without one we must stay silent — sending unsolicited progress can break clients
    that strictly validate the protocol."""

    async def fake_execute_query(sql_query, *, max_rows, max_chars, on_job_submitted=None):
        # The tool should not even hand us a callback when no token is set.
        assert on_job_submitted is None
        return QueryResult(status='ok', data=SqlSelectData(columns=['a'], rows=[{'a': 1}]), message=None)

    manager = mocker.AsyncMock(WorkspaceManager)
    manager.get_sql_dialect.return_value = 'Snowflake'
    manager.execute_query.side_effect = fake_execute_query
    mcp_context_client.session.state[WorkspaceManager.STATE_KEY] = manager

    # empty_context fixture defaults meta to None, which is the "no progressToken" shape.
    assert mcp_context_client.request_context.meta is None
    mcp_context_client.session.send_notification = AsyncMock()

    await query_data('select 1;', 'q', mcp_context_client)

    mcp_context_client.session.send_notification.assert_not_called()


@pytest.mark.asyncio
async def test_query_data_skips_progress_when_request_id_missing(mcp_context_client: Context, mocker, caplog):
    """If the request id is unavailable, the streamable_http router has no way to attach the
    notification to the originating tools/call SSE stream — it would silently fall through to
    GET_STREAM_KEY (which doesn't exist in stateless_http) and be dropped. The notification
    emitter must detect this and skip emitting, logging a warning so the failure mode is visible
    instead of swallowed. The underlying query still completes normally.

    Note we null out `request_context.request_id` (not the `ctx.request_id` property, which raises
    RuntimeError when the context is missing) — that is the field the emitter actually reads.
    """
    info = JobSubmittedInfo(job_id='job-no-rid', cancellation_url='https://q/cancel', backend='snowflake')

    async def fake_execute_query(sql_query, *, max_rows, max_chars, on_job_submitted=None):
        if on_job_submitted is not None:
            await on_job_submitted(info)
        return QueryResult(status='ok', data=SqlSelectData(columns=['a'], rows=[{'a': 1}]), message=None)

    manager = mocker.AsyncMock(WorkspaceManager)
    manager.get_sql_dialect.return_value = 'Snowflake'
    manager.execute_query.side_effect = fake_execute_query
    mcp_context_client.session.state[WorkspaceManager.STATE_KEY] = manager

    mcp_context_client.request_context.meta = mocker.MagicMock()
    mcp_context_client.request_context.meta.progressToken = 'tkn-1'
    mcp_context_client.request_context.request_id = None  # the case under test
    mcp_context_client.session.send_notification = AsyncMock()

    import logging

    with caplog.at_level(logging.WARNING, logger='keboola_mcp_server.tools.sql'):
        result = await query_data('select 1;', 'q', mcp_context_client)

    # Query itself completes normally — guarding the notification must not abort the call.
    assert isinstance(result, QueryDataOutput)
    # No notification was sent (would have been dropped on GET_STREAM_KEY anyway).
    mcp_context_client.session.send_notification.assert_not_called()
    # The warning must mention the job id so the operator can correlate against Snowflake.
    assert any(
        'job-no-rid' in r.getMessage() and 'request id is unavailable' in r.getMessage() for r in caplog.records
    ), f'expected warning mentioning job_id and request id; got: {[r.getMessage() for r in caplog.records]}'


class TestWorkspaceManagerSnowflake:
    @pytest.fixture
    def context(self, keboola_client: KeboolaClient, empty_context: Context, mocker) -> Context:
        keboola_client.storage_client.workspace_list.return_value = [
            {
                'id': 1234,
                'connection': {
                    'schema': 'workspace_1234',
                    'backend': 'snowflake',
                    'user': 'user_1234',
                },
                'readOnlyStorageAccess': True,
            }
        ]

        empty_context.session.state[KeboolaClient.STATE_KEY] = keboola_client
        empty_context.session.state[WorkspaceManager.STATE_KEY] = WorkspaceManager(
            client=keboola_client, workspace_schema='workspace_1234'
        )

        return empty_context

    @pytest.mark.asyncio
    async def test_get_sql_dialect(self, context: Context):
        m = WorkspaceManager.from_state(context.session.state)
        assert await m.get_sql_dialect() == 'Snowflake'

    @pytest.mark.asyncio
    async def test_get_quoted_name(self, context: Context):
        m = WorkspaceManager.from_state(context.session.state)
        assert await m.get_quoted_name('foo') == '"foo"'

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('table', 'expected'),
        [
            (
                # table in.c-foo.bar in its own project — db_name from backendPath[0]
                {
                    'id': 'in.c-foo.bar',
                    'name': 'bar',
                    'bucket': {'id': 'in.c-foo', 'backendPath': ['db_xyz', 'in.c-foo']},
                },
                TableFqn(db_name='db_xyz', schema_name='in.c-foo', table_name='bar', quote_char='"'),
            ),
            (
                # linked (non-alias) table shared from project 153: Storage propagates the linked
                # bucket's backendPath onto the table itself, so db_name/schema come from the table's
                # own bucket.backendPath and the table name from the linked table.
                {
                    'id': 'in.c-acc.ccc',
                    'name': 'ccc',
                    'isAlias': True,
                    'bucket': {'id': 'in.c-acc', 'backendPath': ['KBC_EUW3_153', 'out.c-acc']},
                    'sourceTable': {'id': 'out.c-acc.ccc', 'project': {'id': 153}, 'isAlias': False},
                },
                TableFqn(db_name='KBC_EUW3_153', schema_name='out.c-acc', table_name='ccc', quote_char='"'),
            ),
            (
                # storage-branches: backendPath present → db_name from backendPath[0]
                {
                    'id': 'out.c-model.customers',
                    'name': 'customers',
                    'bucket': {'id': 'out.c-model', 'backendPath': ['KBC_USE4_3047', '35403_out.c-model']},
                },
                TableFqn(
                    db_name='KBC_USE4_3047', schema_name='35403_out.c-model', table_name='customers', quote_char='"'
                ),
            ),
            (
                # production bucket — db_name from backendPath[0]
                {
                    'id': 'in.c-shopify.orders',
                    'name': 'orders',
                    'bucket': {'id': 'in.c-shopify', 'backendPath': ['KBC_USE4_3047', 'in.c-shopify']},
                },
                TableFqn(db_name='KBC_USE4_3047', schema_name='in.c-shopify', table_name='orders', quote_char='"'),
            ),
            (
                # materialized alias from a linked bucket: the source table is an alias in the source
                # project (sourceTable.isAlias=True), but with materialized aliases enabled it is
                # physically present in the shared database. The table's own bucket.backendPath resolves
                # to that shared db+schema, so the FQN is queryable — db_name/schema from backendPath,
                # table name from the linked table itself.
                {
                    'id': 'in.c-acc.sample_customers_alias',
                    'name': 'sample_customers_alias',
                    'isAlias': True,
                    'bucket': {'id': 'in.c-acc', 'backendPath': ['KBC_EUW3_153', 'out.c-acc']},
                    'sourceTable': {
                        'id': 'out.c-acc.sample_customers_alias',
                        'project': {'id': 153},
                        'isAlias': True,
                    },
                },
                TableFqn(
                    db_name='KBC_EUW3_153',
                    schema_name='out.c-acc',
                    table_name='sample_customers_alias',
                    quote_char='"',
                ),
            ),
        ],
    )
    async def test_get_table_fqn(
        self,
        table: dict[str, Any],
        expected: TableFqn,
        keboola_client: KeboolaClient,
        context: Context,
        mocker,
    ):
        keboola_client.storage_client.branches_list.return_value = [{'id': 1234, 'isDefault': True}]
        mocker.patch.object(QueryServiceClient, 'create', side_effect=AssertionError('no SQL should be issued'))

        m = WorkspaceManager.from_state(context.session.state)
        info = await m.get_table_info(table)
        assert info is not None
        assert info.fqn == expected

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'table',
        [
            # no backendPath — returns None without any SQL
            {'id': 'in.c-foo.bar', 'name': 'bar'},
            # linked alias table without its own bucket.backendPath — not reachable, no FQN
            {
                'id': 'in.c-foo.bar',
                'name': 'bar',
                'sourceTable': {'project': {'id': '1234'}, 'id': 'out.c-baz.bam', 'isAlias': True},
            },
            # linked non-alias table without its own bucket.backendPath — not reachable, no FQN
            {
                'id': 'in.c-foo.bar',
                'name': 'bar',
                'sourceTable': {'project': {'id': '1234'}, 'id': 'out.c-baz.bam', 'isAlias': False},
            },
        ],
    )
    async def test_get_table_info_returns_none(
        self,
        table: dict[str, Any],
        keboola_client: KeboolaClient,
        context: Context,
        mocker,
    ):
        keboola_client.storage_client.branches_list.return_value = [{'id': 1234, 'isDefault': True}]
        mocker.patch.object(QueryServiceClient, 'create', side_effect=AssertionError('no SQL should be issued'))

        m = WorkspaceManager.from_state(context.session.state)
        info = await m.get_table_info(table)
        assert info is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('query', 'db_data', 'max_rows', 'max_chars'),
        [
            (
                'select id, name, email from user;',
                QueryResult(
                    status='ok',
                    data=SqlSelectData(
                        columns=['id', 'name', 'email'],
                        rows=[
                            {'id': 1, 'name': 'John', 'email': 'john@foo.com'},
                            {'id': 2, 'name': 'Joe', 'email': 'joe@bar.com'},
                        ],
                    ),
                ),
                None,
                None,
            ),
            (
                'select id, name, email from user;',
                QueryResult(
                    status='ok',
                    data=SqlSelectData(
                        columns=['id', 'name', 'email'],
                        rows=[
                            {'id': 1, 'name': 'John', 'email': 'john@foo.com'},
                            {'id': 2, 'name': 'Joe', 'email': 'joe@bar.com'},
                        ],
                    ),
                ),
                1,
                None,
            ),
            (
                'select id, name, email from user;',
                QueryResult(
                    status='ok',
                    data=SqlSelectData(
                        columns=['id', 'name', 'email'],
                        rows=[
                            {'id': 1, 'name': 'John', 'email': 'john@foo.com'},  # 17 characters
                            {'id': 2, 'name': 'Joe', 'email': 'joe@bar.com'},  # 16 characters
                        ],
                    ),
                ),
                None,
                20,
            ),
            (
                'create table foo (id integer, name varchar);',
                QueryResult(status='ok', message='1 table created'),
                None,
                None,
            ),
            ('bla bla bla', QueryResult(status='error', message='Invalid SQL...'), None, None),
        ],
    )
    async def test_execute_query(
        self,
        query: str,
        db_data: QueryResult,
        max_rows: int | None,
        max_chars: int | None,
        keboola_client: KeboolaClient,
        context: Context,
        mocker,
    ):
        keboola_client.storage_client.branches_list.return_value = [{'id': 1234, 'isDefault': True}]

        qsclient = mocker.AsyncMock(QueryServiceClient)
        qsclient.submit_job.return_value = 'qs-job-1234'
        qsclient.get_job_status.return_value = {
            'status': 'completed',
            'statements': [{'id': 'qs-job-statement-1234', 'status': 'completed'}],
        }
        qsclient.get_job_results.return_value = {
            'status': 'completed' if db_data.is_ok else 'failed',
            'data': [list(row.values()) for row in db_data.data.rows] if db_data.data else [],
            'columns': [{'name': col_name} for col_name in db_data.data.columns] if db_data.data else [],
            'message': db_data.message,
            'numberOfRows': len(db_data.data.rows) if db_data.data else None,
        }
        mocker.patch.object(QueryServiceClient, 'create', return_value=qsclient)

        expected = _truncate_data(db_data, max_rows, max_chars) if db_data.data is not None else db_data

        m = WorkspaceManager.from_state(context.session.state)
        actual = await m.execute_query(query, max_rows=max_rows, max_chars=max_chars)

        assert actual == expected

        keboola_client.storage_client.branches_list.assert_called_once()
        qsclient.submit_job.assert_called_once()
        qsclient.get_job_status.assert_called_once_with('qs-job-1234')
        qsclient.get_job_results.assert_called_once_with(
            'qs-job-1234', 'qs-job-statement-1234', offset=0, limit=1000 if max_rows is None else max(max_rows, 100)
        )

    @pytest.mark.asyncio
    async def test_execute_query_pagination(self, keboola_client: KeboolaClient, context: Context, mocker):
        keboola_client.storage_client.branches_list.return_value = [{'id': 1234, 'isDefault': True}]

        qsclient = mocker.AsyncMock(QueryServiceClient)
        qsclient.submit_job.return_value = 'qs-job-1234'
        qsclient.get_job_status.return_value = {
            'status': 'completed',
            'statements': [{'id': 'qs-job-statement-1234', 'status': 'completed'}],
        }
        qsclient.get_job_results.side_effect = [
            {
                'status': 'completed',
                'data': [
                    [1, 'John', 'john@foo.com'],
                    [2, 'Joe', 'joe@foo.com'],
                    [3, 'Jack', 'jack@foo.com'],
                    [4, 'Jerry', 'jerry@foo.com'],
                ],
                'columns': [{'name': 'id'}, {'name': 'name'}, {'name': 'email'}],
                'message': None,
                'numberOfRows': 10,
            },
            {
                'status': 'completed',
                'data': [
                    [5, 'James', 'james@foo.com'],
                    [6, 'Julian', 'julian@foo.com'],
                    [7, 'Jordan', 'jordan@foo.com'],
                    [8, 'Jacob', 'jacob@foo.com'],
                ],
                'columns': [{'name': 'id'}, {'name': 'name'}, {'name': 'email'}],
                'message': None,
                'numberOfRows': 10,
            },
            {
                'status': 'completed',
                'data': [
                    [9, 'Jagger', 'jagger@foo.com'],
                    [10, 'Jackson', 'jackson@foo.com'],
                ],
                'columns': [{'name': 'id'}, {'name': 'name'}, {'name': 'email'}],
                'message': None,
                'numberOfRows': 10,
            },
        ]
        mocker.patch.object(QueryServiceClient, 'create', return_value=qsclient)
        mocker.patch.object(_SnowflakeWorkspace, '_PAGE_SIZE', 4)

        m = WorkspaceManager.from_state(context.session.state)
        actual = await m.execute_query('select id, name, email from user;')
        assert actual == QueryResult(
            status='ok',
            data=SqlSelectData(
                columns=['id', 'name', 'email'],
                rows=[
                    {'id': 1, 'name': 'John', 'email': 'john@foo.com'},
                    {'id': 2, 'name': 'Joe', 'email': 'joe@foo.com'},
                    {'id': 3, 'name': 'Jack', 'email': 'jack@foo.com'},
                    {'id': 4, 'name': 'Jerry', 'email': 'jerry@foo.com'},
                    {'id': 5, 'name': 'James', 'email': 'james@foo.com'},
                    {'id': 6, 'name': 'Julian', 'email': 'julian@foo.com'},
                    {'id': 7, 'name': 'Jordan', 'email': 'jordan@foo.com'},
                    {'id': 8, 'name': 'Jacob', 'email': 'jacob@foo.com'},
                    {'id': 9, 'name': 'Jagger', 'email': 'jagger@foo.com'},
                    {'id': 10, 'name': 'Jackson', 'email': 'jackson@foo.com'},
                ],
            ),
            message='Returning 10 of 10 selected rows.',
        )

        keboola_client.storage_client.branches_list.assert_called_once()
        qsclient.submit_job.assert_called_once()
        qsclient.get_job_status.assert_called_once_with('qs-job-1234')
        qsclient.get_job_results.assert_has_calls(
            [
                call('qs-job-1234', 'qs-job-statement-1234', offset=0, limit=100),
                call('qs-job-1234', 'qs-job-statement-1234', offset=4, limit=100),
                call('qs-job-1234', 'qs-job-statement-1234', offset=8, limit=100),
            ]
        )

    @pytest.mark.asyncio
    async def test_execute_query_max_chars_stops_on_first_rejection(
        self, keboola_client: KeboolaClient, context: Context, mocker
    ):
        """
        max_chars must yield a contiguous prefix across pages: once a row would exceed the
        budget, pagination stops — later (smaller) rows that happen to fit must not sneak in.
        """
        keboola_client.storage_client.branches_list.return_value = [{'id': 1234, 'isDefault': True}]

        qsclient = mocker.AsyncMock(QueryServiceClient)
        qsclient.submit_job.return_value = 'qs-job-1234'
        qsclient.get_job_status.return_value = {
            'status': 'completed',
            'statements': [{'id': 'qs-job-statement-1234', 'status': 'completed'}],
        }
        # Page 1: John (17 chars) fits, Joe (16 chars) does not (17+16=33 > 20) → pagination
        # must stop here. The page 2 row (5 chars) would fit individually, but appending it
        # would break the contiguous-prefix semantic and must not happen.
        qsclient.get_job_results.side_effect = [
            {
                'status': 'completed',
                'data': [[1, 'John', 'john@foo.com'], [2, 'Joe', 'joe@bar.com']],
                'columns': [{'name': 'id'}, {'name': 'name'}, {'name': 'email'}],
                'message': None,
                'numberOfRows': 3,
            },
            {
                'status': 'completed',
                'data': [[3, 'X', 'x@y']],
                'columns': [{'name': 'id'}, {'name': 'name'}, {'name': 'email'}],
                'message': None,
                'numberOfRows': 3,
            },
        ]
        mocker.patch.object(QueryServiceClient, 'create', return_value=qsclient)
        mocker.patch.object(_SnowflakeWorkspace, '_PAGE_SIZE', 2)

        m = WorkspaceManager.from_state(context.session.state)
        actual = await m.execute_query('select id, name, email from user;', max_chars=20)

        assert actual.data is not None
        assert actual.data.rows == [{'id': 1, 'name': 'John', 'email': 'john@foo.com'}]
        # Page 2 must not be fetched once page 1 hit the char budget.
        qsclient.get_job_results.assert_called_once()


class TestWorkspaceManagerBigQuery:
    @pytest.fixture
    def context(self, keboola_client: KeboolaClient, empty_context: Context, mocker) -> Context:
        keboola_client.storage_client.workspace_list.return_value = [
            {
                'id': 1234,
                'connection': {
                    'schema': 'workspace_1234',
                    'backend': 'bigquery',
                    'user': json.dumps({'project_id': 'project_1234'}),
                },
                'readOnlyStorageAccess': True,
            }
        ]

        empty_context.session.state[KeboolaClient.STATE_KEY] = keboola_client
        empty_context.session.state[WorkspaceManager.STATE_KEY] = WorkspaceManager(
            client=keboola_client, workspace_schema='workspace_1234'
        )

        return empty_context

    @pytest.mark.asyncio
    async def test_get_sql_dialect(self, context: Context):
        m = WorkspaceManager.from_state(context.session.state)
        assert await m.get_sql_dialect() == 'BigQuery'

    @pytest.mark.asyncio
    async def test_get_quoted_name(self, context: Context):
        m = WorkspaceManager.from_state(context.session.state)
        assert await m.get_quoted_name('foo') == '`foo`'

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('table', 'expected', 'expected_identifier'),
        [
            (
                # storage-branches: backendPath with branch-prefixed dataset name (1 element in BQ)
                {
                    'id': 'out.c-model.customers',
                    'name': 'customers',
                    'bucket': {'id': 'out.c-model', 'backendPath': ['35403_out_c_model']},
                },
                TableFqn(
                    db_name='',
                    schema_name='35403_out_c_model',
                    table_name='customers',
                    quote_char='`',
                ),
                '`35403_out_c_model`.`customers`',
            ),
            (
                # production bucket — backendPath is single dataset name
                {
                    'id': 'in.c-shopify.orders',
                    'name': 'orders',
                    'bucket': {'id': 'in.c-shopify', 'backendPath': ['in_c_shopify']},
                },
                TableFqn(
                    db_name='',
                    schema_name='in_c_shopify',
                    table_name='orders',
                    quote_char='`',
                ),
                '`in_c_shopify`.`orders`',
            ),
            (
                # linked (non-alias) bucket — data copied to destination dataset, queryable via backendPath FQN
                {
                    'id': 'in.c-abc.customers',
                    'name': 'customers',
                    'bucket': {'id': 'in.c-abc', 'backendPath': ['in_c_abc']},
                    'sourceTable': {'project': {'id': '9999'}, 'id': 'in.c-abc.customers', 'isAlias': False},
                },
                TableFqn(
                    db_name='',
                    schema_name='in_c_abc',
                    table_name='customers',
                    quote_char='`',
                ),
                '`in_c_abc`.`customers`',
            ),
        ],
    )
    async def test_get_table_fqn(
        self,
        table: dict[str, Any],
        expected: TableFqn,
        expected_identifier: str,
        keboola_client: KeboolaClient,
        context: Context,
        mocker,
    ):
        mocker.patch.object(QueryServiceClient, 'create', side_effect=AssertionError('no SQL should be issued'))

        m = WorkspaceManager.from_state(context.session.state)
        info = await m.get_table_info(table)
        assert info is not None
        assert info.fqn == expected
        # BigQuery FQN has no project/database tier — just dataset.table.
        assert info.fqn.identifier == expected_identifier

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'table',
        [
            # no backendPath — returns None without any SQL
            {'id': 'in.c-foo.bar', 'name': 'bar'},
            # alias linked table (sourceTable.isAlias=True) — BigQuery has no cross-project sharing and
            # does not materialize aliases, so it is never queryable even when a backendPath is present
            {
                'id': 'in.c-foo.bar',
                'name': 'bar',
                'bucket': {'id': 'in.c-foo', 'backendPath': ['in_c_foo']},
                'sourceTable': {'project': {'id': '1234'}, 'id': 'out.c-baz.bam', 'isAlias': True},
            },
        ],
    )
    async def test_get_table_info_returns_none(
        self, table: dict[str, Any], keboola_client: KeboolaClient, context: Context, mocker
    ):
        mocker.patch.object(QueryServiceClient, 'create', side_effect=AssertionError('no SQL should be issued'))

        m = WorkspaceManager.from_state(context.session.state)
        info = await m.get_table_info(table)
        assert info is None

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('query', 'db_data', 'max_rows', 'max_chars'),
        [
            (
                'select id, name, email from user;',
                QueryResult(
                    status='ok',
                    data=SqlSelectData(
                        columns=['id', 'name', 'email'],
                        rows=[
                            {'id': 1, 'name': 'John', 'email': 'john@foo.com'},
                            {'id': 2, 'name': 'Joe', 'email': 'joe@bar.com'},
                        ],
                    ),
                ),
                None,
                None,
            ),
            (
                'select id, name, email from user;',
                QueryResult(
                    status='ok',
                    data=SqlSelectData(
                        columns=['id', 'name', 'email'],
                        rows=[
                            {'id': 1, 'name': 'John', 'email': 'john@foo.com'},
                            {'id': 2, 'name': 'Joe', 'email': 'joe@bar.com'},
                        ],
                    ),
                ),
                1,
                None,
            ),
            (
                'select id, name, email from user;',
                QueryResult(
                    status='ok',
                    data=SqlSelectData(
                        columns=['id', 'name', 'email'],
                        rows=[
                            {'id': 1, 'name': 'John', 'email': 'john@foo.com'},  # 17 characters
                            {'id': 2, 'name': 'Joe', 'email': 'joe@bar.com'},  # 16 characters
                        ],
                    ),
                ),
                None,
                20,
            ),
            (
                'CREATE TABLE `foo` (id INT64, name STRING);',
                QueryResult(status='ok', data=None, message='1 table created'),
                None,
                None,
            ),
            ('bla bla bla', QueryResult(status='error', data=None, message='400 Invalid SQL...'), None, None),
        ],
    )
    async def test_execute_query(
        self,
        query: str,
        db_data: QueryResult,
        max_rows: int | None,
        max_chars: int | None,
        keboola_client: KeboolaClient,
        context: Context,
        mocker,
    ):
        # BigQuery now runs queries through the backend-agnostic Query Service, just like Snowflake.
        keboola_client.storage_client.branches_list.return_value = [{'id': 1234, 'isDefault': True}]

        qsclient = mocker.AsyncMock(QueryServiceClient)
        qsclient.submit_job.return_value = 'qs-job-1234'
        qsclient.get_job_status.return_value = {
            'status': 'completed',
            'statements': [{'id': 'qs-job-statement-1234', 'status': 'completed'}],
        }
        qsclient.get_job_results.return_value = {
            'status': 'completed' if db_data.is_ok else 'failed',
            'data': [list(row.values()) for row in db_data.data.rows] if db_data.data else [],
            'columns': [{'name': col_name} for col_name in db_data.data.columns] if db_data.data else [],
            'message': db_data.message,
            'numberOfRows': len(db_data.data.rows) if db_data.data else None,
        }
        mocker.patch.object(QueryServiceClient, 'create', return_value=qsclient)

        expected = _truncate_data(db_data, max_rows, max_chars) if db_data.data is not None else db_data

        m = WorkspaceManager.from_state(context.session.state)
        actual = await m.execute_query(query, max_rows=max_rows, max_chars=max_chars)

        assert actual == expected

        keboola_client.storage_client.branches_list.assert_called_once()
        qsclient.submit_job.assert_called_once()
        qsclient.get_job_status.assert_called_once_with('qs-job-1234')
        qsclient.get_job_results.assert_called_once_with(
            'qs-job-1234', 'qs-job-statement-1234', offset=0, limit=1000 if max_rows is None else max(max_rows, 100)
        )

    @pytest.mark.parametrize(
        ('raw_message', 'expected'),
        [
            # Query Service wraps BigQuery errors as a serialized error object; we extract `Message`.
            (
                (
                    '{Location: "query"; Message: "Syntax error: Unexpected identifier \\"INVALID\\" at [1:1]"; '
                    'Reason: "invalidQuery"}'
                ),
                'Syntax error: Unexpected identifier "INVALID" at [1:1]',
            ),
            (
                (
                    '{Location: ""; Message: "Access Denied: Table foo: User does not have permission to query '
                    'table foo, or perhaps it does not exist."; Reason: "accessDenied"}'
                ),
                (
                    'Access Denied: Table foo: User does not have permission to query table foo, '
                    'or perhaps it does not exist.'
                ),
            ),
            # A plain message (no wrapper) is passed through unchanged.
            ('400 Invalid SQL...', '400 Invalid SQL...'),
            (None, None),
        ],
        ids=['syntax_error', 'access_denied', 'plain_message', 'none'],
    )
    def test_format_error_message_unwraps_bigquery_error(self, raw_message: str | None, expected: str | None):
        workspace = _BigQueryWorkspace(
            workspace_id=1234, dataset_id='workspace_1234', project_id='project_1234', client=Mock(spec=KeboolaClient)
        )
        assert workspace._format_error_message(raw_message) == expected


class TestQueryCancellation:
    """Tests for query cancellation on timeout."""

    @pytest.fixture
    def snowflake_context(self, keboola_client: KeboolaClient, empty_context: Context) -> Context:
        """Context with Snowflake workspace."""
        keboola_client.storage_client.workspace_list.return_value = [
            {
                'id': 1234,
                'connection': {
                    'schema': 'workspace_1234',
                    'backend': 'snowflake',
                    'user': 'user_1234',
                },
                'readOnlyStorageAccess': True,
            }
        ]
        empty_context.session.state[KeboolaClient.STATE_KEY] = keboola_client
        empty_context.session.state[WorkspaceManager.STATE_KEY] = WorkspaceManager(
            client=keboola_client, workspace_schema='workspace_1234'
        )
        return empty_context

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('cancel_succeeds', 'final_cancel_status', 'expected_in_error'),
        [
            # Successful cancellation
            (True, 'canceled', 'has been cancelled'),
            # Cancellation called but query still processing (timeout during polling)
            (True, 'processing', 'could not be confirmed'),
            # Cancellation API fails
            (False, None, 'could not be confirmed'),
        ],
        ids=['cancel_success', 'cancel_timeout', 'cancel_fails'],
    )
    async def test_timeout_triggers_cancellation(
        self,
        snowflake_context: Context,
        keboola_client: KeboolaClient,
        mocker,
        cancel_succeeds: bool,
        final_cancel_status: str | None,
        expected_in_error: str,
    ) -> None:
        """Test that query timeout triggers cancellation with various outcomes."""
        keboola_client.storage_client.branches_list.return_value = [{'id': 1234, 'isDefault': True}]

        qsclient = mocker.AsyncMock(QueryServiceClient)
        qsclient.submit_job.return_value = 'qs-job-timeout-123'

        # Simulate timeout by always returning 'processing'
        status_responses = [
            {'status': 'processing', 'statements': [{'id': 'stmt-1'}]}
        ] * 5  # Just enough for main query loop before timeout

        if cancel_succeeds:
            qsclient.cancel_job.return_value = {}
            # After cancel, change status
            if final_cancel_status:
                status_responses.append({'status': final_cancel_status})
        else:
            qsclient.cancel_job.side_effect = Exception('Cancel API failed')

        qsclient.get_job_status.side_effect = status_responses

        mocker.patch.object(QueryServiceClient, 'create', return_value=qsclient)
        mocker.patch.object(_SnowflakeWorkspace, '_QUERY_TIMEOUT', 2.0)  # 2 second timeout for test

        m = WorkspaceManager.from_state(snowflake_context.session.state)

        with pytest.raises(RuntimeError, match=expected_in_error):
            await m.execute_query('SELECT * FROM slow_table')

        # Verify cancellation was attempted
        qsclient.cancel_job.assert_called_once()
        call_args = qsclient.cancel_job.call_args
        assert call_args.args[0] == 'qs-job-timeout-123'  # job_id is first positional arg
        assert 'timeout' in call_args.kwargs['reason'].lower()

    @pytest.mark.asyncio
    async def test_cancel_job_method(self, mocker) -> None:
        """Test QueryServiceClient.cancel_job() sends correct request."""
        from keboola_mcp_server.clients.base import RawKeboolaClient

        raw_client = mocker.AsyncMock(RawKeboolaClient)
        raw_client.post.return_value = {'status': 'canceling'}

        qsclient = QueryServiceClient(raw_client=raw_client, branch_id='1234')

        result = await qsclient.cancel_job('job-abc-123', reason='Test cancellation')

        raw_client.post.assert_called_once_with(
            endpoint='queries/job-abc-123/cancel', data={'reason': 'Test cancellation'}, params=None, timeout=None
        )
        assert result == {'status': 'canceling'}

    @staticmethod
    def _workspace_credentials_403() -> httpx.HTTPStatusError:
        request = httpx.Request('POST', 'https://query.example.com/api/v1/branches/1234/workspaces/ws1/queries')
        response = httpx.Response(403, request=request, text='403 Failed to get workspace credentials')
        return httpx.HTTPStatusError('403 Failed to get workspace credentials', request=request, response=response)

    @pytest.mark.asyncio
    async def test_submit_job_retries_on_workspace_credentials_403(self, mocker) -> None:
        """submit_job retries a transient QS 403 (own deadline shorter than Connection's) up to 3x."""
        from keboola_mcp_server.clients.base import RawKeboolaClient

        mocker.patch('keboola_mcp_server.clients.query.asyncio.sleep', new=AsyncMock())
        raw_client = mocker.AsyncMock(RawKeboolaClient)
        raw_client.post.side_effect = [
            self._workspace_credentials_403(),
            self._workspace_credentials_403(),
            {'queryJobId': 'qs-job-retried'},
        ]

        qsclient = QueryServiceClient(raw_client=raw_client, branch_id='1234')
        job_id = await qsclient.submit_job(statements=['SELECT 1'], workspace_id='ws1')

        assert job_id == 'qs-job-retried'
        assert raw_client.post.call_count == 3

    @pytest.mark.asyncio
    async def test_submit_job_raises_after_exhausting_credentials_403_retries(self, mocker) -> None:
        """submit_job gives up and raises once all retry attempts return the same transient 403."""
        from keboola_mcp_server.clients.base import RawKeboolaClient

        mocker.patch('keboola_mcp_server.clients.query.asyncio.sleep', new=AsyncMock())
        raw_client = mocker.AsyncMock(RawKeboolaClient)
        raw_client.post.side_effect = [self._workspace_credentials_403() for _ in range(3)]

        qsclient = QueryServiceClient(raw_client=raw_client, branch_id='1234')
        with pytest.raises(httpx.HTTPStatusError, match='workspace credentials'):
            await qsclient.submit_job(statements=['SELECT 1'], workspace_id='ws1')

        assert raw_client.post.call_count == 3

    @pytest.mark.asyncio
    async def test_submit_job_does_not_retry_unrelated_403(self, mocker) -> None:
        """A 403 unrelated to workspace credentials (e.g. real auth failure) is not retried."""
        from keboola_mcp_server.clients.base import RawKeboolaClient

        request = httpx.Request('POST', 'https://query.example.com/api/v1/branches/1234/workspaces/ws1/queries')
        response = httpx.Response(403, request=request, text='403 Forbidden: invalid token')
        raw_client = mocker.AsyncMock(RawKeboolaClient)
        raw_client.post.side_effect = httpx.HTTPStatusError(
            '403 Forbidden: invalid token', request=request, response=response
        )

        qsclient = QueryServiceClient(raw_client=raw_client, branch_id='1234')
        with pytest.raises(httpx.HTTPStatusError, match='invalid token'):
            await qsclient.submit_job(statements=['SELECT 1'], workspace_id='ws1')

        assert raw_client.post.call_count == 1

    @pytest.mark.asyncio
    async def test_cancellation_polling_multiple_checks(
        self, snowflake_context: Context, keboola_client: KeboolaClient, mocker
    ) -> None:
        """Verify cancellation polling makes multiple status checks until terminal state."""
        keboola_client.storage_client.branches_list.return_value = [{'id': 1234, 'isDefault': True}]

        qsclient = mocker.AsyncMock(QueryServiceClient)
        qsclient.submit_job.return_value = 'qs-job-polling-123'

        # Simulate timeout by always returning 'processing'
        status_responses = [{'status': 'processing', 'statements': [{'id': 'stmt-1'}]}] * 5

        # After timeout, simulate cancellation polling: 'canceling' 3 times, then 'canceled'
        cancel_status_responses = [
            {'status': 'canceling'},
            {'status': 'canceling'},
            {'status': 'canceling'},
            {'status': 'canceled'},
        ]

        qsclient.cancel_job.return_value = {}
        qsclient.get_job_status.side_effect = status_responses + cancel_status_responses

        mocker.patch.object(QueryServiceClient, 'create', return_value=qsclient)
        mocker.patch.object(_SnowflakeWorkspace, '_QUERY_TIMEOUT', 2.0)  # 2 second timeout for test

        m = WorkspaceManager.from_state(snowflake_context.session.state)

        with pytest.raises(RuntimeError, match='has been cancelled'):
            await m.execute_query('SELECT * FROM slow_table')

        # Verify cancellation was attempted
        qsclient.cancel_job.assert_called_once()

        # Verify multiple status checks during cancellation polling
        # We verify proper polling occurred by checking the total call count
        # (status_responses during query + cancel_status_responses during cancellation)
        assert qsclient.get_job_status.call_count == len(status_responses) + len(cancel_status_responses)

    @pytest.mark.asyncio
    async def test_cancellation_polling_timeout(
        self, snowflake_context: Context, keboola_client: KeboolaClient, mocker
    ) -> None:
        """Verify cancellation polling stops after 30s if job stays in 'canceling' state."""
        keboola_client.storage_client.branches_list.return_value = [{'id': 1234, 'isDefault': True}]

        qsclient = mocker.AsyncMock(QueryServiceClient)
        qsclient.submit_job.return_value = 'qs-job-polling-timeout-123'

        # Simulate timeout by always returning 'processing'
        status_responses = [{'status': 'processing', 'statements': [{'id': 'stmt-1'}]}] * 5

        # After cancel, return 'canceling' indefinitely
        cancel_status_responses = [{'status': 'canceling'}] * 1000

        qsclient.cancel_job.return_value = {}
        qsclient.get_job_status.side_effect = status_responses + cancel_status_responses

        mocker.patch.object(QueryServiceClient, 'create', return_value=qsclient)
        mocker.patch.object(_SnowflakeWorkspace, '_QUERY_TIMEOUT', 2.0)  # 2 second timeout for test
        mocker.patch.object(_SnowflakeWorkspace, '_CANCELLATION_TIMEOUT', 1.0)  # 1 second cancellation timeout

        m = WorkspaceManager.from_state(snowflake_context.session.state)

        with pytest.raises(RuntimeError, match='could not be confirmed'):
            await m.execute_query('SELECT * FROM slow_table')

        # Verify cancellation was attempted
        qsclient.cancel_job.assert_called_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ('exception_type', 'exception_msg'),
        [
            (ConnectionError, 'Network connection lost'),
            (TimeoutError, 'API request timed out'),
            (Exception, 'Unexpected API error'),
        ],
        ids=['connection_error', 'timeout_error', 'generic_error'],
    )
    async def test_cancellation_polling_network_failure(
        self,
        snowflake_context: Context,
        keboola_client: KeboolaClient,
        mocker,
        exception_type: type[Exception],
        exception_msg: str,
    ) -> None:
        """Verify network failures during cancellation polling are handled gracefully."""
        keboola_client.storage_client.branches_list.return_value = [{'id': 1234, 'isDefault': True}]

        qsclient = mocker.AsyncMock(QueryServiceClient)
        qsclient.submit_job.return_value = 'qs-job-network-fail-123'

        # Simulate timeout by always returning 'processing'
        status_responses = [{'status': 'processing', 'statements': [{'id': 'stmt-1'}]}] * 5

        qsclient.cancel_job.return_value = {}
        # After cancel, get_job_status raises exception
        qsclient.get_job_status.side_effect = status_responses + [exception_type(exception_msg)]

        mocker.patch.object(QueryServiceClient, 'create', return_value=qsclient)
        mocker.patch.object(_SnowflakeWorkspace, '_QUERY_TIMEOUT', 2.0)  # 2 second timeout for test

        m = WorkspaceManager.from_state(snowflake_context.session.state)

        with pytest.raises(RuntimeError, match='could not be confirmed'):
            await m.execute_query('SELECT * FROM slow_table')

        # Verify cancellation was attempted
        qsclient.cancel_job.assert_called_once()

    @pytest.mark.asyncio
    async def test_query_completes_during_cancellation(
        self, snowflake_context: Context, keboola_client: KeboolaClient, mocker
    ) -> None:
        """Test edge case where query completes successfully during cancellation polling."""
        keboola_client.storage_client.branches_list.return_value = [{'id': 1234, 'isDefault': True}]

        qsclient = mocker.AsyncMock(QueryServiceClient)
        qsclient.submit_job.return_value = 'qs-job-completes-123'

        # Simulate timeout by always returning 'processing'
        status_responses = [{'status': 'processing', 'statements': [{'id': 'stmt-1'}]}] * 5

        # After cancel, status becomes 'completed', then one more completed (for break from loop)
        cancel_status_responses = [
            {'status': 'completed', 'statements': [{'id': 'stmt-1'}]},
            {'status': 'completed', 'statements': [{'id': 'stmt-1'}]},
        ]

        qsclient.cancel_job.return_value = {}
        qsclient.get_job_status.side_effect = status_responses + cancel_status_responses
        qsclient.get_job_results.return_value = {
            'status': 'completed',
            'message': 'Query completed during cancellation',
            'columns': [{'name': 'col1'}],
            'data': [['value1']],
        }

        mocker.patch.object(QueryServiceClient, 'create', return_value=qsclient)
        mocker.patch.object(_SnowflakeWorkspace, '_QUERY_TIMEOUT', 2.0)  # 2 second timeout for test

        m = WorkspaceManager.from_state(snowflake_context.session.state)

        # Should return results successfully (query completed, even though it exceeded timeout)
        result = await m.execute_query('SELECT * FROM slow_table')

        # Verify query completed successfully
        assert result.is_ok
        assert result.data is not None
        assert result.data.columns == ['col1']

        # Verify cancellation was attempted
        qsclient.cancel_job.assert_called_once()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        'terminal_status',
        ['failed', 'canceled', 'cancelled'],
        ids=['status_failed', 'status_canceled', 'status_cancelled'],
    )
    async def test_cancellation_polling_terminal_statuses(
        self,
        snowflake_context: Context,
        keboola_client: KeboolaClient,
        mocker,
        terminal_status: str,
    ) -> None:
        """Verify cancellation polling recognizes all terminal status types."""
        keboola_client.storage_client.branches_list.return_value = [{'id': 1234, 'isDefault': True}]

        qsclient = mocker.AsyncMock(QueryServiceClient)
        qsclient.submit_job.return_value = 'qs-job-terminal-123'

        # Simulate timeout by always returning 'processing'
        status_responses = [{'status': 'processing', 'statements': [{'id': 'stmt-1'}]}] * 5

        # After cancel, return terminal_status
        cancel_status_responses = [{'status': terminal_status}]

        qsclient.cancel_job.return_value = {}
        qsclient.get_job_status.side_effect = status_responses + cancel_status_responses

        mocker.patch.object(QueryServiceClient, 'create', return_value=qsclient)
        mocker.patch.object(_SnowflakeWorkspace, '_QUERY_TIMEOUT', 2.0)  # 2 second timeout for test

        m = WorkspaceManager.from_state(snowflake_context.session.state)

        with pytest.raises(RuntimeError, match='has been cancelled'):
            await m.execute_query('SELECT * FROM slow_table')

        # Verify cancellation was attempted
        qsclient.cancel_job.assert_called_once()

    @pytest.mark.asyncio
    async def test_query_data_cancels_on_http_disconnect(self, mcp_context_client: Context, mocker) -> None:
        """When the underlying HTTP request disconnects mid-flight, `query_data` must
        cancel the workspace task so its CancelledError branch can fire `cancel_job`."""

        # Workspace task that never completes — simulates a long-running query.
        async def never_returns(*_a, **_kw):
            await asyncio.Event().wait()

        manager = AsyncMock(WorkspaceManager)
        manager.get_sql_dialect.return_value = 'Snowflake'
        manager.execute_query.side_effect = never_returns
        mcp_context_client.session.state[WorkspaceManager.STATE_KEY] = manager

        # Fake HTTP request: not disconnected for the first poll, then disconnected.
        fake_request = MagicMock()
        disconnect_states = iter([False, True])
        fake_request.is_disconnected = AsyncMock(side_effect=lambda: next(disconnect_states))
        mocker.patch('keboola_mcp_server.tools.sql.get_http_request_or_none', return_value=fake_request)
        # Speed the poll up so the test doesn't have to wait a full second.
        mocker.patch('keboola_mcp_server.tools.sql._DISCONNECT_POLL_INTERVAL', 0.01)

        # A disconnect surfaces as a plain ValueError (not CancelledError) so it stays on the
        # `@tool_errors` path — logged as an error, not a success, and a response reaches the client.
        with pytest.raises(ValueError, match='Query was cancelled'):
            await query_data('SELECT 1', 'test', mcp_context_client)

        manager.execute_query.assert_called_once()

    @pytest.mark.asyncio
    async def test_query_data_logs_when_disconnect_watcher_raises(
        self, mcp_context_client: Context, mocker, caplog
    ) -> None:
        """If the disconnect watcher finishes with an exception (rather than returning on a
        detected disconnect), `query_data` must still cancel the query and surface the watcher
        error in the logs — never leak a "Task exception was never retrieved" warning."""

        async def never_returns(*_a, **_kw):
            await asyncio.Event().wait()

        manager = AsyncMock(WorkspaceManager)
        manager.get_sql_dialect.return_value = 'Snowflake'
        manager.execute_query.side_effect = never_returns
        mcp_context_client.session.state[WorkspaceManager.STATE_KEY] = manager

        async def boom(*_a, **_kw):
            raise RuntimeError('watcher blew up')

        # An HTTP request must be bound for the watcher race to run at all.
        mocker.patch('keboola_mcp_server.tools.sql.get_http_request_or_none', return_value=MagicMock())
        mocker.patch('keboola_mcp_server.tools.sql._watch_for_http_disconnect', side_effect=boom)

        with caplog.at_level('WARNING'), pytest.raises(ValueError, match='Query was cancelled'):
            await query_data('SELECT 1', 'test', mcp_context_client)

        manager.execute_query.assert_called_once()
        assert any('disconnect watcher' in r.message for r in caplog.records)

    @pytest.mark.asyncio
    async def test_query_data_propagates_cancel_during_post_query_drain(
        self, mcp_context_client: Context, mocker
    ) -> None:
        """If `query_data` is cancelled while draining the disconnect watcher after the query
        completed, the `CancelledError` must propagate (not be swallowed by `_cancel_and_drain`
        and cause a result to be returned), while the shielded drain still runs to completion."""
        manager = AsyncMock(WorkspaceManager)
        manager.get_sql_dialect.return_value = 'Snowflake'
        manager.execute_query.return_value = QueryResult(
            status='ok',
            data=SqlSelectData(columns=['a'], rows=[{'a': 1}]),
            message=None,
        )
        mcp_context_client.session.state[WorkspaceManager.STATE_KEY] = manager
        # HTTP mode with a request that never disconnects: the query wins the race, leaving the
        # disconnect watcher as the pending task drained once the query completes.
        fake_request = MagicMock()
        fake_request.is_disconnected = AsyncMock(return_value=False)
        mocker.patch('keboola_mcp_server.tools.sql.get_http_request_or_none', return_value=fake_request)

        drain_started = asyncio.Event()
        drain_finished = asyncio.Event()
        release = asyncio.Event()

        async def slow_drain(task: asyncio.Task) -> None:
            task.cancel()
            drain_started.set()
            await release.wait()
            # Mirror the real `_cancel_and_drain`: actually await the cancelled task so it does
            # not linger as a pending task and emit "Task exception was never retrieved" warnings.
            with contextlib.suppress(asyncio.CancelledError):
                await task
            drain_finished.set()

        mocker.patch('keboola_mcp_server.tools.sql._cancel_and_drain', side_effect=slow_drain)

        task = asyncio.create_task(query_data('SELECT 1', 'test', mcp_context_client))
        # Wait until query_data reaches the shielded post-query drain, then cancel it there.
        await asyncio.wait_for(drain_started.wait(), timeout=1.0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        # The shield kept the drain alive: let it complete and confirm it finished despite the
        # outer cancellation that already propagated out of query_data.
        release.set()
        await asyncio.wait_for(drain_finished.wait(), timeout=1.0)

    @pytest.mark.asyncio
    async def test_query_data_no_disconnect_watcher_in_stdio_mode(self, mcp_context_client: Context, mocker) -> None:
        """When there is no HTTP request bound (stdio transport), the disconnect race is skipped
        entirely and the query runs directly to completion."""
        manager = AsyncMock(WorkspaceManager)
        manager.get_sql_dialect.return_value = 'Snowflake'
        manager.execute_query.return_value = QueryResult(
            status='ok',
            data=SqlSelectData(columns=['a'], rows=[{'a': 1}]),
            message=None,
        )
        mcp_context_client.session.state[WorkspaceManager.STATE_KEY] = manager

        mocker.patch('keboola_mcp_server.tools.sql.get_http_request_or_none', return_value=None)

        result = await query_data('SELECT 1', 'test', mcp_context_client)
        assert isinstance(result, QueryDataOutput)
        assert result.csv_data == 'a\r\n1\r\n'

    @pytest.mark.asyncio
    async def test_watch_for_http_disconnect_treats_errors_as_connected(self, mocker) -> None:
        """A transient is_disconnected() failure must not be treated as a disconnect."""
        fake_request = MagicMock()
        # First call errors (still treated as connected); second call signals disconnect.
        fake_request.is_disconnected = AsyncMock(side_effect=[RuntimeError('asgi hiccup'), True])

        await asyncio.wait_for(_watch_for_http_disconnect(fake_request, poll_interval=0.01), timeout=1.0)
        assert fake_request.is_disconnected.await_count == 2

    @pytest.mark.asyncio
    async def test_query_completes_just_before_timeout(
        self, snowflake_context: Context, keboola_client: KeboolaClient, mocker
    ) -> None:
        """Verify that a completed query is properly returned and no RuntimeError is raised."""
        keboola_client.storage_client.branches_list.return_value = [{'id': 1234, 'isDefault': True}]

        qsclient = mocker.AsyncMock(QueryServiceClient)
        qsclient.submit_job.return_value = 'qs-job-success-123'

        # Return 'processing' a few times, then 'completed' before timeout
        status_responses = [
            {'status': 'processing', 'statements': [{'id': 'stmt-1'}]},
            {'status': 'processing', 'statements': [{'id': 'stmt-1'}]},
            {'status': 'completed', 'statements': [{'id': 'stmt-1'}]},
        ]

        qsclient.cancel_job.return_value = {}
        qsclient.get_job_status.side_effect = status_responses
        qsclient.get_job_results.return_value = {
            'status': 'completed',
            'message': 'Query completed',
            'columns': [{'name': 'col1'}],
            'data': [['value1']],
        }

        mocker.patch.object(QueryServiceClient, 'create', return_value=qsclient)
        mocker.patch.object(_SnowflakeWorkspace, '_QUERY_TIMEOUT', 300.0)  # Normal 5-minute timeout

        m = WorkspaceManager.from_state(snowflake_context.session.state)

        result = await m.execute_query('SELECT col1 FROM fast_table')

        # Query should succeed normally
        assert result.is_ok
        assert result.data is not None
        assert result.data.columns == ['col1']

        # Verify cancellation was NOT called
        qsclient.cancel_job.assert_not_called()


@pytest.mark.asyncio
async def test_a_failed_query_says_which_tables_are_left_out(mcp_context_client: Context, mocker):
    manager = mocker.AsyncMock(WorkspaceManager)
    manager.get_sql_dialect.return_value = 'Snowflake'
    manager.execute_query.return_value = QueryResult(status='error', data=None, message='Object does not exist')
    manager.data_scope_notes.return_value = ['These tables are left out, they could not be added now: in.c-a.one.']
    mcp_context_client.session.state[WorkspaceManager.STATE_KEY] = manager

    with pytest.raises(ValueError, match='Object does not exist These tables are left out.*in.c-a.one'):
        await query_data('SELECT 1', 'Left out', mcp_context_client)
