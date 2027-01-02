import asyncio
import contextlib
import csv
import logging
import re
import threading
from collections.abc import Awaitable, Iterator, Mapping
from io import StringIO
from typing import Annotated, ClassVar

import sqlglot
from fastmcp import Context, FastMCP
from mcp.types import (
    ProgressNotification,
    ProgressNotificationParams,
    ProgressToken,
    ToolAnnotations,
)
from pydantic import BaseModel, Field
from sqlglot import exp
from sqlglot.dialects.bigquery import BigQuery
from sqlglot.dialects.snowflake import Snowflake
from sqlglot.errors import ParseError, TokenError
from sqlglot.tokens import Token, TokenType
from starlette.requests import Request

from keboola_mcp_server.clients.base import InvalidArgumentError
from keboola_mcp_server.errors import tool_errors
from keboola_mcp_server.mcp import PlainFunctionTool as FunctionTool
from keboola_mcp_server.mcp import get_http_request_or_none
from keboola_mcp_server.workspace import JobSubmittedInfo, QueryResult, SqlSelectData, WorkspaceManager

LOG = logging.getLogger(__name__)

SQL_TOOLS_TAG = 'sql'
MAX_ROWS = 10_000
MAX_CHARS = 50_000
# How often to check whether the HTTP client has disconnected during a long query.
# Mirrors the 1 s job-poll cadence in `_Workspace.execute_query`.
_DISCONNECT_POLL_INTERVAL = 1.0


class _BackendBigQuery(BigQuery):
    class Tokenizer(BigQuery.Tokenizer):
        # BigQuery applies the string escapes to quoted identifiers too; sqlglot's BigQuery tokenizer does not, so
        # it would end the identifier at `\`` and see a different statement than BigQuery runs.
        IDENTIFIER_ESCAPES: ClassVar[list[str]] = ['\\']


# Workspace dialect names (`WorkspaceManager.get_sql_dialect`) mapped to sqlglot dialects.
_SQLGLOT_DIALECTS: dict[str, type[sqlglot.Dialect] | str] = {'snowflake': 'snowflake', 'bigquery': _BackendBigQuery}
_EXPLAIN_OPTIONS = re.compile(r'^\s*USING\s+\w+\s', re.IGNORECASE)
# sqlglot ends line comments only at \n and \r; reject other line breaks a backend might end them at.
_UNUSUAL_LINE_BREAKS = re.compile('[\x0b\x0c\x85\u2028\u2029]')
# Longer SQL is rejected before it is checked, which keeps the check's time bounded.
MAX_SQL_QUERY_LENGTH = 2_000_000  # above the longest statement observed in query_data, about 1.6 MB
# Snowflake reads an unquoted stage path up to whitespace, sqlglot reads it as tokens. Where the two could disagree,
# fail closed: outside quoted names in the stage-name part, a path must not contain a quote, `$$` or a comment start.
_QUOTED_NAME = r'"(?:[^"]|"")*"'
_UNQUOTED_NAME = r'[^ \t\n\r/."\']*'
_STAGE_PATH = re.compile(
    rf'(?P<name>[~%]?(?:{_QUOTED_NAME}|{_UNQUOTED_NAME})(?:\.(?:{_QUOTED_NAME}|{_UNQUOTED_NAME}))*)(?P<rest>[^ \t\n\r]*)'
)
_QUOTED_NAME_RE = re.compile(_QUOTED_NAME)
_UNSAFE_IN_STAGE_PATH = ('"', "'", '$$', '//', '--', '/*')
_READ_ONLY_EXPRESSIONS = (exp.Select, exp.SetOperation, exp.Subquery, exp.Show, exp.Describe)
# Statements sqlglot cannot model fully are parsed as `exp.Command` named by their first keyword.
_READ_ONLY_COMMANDS = frozenset({'SHOW', 'DESCRIBE', 'DESC'})
_WRITE_EXPRESSIONS = (exp.Insert, exp.Update, exp.Delete, exp.Merge, exp.Create, exp.Drop, exp.Alter, exp.Command)
_READ_ONLY_FIRST_TOKENS = frozenset(
    {TokenType.SELECT, TokenType.WITH, TokenType.SHOW, TokenType.DESCRIBE, TokenType.DESC, TokenType.L_PAREN}
)
_WRITE_TOKENS = frozenset(
    {
        TokenType.INSERT,
        TokenType.INTO,  # SELECT ... INTO, which the parsed path rejects too
        TokenType.UPDATE,
        TokenType.DELETE,
        TokenType.MERGE,
        TokenType.CREATE,
        TokenType.DROP,
        TokenType.UNDROP,
        TokenType.ALTER,
        TokenType.TRUNCATE,
        TokenType.GRANT,
        TokenType.REVOKE,
        TokenType.COMMENT,
        TokenType.COPY,
        TokenType.EXPORT,
        TokenType.LOAD,
        TokenType.PUT,
        TokenType.SET,
        TokenType.USE,
        TokenType.BEGIN,
        TokenType.COMMIT,
        TokenType.ROLLBACK,
        TokenType.EXECUTE,
        TokenType.COMMAND,
    }
)
_NOT_READ_ONLY_MSG = (
    'query_data runs exactly one read-only statement: SELECT, WITH ... SELECT, SHOW, DESCRIBE or EXPLAIN. '
    'Writes and other statements are not allowed; use a transformation to modify data.'
)


def _expand_commands(dialect: sqlglot.Dialect, tokens: list[Token]) -> list[Token]:
    """The tokenizer keeps everything after a command keyword (`EXPLAIN`, BigQuery `SHOW`) as one raw string;
    tokenize that string too, so the checks see what follows the keyword. One level only, which keeps the check
    linear; a command nested in a command is rejected."""
    expanded: list[Token] = []
    commands = dialect.tokenizer_class.COMMANDS
    for i, token in enumerate(tokens):
        if i > 0 and tokens[i - 1].token_type in commands and token.token_type == TokenType.STRING:
            inner = dialect.tokenize(token.text)
            if any(t.token_type in commands for t in inner):
                raise InvalidArgumentError(f'Nested commands are not allowed. {_NOT_READ_ONLY_MSG}')
            expanded.extend(inner)
        else:
            expanded.append(token)
    return expanded


def _check_stage_paths(sql_query: str, tokens: list[Token]) -> None:
    """Rejects Snowflake stage paths that sqlglot might read differently from Snowflake (see `_STAGE_PATH`).
    Every character is scanned at most once."""
    scanned_until = 0
    for token in tokens:
        if token.token_type != TokenType.PARAMETER or token.text != '@' or token.start < scanned_until:
            continue
        path = _STAGE_PATH.match(sql_query, token.end + 1)
        scanned_until = path.end()
        unquoted = _QUOTED_NAME_RE.sub('x', path.group('name')) + path.group('rest')
        if any(unsafe in unquoted for unsafe in _UNSAFE_IN_STAGE_PATH):
            raise InvalidArgumentError(
                'Stage paths must not contain quotes, $$ or comment starts (//, --, /*) outside quoted stage names; '
                'put whitespace between the path and what follows it.'
            )


def _is_read_only_expression(expression: exp.Expression, tokens: list[Token]) -> bool:
    if isinstance(expression, exp.Command):
        # sqlglot keeps the rest of an unmodelled statement as raw text, so check its tokens instead.
        return expression.name.upper() in _READ_ONLY_COMMANDS and not any(
            token.token_type in _WRITE_TOKENS for token in tokens[1:]
        )
    if not isinstance(expression, _READ_ONLY_EXPRESSIONS):
        return False
    if expression.find(exp.Into) is not None:
        return False  # SELECT ... INTO creates a table, also inside a union or subquery
    # Data-modifying CTEs or subqueries.
    return expression.find(*_WRITE_EXPRESSIONS) is None


def _is_read_only_tokens(tokens: list[Token]) -> bool:
    """Keyword check for a single statement sqlglot cannot parse, so that valid SQL beyond its grammar is
    left to the backend instead of being rejected here.

    Allowing by default is safe only because a single Snowflake or BigQuery statement that starts with one of
    `_READ_ONLY_FIRST_TOKENS` cannot run another statement except through the `->>` pipe (rejected before this
    check) or a keyword in `_WRITE_TOKENS`. Re-check that before allowing another first token here.
    """
    if tokens[0].token_type not in _READ_ONLY_FIRST_TOKENS:
        return False
    return not any(token.token_type in _WRITE_TOKENS for token in tokens[1:])


class _QuietSqlglotFilter(logging.Filter):
    """Drops sqlglot records while the current thread checks a query: sqlglot's 'unsupported syntax' warning quotes
    the user's SQL for an allowed SHOW or DESCRIBE. Thread-local, because the check runs in worker threads."""

    def __init__(self) -> None:
        super().__init__()
        self._state = threading.local()

    def filter(self, record: logging.LogRecord) -> bool:
        return not getattr(self._state, 'active', False)

    @contextlib.contextmanager
    def active(self) -> Iterator[None]:
        self._state.active = True
        try:
            yield
        finally:
            self._state.active = False


_QUIET_SQLGLOT = _QuietSqlglotFilter()
logging.getLogger('sqlglot').addFilter(_QUIET_SQLGLOT)


def validate_read_only_statement(sql_query: str, sql_dialect: str | None) -> None:
    """Raises `InvalidArgumentError` unless `sql_query` is exactly one SELECT, WITH ... SELECT, SHOW, DESCRIBE
    or EXPLAIN statement in the given workspace dialect.

    The sqlglot tokenizer drops comments and keeps string literals and quoted identifiers whole, so statements
    smuggled in either are not counted. This is not a sandbox: side effects inside a SELECT (procedures,
    `SYSTEM$` functions) are limited by the workspace's database role.
    """
    if (sqlglot_dialect := _SQLGLOT_DIALECTS.get((sql_dialect or '').lower())) is None:
        raise ValueError(f'Cannot check SQL statements for the unsupported SQL dialect "{sql_dialect}".')
    if len(sql_query) > MAX_SQL_QUERY_LENGTH:
        raise InvalidArgumentError(
            f'The SQL query is {len(sql_query)} characters long; query_data accepts at most {MAX_SQL_QUERY_LENGTH}.'
        )
    if _UNUSUAL_LINE_BREAKS.search(sql_query):
        raise InvalidArgumentError(f'The SQL query contains an unsupported line break character. {_NOT_READ_ONLY_MSG}')
    dialect = sqlglot.Dialect.get_or_raise(sqlglot_dialect)
    # sqlglot treats `{# ... #}` as a (Jinja) comment in every dialect; neither backend does. On BigQuery `#` starts
    # a line comment, which `{ #` keeps; on Snowflake `#` is no comment, and `{x` keeps the stage-path scan whole.
    jinja_comment = '{ #' if isinstance(dialect, BigQuery) else '{x'
    try:
        _validate_statement(dialect, sql_query.replace('{#', jinja_comment))
    except RecursionError as e:  # a safety net; the parser's own RecursionError falls back to the keyword check
        raise InvalidArgumentError(f'The SQL query is nested too deeply to check. {_NOT_READ_ONLY_MSG}') from e


def _validate_statement(dialect: sqlglot.Dialect, sql_query: str, *, explained: bool = False) -> None:
    try:
        tokens = dialect.tokenize(sql_query)
    except TokenError as e:
        raise InvalidArgumentError(f'Cannot parse the SQL query: {e}. {_NOT_READ_ONLY_MSG}') from e

    if isinstance(dialect, Snowflake):
        _check_stage_paths(sql_query, tokens)

    statements: list[list[Token]] = [[]]
    for token in tokens:
        if token.token_type == TokenType.SEMICOLON:
            statements.append([])
        else:
            statements[-1].append(token)
    statements = [statement for statement in statements if statement]
    if len(statements) != 1:
        raise InvalidArgumentError(f'Expected exactly one SQL statement, got {len(statements)}. {_NOT_READ_ONLY_MSG}')

    try:
        statement = _expand_commands(dialect, statements[0])
    except TokenError as e:
        raise InvalidArgumentError(f'Cannot parse the SQL query: {e}. {_NOT_READ_ONLY_MSG}') from e
    # The Snowflake pipe operator `->>` chains any statements, including writes, into one; sqlglot reads it as
    # a JSON operator. BigQuery has no such operator.
    if any(token.token_type == TokenType.DARROW for token in statement):
        raise InvalidArgumentError(f'The pipe operator ->> is not allowed. {_NOT_READ_ONLY_MSG}')

    first = statements[0][0]
    if first.token_type == TokenType.COMMAND and first.text.upper() == 'EXPLAIN':
        if explained:
            raise InvalidArgumentError(f'Nested EXPLAIN is not allowed. {_NOT_READ_ONLY_MSG}')
        # The tokenizer keeps the explained statement as one raw string; check it as a statement of its own.
        explained_sql = statements[0][1].text if len(statements[0]) > 1 else ''
        _validate_statement(dialect, _EXPLAIN_OPTIONS.sub('', explained_sql, count=1), explained=True)
        return

    try:
        # A comment after the final `;` comes back as an `exp.Semicolon`.
        with _QUIET_SQLGLOT.active():
            parsed = dialect.parser().parse(tokens, sql_query)
        expressions = [e for e in parsed if e is not None and not isinstance(e, exp.Semicolon)]
    except (ParseError, RecursionError):
        # The tokenizer and the stage scan are not recursive, so the keyword fallback still applies.
        read_only = _is_read_only_tokens(statement)
    else:
        read_only = len(expressions) == 1 and _is_read_only_expression(expressions[0], statement)
    if not read_only:
        raise InvalidArgumentError(_NOT_READ_ONLY_MSG)


async def _watch_for_http_disconnect(request: Request, poll_interval: float | None = None) -> None:
    """Return when the underlying HTTP `request` is torn down.

    In stateless streamable-HTTP mode (`stateless_http=True` in `cli.py`), the MCP
    `notifications/cancelled` payload arrives on a fresh transport instance and cannot
    reach the in-flight tool call's session — so `asyncio.CancelledError` is never
    raised inside the running tool. Watching the underlying ASGI request for an
    `http.disconnect` event lets us notice when the client gave up (closed the tab,
    hit "stop" in Kai, lost network) and trigger the same cancellation path we
    already have for SDK-driven cancels.

    Only started when there is an HTTP request bound (see `query_data`); on stdio /
    background workers there is nothing to watch, so the caller skips the race entirely.

    Any error from `is_disconnected()` is treated as "still connected" so a transient
    ASGI hiccup never cancels an otherwise-working query.

    `poll_interval` is resolved at call time (not bound as a default) so tests can
    patch `_DISCONNECT_POLL_INTERVAL` and have it take effect here.
    """
    interval = poll_interval if poll_interval is not None else _DISCONNECT_POLL_INTERVAL
    while True:
        try:
            if await request.is_disconnected():
                return
        except Exception:
            LOG.debug('HTTP is_disconnected() check failed; treating as still-connected', exc_info=True)
        await asyncio.sleep(interval)


async def _drain(*tasks: asyncio.Task) -> None:
    """Cancel and drain `tasks` under a shield so their cancellation cleanup — notably the
    backend `cancel_job` in `_Workspace.execute_query` — finishes even when `query_data` is
    itself being torn down.

    The shield protects the in-flight cleanup, but the `await` here is deliberately NOT
    protected: if `query_data` is cancelled at this boundary, the `CancelledError` propagates
    out (the caller's cancellation must win — we must not go on to return a result or raise a
    synthetic error as if nothing happened) while the drain runs to completion in the background.
    """
    await asyncio.shield(asyncio.gather(*(_cancel_and_drain(t) for t in tasks)))


async def _execute_watching_disconnect(
    query_coro: Awaitable[QueryResult], request: Request, query_name: str
) -> QueryResult:
    """Run `query_coro`, cancelling it — and thus the backend job, via `execute_query`'s
    `CancelledError` handler — if the HTTP client disconnects first.

    Returns the query result when the query wins the race. Raises `ValueError('Query was
    cancelled')` if the client disconnected (or the disconnect watcher itself failed) before the
    query finished: a plain `ValueError` keeps the cancelled call on the normal `@tool_errors`
    path, so it is logged as an error (not a success) and the client still gets a response — a
    raised `CancelledError` would be a `BaseException` that bypasses the decorator entirely.
    """
    query_task = asyncio.create_task(query_coro)
    disconnect_task = asyncio.create_task(_watch_for_http_disconnect(request))
    try:
        done, _pending = await asyncio.wait([query_task, disconnect_task], return_when=asyncio.FIRST_COMPLETED)
    except BaseException:
        # `query_data` itself was cancelled (e.g. SDK-driven MCP cancellation on a non-stateless
        # transport). Drain both tasks so `execute_query`'s CancelledError handler runs long enough
        # to propagate `cancel_job` and neither task leaks as pending; suppress the drain's own
        # CancelledError so the original exception propagates via `raise`.
        with contextlib.suppress(asyncio.CancelledError):
            await _drain(query_task, disconnect_task)
        raise

    if query_task in done:
        # The query won; the watcher is still pending, so drain it.
        await _drain(disconnect_task)
        return query_task.result()

    # The watcher won: either the client disconnected, or the watcher itself raised. Cancel the
    # query either way, but keep the log honest so a watcher bug isn't disguised as a disconnect.
    watcher_exc = disconnect_task.exception()
    if watcher_exc is not None:
        # Pass an explicit (type, exc, tb) tuple: stdlib logging treats a truthy non-tuple
        # `exc_info` as True and falls back to sys.exc_info(), which is empty here, so the
        # watcher's traceback would otherwise be lost.
        LOG.warning(
            f'HTTP disconnect watcher for query_data "{query_name}" failed; cancelling underlying query',
            exc_info=(type(watcher_exc), watcher_exc, watcher_exc.__traceback__),
        )
    else:
        LOG.info(f'HTTP client disconnected during query_data "{query_name}"; cancelling underlying query')
    await _drain(query_task)
    raise ValueError('Query was cancelled')


async def _cancel_and_drain(task: asyncio.Task) -> None:
    """Cancel a task and await its unwind, suppressing the resulting error.

    Draining (rather than fire-and-forget `task.cancel()`) lets any shielded
    cleanup the task runs on cancellation — notably the backend `cancel_job` in
    `_Workspace.execute_query` — finish before we move on. `KeyboardInterrupt` /
    `SystemExit` are intentionally NOT suppressed.

    Only the expected `CancelledError` is swallowed. Any other exception raised
    while the task unwinds is a real bug in the cancellation cleanup path (e.g. the
    shielded backend cancel) — log it with a traceback rather than silently dropping
    it, but still don't re-raise so draining stays best-effort.
    """
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        pass
    except Exception:
        LOG.warning('Unexpected error while draining cancelled task', exc_info=True)


def _client_progress_token(ctx: Context) -> ProgressToken | None:
    """Returns the progress token the client included in the original `tools/call`, or None.

    Per MCP spec, a server may only send `notifications/progress` for a request when the client
    explicitly provided a `progressToken` in that request's `_meta`. Tools that fall through here
    without a token must stay silent — emitting unsolicited progress can confuse strict clients.
    """
    rc = ctx.request_context
    if rc is None or rc.meta is None:
        return None
    # fastmcp 4's `FastMCPRequestContext.meta` is the raw `_meta` block lifted verbatim off the
    # wire (a plain mapping keyed by the JSON field name `progressToken`, not a typed object) --
    # look it up defensively rather than assume an attribute for whichever shape shows up.
    if isinstance(rc.meta, Mapping):
        return rc.meta.get('progressToken')
    return getattr(rc.meta, 'progressToken', None)


async def _emit_job_submitted_progress(ctx: Context, progress_token: ProgressToken, info: JobSubmittedInfo) -> None:
    """Surfaces the backend job handle to the client so it can cancel out-of-band by POSTing to
    `info.cancellation_url`. The structured data lives under `params._meta`; the human-readable
    `message` is for clients that surface progress as text only and ignore `_meta`.

    We deliberately call the low-level `ctx.session.send_notification(...)` with
    `related_request_id=ctx.request_id` instead of FastMCP's high-level `ctx.send_notification(...)`.
    The MCP SDK's streamable_http message router (`mcp/server/streamable_http.py`, the
    "Extract related_request_id from meta" branch) uses that field to pick which request's SSE
    response stream receives the notification. Without it, notifications are addressed to
    `GET_STREAM_KEY`, the standalone GET stream — which doesn't exist in `stateless_http=True`
    mode (our deployment shape), so the notification is silently dropped and the client never
    sees the job handle. `ctx.send_notification(...)` does NOT set this field, hence the bypass.
    """
    params = ProgressNotificationParams.model_validate(
        {
            'progressToken': progress_token,
            'progress': 0,
            'message': f'Submitted to {info.backend}',
            '_meta': {
                'keboola.queryJobId': info.job_id,
                'keboola.backend': info.backend,
                # `cancellation_url` may be None when a backend does not expose an out-of-band
                # cancel endpoint; clients should treat the field as optional.
                'keboola.cancellationUrl': info.cancellation_url,
            },
        }
    )
    notification = ProgressNotification(method='notifications/progress', params=params)
    # `ctx.request_id` is a property that RAISES RuntimeError when `request_context` is None —
    # `getattr(ctx, 'request_id', None)` would NOT catch that (its default only suppresses
    # AttributeError). Read the request id off `request_context` directly so a missing context
    # yields None and we hit the graceful-skip branch below instead of raising.
    rc = ctx.request_context
    request_id = str(rc.request_id) if rc is not None and rc.request_id is not None else None
    if request_id is None:
        # Without a request id we cannot route the notification — see the docstring above for why.
        # Sending with `related_request_id=None` reproduces the bug we built this fix to prevent
        # (silent drop onto GET_STREAM_KEY in stateless mode). Skip the emit and warn instead so
        # the failure mode is at least visible in the logs; the query itself continues normally.
        LOG.warning(
            f'Skipping notifications/progress for job_id={info.job_id}: request id is unavailable — '
            f'cannot route to originating SSE stream. Out-of-band cancellation will be unavailable.'
        )
        return
    await ctx.session.send_notification(notification, related_request_id=request_id)
    LOG.info(
        f'Emitted notifications/progress for job_id={info.job_id} '
        f'related_request_id={request_id!r} backend={info.backend}'
    )


class QueryDataOutput(BaseModel):
    """Output model for SQL query results."""

    query_name: str = Field(description='The name of the executed query')
    csv_data: str = Field(description='The retrieved data in CSV format')
    message: str | None = Field(default=None, description='A message from the query execution')
    query_ref: str | None = Field(default=None, description='Correlation token echoed from the request.')


def add_sql_tools(mcp: FastMCP) -> None:
    """Add tools to the MCP server."""
    mcp.add_tool(
        FunctionTool.from_function(
            query_data,
            annotations=ToolAnnotations(
                readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False
            ),
            tags={SQL_TOOLS_TAG},
        )
    )
    LOG.info('SQL tools added to the MCP server.')


@tool_errors()
async def query_data(
    sql_query: Annotated[
        str,
        Field(
            description=(
                'One read-only SQL statement to run: SELECT or WITH ... SELECT; on Snowflake also SHOW, DESCRIBE '
                'or EXPLAIN.'
            )
        ),
    ],
    query_name: Annotated[
        str,
        Field(
            description=(
                'A concise, human-readable name for this query based on its purpose and what data it retrieves. '
                'Use normal words with spaces (e.g., "Customer Orders Last Month", "Top Selling Products", '
                '"User Activity Summary").'
            )
        ),
    ],
    ctx: Context,
    query_ref: Annotated[
        str | None,
        Field(
            description=(
                'Opaque correlation token chosen by the agent. Pass the SAME value to validate_semantic_query so '
                'the client can pair this result with its semantic validation. Purely a passthrough; it does not '
                'affect execution and is echoed back unchanged.'
            )
        ),
    ] = None,
    data_scope: Annotated[
        list[str] | None,
        Field(
            description=(
                'Only for users with custom roles, when the tool asks for it: IDs of the buckets or tables the '
                'queries read, e.g. "in.c-sales" or "in.c-sales.orders". It is remembered until another one is given, '
                'and an empty list reads every table again. Everyone else leaves it out.'
            )
        ),
    ] = None,
) -> QueryDataOutput:
    """
    Executes an SQL SELECT query to get the data from the underlying database.
    Only one read-only statement is accepted: SELECT or WITH ... SELECT, and on Snowflake also SHOW, DESCRIBE
    or EXPLAIN (BigQuery has none of these; query INFORMATION_SCHEMA instead). Anything else, including
    multiple statements, is rejected before it reaches the database.

    BEFORE QUERYING:
    * Always verify the table has a non-null `fully_qualified_name` from get_tables tool.
      If it does not, the table is not SQL-accessible from this workspace — do not attempt the query and inform user.

    CRITICAL SQL REQUIREMENTS:

    * ALWAYS check the SQL dialect before constructing queries.
    * Do not include any comments in the SQL code
    * Use delimited identifiers and FQN format for the current SQL dialect.

    TABLE AND COLUMN REFERENCES:
    * Always use fully qualified table names in the exact FQN format provided by table information tools
    * Follow the identifier structure exactly as shown by table info tools for the current SQL dialect
    * For every column reference, call get_tables first and copy that column's `quoted_name` value VERBATIM.
      Do not guess the name, re-case it, or hand-quote it yourself — use the exact `quoted_name` from get_tables.
    * Snowflake case trap: unquoted identifiers fold to UPPERCASE while quoted identifiers are case-sensitive,
      so hand-quoting a guessed lowercase name (e.g. "date") fails with `invalid identifier` even though the
      column physically exists as DATE. The `quoted_name` from get_tables already carries the correct case and
      dialect quoting, so copying it avoids this.

    CTE (WITH CLAUSE) RULES:
    * ALL column references in main query MUST match exact case used in the CTE
    * If you alias a column in a CTE, reference it under the aliased name in the subsequent queries
    * Define all column aliases explicitly in CTEs
    * Use delimited identifiers in both CTE definition and references to preserve case

    FUNCTION COMPATIBILITY:
    * Check data types before using date functions (DATE_TRUNC, EXTRACT require proper date/timestamp types)
    * Cast VARCHAR columns to appropriate types before using in date/numeric functions

    ERROR PREVENTION:
    * Keboola Storage stores empty cells as empty strings ('') rather than NULL — even for columns reported as
      VARCHAR/STRING with nullable=false — so casting a text column straight to numeric/date/timestamp throws
      (`Numeric value '' is not recognized` on Snowflake, `Bad double value` on BigQuery).
    * When casting, use the dialect-safe cast: on Snowflake `TRY_CAST(x AS ...)` (or `TRY_TO_DATE`/`TRY_TO_NUMBER`),
      which returns NULL instead of erroring; on BigQuery `SAFE_CAST(x AS ...)` — BigQuery has NO `TRY_CAST`.
      Alternatively wrap the column with `NULLIF(col, '')` before CAST. This is defensive against empty strings,
      not a guarantee for genuinely non-numeric or non-date values.
    * For numeric casts always specify precision and scale so fractional values survive: on Snowflake use
      `TRY_CAST(x AS NUMBER(38,9))` or `TRY_TO_NUMBER(x, 38, 9)` (never bare `NUMBER`/`DECIMAL`/`NUMERIC`, which
      mean `NUMBER(38,0)` and silently round `'3.75'` to 4); on BigQuery use `NUMERIC`/`BIGNUMERIC` (never bare
      `INT64`, which truncates). Use `FLOAT`/`DOUBLE`/`FLOAT64` only for ratios/averages.
    * Check for division by zero using NULLIF(denominator, 0)
    * Always use the LIMIT clause in your SELECT statements when fetching data. There are hard limits imposed
      by this tool on the maximum number of rows that can be fetched and the maximum number of characters.
      The tool will truncate the data if those limits are exceeded. Pick the LIMIT to match the actual need:
      - Use a small LIMIT (<=100) for inspection, sampling, or checking distinct values.
      - Compute aggregates (COUNT, GROUP BY, SUM, AVG, etc.) in SQL rather than pulling raw rows to aggregate
        them yourself — a large LIMIT does not make row-level aggregation in context correct or efficient.
      - Only use a large LIMIT when the user explicitly asked for row-level data.
      - A truncated result is a contiguous prefix of the query's output, not a random sample: any aggregate
        computed over truncated data is wrong, not just incomplete.

    DATA VALIDATION:
    * When querying columns with categorical values, use query_data tool to inspect distinct values beforehand
    * Ensure valid filtering by checking actual data values first
    """
    workspace_manager = WorkspaceManager.from_state(ctx.session.state)
    workspace_manager.select_data(data_scope)
    sql_dialect = await workspace_manager.get_sql_dialect()
    # The check is CPU-bound and linear in the query length; keep it off the event loop.
    await asyncio.to_thread(validate_read_only_statement, sql_query, sql_dialect)

    progress_token = _client_progress_token(ctx)

    async def _on_job_submitted(info: JobSubmittedInfo) -> None:
        await _emit_job_submitted_progress(ctx, progress_token, info)

    query_coro = workspace_manager.execute_query(
        sql_query,
        max_rows=MAX_ROWS,
        max_chars=MAX_CHARS,
        on_job_submitted=_on_job_submitted if progress_token is not None else None,
    )
    # The disconnect race only buys us anything on the HTTP path, where the client can actually
    # drop the socket (Kai kills the sandbox SDK process on STOP). With no HTTP request bound
    # (stdio / background workers) nothing can disconnect, so run the query directly.
    request = get_http_request_or_none()
    if request is None:
        result = await query_coro
    else:
        result = await _execute_watching_disconnect(query_coro, request, query_name)
    if result.is_ok:
        LOG.info(' '.join(filter(None, [f'Query "{query_name}" executed successfully.', result.message])))
        if result.data:
            data = result.data
        else:
            # A read-only statement that returned no result set; the backend's message is all there is.
            data = SqlSelectData(columns=['message'], rows=[{'message': result.message}])

        # Convert to CSV
        output = StringIO()
        writer = csv.DictWriter(output, fieldnames=data.columns)
        writer.writeheader()
        writer.writerows(data.rows)

        notes = await workspace_manager.data_scope_notes()
        return QueryDataOutput(
            query_name=query_name,
            csv_data=output.getvalue(),
            message=' '.join(filter(None, [result.message, *notes])) or None,
            query_ref=query_ref,
        )

    else:
        # Surface cancellation cleanly: the workspace already produced a precise message
        # ("Query was cancelled") for the cancel-by-client case, so don't wrap it in a
        # generic "Failed to run SQL query, error: ..." prefix that hides what happened.
        # A client-initiated cancel is expected, so log it at INFO; genuine failures at WARNING.
        if result.message == 'Query was cancelled':
            LOG.info(f'Query "{query_name}" was cancelled.')
            raise ValueError('Query was cancelled')
        LOG.warning(' '.join(filter(None, [f'Query "{query_name}" failed.', result.message])))
        # a query naming a table which is left out fails in the warehouse as if the table did not exist
        notes = await workspace_manager.data_scope_notes()
        raise ValueError(' '.join([f'Failed to run SQL query, error: {result.message}', *notes]))
