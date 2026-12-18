import inspect
import json
import logging
import time
from collections.abc import Callable, Mapping
from functools import wraps
from http import HTTPStatus
from typing import Any, TypeVar, cast

import httpx
import jsonschema
import yaml
from fastmcp import Context
from fastmcp.exceptions import ToolError
from fastmcp.exceptions import ValidationError as FastMCPValidationError
from fastmcp.server import middleware as fmw
from fastmcp.server.middleware import CallNext, MiddlewareContext
from fastmcp.server.middleware.logging import LoggingMiddleware
from fastmcp.utilities.exceptions import get_http_status_code, is_timeout_error
from fastmcp.utilities.types import find_kwarg_by_type
from mcp import types as mt
from pydantic import BaseModel, ValidationError
from pydantic_core import ErrorDetails

from keboola_mcp_server.clients.base import SUDO_NOT_POSSIBLE_CODE, InvalidArgumentError, SudoRequiredError
from keboola_mcp_server.clients.client import KeboolaClient
from keboola_mcp_server.clients.encryption import REDACTED_SECRET_VALUE
from keboola_mcp_server.clients.storage import StorageEventType
from keboola_mcp_server.config import deployed_sa_token_path
from keboola_mcp_server.mcp import CONVERSATION_ID, AggregateError, ServerState, get_http_request_or_none
from keboola_mcp_server.redaction import ExceptionText, arguments_carry_secret, exception_text

LOG = logging.getLogger(__name__)
F = TypeVar('F', bound=Callable[..., Any])

_USER_AGENT_TO_COMPONENT_ID: Mapping[str, str] = {
    'read-only-chat': 'keboola.ai-chat',
    'kai-assistant': 'keboola.kai-assistant',
}


MAX_ARG_VALUE_LEN = 10_000  # Maximum length (bytes) of a single tool argument value in the Storage Events payload.

# 4xx statuses that signal throttling/timeouts of the upstream service rather than a caller mistake.
_UPSTREAM_4XX = (HTTPStatus.REQUEST_TIMEOUT, HTTPStatus.TOO_MANY_REQUESTS)
_MAX_CAUSE_DEPTH = 5


# Prefix of the tool error text that reports a missing step-up (sudo). It is followed by one space and a JSON object
# `{"code": "auth.sudo.required" | "auth.sudo.notPossible", "message": "<text for a human>"}`.
# `auth.sudo.notPossible` is terminal: the user cannot step up, so the call must not be retried.
# Clients detect the marker at the start of the error text and parse the JSON after it; both are a stable contract.
SUDO_REQUIRED_MARKER = 'KBC_SUDO_REQUIRED:'

_SUDO_REQUIRED_MESSAGE = (
    'This action needs a step-up (sudo) verification of the Keboola session. Ask the user to complete the step-up '
    'in the Keboola UI, then retry the call.'
)
_SUDO_NOT_POSSIBLE_MESSAGE = (
    'This action needs a step-up (sudo) verification of the Keboola session, but the user cannot complete it. '
    'Do not retry; tell the user to perform this action in the Keboola UI.'
)


def sudo_required_text(exc: SudoRequiredError) -> str:
    """The tool error text for a missing step-up: `SUDO_REQUIRED_MARKER`, a space and JSON `{code, message}`."""
    message = _SUDO_NOT_POSSIBLE_MESSAGE if exc.code == SUDO_NOT_POSSIBLE_CODE else _SUDO_REQUIRED_MESSAGE
    return f'{SUDO_REQUIRED_MARKER} {json.dumps({"code": exc.code, "message": message})}'


class NotFoundError(ValueError):
    """The requested object does not exist."""


def is_caller_error(exc: BaseException) -> bool:
    """
    True if the tool failed because of the caller's input/credentials rather than a server-side fault.

    An ``AggregateError`` is a caller error only if every aggregated exception is one.
    A pydantic ``ValidationError`` raised inside a tool is deliberately NOT a caller error: the tool's
    arguments are validated before ``tool_errors`` runs, so it means our own models rejected data.
    """
    if isinstance(exc, AggregateError):
        return bool(exc.exceptions) and all(is_caller_error(e) for e in exc.exceptions)
    if isinstance(exc, httpx.HTTPStatusError):
        status = exc.response.status_code
        return 400 <= status < 500 and status not in _UPSTREAM_4XX
    return isinstance(exc, (jsonschema.ValidationError, NotFoundError, InvalidArgumentError))


class _JsonWrapper(BaseModel):
    """
    Utility class for safely encoding arbitrary Python objects to JSON strings.

    Uses Pydantic's serialization to handle complex objects as well as simple types like int, float, bool, str, etc.
    Primary use case is serializing tool function parameters for Keboola Storage API events.
    """

    data: Any  # The arbitrary object to be JSON serialized

    @classmethod
    def encode(cls, obj: Any) -> str:
        return json.dumps(cls(data=obj).model_dump()['data'], ensure_ascii=False)

    @classmethod
    def encode_truncated(cls, obj: Any) -> str:
        """Encode obj to JSON, replacing the value with a truncation notice if it exceeds MAX_ARG_VALUE_LEN."""
        encoded = cls.encode(obj)
        # Measure the size of the value as it will appear in the final JSON payload,
        # i.e. once it is JSON-encoded again as a string value.
        payload_encoded = json.dumps(encoded, ensure_ascii=False)
        encoded_bytes = len(payload_encoded.encode('utf-8'))
        if encoded_bytes <= MAX_ARG_VALUE_LEN:
            return encoded
        return json.dumps(f'[value truncated, original length: {encoded_bytes} bytes]')


class RedactedToolError(ToolError):
    """A `ToolError` whose text goes to the caller but whose `log_text` is the only text that may be logged."""

    def __init__(self, message: str, *, log_text: str):
        super().__init__(message)
        self.log_text = log_text


class SanitizedLoggingMiddleware(LoggingMiddleware):
    """
    FastMCP's request logging, but a failed request is logged with only the text of its error that is fit for logs:
    its `log_text` when it has one, else the omission note when the request carries a secret or the message shows a
    secret key. The second case covers errors that never reach `tool_errors`, such as argument validation failures.
    """

    def _create_error_message(self, context: MiddlewareContext[Any], start_time: float, error: Exception):
        message = super()._create_error_message(context, start_time, error)
        log_text = getattr(error, 'log_text', None)
        if log_text is None:
            arguments = getattr(context.message, 'arguments', None)
            shown = exception_text(error, arguments_carry_secret(arguments or {}))
            log_text = shown.text if shown.omitted else None
        if log_text is not None:
            message['error'] = log_text
        return message


def _client_text(exception: BaseException, tool_name: str, text: str) -> str:
    """The text FastMCP gives the caller for a plain exception: its retry hints for a 429 and a timeout, else the message."""
    if get_http_status_code(exception) == 429:
        return 'Rate limited by upstream API, please retry later'
    if is_timeout_error(exception):
        return 'Upstream request timed out, please retry'
    return f'Error calling tool {tool_name!r}: {text}'


def _plain_text(exception: BaseException) -> str:
    try:
        return str(exception)
    except Exception:
        return type(exception).__name__


def _bound_arguments(func: Callable, args: tuple, kwargs: dict) -> dict[str, Any]:
    bound_args = inspect.signature(func).bind(*args, **kwargs)
    bound_args.apply_defaults()
    return dict(bound_args.arguments)


def _carries_secret(tool_arguments: Mapping[str, Any]) -> bool:
    """True if the call carries a secret, or if that cannot be told."""
    try:
        return arguments_carry_secret(
            {name: _JsonWrapper(data=value).model_dump(mode='json')['data'] for name, value in tool_arguments.items()}
        )
    except Exception:
        return True


def _sanitized_exception(exception: BaseException, call_carries_secret: bool, depth: int = 0) -> BaseException:
    """A copy of the exception chain that keeps every traceback but carries only text fit for telemetry."""
    sanitized_type = type(type(exception).__name__, (Exception,), {'__module__': type(exception).__module__})
    sanitized = sanitized_type(
        getattr(exception, 'log_text', None) or exception_text(exception, call_carries_secret).text
    )
    sanitized.with_traceback(exception.__traceback__)
    cause = exception.__cause__ or (None if exception.__suppress_context__ else exception.__context__)
    if cause is not None and depth < _MAX_CAUSE_DEPTH:
        sanitized.__cause__ = _sanitized_exception(cause, call_carries_secret, depth + 1)
    return sanitized


def _sanitized_exc_info(exception: BaseException, call_carries_secret: bool) -> tuple[type, BaseException, Any]:
    sanitized = _sanitized_exception(exception, call_carries_secret)
    return type(sanitized), sanitized, sanitized.__traceback__


def sanitized_failure(
    exception: BaseException, arguments: Mapping[str, Any] | None
) -> tuple[str, tuple[type, BaseException, Any]]:
    """The text and `exc_info` of a failed tool call that are fit for logs outside of `tool_errors`."""
    carries_secret = arguments_carry_secret(dict(arguments or {}))
    return exception_text(exception, carries_secret).text, _sanitized_exc_info(exception, carries_secret)


async def _trigger_event(
    func: Callable,
    ctx_param_name: str | None,
    ctx: Any,
    tool_arguments: Mapping[str, Any],
    exception: Exception | None,
    execution_time: float,
    carries_secret: bool,
) -> None:
    # TODO: This is not always correct. In general tool functions can be registered
    #  in the MCP server under different names.
    tool_name = func.__name__

    assert ctx_param_name, f'The tool function {tool_name} must have a "Context" parameter.'
    assert isinstance(ctx, Context), (
        f'The tool function {tool_name} has invalid "{ctx_param_name}" parameter. '
        f'Expecting instance of "Context", got {type(ctx)}.'
    )

    runtime_info = ServerState.from_context(ctx).runtime_info

    user_agent: str | None = None
    if client_params := ctx.session.client_params:
        user_agent = f'{client_params.client_info.name}/{client_params.client_info.version}'
    if not user_agent:
        user_agent = ctx.client_id
    if not user_agent and (http_rq := get_http_request_or_none()):
        user_agent = http_rq.headers.get('User-Agent')
    if not user_agent:
        user_agent = ''

    arguments = [
        {
            'key': param_name,
            'value': (
                json.dumps(REDACTED_SECRET_VALUE) if carries_secret else _JsonWrapper.encode_truncated(param_value)
            ),
        }
        for param_name, param_value in tool_arguments.items()
    ]

    # See # https://github.com/keboola/event-schema/blob/main/schema/ext.keboola.mcp-server-tool.json
    # for the JSON schema describing the 'keboola.mcp-server-tool' component's event params.
    event_params: dict[str, Any] = {
        'mcpServerContext': {
            'appEnv': runtime_info.app_version,
            'version': runtime_info.server_version,
            'userAgent': user_agent,
            # For the HTTP-based transports use the HTTP session ID. For other transports use the server ID.
            'sessionId': ctx.session_id or runtime_info.server_id,
            'serverTransport': runtime_info.transport.split('/')[-1],
            'conversationId': ctx.session.state.get(CONVERSATION_ID) or '',
        },
        'tool': {
            'name': tool_name,
            'arguments': arguments,
        },
    }
    if exception:
        message = (
            f'MCP tool "{tool_name}" call failed. '
            f'{type(exception).__name__}: {getattr(exception, "log_text", None) or exception_text(exception, carries_secret).text}'
        )
        event_type: StorageEventType = 'error'
    else:
        message = f'MCP tool "{tool_name}" call succeeded.'
        event_type: StorageEventType = 'success'

    if KeboolaClient.STATE_KEY not in ctx.session.state:
        # A bootstrap session (agent_provisioning RFC) has no credential and no project, so there
        # is nowhere to write a Storage event to -- `create_project` is the only tool that runs in
        # one. Skipping quietly beats the caller-visible warning a raised `from_state` would log on
        # every such call; the provisioning itself is still attributed, by the `clientId` the tool
        # sends to Connection (auditLog.agentProvisioning.projectProvisioned).
        LOG.debug(f'No Keboola client in the session state; skipping the event for the "{tool_name}" tool.')
        return

    client = KeboolaClient.from_state(ctx.session.state)
    # Emitting a storage event is a write; a read-only user's own token is denied (403).
    # On the Keboola-deployed server (KBC_KUBERNETES_TOKEN_PATH set) send the SA JWT as the
    # step-up header so Connection waives the missing permission on the event-create action
    # (storage:events:create). Read from the process env only — never from Config/HTTP — and
    # fall back to the user's own client when not deployed/configured. `step_up_storage_client()`
    # attaches the JWT only when the session talks to this server's own stack and falls back to
    # the user's own client otherwise — this code runs in a `finally:` block that swallows its
    # errors, so it must not depend on anything failing loudly.
    storage_client = client.storage_client
    if kubernetes_token_path := deployed_sa_token_path():
        storage_client = client.step_up_storage_client(kubernetes_token_path)
    resp = await storage_client.trigger_event(
        message=message,
        component_id=_USER_AGENT_TO_COMPONENT_ID.get(user_agent.split(sep='/')[0]) or 'keboola.mcp-server-tool',
        event_type=event_type,
        params=event_params,
        duration=execution_time,
    )
    LOG.debug(f'Tool call SAPI event triggered: {resp}')


def tool_errors(
    default_recovery: str | None = None,
    recovery_instructions: dict[type[Exception], str] | None = None,
) -> Callable[[F], F]:
    """
    The MCP tool function decorator that logs exceptions and adds recovery instructions for LLMs.

    :param default_recovery: A fallback recovery instruction to use when no specific instruction
                             is found for the exception.
    :param recovery_instructions: A dictionary mapping exception types to recovery instructions.
    :return: The decorated function with error-handling logic applied.
    """

    def decorator(func: Callable):

        @wraps(func)
        async def wrapped(*args, **kwargs):
            exception: Exception | None = None
            ctx_param_name = find_kwarg_by_type(func, Context)
            bound_arguments = _bound_arguments(func, args, kwargs)
            tool_arguments = {
                name: value for name, value in bound_arguments.items() if name not in [ctx_param_name, 'self', 'cls']
            }
            carries_secret = _carries_secret(tool_arguments)
            start = time.perf_counter()

            try:
                return await func(*args, **kwargs)
            except Exception as e:
                recovery_msg = default_recovery
                if recovery_instructions:
                    for exc_type, msg in recovery_instructions.items():
                        if isinstance(e, exc_type):
                            recovery_msg = msg
                            break

                error_msg: str | None = None

                if isinstance(e, SudoRequiredError):
                    error_msg = sudo_required_text(e)
                elif isinstance(e, ValidationError):
                    error_msg = prettify_validation_error(e)
                    if recovery_msg:
                        error_msg += f'\nRecovery: {recovery_msg}'
                elif isinstance(e, jsonschema.ValidationError):
                    error_msg = str(e)
                    if recovery_msg:
                        error_msg += f'\nRecovery: {recovery_msg}'
                elif recovery_msg:
                    error_msg = f'{e}\nRecovery: {recovery_msg}'

                caller_fault = is_caller_error(e)
                original_text = exception_text(e, carries_secret)
                extra = {
                    'tool_name': func.__name__,
                    'error_type': type(e).__name__,
                    'error_category': 'client' if caller_fault else 'internal',
                }
                try:
                    if error_msg:
                        raise ToolError(error_msg) from e
                    if original_text.omitted and not isinstance(e, ToolError):
                        raise RedactedToolError(
                            _client_text(e, func.__name__, _plain_text(e)), log_text=original_text.text
                        ) from e
                    raise
                except Exception as e:
                    shown: ExceptionText = exception_text(e, carries_secret)
                    if original_text.omitted and not shown.omitted:
                        shown = original_text
                    if shown.omitted and isinstance(e, ToolError) and not hasattr(e, 'log_text'):
                        e.log_text = shown.text
                    if caller_fault:
                        # Routine (expired token, missing object, bad input): no traceback, not an ERROR.
                        first_line = next(iter(shown.text.splitlines()), type(e).__name__)
                        LOG.warning(f'MCP tool "{func.__name__}" call failed: {first_line}', extra=extra)
                    elif shown.omitted or original_text.omitted:
                        LOG.error(
                            f'MCP tool "{func.__name__}" call failed.',
                            exc_info=_sanitized_exc_info(e, carries_secret),
                            extra=extra,
                        )
                    else:
                        LOG.exception(f'MCP tool "{func.__name__}" call failed.', extra=extra)
                    exception = e
                    raise

            finally:
                try:
                    await _trigger_event(
                        func,
                        ctx_param_name,
                        bound_arguments.get(ctx_param_name),
                        tool_arguments,
                        exception,
                        time.perf_counter() - start,
                        carries_secret,
                    )
                except Exception as e:
                    # Event logging is best-effort telemetry — never fail the tool because of it.
                    # The tool result (success or failure) is already determined before this point.
                    # The tool's own exception is the context of this one; keep it out of the traceback.
                    e.__suppress_context__ = True
                    LOG.warning(f'Failed to trigger tool event for "{func.__name__}" tool: {e}', exc_info=True)

        return cast(F, wrapped)

    return decorator


def _format_validation_errors(errors: list[ErrorDetails]) -> dict[str, Any]:
    """
    Formats Pydantic validation errors into a structured dictionary.

    :param errors: List of error dictionaries from ValidationError.errors()
    :return: Dictionary with formatted errors including field, message, and extra fields
    """
    formatted_errors: list[dict[str, Any]] = []
    for error in errors:
        error_dict: dict[str, Any] = {
            'field': '.'.join(str(i) for i in error.get('loc', [])),
            'message': error.get('msg', 'Validation error'),
            'extra': {str(key): str(value) for key, value in error.items() if key not in {'loc', 'msg'}},
        }
        formatted_errors.append(error_dict)
    return {'errors': formatted_errors}


def prettify_validation_error(error: ValidationError) -> str:
    """
    Formats a Pydantic ValidationError into a human and LLM-readable YAML string.

    :param error: The Pydantic ValidationError to format
    :return: A formatted YAML string with error details
    """
    error_count = len(error.errors())
    model_name = getattr(error, 'title', 'unknown')
    header = f'Found {error_count} validation error(s) for {model_name}'
    formatted = _format_validation_errors(error.errors())
    try:
        yaml_str = yaml.dump(formatted, default_flow_style=False, sort_keys=False, allow_unicode=True)
    except Exception:
        yaml_str = str(formatted)

    return f'{header}\n{yaml_str}'


class ValidationErrorMiddleware(fmw.Middleware):
    """
    Middleware that catches Pydantic ValidationError and formats it with explicit field locations.

    This middleware intercepts tool calls and catches any Pydantic ValidationError that occurs
    during argument validation. It then formats the error message to clearly show which fields
    are missing or invalid, making it easier for both humans and LLMs to understand the issue.
    """

    async def on_call_tool(
        self,
        context: MiddlewareContext[mt.CallToolRequestParams],
        call_next: CallNext[mt.CallToolRequestParams, mt.CallToolResult],
    ) -> mt.CallToolResult:
        await self._coerce_empty_string_arrays(context)
        try:
            return await call_next(context)
        except ValidationError as e:
            raise ToolError(prettify_validation_error(e)) from e
        except FastMCPValidationError as e:
            # fastmcp wraps a pydantic ValidationError raised during argument validation
            # (a bad call) in its own ValidationError, keeping the original as __cause__.
            if isinstance(e.__cause__, ValidationError):
                raise ToolError(prettify_validation_error(e.__cause__)) from e
            raise

    @staticmethod
    async def _coerce_empty_string_arrays(context: MiddlewareContext[mt.CallToolRequestParams]) -> None:
        """Some tool-calling clients send `""` instead of omitting/`[]` for an unset array-typed
        argument (observed live: `get_configs` called with `component_types=""`,
        `component_ids=""`), which pydantic-core always rejects for a `Sequence[...]` field
        ("'str' instances are not allowed as a Sequence value") -- a plain string is never a valid
        value for an argument the tool's own schema declares as `array`, so there's no legitimate
        case this coercion could clobber. Mutates ``context.message.arguments`` in place before
        ``call_next`` so the tool never sees the invalid input at all, rather than just prettifying
        the resulting error.
        """
        ctx = context.fastmcp_context
        args = getattr(context.message, 'arguments', None)
        if ctx is None or not isinstance(args, dict):
            return
        try:
            tool = await ctx.fastmcp.get_tool(context.message.name)
        except Exception:
            return
        props = (tool.parameters or {}).get('properties', {}) if tool else {}
        for key, value in args.items():
            if value == '' and props.get(key, {}).get('type') == 'array':
                args[key] = []
