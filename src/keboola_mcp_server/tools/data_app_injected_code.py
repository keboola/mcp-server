"""Scanning and migration of the `INJECTED_CODE` blocks injected into data app scripts.

Data apps generated before the move to the Query Service carry an injected `query_data` function that
calls the deprecated Storage API workspace query endpoint (`/workspaces/<id>/query`). This module finds
those legacy blocks in a stored script, strips the terminated ones when the snippet is reinjected, and
provides the deprecation notices surfaced with the app.
"""

import io
import re
import tokenize
from collections.abc import Iterator, Mapping
from typing import Any

_INJECTED_CODE_START_RE = re.compile(r'#\s*###\s*INJECTED_CODE\s*####')
_INJECTED_CODE_END_RE = re.compile(r'#\s*###\s*END_OF_INJECTED_CODE\s*####')
# The deprecated workspace query endpoint path inside an injected block (the Query Service one ends with
# `/queries`). The workspace id segment excludes `/`, so only a real `/workspaces/<id>/query` path matches.
_LEGACY_QUERY_PATH_RE = re.compile(r"/workspaces/[^\s/'\"/]*/query(?!\w)")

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

MIGRATED_QUERY_ENDPOINT_NOTICE = (
    'The injected `query_data` function was migrated from the deprecated Storage API workspace query '
    'endpoint (`POST /v2/storage/branch/{branch}/workspaces/{id}/query`) to the Query Service, so values '
    'now arrive differently: SQL NULL is null (None in Python) where the legacy endpoint returned an empty '
    'string, booleans arrive as "true"/"false" instead of "1"/"", and BYTES columns arrive as a Go byte '
    'list like "[104 105]". Redeploy the app (`deploy_data_app`) for the change to take effect.'
)


def iter_injected_blocks(text: str) -> Iterator[tuple[int, int, int, int, bool]]:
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


def _legacy_blocks(text: str) -> Iterator[tuple[int, int, bool]]:
    """Yield `(start, stop, terminated)` of every `INJECTED_CODE` block whose content contains the
    deprecated workspace query endpoint path (edited legacy blocks included). Each block's content range
    is searched in place; the ranges never overlap, so the whole scan stays linear."""
    for start, stop, content_start, content_stop, terminated in iter_injected_blocks(text):
        if _LEGACY_QUERY_PATH_RE.search(text, content_start, content_stop) is not None:
            yield start, stop, terminated


def strip_legacy_injected_blocks(source_code: str) -> tuple[str, int | None]:
    """Remove every terminated `INJECTED_CODE` block that contains the deprecated workspace query endpoint
    path (edited legacy blocks included), so reinjecting the current snippet actually migrates the app
    instead of leaving a legacy `query_data` behind.

    A block whose END marker is missing is never stripped: its content runs to the end of the file (or to
    the next start marker), so removing it would silently delete the user's code. It is only detected, so
    the deprecation notice can ask for a manual fix.

    :return: the stripped source and the offset where the first block was removed (None when nothing was
        removed), so the new snippet can be inserted in place of the first removed block.
    """
    return _strip_blocks(source_code, _legacy_blocks(source_code))


def strip_terminated_injected_blocks(source_code: str) -> tuple[str, int | None]:
    """Remove every terminated `INJECTED_CODE` block -- the exact current snippet included, plus edited,
    legacy or leftover blocks an exact-text match would miss -- so reinjecting the snippet cannot leave
    two `query_data` definitions behind where the lower one wins.

    A block whose END marker is missing is never stripped: its content runs to the end of the file (or to
    the next start marker), so removing it would silently delete the user's code. It is only detected, so
    the deprecation notice can ask for a manual fix instead.

    :return: the stripped source and the offset where the first block was removed (None when nothing was
        removed), so the new snippet can be inserted in place of the first removed block.
    """
    return _strip_blocks(
        source_code,
        ((start, stop, terminated) for start, stop, _cs, _ct, terminated in iter_injected_blocks(source_code)),
    )


def _strip_blocks(text: str, blocks: Iterator[tuple[int, int, bool]]) -> tuple[str, int | None]:
    """Remove every terminated block from `blocks` (yielded as `(start, stop, terminated)`); unterminated
    blocks are kept. Returns the stripped text and the offset where the first block was removed (None when
    nothing was removed), so a new snippet can be inserted in place of the first removed block."""
    parts: list[str] = []
    last = 0
    removed_at: int | None = None
    for start, stop, terminated in blocks:
        if not terminated:
            continue
        if removed_at is None:
            removed_at = start
        if text[stop : stop + 1] == '\n':
            # the END marker match stops at '####', so also drop the newline right after it
            stop += 1
        parts.append(text[last:start])
        last = stop
    parts.append(text[last:])
    return ''.join(parts), removed_at


def script_text(configuration: Mapping[str, Any]) -> str:
    """The data app script lines joined into one text."""
    parameters = configuration.get('parameters')
    script = parameters.get('script') if isinstance(parameters, Mapping) else None
    if not isinstance(script, list):
        return ''
    return '\n'.join(line for line in script if isinstance(line, str))


_FUTURE_IMPORT_LINE_RE = re.compile(r'^\s*from\s+__future__\s+import\b')


def snippet_insertion_offset(source_code: str) -> int:
    """The offset just past the leading blank lines, comments, the module docstring and every
    `from __future__ import ...` statement of `source_code`, so a snippet prepended at that offset
    keeps a `from __future__ import` at the top of the file and the resulting script still compiles.

    The scan stops at an `INJECTED_CODE` start marker comment: a stored script that begins with an
    (unterminated) injected block must keep that block intact at the top, so the snippet goes before it.
    """
    lines = source_code.splitlines(keepends=True)
    try:
        tokens = [
            token
            for token in tokenize.generate_tokens(io.StringIO(source_code).readline)
            if token.type not in (tokenize.ENCODING, tokenize.INDENT, tokenize.DEDENT)
        ]
    except (tokenize.TokenError, SyntaxError):
        # not tokenizable (e.g. an unterminated string in a broken stored script): fall back to a
        # line scan that still keeps single-line `from __future__ import` statements on top
        offset = 0
        for line in lines:
            stripped = line.strip()
            if (
                not stripped or stripped.startswith('#') or _FUTURE_IMPORT_LINE_RE.match(line)
            ) and _INJECTED_CODE_START_RE.match(stripped) is None:
                offset += len(line)
            else:
                break
        return offset
    index = 0
    while index < len(tokens):
        token = tokens[index]
        if token.type in (tokenize.COMMENT, tokenize.NL):
            if token.type == tokenize.COMMENT and _INJECTED_CODE_START_RE.match(token.string) is not None:
                # an injected-block start marker: the snippet must go before the whole block
                row, col = token.start
                return sum(len(line) for line in lines[: row - 1]) + col
            index += 1
            continue
        if token.type == tokenize.NEWLINE:
            index += 1
            continue
        if token.type == tokenize.STRING:
            # the module docstring (or a leading string expression) stays ahead of the snippet
            index += 1
            continue
        if (
            token.type == tokenize.NAME
            and token.string == 'from'
            and index + 2 < len(tokens)
            and tokens[index + 1].string == '__future__'
            and tokens[index + 2].string == 'import'
        ):
            # a `from __future__ import ...` statement, possibly parenthesized over several lines
            index += 3
            while index < len(tokens) and tokens[index].type != tokenize.NEWLINE:
                index += 1
            continue
        row, col = token.start
        return sum(len(line) for line in lines[: row - 1]) + col
    return len(source_code)


def query_service_function_overrides_legacy_block(configuration: Mapping[str, Any], query_service_code: str) -> bool:
    """True when the stored script still contains an unterminated legacy block, but the Query Service
    `query_data` snippet sits below it (e.g. injected through a `{QUERY_DATA_FUNCTION}` placeholder), so
    the later snippet definition overrides the legacy one and the app runs against the Query Service."""
    text = script_text(configuration)
    snippet_at = text.find(query_service_code)
    if snippet_at < 0:
        return False
    return any(not terminated and start < snippet_at for start, _stop, terminated in _legacy_blocks(text))


def deprecated_query_endpoint_notice(configuration: Mapping[str, Any]) -> str | None:
    """The deprecation notice for the stored script, or None when no injected block uses the deprecated
    Storage endpoint. A legacy block whose END marker is missing is never stripped on update (that
    would delete the user's code up to the end of the file), so its notice asks for a manual fix instead
    of promising that an update migrates the app. The script is scanned once, block by block."""
    found = False
    unterminated = False
    for _start, _stop, terminated in _legacy_blocks(script_text(configuration)):
        found = True
        if not terminated:
            unterminated = True
    if not found:
        return None
    if unterminated:
        return UNTERMINATED_LEGACY_BLOCK_NOTICE
    return DEPRECATED_QUERY_ENDPOINT_NOTICE
