"""Per-path classification of a conflicting configuration's three-way diff.

Pure functions, a port of the kbagent CLI's `_classify_three_way` / `_envelope_holes` / `_diff_warnings`
(`merge_request_service.py`). A side that is absent, `isDeleted` or key-incomplete produces no path rows at
all (`changes=[]`) — fabricating rows against an empty stand-in would contradict the side flags.

Unlike the CLI, which reports a changed list as one whole-path change, lists are walked item by item here.
"""

from collections.abc import Mapping
from typing import Any

from fastmcp.exceptions import ToolError

from keboola_mcp_server.tools.merge_requests.models import (
    ConfigConflict,
    ConfigVersionSnapshot,
    ConflictRef,
    PathChange,
    ResolutionMode,
    ResolvedConfiguration,
    TakeMode,
)

# Content-bearing keys of a diff side's `diff` envelope. `changeDescription` is excluded: it is a per-version
# commit message, not content to resolve.
DIFF_CONTENT_KEYS: tuple[str, ...] = ('name', 'description', 'configuration', 'isDisabled', 'rows')
# The keys the backend's rebase requires (`description` is genuinely nullable and may be absent on the wire).
REQUIRED_CONTENT_KEYS: tuple[str, ...] = ('name', 'rows', 'configuration', 'isDisabled')

_ABSENT = object()


def envelope_holes(side: Mapping[str, Any]) -> list[str]:
    """Required content keys absent from a (non-null, non-deleted) side's envelope."""
    envelope = side.get('diff') or {}
    return [key for key in REQUIRED_CONTENT_KEYS if key not in envelope]


def diff_warnings(diff: Mapping[str, Any]) -> list[str]:
    """Explains why a side yielded no classification: an empty or holed envelope is a backend contract violation."""
    warnings: list[str] = []
    for label in ('ours', 'theirs'):
        side = diff.get(label)
        if side is None or side.get('isDeleted'):
            continue
        holes = envelope_holes(side)
        if not holes:
            continue
        what = (
            'has an empty content envelope'
            if holes == list(REQUIRED_CONTENT_KEYS)
            else f'carries no {", ".join(holes)}'
        )
        warnings.append(
            f"The diff's {label} side {what}; no per-path classification is possible (backend envelope hole)."
        )
    return warnings


def _classifiable(side: Mapping[str, Any] | None) -> bool:
    return side is not None and not side.get('isDeleted') and not envelope_holes(side)


def _content(side: Mapping[str, Any] | None) -> dict[str, Any]:
    envelope = (side or {}).get('diff') or {}
    return {key: envelope[key] for key in DIFF_CONTENT_KEYS if key in envelope}


def _ids(items: list[Any]) -> dict[str, Any] | None:
    """`{id: item}` when every item is a dict with a unique `id` (configuration rows), else None.

    An empty list is trivially id-keyed (`{}`): otherwise a pair with one empty side would be walked
    positionally while the other pair is walked by id, and the two path sets would never meet.
    """
    if not items:
        return {}
    if not all(isinstance(item, dict) and item.get('id') is not None for item in items):
        return None
    by_id = {str(item['id']): item for item in items}
    return by_id if len(by_id) == len(items) else None


def _child(value: Any, key: Any) -> Any:
    """`value[key]`, or `_ABSENT` when `value` is not a dict or has no such key."""
    return value.get(key, _ABSENT) if isinstance(value, dict) else _ABSENT


def _walk(old: Any, new: Any, other: Any, path: str, out: dict[str, tuple[Any, Any]]) -> None:
    """Records changed leaf paths (JSON pointers) between two JSON values into `out` as `(old, new)`
    where a missing side is `_ABSENT`. Dicts and lists recurse; anything else compares by value.

    `other` is the third side's value at the same path (`_ABSENT` when it has none). It is not compared; it only
    takes part in the choice between aligning a list by id or by index, so that the base->ours and base->theirs
    walks always choose the same way and a row both sides edited gets one path.
    """
    if isinstance(old, dict) and isinstance(new, dict):
        for key in sorted(set(old) | set(new)):
            sub = f'{path}/{key}'
            if key in old and key in new:
                _walk(old[key], new[key], _child(other, key), sub, out)
            elif key in old:
                out[sub] = (old[key], _ABSENT)
            else:
                out[sub] = (_ABSENT, new[key])
        return
    if isinstance(old, list) and isinstance(new, list):
        # Only a side that holds a list here votes; a removed or replaced list has no items to align.
        other_items: list[Any] = other if isinstance(other, list) else []
        old_by_id, new_by_id, other_by_id = _ids(old), _ids(new), _ids(other_items)
        if old_by_id is None or new_by_id is None or other_by_id is None:
            # All or nothing, never per item: an index key `3` would collide with an id `3`.
            old_by_id, new_by_id, other_by_id = (
                {str(i): item for i, item in enumerate(items)} for items in (old, new, other_items)
            )
        # Keyed by id, an insertion does not shift every following row into a "change".
        for key in old_by_id | new_by_id:
            sub = f'{path}/{key}'
            if key in old_by_id and key in new_by_id:
                _walk(old_by_id[key], new_by_id[key], other_by_id.get(key, _ABSENT), sub, out)
            elif key in old_by_id:
                out[sub] = (old_by_id[key], _ABSENT)
            else:
                out[sub] = (_ABSENT, new_by_id[key])
        return
    if old != new:
        out[path] = (old, new)


def classify_three_way(diff: Mapping[str, Any]) -> list[PathChange]:
    """
    Intersects the two pairwise diffs (base→ours, base→theirs) per JSON-pointer path. Covers all replaced
    keys: `/name`, `/description`, `/isDisabled` as top-level pseudo-paths, `/configuration/...` and
    `/rows/...` structurally. Returns `[]` when either side is not classifiable.
    """
    if not _classifiable(diff.get('ours')) or not _classifiable(diff.get('theirs')):
        return []

    base = _content(diff.get('base'))
    ours: dict[str, tuple[Any, Any]] = {}
    theirs: dict[str, tuple[Any, Any]] = {}
    ours_content = _content(diff.get('ours'))
    theirs_content = _content(diff.get('theirs'))
    _walk(base, ours_content, theirs_content, '', ours)
    _walk(base, theirs_content, ours_content, '', theirs)

    def present(value: Any) -> Any:
        return None if value is _ABSENT else value

    changes: list[PathChange] = []
    for path in sorted(set(ours) | set(theirs)):
        o = ours.get(path)
        t = theirs.get(path)
        reference = o or t
        assert reference is not None
        base_value = present(reference[0])
        ours_value = present(o[1]) if o is not None else base_value
        theirs_value = present(t[1]) if t is not None else base_value
        if o is not None and t is not None:
            changed_by = 'both'
            agreed: bool | None = (o[1] is _ABSENT) == (t[1] is _ABSENT) and ours_value == theirs_value
        else:
            changed_by = 'ours' if o is not None else 'theirs'
            agreed = None
        changes.append(
            PathChange(
                path=path, changed_by=changed_by, agreed=agreed, base=base_value, ours=ours_value, theirs=theirs_value
            )
        )
    return changes


def conflicting_paths(changes: list[PathChange]) -> list[str]:
    """
    Paths the two sides changed differently: `both` rows that are not agreed, plus one-sided rows where one side
    changed a subtree and the other side a path inside it (an ancestor/descendant collision is a conflict too).
    """
    result = {c.path for c in changes if c.changed_by == 'both' and not c.agreed}
    ours = [c.path for c in changes if c.changed_by == 'ours']
    theirs = [c.path for c in changes if c.changed_by == 'theirs']
    for a in ours:
        for b in theirs:
            if a.startswith(b + '/') or b.startswith(a + '/'):
                result.update((a, b))
    return sorted(result)


def suggest_take(changes: list[PathChange]) -> TakeMode | None:
    """`ours`/`theirs` when only that side changed anything; None when paths collide or `changes` is empty."""
    if not changes:
        return None
    sides = {c.changed_by for c in changes}
    if 'both' in sides:
        return None
    if sides == {'ours'}:
        return 'ours'
    if sides == {'theirs'}:
        return 'theirs'
    return None


def build_config_conflict(ref: ConflictRef, diff: Mapping[str, Any]) -> ConfigConflict:
    """Combines a conflict reference with its three-way diff into everything needed to resolve it."""
    ours_raw = diff.get('ours')
    theirs_raw = diff.get('theirs')
    changes = classify_three_way(diff)
    return ConfigConflict(
        **ref.model_dump(),
        base=ConfigVersionSnapshot.from_api(diff.get('base')),
        ours=ConfigVersionSnapshot.from_api(ours_raw),
        theirs=ConfigVersionSnapshot.from_api(theirs_raw),
        ours_deleted=bool(ours_raw.get('isDeleted', False)) if ours_raw is not None else None,
        theirs_deleted=bool(theirs_raw.get('isDeleted', False)) if theirs_raw is not None else None,
        changes=changes,
        conflicting_paths=conflicting_paths(changes),
        suggested_take=suggest_take(changes),
    )


def compose_resolution(
    take: TakeMode | None, custom: ResolvedConfiguration | None, diff: Mapping[str, Any]
) -> tuple[dict[str, Any], ResolutionMode]:
    """
    The `/rebase` body and the resolution mode for one conflicting configuration.

    `custom` wins when given (the caller's full content); `take='delete'` and taking a deleted side give the empty
    tombstone body; `take='ours'` / `'theirs'` copy that side's content envelope. A side that is absent, has an
    envelope hole, a blank name or a non-boolean `isDisabled` is refused rather than guessed at.
    """
    if custom is not None:
        body = {
            'name': custom.name,
            'description': custom.description,
            'isDisabled': custom.is_disabled,
            'configuration': custom.configuration,
            'rows': custom.rows,
        }
        return body, 'custom'
    if take == 'delete':
        return {}, 'delete'
    side = diff.get('ours') if take == 'ours' else diff.get('theirs')
    if not isinstance(side, Mapping):
        # An absent side is not a deletion: never turn it into a tombstone behind the user's back.
        raise ToolError(
            f'The diff has no {take} side: the configuration does not exist on that branch. '
            "Use take='delete' to delete it explicitly, or pass the content as `resolved`."
        )
    if side.get('isDeleted'):
        return {}, 'delete'  # taking a deleted side IS the delete resolution
    holes = envelope_holes(side)
    envelope = side.get('diff') or {}
    if holes or not str(envelope.get('name') or '').strip():
        raise ToolError(
            f"The diff's {take} side carries no {', '.join(holes) or 'name'}; cannot compose the content from "
            'it (backend envelope hole). Pass the resolution as `resolved` instead.'
        )
    if not isinstance(envelope.get('isDisabled'), bool):
        raise ToolError(
            f"The diff's {take} side carries a non-boolean isDisabled ({envelope.get('isDisabled')!r}). "
            'Pass the resolution as `resolved` instead.'
        )
    return {key: envelope[key] for key in DIFF_CONTENT_KEYS if key in envelope}, take  # type: ignore[return-value]
