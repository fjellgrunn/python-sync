"""Build 84, a disjoint reference view for the local read-1 consumer.

Use answer() only on already authorized, single-scope payloads. The peer
adapter provides the scope, history and principal checks at the host boundary.
"""

import json
from collections.abc import Iterable
from typing import Any

from fjell_schema import Record

from . import SyncError, _check

SHARDS = ("linux", "mac", "win")
VIEW = "failed-tests/1"
MAX_BATCH = 256
MAX_BYTES = 65536
_HEADER = {"view", "build", "shard", "rev"}
_FIELDS = _HEADER | {"failed", "total"}


def _dump(value: object) -> str:
    return json.dumps(value, allow_nan=False, separators=(",", ":"), sort_keys=True)


def _unique(pairs: list[tuple[str, Any]]) -> Record:
    result = dict(pairs)
    _check(len(result) == len(pairs), "INVALID")
    return result


def _load(raw: bytes) -> Record:
    """Reject duplicates and non-object envelopes. Callers bound frame size."""
    try:
        obj = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique)
    except (ValueError, RecursionError):
        raise SyncError("INVALID") from None
    if not isinstance(obj, dict):
        raise SyncError("INVALID")
    return obj


def _revision(value: object) -> bool:
    return type(value) is int and 1 <= value <= 9007199254740991


def _requirements(required: Record, detail: bool) -> None:
    _check(
        isinstance(required, dict)
        and required.keys() == set(SHARDS)
        and all(map(_revision, required.values()))
        and type(detail) is bool,
        "INVALID",
    )


def _validate(m: Record, *, markers: bool) -> None:
    _check(
        isinstance(m, dict)
        and m.get("view") == VIEW
        and type(m.get("build")) is int
        and m["build"] == 84
        and m.get("shard") in SHARDS
        and _revision(m.get("rev")),
        "INVALID",
    )
    if markers:
        for marker in ("deleted", "disputed"):
            if m.keys() == _HEADER | {marker}:
                _check(m[marker] is True, "INVALID")
                return
    _check(
        m.keys() in (_FIELDS, _FIELDS | {"ids"})
        and type(m["total"]) is int
        and m["total"] == 3
        and type(m["failed"]) is int
        and 0 <= m["failed"] <= m["total"],
        "INVALID",
    )
    if "ids" in m:
        ids = m["ids"]
        _check(
            isinstance(ids, list)
            and len(ids) == m["failed"]
            and all(type(i) is int and 0 <= i < 3 for i in ids)
            and ids == sorted(set(ids)),
            "INVALID",
        )


def _variants(items: Iterable[Record]) -> list[Record]:
    """Join one (owner, revision). Detail subsumes only compatible counts."""
    unique = {_dump(m): m for m in items}
    refined = {m["failed"] for m in unique.values() if "ids" in m}
    return [
        m for _, m in sorted(unique.items()) if "ids" in m or m.get("failed") not in refined
    ]


def _heads(items: Iterable[Record]) -> dict[str, list[Record]]:
    heads: dict[str, list[Record]] = {}
    for m in items:
        owner = m["shard"]
        if owner not in heads or heads[owner][0]["rev"] < m["rev"]:
            heads[owner] = [m]
        elif m["rev"] == heads[owner][0]["rev"]:
            heads[owner].append(m)
    return {owner: _variants(reports) for owner, reports in heads.items()}


def _result(
    heads: dict[str, list[Record]], required: Record, detail: bool, *, exact: bool = False
) -> Record:
    gaps: dict[str, str] = {}
    revisions: dict[str, int] = {}
    ids: dict[str, list[int]] = {}
    count = 0
    for owner in SHARDS:
        if owner not in heads:
            gaps[owner] = "missing"
            continue
        reports = heads[owner]
        m = reports[0]
        revisions[owner] = m["rev"]
        if exact and m["rev"] > required[owner]:
            gaps[owner] = "unavailable-history"
        elif len(reports) > 1 or "disputed" in m:
            gaps[owner] = "disputed"
        elif "deleted" in m:
            gaps[owner] = "deleted"
        else:
            count += m["failed"]
            if m["rev"] < required[owner]:
                gaps[owner] = "outdated"
            elif detail and "ids" not in m:
                gaps[owner] = "insufficient"
            elif detail:
                ids[owner] = m["ids"].copy()
    confirmed = all(gap == "insufficient" for gap in gaps.values())
    return {
        "observedCount": count,
        "confirmedCount": count if confirmed else None,
        "total": 9 if confirmed else None,
        "ids": ids if detail and not gaps else None,
        "revisions": revisions,
        "gaps": gaps,
    }


def answer(messages: list[Record], required: Record, detail: bool) -> Record:
    """Read the latest supplied complete snapshots with per-owner lower bounds.

    IDs are exposed only when all three owners supply current, compatible
    detail. A missing detail never blocks a compatible current count.
    """
    _requirements(required, detail)
    _check(isinstance(messages, list) and len(messages) <= MAX_BATCH, "INVALID")
    for m in messages:
        _validate(m, markers=False)
    return _result(_heads(messages), required, detail)
