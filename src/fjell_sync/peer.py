"""Authorized latest-only replica of the disjoint read-1 view.

Bind one instance to one live audience. Only trusted adapters receive the
issuer and ingestion methods. Client-supplied scope is always checked against
the host's immutable copy before state lookup.
"""

import hashlib
import re
import secrets
import sqlite3
import time
from collections.abc import Callable, Iterator
from contextlib import closing, contextmanager
from copy import deepcopy
from pathlib import Path
from threading import RLock

from fjell_schema import Invalid, Record, identity

from . import SyncError, _check
from .build import MAX_BATCH, VIEW, _dump, _load, _revision

PROFILE = "fjell-adaptive-v1/read-1"
# At most 64 x 4096 observations. Both sums stay within the portable
# integer range before addition, including count-only snapshots.
_MAX_TOTAL = 4096
_OWNER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}")
_FIELDS = {"shard", "rev", "failed", "total"}


def _allowed(ok: object) -> None:
    _check(ok, "DENIED")


def _authorized(check: Callable[[], bool]) -> bool:
    try:
        return check() is True
    except Exception:
        # An unavailable policy service must never leak its diagnostics.
        return False


def _label(value: object) -> bool:
    return (
        isinstance(value, str)
        and 0 < len(value) <= 256
        and not re.search(r"[\x00\ud800-\udfff]", value)
    )


def _valid(ok: object) -> None:
    _check(ok, "INVALID")


def _digest(value: object) -> str:
    return hashlib.sha256(_dump(value).encode()).hexdigest()


def _scope(scope: Record) -> None:
    _valid(
        isinstance(scope, dict)
        and scope.keys() == {"audience", "policy", "schema", "key", "filters", "order"}
        and all(_label(scope[k]) for k in ("audience", "policy", "schema"))
        and scope["filters"] == {}
        and scope["order"] == ["shard", "id"]
    )
    key = scope["key"]
    try:
        identity(key)
    except Invalid:
        raise SyncError("INVALID") from None
    kinds = [key["kt"], *(parent["kt"] for parent in key.get("loc", []))]
    _valid(
        key["kt"] == "build"
        and len(kinds) == len(set(kinds))
        and type(key["pk"]) in (int, str)
        and all(type(parent["lk"]) in (int, str) for parent in key.get("loc", []))
    )


def _row(row: Record, *, forwarded: bool, ids: bool) -> None:
    _valid(
        isinstance(row, dict)
        and isinstance(row.get("shard"), str)
        and _revision(row.get("rev"))
    )
    if forwarded and row.keys() == {"shard", "rev", "disputed"}:
        _valid(row["disputed"] is True)
        return
    _valid(
        row.keys() in (_FIELDS, _FIELDS | {"ids"})
        and type(row["failed"]) is int
        and type(row["total"]) is int
        and 0 <= row["failed"] <= row["total"] <= _MAX_TOTAL
    )
    if "ids" in row:
        _allowed(ids)
        detail = row["ids"]
        _valid(
            isinstance(detail, list)
            and len(detail) == row["failed"]
            and all(type(i) is int and 0 <= i < row["total"] for i in detail)
            and sorted(set(detail)) == detail
        )


def _join(previous: Record | None, row: Record) -> Record:
    """Monotone owner head. A dispute absorbs all evidence until a new revision."""
    if previous is None or previous["rev"] < row["rev"]:
        return row
    if previous["rev"] > row["rev"] or "disputed" in previous:
        return previous
    if (
        "disputed" in row
        or previous["failed"] != row["failed"]
        or previous["total"] != row["total"]
        or ("ids" in previous and "ids" in row and previous["ids"] != row["ids"])
    ):
        return {"shard": row["shard"], "rev": row["rev"], "disputed": True}
    return row if "ids" in row else previous


def _project(row: Record, ids: bool) -> Record:
    return {k: v for k, v in row.items() if ids or k != "ids"}


def _evaluate(
    heads: Record, required: Record, ids: bool, offset: int, end: int
) -> tuple[Record, bool]:
    count = total = seen = 0
    gaps = []
    supported: list[list[str | int]] = []
    complete = True
    for owner in sorted(required):
        row = heads.get(owner)
        target = required[owner]
        reason = None
        if row is None:
            reason = "missing"
        elif row["rev"] > target:
            reason = "unavailable-history"
        elif "disputed" in row:
            reason = "disputed"
        else:
            count += row["failed"]
            if row["rev"] < target:
                reason = "outdated"
            else:
                total += row["total"]
                if ids:
                    if "ids" not in row:
                        reason = "insufficient-detail"
                    else:
                        start = max(0, offset - seen)
                        stop = max(0, end - seen)
                        supported.extend([owner, i] for i in row["ids"][start:stop])
                        seen += len(row["ids"])
        if reason:
            gaps.append([owner, reason])
            if reason != "insufficient-detail":
                complete = False
    result: Record = {
        "observedCount": count,
        "confirmedCount": count if complete else None,
        "confirmedTotal": total if complete else None,
        "gaps": gaps,
    }
    if ids:
        result["ids"] = supported
    return result, seen > end


class Replica:
    """One authorized disjoint build view, in memory or a private SQLite database.

    authorize must synchronously resolve the authenticated principal, current
    grant, approved owner set, policy, audience and expiry for this instance.
    Rotate audience on any change. Never derive this callback from a request.
    """

    def __init__(
        self,
        scope: Record,
        owners: list[str],
        authorize: Callable[[], bool],
        *,
        ids: bool = False,
        path: str | Path | None = None,
        page_size: int = 256,
    ):
        _scope(scope)
        _valid(
            isinstance(owners, list)
            and 1 <= len(owners) <= 64
            and all(isinstance(o, str) and _OWNER.fullmatch(o) for o in owners)
            and len(owners) == len(set(owners))
            and type(ids) is bool
            and callable(authorize)
            and type(page_size) is int
            and 1 <= page_size <= _MAX_TOTAL
        )
        self._scope = deepcopy(scope)
        self._owners = tuple(sorted(owners))
        self._ids = ids
        self._authorize = authorize
        self._path = path
        self._page_size = page_size
        self._lock = RLock()
        self._closed = False
        self._state: Record = {"heads": {}, "floor": {}}
        self._cursors: dict[str, tuple[str, int, float]] = {}
        self._key = _dump([PROFILE, VIEW, scope, self._owners, ids])
        if path is not None:
            self._check_live()
            with closing(sqlite3.connect(path)) as db, db:
                db.execute(
                    "CREATE TABLE IF NOT EXISTS fjell_peer_v1 "
                    "(scope TEXT PRIMARY KEY, state BLOB NOT NULL)"
                )
                db.execute(
                    "INSERT OR IGNORE INTO fjell_peer_v1 VALUES (?, ?)",
                    (self._key, _dump(self._state).encode()),
                )

    def _check_live(self) -> None:
        _allowed(not self._closed and _authorized(self._authorize) and not self._closed)

    def close(self) -> None:
        """Revoke this instance and all its cursors. Durable data remains private."""
        with self._lock:
            self._closed = True
            self._state.clear()
            self._cursors.clear()

    def _restore(self, raw: bytes) -> Record:
        _check(isinstance(raw, bytes), "STATE")
        state = _load(raw)
        _check(
            state.keys() == {"heads", "floor"}
            and all(
                isinstance(state[k], dict) and state[k].keys() <= set(self._owners)
                for k in state
            )
            and all(map(_revision, state["floor"].values())),
            "STATE",
        )
        for owner, row in state["heads"].items():
            _row(row, forwarded=True, ids=self._ids)
            _check(row["shard"] == owner, "STATE")
        return state

    @contextmanager
    def _transaction(self, *, write: bool = False) -> Iterator[Record]:
        with self._lock:
            self._check_live()
            if self._path is None:
                state = deepcopy(self._state)
                yield state
                self._check_live()
                if write:
                    self._state = state
                return
            with closing(sqlite3.connect(self._path)) as db, db:
                if write:
                    db.execute("BEGIN IMMEDIATE")
                row = db.execute(
                    "SELECT state FROM fjell_peer_v1 WHERE scope = ?", (self._key,)
                ).fetchone()
                if row is None:
                    raise SyncError("STATE")
                state = self._restore(row[0])
                yield state
                self._check_live()
                if write:
                    data = _dump(state).encode()
                    if data != row[0]:
                        db.execute(
                            "UPDATE fjell_peer_v1 SET state = ? WHERE scope = ?",
                            (data, self._key),
                        )

    def record_write(self, issuer: str, revision: int) -> None:
        """Pin a trusted commit receipt as a minimum across peer switches."""
        self._check_live()
        _allowed(issuer in self._owners)
        _valid(_revision(revision))
        with self._transaction(write=True) as state:
            floor = state["floor"]
            floor[issuer] = max(floor.get(issuer, 0), revision)

    def _ingest(
        self, issuers: tuple[str, ...], batch: list[Record], *, forwarded: bool, ids: bool
    ) -> None:
        self._check_live()
        _allowed(all(issuer in self._owners for issuer in issuers))
        _valid(isinstance(batch, list) and len(batch) <= MAX_BATCH)
        checked = deepcopy(batch)
        for row in checked:
            _row(row, forwarded=forwarded, ids=ids and self._ids)
            _allowed(row["shard"] in issuers)
        with self._transaction(write=True) as state:
            heads = state["heads"]
            for row in checked:
                name = row["shard"]
                heads[name] = _join(heads.get(name), row)

    def accept(self, issuer: str, batch: list[Record]) -> None:
        """Accept factored snapshots from a host-authenticated owner atomically."""
        self._ingest((issuer,), batch, forwarded=False, ids=self._ids)

    def snapshots(self, *, detail: bool = False) -> list[Record]:
        """Trusted host feed. Export in the same authorized scope, never to a tool."""
        self._check_live()
        _allowed(type(detail) is bool and (not detail or self._ids))
        with self._transaction() as state:
            heads = state["heads"]
            self._check_floor(state, {o: row["rev"] for o, row in heads.items()})
            return [
                {"view": VIEW, "build": self._scope["key"]["pk"], **_project(heads[o], detail)}
                for o in sorted(heads)
            ]

    @staticmethod
    def _check_floor(state: Record, required: Record) -> None:
        _check(
            all(required.get(o, 0) >= rev for o, rev in state["floor"].items()),
            "BELOW_FLOOR",
        )

    def _binding(self, view: str, scope: Record, required: Record, detail: str) -> Record:
        self._check_live()
        _allowed(
            view == VIEW
            and scope == self._scope
            and _dump(scope) == _dump(self._scope)
            and isinstance(required, dict)
            and required.keys() == set(self._owners)
            and (detail != "ids" or self._ids)
        )
        _valid(detail in ("ids", "count") and all(map(_revision, required.values())))
        return {
            "profile": PROFILE,
            "view": VIEW,
            "scope": deepcopy(self._scope),
            "required": required.copy(),
            "detail": detail,
        }

    def _resume(self, token: str, generation: str) -> int:
        resume = self._cursors.get(token) if isinstance(token, str) else None
        if resume is None or resume[0] != generation or resume[2] <= time.monotonic():
            raise SyncError("STALE_CURSOR")
        return resume[1]

    def _cursor(self, generation: str, offset: int) -> str:
        token = secrets.token_urlsafe(24)
        if len(self._cursors) >= 128:
            del self._cursors[next(iter(self._cursors))]
        self._cursors[token] = (generation, offset, time.monotonic() + 60)
        return token

    def read(
        self, view: str, scope: Record, required: Record, detail: str, cursor: str | None = None
    ) -> Record:
        """Read an exact owner cut. Follow next for IDs, never add page counts."""
        binding = self._binding(view, scope, required, detail)
        with self._transaction() as state:
            self._check_floor(state, binding["required"])
            generation = _digest(["read", binding, state])
            offset = self._resume(cursor, generation) if cursor is not None else 0
            end = offset + self._page_size
            result, more = _evaluate(
                state["heads"], binding["required"], detail == "ids", offset, end
            )
            page: Record = {"binding": binding, "answer": result}
            if more:
                page["next"] = self._cursor(generation, end)
            return page
