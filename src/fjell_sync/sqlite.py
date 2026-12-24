"""Single-Item reference authority. Do not pass a database path from a client."""

import json
import sqlite3
from contextlib import closing
from pathlib import Path

from fjell_schema import Record, identity

from . import SyncError, checkout, reconcile, start


def _key(d: Record, scope: str, key: Record, *, legacy: bool = False) -> str:
    return json.dumps(
        [d["name"], float(d["version"]) if legacy else int(d["version"]), scope, identity(key)],
        separators=(",", ":"),
        ensure_ascii=False,
    )


def _tokens(d: Record, scope: str, key: Record) -> tuple[str, str]:
    # The preview serialized domain versions like 1.0 verbatim. Both spellings
    # identify the same authority. Never choose between conflicting histories.
    return _key(d, scope, key), _key(d, scope, key, legacy=True)


def create(path: str | Path, d: Record, scope: str, row: Record) -> None:
    """Provision once. Never reset existing revisions or operation receipts."""
    s = start(d, scope, row)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        db.execute(
            "CREATE TABLE IF NOT EXISTS fjell_authority (token TEXT PRIMARY KEY, state TEXT NOT NULL)"
        )
        tokens = _tokens(d, scope, row["key"])
        if db.execute("SELECT 1 FROM fjell_authority WHERE token IN (?,?)", tokens).fetchone():
            raise sqlite3.IntegrityError("authority exists")
        db.execute(
            "INSERT INTO fjell_authority VALUES(?,?)",
            (tokens[0], json.dumps(s, allow_nan=False)),
        )


def _read(db: sqlite3.Connection, tokens: tuple[str, str]) -> tuple[str, Record]:
    records = db.execute(
        "SELECT token,state FROM fjell_authority WHERE token IN (?,?)", tokens
    ).fetchall()
    if not records:
        raise SyncError("SCOPE")
    if len(records) != 1:
        raise SyncError("STATE")
    token, raw = records[0]
    try:
        state = json.loads(raw)
    except (ValueError, TypeError):
        raise SyncError("STATE") from None
    return token, state


def fetch(path: str | Path, d: Record, grant: Record) -> Record:
    with closing(sqlite3.connect(path)) as db:
        _, state = _read(db, _tokens(d, grant["scope"], grant["key"]))
        return checkout(d, state, grant)


def submit(path: str | Path, d: Record, request: Record, grant: Record, at: str) -> Record:
    """Use a fresh authenticated grant. Return only the receipt after commit."""
    tokens = _tokens(d, grant["scope"], grant["key"])
    with closing(sqlite3.connect(path, timeout=5)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        token, stored = _read(db, tokens)
        result = reconcile(d, stored, request, grant, at)
        state = result.pop("next")
        if not result["replayed"]:
            db.execute(
                "UPDATE fjell_authority SET state=? WHERE token=?",
                (json.dumps(state, allow_nan=False), token),
            )
    return result
