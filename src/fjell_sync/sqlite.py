"""Single-Item reference authority. Do not pass a database path from a client."""

import json
import sqlite3
from contextlib import closing
from pathlib import Path

from fjell_schema import Record, identity

from . import SyncError, checkout, reconcile, start


def _key(d: Record, scope: str, key: Record) -> str:
    return json.dumps(
        [d["name"], d["version"], scope, identity(key)],
        separators=(",", ":"),
        ensure_ascii=False,
    )


def create(path: str | Path, d: Record, scope: str, row: Record) -> None:
    """Provision once. Never reset existing revisions or operation receipts."""
    s = start(d, scope, row)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute(
            "CREATE TABLE IF NOT EXISTS fjell_authority (token TEXT PRIMARY KEY, state TEXT NOT NULL)"
        )
        db.execute(
            "INSERT INTO fjell_authority VALUES(?,?)",
            (_key(d, scope, row["key"]), json.dumps(s, allow_nan=False)),
        )


def _read(db: sqlite3.Connection, token: str) -> Record:
    data = db.execute("SELECT state FROM fjell_authority WHERE token=?", (token,)).fetchone()
    if not data:
        raise SyncError("SCOPE")
    s: Record = json.loads(data[0])
    return s


def fetch(path: str | Path, d: Record, grant: Record) -> Record:
    with closing(sqlite3.connect(path)) as db:
        return checkout(d, _read(db, _key(d, grant["scope"], grant["key"])), grant)


def submit(path: str | Path, d: Record, request: Record, grant: Record, at: str) -> Record:
    """Use a fresh authenticated grant. Return only the receipt after commit."""
    token = _key(d, grant["scope"], grant["key"])
    with closing(sqlite3.connect(path, timeout=5)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        result = reconcile(d, _read(db, token), request, grant, at)
        state = result.pop("next")
        if not result["replayed"]:
            db.execute(
                "UPDATE fjell_authority SET state=? WHERE token=?",
                (json.dumps(state, allow_nan=False), token),
            )
    return result
