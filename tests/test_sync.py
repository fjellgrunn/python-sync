import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from copy import deepcopy
from pathlib import Path

import pytest
from fjell_schema import Invalid, domain

from fjell_sync import SyncError, checkout, edit, reconcile, start
from fjell_sync.sqlite import create, fetch, submit


def load(n):
    return json.loads((Path(__file__).parents[1] / "fixtures" / (n + ".json")).read_text())


d = domain(load("cup"))
fixture = load("offline")
grant = fixture["grant"]
record = fixture["record"]
s = start(d, grant["scope"], record)
copy = checkout(d, s, grant)
request = edit(copy, "try-1", {"shirt": 11})
at = "2026-07-01T00:00:00.000Z"


def test_offline():
    state = deepcopy(s)
    seen = {}
    for op in fixture["steps"]:
        seen[state["revision"]] = checkout(d, state, grant)
        intent = edit(seen[op["base"]], op["id"], op["changes"])
        r = reconcile(
            d,
            json.loads(json.dumps(state)),
            intent,
            grant | {"mode": op.get("mode", "strict")},
            at,
        )
        assert r["replayed"] == op.get("replay", False)
        assert r["outcome"]["revision"] == op["revision"]
        assert r["outcome"]["status"] == op["status"]
        if op["status"] == "applied":
            assert r["outcome"]["invalidated"] == ["roster"]
        if op["status"] == "conflict":
            assert r["outcome"]["conflicts"]
        state = r["next"]
    assert state["record"]["shirt"] == 7 and state["record"]["position"] == "Wing"
    assert state["record"]["refs"] == record["refs"]
    assert len(state["receipts"]) == 6
    assert state["record"]["events"]["updated"]["at"] == at and s["revision"] == 1


def test_replay():
    first = reconcile(d, s, request, grant, at)
    new = edit(checkout(d, first["next"], grant), "later", {"shirt": 22})
    second = reconcile(d, first["next"], new, grant, at)
    again = reconcile(d, second["next"], request, grant, at)
    assert (
        again["next"] == second["next"]
        and again["outcome"] == first["outcome"]
        and again["replayed"]
    )
    with pytest.raises(SyncError, match="REUSED"):
        reconcile(d, first["next"], request | {"changes": {"shirt": 12}}, grant, at)
    with pytest.raises(SyncError, match="SCOPE"):
        reconcile(d, first["next"], request, grant | {"writable": []}, at)
    other = reconcile(d, first["next"], request, grant | {"actor": "other"}, at)
    assert not other["replayed"] and other["outcome"]["status"] == "conflict"


def test_validation():
    assert set(copy["view"]["fields"]) == {"position", "shirt"}
    with pytest.raises(SyncError, match="EDIT"):
        edit(copy, "bad", {"end": None})
    for diff in [
        {"scope": "else"},
        {"changes": {"start": "x"}},
        {"key": request["key"] | {"pk": 1}},
        {"view": "else"},
        {"version": True},
        {"actor": "x"},
        {"revision": 8},
        {"id": ""},
        {"changes": {}},
    ]:
        with pytest.raises(SyncError):
            reconcile(d, s, request | diff, grant, at)
    with pytest.raises(Invalid):
        reconcile(d, s, request | {"changes": {"shirt": 100}}, grant, at)
    with pytest.raises(SyncError, match="CLOCK"):
        reconcile(d, s, request, grant, "2025-01-01T00:00:00.000Z")
    deleted = deepcopy(s)
    deleted["record"]["events"]["deleted"]["at"] = at
    with pytest.raises(SyncError, match="DELETED"):
        checkout(d, deleted, grant)
    with pytest.raises(SyncError, match="STATE"):
        checkout(d, s | {"changed": {}}, grant)
    with pytest.raises(SyncError, match="CAPACITY"):
        reconcile(d, s | {"receipts": [{"actor": "other"}] * 4096}, request, grant, at)


def test_coupled_values():
    defn = domain(load("ledger"))
    row = load("ledger-items")[2]
    g = {
        "actor": "owner",
        "scope": "ledger/A",
        "key": row["key"],
        "view": "summary",
        "writable": ["amountMinor", "currency"],
        "mode": "disjoint",
        "guards": [["amountMinor", "currency"]],
    }
    begin = start(defn, g["scope"], row)
    local = checkout(defn, begin, g)
    t = "2026-12-01T12:00:00.000Z"
    head = reconcile(defn, begin, edit(local, "fix", {"currency": "EUR"}), g, t)["next"]
    conflict = reconcile(defn, head, edit(local, "other", {"amountMinor": 0}), g, t)
    assert conflict["outcome"]["conflicts"] == ["amountMinor"]
    assert conflict["next"]["record"]["category"] == "books"
    assert conflict["next"]["record"]["amountMinor"] == -1250


def test_sqlite_race_and_disconnect(tmp_path):
    file = tmp_path / "sync.sqlite"
    create(file, d, grant["scope"], record)
    with pytest.raises(sqlite3.IntegrityError):
        create(file, d, grant["scope"], record)
    with pytest.raises(SyncError):
        fetch(file, d, grant | {"scope": "other"})
    base = fetch(file, d, grant)
    intents = [edit(base, "a", {"shirt": 12}), edit(base, "b", {"shirt": 33})]
    with ThreadPoolExecutor(2) as pool:
        receipts = list(pool.map(lambda op: submit(file, d, op, grant, at), intents))
    assert sorted(r["outcome"]["status"] for r in receipts) == ["applied", "conflict"]
    for op, r in zip(intents, receipts, strict=True):
        assert "next" not in r
        assert submit(file, d, op, grant, at) == r | {"replayed": True}
    assert fetch(file, d, grant)["revision"] == 2
