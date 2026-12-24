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


def test_reject_inconsistent_saved_receipts():
    accepted = reconcile(d, s, request, grant, at)["next"]
    for change in [
        lambda rs: rs.clear(),
        lambda rs: rs.append(deepcopy(rs[0])),
        lambda rs: rs[0]["outcome"].update(revision=10),
        lambda rs: rs[0]["outcome"].update(unrelated="extra data"),
        lambda rs: rs[0]["edit"]["key"].update(pk=1),
        lambda rs: rs[0]["outcome"].update(conflicts=["shirt"]),
        lambda rs: rs[0]["outcome"].update(invalidated=["unknown"]),
        lambda rs: rs[0]["edit"].update(changes={"shirt": 100}),
        lambda rs: rs[0]["edit"].update(changes={"shirt": 12}),
        lambda rs: rs.append(None),
    ]:
        damaged = deepcopy(accepted)
        change(damaged["receipts"])
        with pytest.raises(SyncError, match="STATE"):
            reconcile(d, damaged, request, grant, at)
        with pytest.raises(SyncError, match="STATE"):
            checkout(d, damaged, grant)
    assert reconcile(d, accepted, request, grant, at)["replayed"]
    with pytest.raises(SyncError, match="STATE"):
        checkout(d, accepted | {"changed": s["changed"]}, grant)


def test_actor_is_part_of_operation_identity():
    first = reconcile(d, s, request, grant, at)["next"]
    other = grant | {"actor": "coach-2"}
    second = reconcile(d, first, request, other, at)
    assert not second["replayed"] and second["outcome"]["status"] == "conflict"
    assert reconcile(d, second["next"], request, grant, at)["outcome"]["status"] == "applied"
    assert reconcile(d, second["next"], request, other, at)["outcome"]["status"] == "conflict"


def test_open_pre_release_decimal_domain_and_preserve_receipt(tmp_path):
    path = tmp_path / "old.db"
    from contextlib import closing

    from fjell_schema import identity

    authority = reconcile(d, s, request, grant, at)["next"]
    authority["version"] = 1.0
    legacy = json.dumps(
        [d["name"], 1.0, grant["scope"], identity(grant["key"])],
        separators=(",", ":"),
        ensure_ascii=False,
    )
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("CREATE TABLE fjell_authority(token TEXT PRIMARY KEY,state TEXT NOT NULL)")
        db.execute("INSERT INTO fjell_authority VALUES(?,?)", (legacy, json.dumps(authority)))
    assert fetch(path, d, grant)["revision"] == 2
    with pytest.raises(sqlite3.IntegrityError):
        create(path, d, grant["scope"], record)
    assert submit(path, d, request, grant, at)["replayed"]
    new = edit(fetch(path, d, grant), "new", {"shirt": 12})
    assert submit(path, d, new, grant, at)["outcome"]["revision"] == 3
    assert fetch(path, d, grant)["view"]["fields"]["shirt"] == 12
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT token FROM fjell_authority").fetchall() == [(legacy,)]


def test_two_stored_versions_are_ambiguous(tmp_path):
    from contextlib import closing

    path = tmp_path / "two.db"
    create(path, d, grant["scope"], record)
    with closing(sqlite3.connect(path)) as db, db:
        token, state = db.execute("SELECT token,state FROM fjell_authority").fetchone()
        legacy = json.loads(token)
        legacy[1] = float(legacy[1])
        db.execute(
            "INSERT INTO fjell_authority VALUES(?,?)",
            (json.dumps(legacy, separators=(",", ":")), state),
        )
    with pytest.raises(SyncError, match="STATE"):
        fetch(path, d, grant)
    with pytest.raises(SyncError, match="STATE"):
        submit(path, d, request, grant, at)
    with closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT state FROM fjell_authority").fetchall() == [
            (state,),
            (state,),
        ]


def test_full_valid_journal_accepts_duplicate_only():
    seed = edit(copy, "seed", {"shirt": record["shirt"]})
    receipt = reconcile(d, s, seed, grant, at)["next"]["receipts"][0]
    full = s | {"receipts": [receipt | {"edit": seed | {"id": f"id-{i}"}} for i in range(4096)]}
    assert reconcile(d, full, seed | {"id": "id-4095"}, grant, at)["replayed"]
    with pytest.raises(SyncError, match="CAPACITY"):
        reconcile(d, full, request, grant, at)
