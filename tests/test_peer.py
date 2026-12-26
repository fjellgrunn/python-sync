"""Python peer consumer against the pinned read-1 fixture, latest-only."""

import hashlib
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path

import pytest

from fjell_sync import SyncError
from fjell_sync.peer import Replica

RAW = (Path(__file__).parents[1] / "fixtures" / "build-84.json").read_bytes()
FIXTURE = json.loads(RAW)
SCOPE = FIXTURE["scope"]
OWNERS = FIXTURE["owners"]
VIEW = FIXTURE["view"]


@pytest.mark.parametrize("persistent", [False, True])
def test_profile(tmp_path, persistent):
    assert hashlib.sha256(RAW).hexdigest() == (
        "6ae64316dc3d54fa26b5b46a44c1d92e2a6af42ef8bc69631fcb441207f04fb9"
    )
    path = tmp_path / "scope.db" if persistent else None
    peer = Replica(SCOPE, OWNERS, lambda: True, path=path, ids=True)
    for step in FIXTURE["steps"]:
        for m in step["send"]:
            peer.accept(m["shard"], [m, m])
        if persistent:
            peer.close()
            peer = Replica(SCOPE, OWNERS, lambda: True, path=path, ids=True)
        cut = step["required"]
        assert peer.read(VIEW, SCOPE, cut, "ids") == {
            "binding": {
                "profile": FIXTURE["profile"],
                "view": VIEW,
                "scope": SCOPE,
                "required": cut,
                "detail": "ids",
            },
            "answer": step["expected"],
        }, step["name"]
        count = {k: v for k, v in step["expected"].items() if k != "ids"}
        count["gaps"] = [g for g in count["gaps"] if g[1] != "insufficient-detail"]
        assert peer.read(VIEW, SCOPE, cut, "count")["answer"] == count


@pytest.mark.parametrize("persistent", [False, True])
def test_each_read_and_page_checks_scope_principal_and_fresh_grant(tmp_path, persistent):
    live = True
    path = tmp_path / "peer.db" if persistent else None
    peer = Replica(SCOPE, ["linux"], lambda: live, ids=True, page_size=1, path=path)
    cut = {"linux": 1}
    row = {"shard": "linux", "rev": 1, "failed": 2, "total": 3, "ids": [0, 2]}
    peer.accept("linux", [row])
    first = peer.read(VIEW, SCOPE, cut, "ids")
    cursor = first["next"]
    assert first["answer"]["ids"] == [["linux", 0]]
    first["answer"]["ids"].clear()
    first["binding"]["scope"]["key"]["pk"] = "84"
    row["ids"][1] = 1
    peer.accept("linux", [{"shard": "linux", "rev": 1, "failed": 2, "total": 3}])
    last = peer.read(VIEW, SCOPE, cut, "ids", cursor)
    assert last["answer"]["ids"] == [["linux", 2]]
    assert last["answer"]["confirmedCount"] == 2 and "next" not in last
    assert peer.read(VIEW, SCOPE, cut, "ids", cursor) == last
    for altered in (
        {"audience": "second"},
        {"schema": "ci/2"},
        {"policy": "visible/2"},
        {"filters": {"tag": "a"}},
        {"order": ["id", "shard"]},
        {"key": {"kt": "build", "pk": "84"}},
        {"key": {"kt": "build", "pk": 84.0}},
    ):
        with pytest.raises(SyncError, match="^DENIED$"):
            peer.read(VIEW, {**SCOPE, **altered}, cut, "ids")
    with pytest.raises(SyncError, match="^DENIED$"):
        peer.read("other/1", SCOPE, cut, "ids")
    with pytest.raises(SyncError, match="^DENIED$"):
        peer.read(VIEW, SCOPE, {**cut, "hidden": 1}, "ids")
    with pytest.raises(SyncError, match="^DENIED$"):
        peer.accept("mac", [])
    with pytest.raises(SyncError, match="^DENIED$"):
        peer.accept("linux", [{**row, "shard": "mac"}])
    for required, detail in ((cut, "count"), ({"linux": 2}, "ids")):
        with pytest.raises(SyncError, match="^STALE_CURSOR$"):
            peer.read(VIEW, SCOPE, required, detail, cursor)
    live = False
    for call in (
        lambda: peer.read(VIEW, SCOPE, cut, "ids", cursor),
        lambda: peer.accept("linux", [row]),
        lambda: peer.snapshots(detail=True),
        lambda: peer.record_write("linux", 2),
    ):
        with pytest.raises(SyncError, match="^DENIED$"):
            call()
    live = True
    peer.accept("linux", [{**row, "rev": 2, "ids": [], "failed": 0, "total": 0}])
    with pytest.raises(SyncError, match="^STALE_CURSOR$"):
        peer.read(VIEW, SCOPE, cut, "ids", cursor)
    assert peer.read(VIEW, SCOPE, {"linux": 2}, "ids")["answer"] == {
        "confirmedCount": 0,
        "confirmedTotal": 0,
        "observedCount": 0,
        "gaps": [],
        "ids": [],
    }
    peer.close()
    with pytest.raises(SyncError, match="^DENIED$"):
        peer.snapshots()


def test_cursor_expiry_eviction_and_binding(monkeypatch):
    peer = Replica(SCOPE, ["linux"], lambda: True, ids=True, page_size=1)
    peer.accept("linux", [{"shard": "linux", "rev": 1, "total": 2, "failed": 2, "ids": [0, 1]}])

    def query(cursor=None):
        return peer.read(VIEW, SCOPE, {"linux": 1}, "ids", cursor)

    oldest = query()["next"]
    for _ in range(128):
        latest = query()["next"]
    with pytest.raises(SyncError, match="^STALE_CURSOR$"):
        query(oldest)
    monkeypatch.setattr("fjell_sync.peer.time.monotonic", lambda: float("inf"))
    with pytest.raises(SyncError, match="^STALE_CURSOR$"):
        query(latest)


def test_typed_nested_keys_distinct_audiences_and_persisted_write_floor(tmp_path):
    database = tmp_path / "peers.db"
    parents = [{"kt": "season", "lk": 0}, {"kt": "team", "lk": "0"}]
    key = {"kt": "build", "pk": 0, "loc": parents}
    scope = {**SCOPE, "key": key}

    def instance(s):
        return Replica(s, ["linux"], lambda: True, path=database, ids=True)

    peer = instance(scope)
    row = {"shard": "linux", "rev": 2, "failed": 1, "total": 3, "ids": [0]}
    peer.accept("linux", [row])
    for other in (
        {**scope, "key": {**key, "pk": "0"}},
        {**scope, "key": {**key, "loc": parents[::-1]}},
        {**scope, "key": {**key, "loc": [{**parents[0], "lk": "0"}, parents[1]]}},
        {**scope, "audience": "other"},
        {**scope, "policy": "visible/2"},
    ):
        with pytest.raises(SyncError, match="^DENIED$"):
            peer.read(VIEW, other, {"linux": 2}, "ids")
        assert instance(other).snapshots(detail=True) == []
    detail = peer.snapshots(detail=True)
    assert detail == [{"view": VIEW, "build": 0, **row}]
    detail[0]["ids"].clear()
    assert peer.snapshots(detail=True)[0]["ids"] == [0]
    assert "ids" not in peer.snapshots()[0]
    peer.record_write("linux", 3)
    peer.record_write("linux", 1)
    peer.close()
    peer = instance(scope)
    with pytest.raises(SyncError, match="^BELOW_FLOOR$"):
        peer.read(VIEW, scope, {"linux": 2}, "ids")
    with pytest.raises(SyncError, match="^BELOW_FLOOR$"):
        peer.snapshots()
    assert peer.read(VIEW, scope, {"linux": 3}, "ids")["answer"]["confirmedCount"] is None
    peer.accept("linux", [{**row, "rev": 3}])
    assert peer.snapshots(detail=True)[0]["rev"] == 3


def test_private_count_only_replica():
    peer = Replica(SCOPE, ["linux"], lambda: True)
    row = {"shard": "linux", "rev": 1, "failed": 0, "total": 3}
    peer.accept("linux", [row])
    with pytest.raises(SyncError, match="^DENIED$"):
        peer.accept("linux", [{**row, "ids": []}])
    with pytest.raises(SyncError, match="^DENIED$"):
        peer.snapshots(detail=True)
    with pytest.raises(SyncError, match="^DENIED$"):
        peer.read(VIEW, SCOPE, {"linux": 1}, "ids")
    assert peer.read(VIEW, SCOPE, {"linux": 1}, "count")["answer"]["confirmedCount"] == 0


@pytest.mark.parametrize(
    "change",
    [
        {"ids": None},
        {"ids": ["0"]},
        {"ids": [0, 0], "failed": 2},
        {"ids": [1, 0], "failed": 2},
        {"ids": [3]},
        {"ids": [True]},
        {"failed": -1},
        {"failed": 4},
        {"total": 0},
        {"rev": False},
        {"rev": 0},
        {"rev": 2**53},
        {"unknown": 1},
        {"rev": 1.0},
        {"disputed": True},
    ],
)
def test_malformed_atomic_rejection(change):
    peer = Replica(SCOPE, ["linux"], lambda: True, ids=True)
    good = {"shard": "linux", "rev": 1, "failed": 1, "total": 3, "ids": [0]}
    with pytest.raises(SyncError, match="^INVALID$"):
        peer.accept("linux", [good, {**good, **change}])
    assert peer.snapshots() == []


@pytest.mark.parametrize("total", [4097, 9007199254740991])
def test_oversize_count_rejected_before_addition(total):
    peer = Replica(SCOPE, ["linux", "mac"], lambda: True)
    with pytest.raises(SyncError, match="^INVALID$"):
        peer.accept("linux", [{"shard": "linux", "rev": 1, "failed": 0, "total": total}])
    assert peer.snapshots() == []


def test_invalid_config_missing_or_corrupt_state(tmp_path):
    with pytest.raises(SyncError, match="^INVALID$"):
        Replica({**SCOPE, "key": {}}, OWNERS, lambda: True)
    with pytest.raises(SyncError, match="^INVALID$"):
        Replica(SCOPE, ["linux", "linux"], lambda: True)
    path = tmp_path / "peer.sqlite"
    peer = Replica(SCOPE, OWNERS, lambda: True, path=path)
    with closing(sqlite3.connect(path)) as db:
        with db:
            db.execute("UPDATE fjell_peer_v1 SET state=?", (b"{}",))
        with pytest.raises(SyncError, match="^STATE$"):
            peer.snapshots()
        with db:
            db.execute("DELETE FROM fjell_peer_v1")
        with pytest.raises(SyncError, match="^STATE$"):
            peer.snapshots()


def test_concurrent_corrections_are_durable(tmp_path):
    path = tmp_path / "peers.db"
    peers = [Replica(SCOPE, ["linux"], lambda: True, path=path, ids=True) for _ in range(3)]
    row = {"shard": "linux", "rev": 2, "failed": 1, "total": 3, "ids": [0]}
    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [
            executor.submit(peers[i].accept, "linux", [{**row, "ids": [i]}]) for i in range(2)
        ]
        for future in futures:
            future.result()
    for peer in peers:
        assert peer.snapshots() == [
            {"view": VIEW, "build": 84, "shard": "linux", "rev": 2, "disputed": True}
        ]
    peers[2].accept("linux", [{**row, "rev": 3}])
    peers[0].accept("linux", [row])
    assert peers[1].snapshots(detail=True) == [{"view": VIEW, "build": 84, **row, "rev": 3}]


def test_portable_parent_kinds_labels_and_owner_names():
    for loc in (
        [{"kt": "build", "lk": 0}],
        [{"kt": "team", "lk": 1}, {"kt": "team", "lk": 0}],
        [{"kt": "constructor", "lk": 0}],
        [{"kt": "0team", "lk": "0"}],
    ):
        with pytest.raises(SyncError, match="^INVALID$"):
            Replica({**SCOPE, "key": {**SCOPE["key"], "loc": loc}}, OWNERS, lambda: True)
    for audience in ("", "a" * 257, "a\0b", "\ud800"):
        with pytest.raises(SyncError, match="^INVALID$"):
            Replica({**SCOPE, "audience": audience}, OWNERS, lambda: True)
    scope = {**SCOPE, "audience": "målgruppe 2"}
    names = ["constructor", "3", "A", "toString"]
    peer = Replica(scope, names, lambda: True, ids=True, page_size=3)
    for owner in names:
        peer.accept(owner, [{"shard": owner, "rev": 1, "failed": 2, "total": 2, "ids": [0, 1]}])
    cut = dict.fromkeys(names, 1)
    cursor = None
    ids = []
    for _ in range(3):
        page = peer.read(VIEW, scope, cut, "ids", cursor)
        ids.extend(page["answer"]["ids"])
        assert page["answer"]["confirmedCount"] == 8
        cursor = page.get("next")
    assert cursor is None
    assert ids == [[owner, i] for owner in sorted(names) for i in (0, 1)]


def test_policy_error_and_close_during_check_are_content_free():
    def broken():
        raise RuntimeError("never echo policy diagnostics")

    peer = Replica(SCOPE, OWNERS, broken)
    with pytest.raises(SyncError, match="^DENIED$"):
        peer.read(VIEW, SCOPE, {"linux": 1}, "count")

    def closing_policy():
        closing_peer.close()
        return True

    closing_peer = Replica(SCOPE, OWNERS, closing_policy)
    with pytest.raises(SyncError, match="^DENIED$"):
        closing_peer.snapshots()
