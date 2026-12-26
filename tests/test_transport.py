"""Real loopback mTLS. No external endpoints, persistent certificates or customer data."""

import json
import socket
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path

import pytest

from examples.peers import FIXTURE, channel, disposable_tls
from fjell_sync import SyncError
from fjell_sync.peer import Replica
from fjell_sync.transport import (
    Offer,
    Source,
    _apply,
    _bounded,
    _pin,
    _receive,
    fingerprint,
)

SCOPE = FIXTURE["scope"]
OWNERS = FIXTURE["owners"]
VIEW = FIXTURE["view"]
CUT = FIXTURE["steps"][2]["required"]
EXPECTED = FIXTURE["steps"][2]["expected"]


def populated(owners=OWNERS):
    p = Replica(SCOPE, owners, lambda: True, ids=True)
    for step in FIXTURE["steps"][:3]:
        for row in step["send"]:
            if row["shard"] in owners:
                p.accept(row["shard"], [row])
    return p


@pytest.fixture(scope="module")
def links(tmp_path_factory):
    directory = tmp_path_factory.mktemp("peer-secrets")
    disposable_tls(directory)
    return (
        channel(directory, "origin"),
        channel(directory, "mobile"),
        fingerprint(directory / "origin.crt"),
        fingerprint(directory / "mobile.crt"),
    )


def exchange(
    links,
    publisher,
    receiver,
    *,
    reader=True,
    pin=None,
    allow=True,
    detail="ids",
    cut=CUT,
    issuers=tuple(OWNERS),
    limit=8,
    cursor=None,
    before_reply=None,
    trusted=lambda: True,
):
    tx, rx, publisher_id, receiver_id = links

    def resolve(reader_id):
        if before_reply:
            before_reply()
        return Offer(publisher, ids=allow) if reader and reader_id == receiver_id else None

    with (
        socket.create_server(("127.0.0.1", 0)) as listener,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        listener.settimeout(5)
        source = Source(
            listener.getsockname(), "localhost", pin or publisher_id, issuers, trusted, ids=True
        )
        serving = pool.submit(tx.serve_once, listener, resolve)
        try:
            return rx.pull(receiver, source, cut, detail, limit=limit, cursor=cursor)
        finally:
            serving.result(timeout=10)


def test_two_process_fixture_feed():
    example = Path(__file__).parents[1] / "examples" / "peers.py"
    output = subprocess.check_output([sys.executable, str(example), "--feed"], timeout=45)
    pages = [json.loads(line) for line in output.splitlines()]
    assert [page["answer"] for page in pages] == [s["expected"] for s in FIXTURE["steps"]]
    assert pages[3]["messages"][0] == {
        "view": VIEW,
        "build": 84,
        "shard": "linux",
        "rev": 3,
        "failed": 1,
        "total": 3,
    }
    assert pages[-1]["messages"][0] == {
        "view": VIEW,
        "build": 84,
        "shard": "linux",
        "rev": 3,
        "disputed": True,
    }


def test_backpressure_resume_retry_and_backfill(links, tmp_path):
    publisher = populated()
    path = tmp_path / "mobile.db"
    device = Replica(SCOPE, OWNERS, lambda: True, ids=True, path=path)
    transfer = exchange(links, publisher, device, detail="count", limit=1)
    assert transfer.received == 1 and transfer.next
    assert device.read(VIEW, SCOPE, CUT, "ids")["answer"]["confirmedCount"] is None
    device.close()
    device = Replica(SCOPE, OWNERS, lambda: True, ids=True, path=path)
    with pytest.raises(SyncError, match="^STALE_CURSOR$"):
        exchange(links, publisher, device, detail="ids", limit=1, cursor=transfer.next)
    while transfer.next:
        transfer = exchange(
            links, publisher, device, detail="count", limit=1, cursor=transfer.next
        )
        assert transfer.received == 1 and transfer.received_bytes < 1024
    assert device.read(VIEW, SCOPE, CUT, "count")["answer"]["confirmedCount"] == 2
    assert all("ids" not in row for row in device.snapshots(detail=True))
    assert exchange(links, publisher, device, detail="count").received == 0
    assert exchange(links, publisher, device).received == 3
    assert device.read(VIEW, SCOPE, CUT, "ids")["answer"] == EXPECTED
    assert exchange(links, publisher, device).received == 0
    assert exchange(links, publisher, device, detail="count").received == 0


def test_switch_sources_after_write_and_reconcile_with_older_peer(links, tmp_path):
    publisher = populated()
    standby = populated()
    device = Replica(SCOPE, OWNERS, lambda: True, ids=True, path=tmp_path / "client")
    assert exchange(links, publisher, device).received == 3
    device.record_write("linux", 3)
    rerun = {**CUT, "linux": 3}
    assert exchange(links, standby, device, cut=rerun).received == 0
    with pytest.raises(SyncError, match="^BELOW_FLOOR$"):
        device.read(VIEW, SCOPE, CUT, "ids")
    assert device.read(VIEW, SCOPE, rerun, "ids")["answer"]["confirmedCount"] is None
    for step in FIXTURE["steps"][3:5]:
        for row in step["send"]:
            publisher.accept(row["shard"], [row])
        assert exchange(links, publisher, device, cut=rerun).received == 1
        assert device.read(VIEW, SCOPE, rerun, "ids")["answer"] == step["expected"]
    assert exchange(links, standby, device, cut=rerun).received == 0
    assert device.read(VIEW, SCOPE, rerun, "ids")["answer"] == FIXTURE["steps"][4]["expected"]


def test_conflict_forwarding_dispute_absorption_owner_deletion(links, tmp_path):
    publisher = populated()
    relay = Replica(SCOPE, OWNERS, lambda: True, ids=True, path=tmp_path / "relay.db")
    assert exchange(links, publisher, relay).received == 3
    competing = populated()
    # Independently learned conflicting data with the same count at the same revision.
    other = Replica(SCOPE, OWNERS, lambda: True, ids=True)
    other.accept("linux", [{"shard": "linux", "rev": 2, "failed": 1, "total": 3, "ids": [0]}])
    assert exchange(links, other, relay).received == 1
    assert exchange(links, competing, relay).received == 0
    tx, rx, first, second = links
    downstream = populated()
    reversed_links = (rx, tx, second, first)
    assert exchange(reversed_links, relay, downstream, detail="count").received == 1
    assert downstream.read(VIEW, SCOPE, CUT, "ids")["answer"]["gaps"] == [["linux", "disputed"]]
    publisher.accept(
        "linux", [{"shard": "linux", "rev": 3, "failed": 0, "total": 0, "ids": []}]
    )
    cut = {**CUT, "linux": 3}
    assert exchange(links, publisher, relay, cut=cut).received == 1
    assert exchange(reversed_links, relay, downstream, cut=cut).received == 1
    assert downstream.read(VIEW, SCOPE, cut, "ids")["answer"]["confirmedTotal"] == 6


def test_revocation_scope_and_issuer_boundaries(links):
    publisher = populated()
    device = Replica(SCOPE, OWNERS, lambda: True, ids=True)
    hidden = Replica({**SCOPE, "audience": "tenant-two"}, OWNERS, lambda: True, ids=True)
    for args in ({"pin": "0" * 64}, {"reader": False}, {"allow": False}):
        with pytest.raises(SyncError, match="^DENIED$"):
            exchange(links, publisher, device, **args)
    with pytest.raises(SyncError, match="^DENIED$"):
        exchange(links, publisher, hidden)
    assert hidden.snapshots() == []
    live = True

    def revoke():
        nonlocal live
        live = False

    with pytest.raises(SyncError, match="^DENIED$"):
        exchange(links, publisher, device, before_reply=revoke, trusted=lambda: live)
    assert device.snapshots() == []
    # Trust this endpoint for only one partition.
    linux = populated(["linux"])
    with pytest.raises(SyncError, match="^DENIED$"):
        exchange(links, linux, device, issuers=("mac",))
    assert exchange(links, linux, device, issuers=("linux",)).received == 1
    assert [item["shard"] for item in device.snapshots()] == ["linux"]
    first = exchange(links, publisher, device, limit=1)
    assert first.next is not None
    with pytest.raises(SyncError, match="^DENIED$"):
        exchange(links, publisher, device, reader=False, limit=1, cursor=first.next)
    publisher.accept(
        "linux", [{"shard": "linux", "rev": 3, "failed": 0, "total": 3, "ids": []}]
    )
    with pytest.raises(SyncError, match="^STALE_CURSOR$"):
        exchange(links, publisher, device, limit=1, cursor=first.next)
    assert exchange(links, publisher, device).received == 2
    assert "ids" not in device.snapshots(detail=True)[0]
    assert device.read(VIEW, SCOPE, CUT, "ids")["answer"]["gaps"] == [
        ["linux", "unavailable-history"]
    ]


def test_interrupted_reply_does_not_apply_partial_state(links):
    tx, rx, publisher_id, _ = links
    mobile = Replica(SCOPE, OWNERS, lambda: True, ids=True)
    with socket.create_server(("127.0.0.1", 0)) as listener, ThreadPoolExecutor() as pool:
        listener.settimeout(5)

        def interrupt():
            conn, _ = listener.accept()
            with conn, tx._server.wrap_socket(conn, server_side=True) as sock:
                _receive(sock, time.monotonic() + 5)
                sock.sendall((1024).to_bytes(4, "big") + b'{"batch":[')

        serving = pool.submit(interrupt)
        source = Source(
            listener.getsockname(),
            "localhost",
            publisher_id,
            tuple(OWNERS),
            lambda: True,
            ids=True,
        )
        with pytest.raises(ConnectionError):
            rx.pull(mobile, source, CUT, "ids")
        serving.result(timeout=10)
    assert mobile.snapshots() == []
    assert exchange(links, populated(), mobile).received == 3


def test_bound_frame_size_not_just_owner_count(links):
    owners = [f"shard{i}" for i in range(8)]
    cut = dict.fromkeys(owners, 1)
    publisher = Replica(SCOPE, owners, lambda: True, ids=True)
    mobile = Replica(SCOPE, owners, lambda: True, ids=True)
    for owner in owners:
        publisher.accept(
            owner,
            [
                {
                    "shard": owner,
                    "rev": 1,
                    "total": 4096,
                    "failed": 4096,
                    "ids": list(range(4096)),
                }
            ],
        )
    first = exchange(links, publisher, mobile, cut=cut, issuers=tuple(owners))
    assert 0 < first.received < 8 and first.received_bytes <= 128 * 1024 + 4
    assert first.next
    last = exchange(links, publisher, mobile, cut=cut, issuers=tuple(owners), cursor=first.next)
    assert last.next is None and last.received + first.received == 8
    assert mobile.read(VIEW, SCOPE, cut, "count")["answer"]["confirmedTotal"] == 8 * 4096


def test_client_denies_mismatched_response_before_commit(links):
    _, _, pin, _ = links
    mobile = Replica(SCOPE, OWNERS, lambda: True, ids=True)
    source = Source(("127.0.0.1", 1), "localhost", pin, ("linux",), lambda: True, ids=True)
    binding = mobile._binding(VIEW, SCOPE, CUT, "ids")
    request = {"binding": binding, "limit": 1}
    reply = {"format": "fjell.peer/read-1", "binding": binding, "next": None, "batch": []}
    for malformed in (
        {"binding": {**binding, "required": {"linux": 3}}},
        {"batch": [{"shard": "mac"}]},
        {"batch": [{"shard": "linux", "rev": 1, "ids": []}]},
        {"next": "untrusted"},
        {"batch": [{}, {}]},
    ):
        with pytest.raises(SyncError):
            _apply(mobile, source, request, {**reply, **malformed})
    assert mobile.snapshots() == []
    with pytest.raises(SyncError):
        replace(source, issuers=())._check(mobile, "ids")
    with pytest.raises(SyncError):
        replace(source, ids=False)._check(mobile, "ids")


def test_deadlines_and_certificate_required():
    with socket.socket() as sock, pytest.raises(TimeoutError):
        _bounded(sock, 0)

    class NoCertificate:
        def getpeercert(self, binary_form):
            return None

    with pytest.raises(SyncError, match="^DENIED$"):
        _pin(NoCertificate())


def test_count_continuation_survives_only_detail_change(links):
    publisher = Replica(SCOPE, OWNERS, lambda: True, ids=True)
    for step in FIXTURE["steps"][:2]:
        for row in step["send"]:
            publisher.accept(row["shard"], [row])
    device = Replica(SCOPE, OWNERS, lambda: True)
    first = exchange(links, publisher, device, detail="count", limit=1, allow=False)
    assert first.next
    publisher.accept("mac", FIXTURE["steps"][2]["send"])
    transfer = exchange(
        links, publisher, device, detail="count", limit=1, allow=False, cursor=first.next
    )
    assert transfer.received == 1


def test_1024_partitions_over_mutual_tls(links):
    """Each split sends only missing information from the left to the right replica."""
    tx, rx, publisher_id, receiver_id = links
    ten = []
    for owner, rev, ids in (
        ("linux", 1, [0]),
        ("linux", 2, [1]),
        ("mac", 1, [0, 2]),
        ("mac", 2, [2]),
        ("win", 1, []),
    ):
        count = {"shard": owner, "rev": rev, "total": 3, "failed": len(ids)}
        ten.extend([count, {**count, "ids": ids}])
    with (
        socket.create_server(("127.0.0.1", 0)) as listener,
        ThreadPoolExecutor(max_workers=1) as pool,
    ):
        listener.settimeout(5)
        source = Source(
            listener.getsockname(),
            "localhost",
            publisher_id,
            tuple(OWNERS),
            lambda: True,
            ids=True,
        )
        for mask in range(1024):
            left = Replica(SCOPE, OWNERS, lambda: True, ids=True)
            right = Replica(SCOPE, OWNERS, lambda: True, ids=True)
            for i, row in enumerate(reversed(ten)):
                target = left if mask & (1 << i) else right
                target.accept(row["shard"], [row, row])
            grant = {receiver_id: Offer(left, ids=True)}
            serving = pool.submit(tx.serve_once, listener, grant.get)
            result = rx.pull(right, source, CUT, "ids")
            assert serving.result(timeout=10), mask
            assert result.next is None, mask
            assert right.read(VIEW, SCOPE, CUT, "ids")["answer"] == EXPECTED, mask


@pytest.mark.parametrize("outcome", ["revoked", "downgraded", "policy-error", "replaced"])
def test_grant_change_during_request_discloses_nothing(links, outcome):
    tx, rx, origin_id, reader_id = links
    origin = populated()
    mobile = Replica(SCOPE, OWNERS, lambda: True, ids=True)
    decisions = []

    def lookup(certificate):
        assert certificate == reader_id
        decisions.append(certificate)
        if len(decisions) == 1:
            return Offer(origin, ids=True)
        if outcome == "policy-error":
            raise RuntimeError("private detail")
        if outcome == "replaced":
            return Offer(populated(), ids=True)
        if outcome == "downgraded":
            return Offer(origin, ids=False)
        return None

    with socket.create_server(("127.0.0.1", 0)) as listener, ThreadPoolExecutor() as pool:
        listener.settimeout(5)
        source = Source(
            listener.getsockname(),
            "localhost",
            origin_id,
            tuple(OWNERS),
            lambda: True,
            ids=True,
        )
        serving = pool.submit(tx.serve_once, listener, lookup)
        with pytest.raises(SyncError, match="^DENIED$"):
            rx.pull(mobile, source, CUT, "ids")
        assert not serving.result(timeout=10)
    assert len(decisions) == 2 and mobile.snapshots() == []
