"""Build 84 consumer acceptance tests for the B-local read-1 adapter."""

import io
import json
import subprocess
import sys
from itertools import chain

import pytest

from fjell_sync import SyncError
from fjell_sync.build import MAX_BYTES, _heads, answer
from fjell_sync.consumer import consume

REQUIRED = {"linux": 2, "mac": 2, "win": 1}


def report(shard, rev, ids, *, count=False):
    item = {
        "view": "failed-tests/1",
        "build": 84,
        "shard": shard,
        "rev": rev,
        "failed": len(ids),
        "total": 3,
    }
    if not count:
        item["ids"] = ids
    return item


def test_replacement_drops_stale_ids():
    observed = [report("linux", 2, [1]), report("mac", 2, [2]), report("win", 1, [])]
    assert answer(observed, REQUIRED, True)["ids"] == {"linux": [1], "mac": [2], "win": []}

    observed.append(report("linux", 3, [0], count=True))
    current = {**REQUIRED, "linux": 3}
    rerun = answer(observed, current, True)
    assert rerun["confirmedCount"] == 2
    assert rerun["ids"] is None
    assert rerun["gaps"] == {"linux": "insufficient"}

    observed.extend([report("linux", 3, [0]), report("linux", 2, [1])])
    assert answer(observed, current, True)["ids"] == {"linux": [0], "mac": [2], "win": []}


def base():
    return [
        report(owner, rev, ids, count=count)
        for owner, rev, ids in (
            ("linux", 1, [0]),
            ("linux", 2, [1]),
            ("mac", 1, [0, 2]),
            ("mac", 2, [2]),
            ("win", 1, []),
        )
        for count in (True, False)
    ]


COMPLETE = {
    "observedCount": 2,
    "confirmedCount": 2,
    "total": 9,
    "ids": {"linux": [1], "mac": [2], "win": []},
    "revisions": REQUIRED,
    "gaps": {},
}


def test_progressive_answer():
    first = [report("linux", 1, [0]), report("mac", 1, [0, 2], count=True)]
    assert answer(first, REQUIRED, True) == {
        "observedCount": 3,
        "confirmedCount": None,
        "total": None,
        "ids": None,
        "revisions": {"linux": 1, "mac": 1},
        "gaps": {"linux": "outdated", "mac": "outdated", "win": "missing"},
    }
    summaries = base()[::2]
    assert answer(summaries, REQUIRED, True) == {
        **COMPLETE,
        "ids": None,
        "gaps": dict.fromkeys(REQUIRED, "insufficient"),
    }
    assert answer(summaries, REQUIRED, False) == {**COMPLETE, "ids": None}
    assert answer(base(), REQUIRED, False) == {**COMPLETE, "ids": None}
    assert answer([report("win", 1, [])], REQUIRED, True)["gaps"] == {
        "linux": "missing",
        "mac": "missing",
    }


def test_all_1024_two_way_partitions():
    ten = base()
    for mask in range(1 << len(ten)):
        left = [m for i, m in enumerate(ten) if mask & (1 << i)]
        right = [m for i, m in enumerate(ten) if not mask & (1 << i)]
        forwarded = list(chain.from_iterable(_heads(left).values()))
        received = list(chain.from_iterable(_heads(reversed(right)).values()))
        assert answer(received + forwarded + received, REQUIRED, True) == COMPLETE, mask
        assert answer(forwarded + received + forwarded, REQUIRED, True) == COMPLETE, mask


@pytest.mark.parametrize(
    "conflict",
    [
        report("linux", 2, [2]),
        report("linux", 2, [1, 2], count=True),
        report("linux", 2, []),
    ],
)
def test_disputed_even_when_outdated(conflict):
    newer = {**REQUIRED, "linux": 3}
    for msgs in (base() + [conflict], [conflict] + base()):
        assert answer(msgs, newer, True) == {
            "observedCount": 1,
            "confirmedCount": None,
            "total": None,
            "ids": None,
            "revisions": REQUIRED,
            "gaps": {"linux": "disputed"},
        }
        assert answer([report("linux", 3, [1]), *msgs], newer, True) == {
            **COMPLETE,
            "revisions": newer,
        }


@pytest.mark.parametrize(
    "changes",
    [
        {"view": "other"},
        {"build": "84"},
        {"build": 85},
        {"build": 84.0},
        {"shard": "solaris"},
        {"shard": []},
        {"rev": 0},
        {"rev": True},
        {"rev": 1.5},
        {"rev": 2**53},
        {"total": 4},
        {"total": 3.0},
        {"failed": True},
        {"failed": 0},
        {"ids": [False]},
        {"ids": ["0"]},
        {"ids": None},
        {"ids": [-1]},
        {"ids": [3]},
        {"failed": 2, "ids": [2, 1]},
        {"failed": 2, "ids": [0, 0]},
        {"credential": "redact"},
        {"deleted": True},
    ],
)
def test_validate_message(changes):
    with pytest.raises(SyncError, match="^INVALID$"):
        answer([{**report("linux", 2, [0]), **changes}], REQUIRED, True)


def test_consumer_boundaries():
    good = {"messages": base(), "required": REQUIRED, "detail": True}
    invalid = [
        b"[1.0]",
        b'{"raw":NaN}',
        b'{"raw":-0}',
        b"{",
        b'{"detail":false,"detail":true,"messages":[],"required":{"linux":2,"mac":2,"win":1}}',
        b"[" * 1500 + b"]" * 1500,
        b"\xff",
        b" " * (3 * MAX_BYTES),
        *[
            json.dumps(v).encode()
            for v in (
                [],
                {**good, "extra": False},
                {**good, "detail": 0},
                {**good, "messages": [None]},
                {**good, "messages": {}},
                {**good, "messages": [base()[0]] * 257},
                {**good, "required": {"linux": 1}},
                {**good, "required": {**REQUIRED, "mac": False}},
            )
        ],
    ]
    target = io.BytesIO()
    consume(io.BytesIO(b"\n".join([*invalid, json.dumps(good).encode()])), target)
    assert [json.loads(line) for line in target.getvalue().splitlines()] == [
        *[{"error": "invalid"}] * len(invalid),
        COMPLETE,
    ]
    run = subprocess.run(
        [sys.executable, "-m", "fjell_sync.consumer"],
        input=json.dumps(good).encode(),
        capture_output=True,
        check=True,
        timeout=10,
    )
    assert json.loads(run.stdout) == COMPLETE
    assert not run.stderr
