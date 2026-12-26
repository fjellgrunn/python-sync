"""Build 84 consumer acceptance tests for the B-local read-1 adapter."""

from fjell_sync.build import answer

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
