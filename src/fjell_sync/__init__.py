"""Pure offline edit reconciliation. Keep the authoritative state private."""

import re
from copy import deepcopy
from typing import Any

from fjell_schema import Invalid, Record, identity, item, key, patch, project

_BASE = {"format", "domain", "scope", "version", "revision"}


class SyncError(ValueError):
    def __init__(self, code: str):
        super().__init__(code)
        self.code = code


def _check(ok: object, code: str) -> None:
    if not ok:
        raise SyncError(code)


def _token(x: Any) -> bool:
    return isinstance(x, str) and re.fullmatch(r"[A-Za-z0-9_.:/-]{1,128}", x) is not None


def _positive(x: Any) -> bool:
    return (
        type(x) is int or (type(x) is float and x.is_integer())
    ) and 0 < x <= 9007199254740991


def _fields(x: Any, allowed: list[str]) -> bool:
    return isinstance(x, list) and all(k in allowed for k in x) and len(set(x)) == len(x)


def _context(s: Record) -> Record:
    return {k: s[k] for k in ("domain", "scope", "version", "revision")}


def start(d: Record, scope: str, raw: Any) -> Record:
    _check(_token(scope), "SCOPE")
    record = item(d, raw)
    fields = d["items"][record["key"]["kt"]]["fields"]
    return {
        "format": "fjell.authority/1",
        "domain": d["name"],
        "version": d["version"],
        "scope": scope,
        "record": record,
        "revision": 1,
        "changed": dict.fromkeys(fields, 1),
        "receipts": [],
    }


def _journal(d: Record, s: Record, views: Record) -> None:
    """Verify saved outcomes against the ordered edits before a checkout or retry."""
    revision = 1
    confirmed: Record = {}
    witnessed: set[str] = set()
    seen: set[tuple[str, str]] = set()
    for r in s["receipts"]:
        _check(
            isinstance(r, dict)
            and r.keys() == {"actor", "edit", "outcome"}
            and _token(r["actor"]),
            "STATE",
        )
        e, o = r["edit"], r["outcome"]
        _check(
            isinstance(e, dict)
            and e.keys() == _BASE | {"id", "key", "view", "changes"}
            and e["format"] == "fjell.edit/1"
            and _token(e["id"])
            and _positive(e["revision"])
            and e["revision"] <= revision
            and e["domain"] == s["domain"]
            and e["scope"] == s["scope"]
            and _positive(e["version"])
            and e["version"] == s["version"]
            and isinstance(e["view"], str)
            and e["view"] in views
            and isinstance(e["changes"], dict),
            "STATE",
        )
        op = (r["actor"], e["id"])
        _check(op not in seen, "STATE")
        seen.add(op)
        try:
            _check(identity(e["key"]) == identity(s["record"]["key"]), "STATE")
            patch(d, s["record"], e["changes"], views[e["view"]])
        except Invalid:
            raise SyncError("STATE") from None
        _check(
            isinstance(o, dict)
            and o.keys() == {"status", "revision", "conflicts", "invalidated"}
            and _fields(o["conflicts"], list(e["changes"]))
            and _fields(o["invalidated"], list(views)),
            "STATE",
        )
        if o["status"] == "applied":
            _check(not o["conflicts"] and e["view"] in o["invalidated"], "STATE")
            revision += 1
        else:
            _check(
                not o["invalidated"]
                and (
                    (o["status"] == "conflict" and o["conflicts"] and e["revision"] < revision)
                    or (o["status"] == "unchanged" and not o["conflicts"])
                ),
                "STATE",
            )
        if o["status"] != "conflict":
            for field, value in e["changes"].items():
                marker = s["changed"][field]
                if o["status"] == "unchanged":
                    _check(field not in confirmed or confirmed[field] == value, "STATE")
                else:
                    if field in confirmed and confirmed[field] != value:
                        _check(marker >= revision, "STATE")
                    if marker == revision:
                        witnessed.add(field)
                confirmed[field] = value
        _check(_positive(o["revision"]) and o["revision"] == revision, "STATE")
    _check(
        s["revision"] == revision and (revision == 1 or revision in s["changed"].values()),
        "STATE",
    )
    _check(all(v == 1 or f in witnessed for f, v in s["changed"].items()), "STATE")
    _check(all(s["record"][f] == v for f, v in confirmed.items()), "STATE")


def _authorize(d: Record, s: Record, g: Record) -> Record:
    _check(
        isinstance(s, dict)
        and s.keys() == _BASE | {"record", "changed", "receipts"}
        and s["format"] == "fjell.authority/1"
        and s["domain"] == d["name"]
        and _positive(s["version"])
        and s["version"] == d["version"]
        and _positive(s["revision"])
        and isinstance(s["receipts"], list)
        and len(s["receipts"]) <= 4096,
        "STATE",
    )
    row = item(d, s["record"])
    kind: Record = d["items"][row["key"]["kt"]]
    all_fields = list(kind["fields"])
    _check(
        isinstance(s["changed"], dict)
        and s["changed"].keys() == set(all_fields)
        and all(_positive(v) and v <= s["revision"] for v in s["changed"].values()),
        "STATE",
    )
    _check(
        isinstance(g, dict)
        and _token(g.get("actor"))
        and _token(g.get("scope"))
        and g["scope"] == s["scope"]
        and identity(key(d, g.get("key"))) == identity(row["key"])
        and isinstance(g.get("view"), str)
        and g["view"] in kind["views"]
        and _fields(g.get("writable"), kind["views"][g["view"]])
        and g.get("mode", "strict") in ("strict", "disjoint")
        and isinstance(g.get("guards", []), list)
        and all(_fields(f, all_fields) for f in g.get("guards", [])),
        "SCOPE",
    )
    _check(row["events"]["deleted"]["at"] is None, "DELETED")
    return kind


def checkout(d: Record, s: Record, g: Record) -> Record:
    """Expose only the approved projection to the device."""
    kind = _authorize(d, s, g)
    _journal(d, s, kind["views"])
    return {
        "format": "fjell.checkout/1",
        **_context(s),
        "view": project(d, s["record"], g["view"]),
    }


def edit(copy: Record, operation: str, changes: Record) -> Record:
    _check(
        isinstance(copy, dict)
        and copy.keys() == _BASE | {"view"}
        and copy["format"] == "fjell.checkout/1"
        and isinstance(copy["view"], dict)
        and copy["view"].get("format") == "fjell.view/1"
        and _positive(copy["revision"])
        and _token(operation)
        and isinstance(changes, dict)
        and changes
        and isinstance(copy["view"].get("fields"), dict)
        and changes.keys() <= copy["view"]["fields"].keys()
        and {"key", "view"} <= copy["view"].keys(),
        "EDIT",
    )
    return deepcopy(
        {
            "format": "fjell.edit/1",
            **_context(copy),
            "key": copy["view"]["key"],
            "view": copy["view"]["view"],
            "id": operation,
            "changes": changes,
        }
    )


def reconcile(d: Record, s: Record, request: Record, g: Record, at: str) -> Record:
    """Run inside a server transaction. Commit next once before acknowledging."""
    kind = _authorize(d, s, g)
    _check(
        isinstance(request, dict)
        and request.keys() == _BASE | {"key", "view", "id", "changes"}
        and request["format"] == "fjell.edit/1"
        and _token(request["id"])
        and _positive(request["revision"])
        and request["revision"] <= s["revision"]
        and isinstance(request["changes"], dict),
        "EDIT",
    )
    _check(
        request["scope"] == s["scope"]
        and request["domain"] == d["name"]
        and _positive(request["version"])
        and request["version"] == d["version"]
        and request["view"] == g["view"]
        and identity(key(d, request["key"])) == identity(s["record"]["key"]),
        "SCOPE",
    )
    changes = request["changes"]
    _check(changes and changes.keys() <= set(g["writable"]), "SCOPE")
    candidate = patch(d, s["record"], changes, g["writable"])
    if len(s["receipts"]) == 4096:
        _check(
            any(
                isinstance(r, dict)
                and r.get("actor") == g["actor"]
                and isinstance(r.get("edit"), dict)
                and r["edit"].get("id") == request["id"]
                for r in s["receipts"]
            ),
            "CAPACITY",
        )
    _journal(d, s, kind["views"])
    for receipt in s["receipts"]:
        if receipt["actor"] == g["actor"] and receipt["edit"]["id"] == request["id"]:
            _check(receipt["edit"] == request, "REUSED")
            return {
                "next": deepcopy(s),
                "outcome": deepcopy(receipt["outcome"]),
                "replayed": True,
            }
    conflicts = []
    for f in sorted(changes):
        related = {f} | {x for group in g.get("guards", []) if f in group for x in group}
        if g.get("mode") == "disjoint":
            stale = any(s["changed"][x] > request["revision"] for x in related)
        else:
            stale = s["revision"] != request["revision"]
        if stale:
            conflicts.append(f)
    changed = {f for f in changes if candidate[f] != s["record"][f]}
    state = deepcopy(s)
    status = "conflict" if conflicts else "applied" if changed else "unchanged"
    invalidated = []
    if status == "applied":
        _check(_positive(s["revision"] + 1), "CAPACITY")
        _check(isinstance(at, str) and at >= s["record"]["events"]["updated"]["at"], "CLOCK")
        candidate["events"]["updated"]["at"] = at
        state["record"] = item(d, candidate)
        state["revision"] += 1
        for f in changed:
            state["changed"][f] = state["revision"]
        invalidated = sorted(
            v for v, cols in kind["views"].items() if changed.intersection(cols)
        )
    outcome = {
        "status": status,
        "revision": state["revision"],
        "conflicts": conflicts,
        "invalidated": invalidated,
    }
    state["receipts"].append(
        {"actor": g["actor"], "edit": deepcopy(request), "outcome": deepcopy(outcome)}
    )
    return {"next": state, "outcome": outcome, "replayed": False}
