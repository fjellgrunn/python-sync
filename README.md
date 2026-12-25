[![Fjell Sync · Python. Reconcile offline changes.](https://raw.githubusercontent.com/fjellgrunn/.github/852d51c72c2be6148576036a765d66b113c54f45/art/python-sync.jpg)](https://getfjell.com/sync.html?language=python)

[Field guide](https://getfjell.com/sync.html?language=python) · [Diagram](https://getfjell.com/diagrams.html?language=python#flow-sync) · [Connections](https://getfjell.com/architecture.html?language=python#part-sync) · [Playbook](https://github.com/fjellgrunn/python-sync/blob/a875816180acc2b40795b0e63a1c9c8ff5e8d57b/docs/playbooks.md) · [For agents](https://getfjell.com/agents.html)

# Fjell Sync · Python

> Reconcile offline edits. Replay a successful change once, then submit a competing change at the old revision.

Let a disconnected device edit a projection without replacing a full record.
A server rechecks the grant, chooses the revision, rejects stale changes and
remembers the outcome of each operation. The same [offline sequence](fixtures/offline.json)
is tested in all three languages.

**Source release 0.1.0** · [Specification](https://github.com/fjellgrunn/specification) · [Conformance](https://github.com/fjellgrunn/conformance) · [Playbook](docs/playbooks.md) · [Agent guide](AGENTS.md) · [TypeScript](https://github.com/fjellgrunn/sync) · [Rust](https://github.com/fjellgrunn/rust-sync)

## Run locally

Python 3.11+ and pip in a fresh virtual environment. Git is required for pinned source dependencies. Run at the repository root.

```sh
python -m pip install -e ".[dev]"
ruff check src tests && ruff format --check src tests
mypy src && python -m pytest && python examples/demo.py && python -m build
```

```python
from fjell_sync import start, checkout, edit, reconcile
state = start(d, grant["scope"], record)
device = checkout(d, state, grant)
request = edit(device, "device-1", {"shirt": 11})
result = reconcile(d, state, request, grant, now)
```
[Runnable example](examples/demo.py). For a local transactional store use
`fjell_sync.sqlite.create`, `fetch` and `submit` with a dedicated SQLite file.
[The concurrent test](tests/test_sync.py) opens separate connections.

## One authority per scoped record

1. Call `start` once for a complete, validated Item with a stable scope.
   Never recreate that authority to service a retry.
2. The server constructs an authenticated grant binding `scope`, `actor`,
   the complete `key`, a declared `view` and the allowed `writable` subset.
   Send only the result of `checkout` to the device. A view must be safe
   for the actor to read, including its key.
3. Build `edit` with a unique operation ID, original revision and selected
   field changes. Keep the exact envelope durable and private while offline.
   Do not accept a grant, server clock, actor or full replacement from a client.
4. In a server transaction, read the latest private state, reauthorize,
   call `reconcile` and atomically store `next` with its receipts. Acknowledge
   only after commit. A duplicate operation with an identical payload returns
   the original outcome. Reuse with a different payload fails. A replayed
   outcome may be older than the current head. Refresh the view.
5. Invalidate dependent caches after commit using the returned changed view
   names. Check revisions even for views whose selected values did not change.
   Keep the authoritative record and all receipts on the server.

## Conflicts are explicit

Strict mode rejects any stale revision. Set `mode: "disjoint"` in a trusted
grant only when a field may merge independently. The authority tracks the
last change of every field. Even a change from 7 to 11 and back to 7 conflicts
with a disconnected edit based on the first 7. A change with any conflict
leaves the entire record intact. Retry a reviewed resolution with a fresh
checkout and new ID. For linked fields such as currency and an integer
amount, use strict mode or `guards: [["currency","amountMinor"]]`. Guards
detect concurrent changes to any field in the specified group. They do not
enforce application-specific invariants on a new value.

This preview handles scalar patches to one existing, live Item. The server
must process **all** updates through its revision protocol. It does not
allow reparenting, creation, deletion, reference changes or cross-record
transactions. Caller-provided timestamps use the profile's millisecond UTC
format. Bound operations and bytes. Each authority keeps up to 4096 receipts,
including no-ops and conflicts. At capacity new operations fail closed.
Keep the complete ordered journal. The server checks its operation IDs,
scope, edit fields, outcome shape and revision sequence before checkout or
replay. On `STATE` stop and investigate the stored history. Recover from a
verified backup. Do not reset the authority or drop a damaged receipt.
These consistency checks cannot authenticate an untrusted journal.

No automatic eviction, network delivery, background retry or device storage
is assumed. Design retention and migration before deploying a durable service.

[SQLite authority](https://github.com/fjellgrunn/python-sync/blob/main/src/fjell_sync/sqlite.py)
shows the transaction boundary, including a durable reply on reconnect.
It reads both legacy `1.0` and canonical `1` domain version keys, preserves
the stored key for updates and rejects a database containing both forms for
one authority. Inspect both histories separately before reconciling them.



The synthetic Cup and Ledger records are adapted from [example-team](https://github.com/fjellgrunn/example-team/tree/785acd728d555d5a5e91841f5bb22b3ba64e72cc/fixtures) under Apache-2.0.
