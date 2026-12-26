# Source map · fjell-sync 0.2.0

Inspect `fjell_sync`. Confirm the distribution and the loaded module belong to the same virtual environment.

## Authorized build reads

- [`Replica`](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/src/fjell_sync/peer.py#L174) owns one scoped latest-only view.
- [`record_write`](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/src/fjell_sync/peer.py#L283) pins a trusted write receipt.
- [`accept`](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/src/fjell_sync/peer.py#L308) and [`snapshots`](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/src/fjell_sync/peer.py#L312) are host-only methods.
- [`read`](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/src/fjell_sync/peer.py#L363) returns an exact bound page.
- [`Source`](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/src/fjell_sync/transport.py#L38), [`Offer`](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/src/fjell_sync/transport.py#L62) and [`Channel`](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/src/fjell_sync/transport.py#L249) define the opt-in transport.
- [`serve_once`](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/src/fjell_sync/transport.py#L262) checks mutual TLS and live grants. [`pull`](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/src/fjell_sync/transport.py#L299) accepts one bounded batch.
- Check the [two-process fixture](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/tests/test_transport.py#L93), [1,024 network partitions](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/tests/test_transport.py#L329) and [late revocation](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/tests/test_transport.py#L370).

## Offline edits

- [`start`](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/src/fjell_sync/__init__.py#L41) · declaration
- [`checkout`](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/src/fjell_sync/__init__.py#L174) · declaration
- [`edit`](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/src/fjell_sync/__init__.py#L185) · declaration
- [`reconcile`](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/src/fjell_sync/__init__.py#L213) · declaration

Pass the updated authority state back to reconciliation on retry. Test a replay with the same operation ID and a different payload, then a legitimate new operation against a stale base.

Use these anchors to inspect the declarations and the relevant examples in a single revision. A file path is a reference for reading source. It does not grant a supported deep import. Confirm argument and return types before editing the caller.

## Read a check before implementing

- [`test_offline`](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/tests/test_sync.py#L28)
- [`test_replay`](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/tests/test_sync.py#L55)
- [`test_validation`](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/tests/test_sync.py#L73)
- [`test_coupled_values`](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/tests/test_sync.py#L104)
- [`test_sqlite_race_and_disconnect`](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/tests/test_sync.py#L126)
- [`test_reject_inconsistent_saved_receipts`](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/tests/test_sync.py#L144)

The [reference file](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/tests/test_sync.py) comes from `cc67a85a3551f283b4506501baa4347a18ea9051`. Its SHA-256 is `4c468b0fdc12fd0e474cbb9b20a1bea065840e25b024a4cfa856bff2364dccf9`. Compare the complete file at that commit with the recorded bytes if there is a version discrepancy.

## Catch the wrong result

Revoke the grant before delivery or advance the authoritative revision. A stale or disallowed change must not overwrite the newer value.

[Run the source checks](verify.md) · [Plan an integration](use.md)
