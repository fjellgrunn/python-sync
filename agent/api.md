# Source map · fjell-sync 0.1.0

Inspect `fjell_sync`. Confirm the distribution and the loaded module belong to the same virtual environment.

## Start here

- [`start`](https://github.com/fjellgrunn/python-sync/blob/a875816180acc2b40795b0e63a1c9c8ff5e8d57b/src/fjell_sync/__init__.py#L41) · declaration
- [`checkout`](https://github.com/fjellgrunn/python-sync/blob/a875816180acc2b40795b0e63a1c9c8ff5e8d57b/src/fjell_sync/__init__.py#L174) · declaration
- [`edit`](https://github.com/fjellgrunn/python-sync/blob/a875816180acc2b40795b0e63a1c9c8ff5e8d57b/src/fjell_sync/__init__.py#L185) · declaration
- [`reconcile`](https://github.com/fjellgrunn/python-sync/blob/a875816180acc2b40795b0e63a1c9c8ff5e8d57b/src/fjell_sync/__init__.py#L213) · declaration

Pass the updated authority state back to reconciliation on retry. Test a replay with the same operation ID and a different payload, then a legitimate new operation against a stale base.

Use these anchors to inspect the declarations and the relevant examples in a single revision. A file path is a reference for reading source. It does not grant a supported deep import. Confirm argument and return types before editing the caller.

## Read a check before implementing

- [`test_offline`](https://github.com/fjellgrunn/python-sync/blob/a875816180acc2b40795b0e63a1c9c8ff5e8d57b/tests/test_sync.py#L28)
- [`test_replay`](https://github.com/fjellgrunn/python-sync/blob/a875816180acc2b40795b0e63a1c9c8ff5e8d57b/tests/test_sync.py#L55)
- [`test_validation`](https://github.com/fjellgrunn/python-sync/blob/a875816180acc2b40795b0e63a1c9c8ff5e8d57b/tests/test_sync.py#L73)
- [`test_coupled_values`](https://github.com/fjellgrunn/python-sync/blob/a875816180acc2b40795b0e63a1c9c8ff5e8d57b/tests/test_sync.py#L104)
- [`test_sqlite_race_and_disconnect`](https://github.com/fjellgrunn/python-sync/blob/a875816180acc2b40795b0e63a1c9c8ff5e8d57b/tests/test_sync.py#L126)
- [`test_reject_inconsistent_saved_receipts`](https://github.com/fjellgrunn/python-sync/blob/a875816180acc2b40795b0e63a1c9c8ff5e8d57b/tests/test_sync.py#L144)

The [reference file](https://github.com/fjellgrunn/python-sync/blob/a875816180acc2b40795b0e63a1c9c8ff5e8d57b/tests/test_sync.py) comes from `a875816180acc2b40795b0e63a1c9c8ff5e8d57b`. Its SHA-256 is `4c468b0fdc12fd0e474cbb9b20a1bea065840e25b024a4cfa856bff2364dccf9`. Compare the complete file at that commit with the recorded bytes if there is a version discrepancy.

## Catch the wrong result

Revoke the grant before delivery or advance the authoritative revision. A stale or disallowed change must not overwrite the newer value.

[Run the source checks](verify.md) · [Plan an integration](use.md)
