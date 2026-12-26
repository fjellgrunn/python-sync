# Fjell Sync playbook · Python

1. Start from the Cup registration with local ID zero. Disconnect two clients
   at revision one. Accept a shirt change, deliver it twice and check a
   single revision increment. The second client must see a conflict.
2. Allow a position change in disjoint mode. Preserve shirt, player reference,
   parent keys and the hidden end date. Test a change away and back.
3. Revoke write access before replay. The receipt must not grant permission.
   Change the tenant or parent and expect rejection.
4. Simulate a disconnect after server commit. Resend the identical envelope.
   Check no extra write or duplicate notification. Resolve conflicts only by
   refreshing and sending a new deliberate edit.

## Exchange a scoped view

Follow the [peer integration and recovery guide](peers.md). Use the synthetic
two-process demo, then verify the same counts when a grant permits summaries
alone. A summary-only rerun must withdraw the old Linux identity immediately.
Replay an older packet and check that it cannot restore an obsolete claim.
Revoke the reader mid-request and expect a generic denial.

## Verify in a clean checkout

```sh
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
ruff check src tests && ruff format --check src tests
mypy src && python -m pytest && python examples/demo.py && python -m build
python examples/peers.py
```

Record the revision and versions used. Keep real customer records and connection
strings out of reports. When the expected behavior changes, add a small failing
fixture to [Conformance](https://github.com/fjellgrunn/conformance) and name the affected guarantee.
