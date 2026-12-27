# Fjell Sync playbook · Python

1. Start two clients from the same record at revision one. Submit one field change twice with the same operation ID. Require one revision increment. A competing edit based on the old revision should conflict.
2. In disjoint mode, change a second field. Keep the first change, reference keys, parent locations and hidden fields intact. Test an intervening change that was later reversed.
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
