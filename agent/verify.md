# Verify fjell-sync 0.2.0

## Reproduce from source

[Baseline 0.2.0 at cc67a85a3551](https://github.com/fjellgrunn/python-sync/tree/cc67a85a3551f283b4506501baa4347a18ea9051) · [Evidence file](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/tests/test_transport.py)

Run source checks only from a clean, trusted checkout. An installed package may omit the test suite. Read the test file, fixtures, hooks and service requirements before running any commands. Installation may download dependencies and execute project build steps.

Start in a fresh Python 3.11+ virtual environment with Git available. Read skipped-test reasons. A skipped service case gives no backend result.

```sh
python -m pip install --upgrade pip
python -m pip install -e '.[dev]'
python -m pip check
python -m pytest -q
python examples/peers.py
python examples/demo.py
```

The transport evidence file has SHA-256 `875700e5da1f8bdb8468c9f670cb8565daea6a1bf06f61aaf1a56240c0ce0921`.
The test suite and [example](../examples/peers.py) require OpenSSL 3 and a
loopback TCP socket. The seven expected answers are in
[the fixture](../fixtures/build-84.json). Verify exact authorized pages and
late revocation. Never use the host-only synthetic export for real logs.

## Test the edit consumer separately

The following is a proposed application exercise. The linked source check covers one part of the problem. It cannot certify the consuming application.

1. Check out a permitted view. Queue one identified edit. Deliver it twice to the authority, then replay a different edit from the original base.
2. **Observe success.** The repeated operation preserves the first accepted result without applying a second mutation. The authority chooses the revision.
3. **Break one assumption.** Revoke the grant before delivery or advance the authoritative revision. A stale or disallowed change must not overwrite the newer value.
4. **Check the boundary.** Persist the outcome and record consistently in the host. An in-memory replay test cannot establish crash recovery across process restarts.

Start with an assertion that fails for the intended reason. A missing tool, permission failure or skipped case cannot serve as that failure. Restore the correct implementation, repeat both checks and keep the failing fixture in the suite.

## Handoff

Show operation IDs, base and result revisions, and the number of committed effects. Keep actual user payloads out of the report.

Record the revision, runtime, command, exit status and skipped services. Separate the observed baseline, the observed application result and what remains unverified. Stop when the version or surface differs from the one reviewed. Request an updated source reference before proceeding.

[Integration](use.md) · [Machine contract](../FJELL_AGENT.json)
