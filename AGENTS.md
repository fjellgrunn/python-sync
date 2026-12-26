# Using fjell-sync 0.2.0 with an agent

Use the [peer guide](docs/peers.md) for independently advancing build shards.
Call `fjell_sync.peer.Replica.read` with a live host grant and exact required
revisions. Let the host choose the issuer and provision the TLS channel.
Check the synthetic two-process example. A Linux summary at a newer revision
must withdraw its old IDs while retaining supported Mac IDs. On revoked
access stop and expose no data. Keep snapshot exports out of diagnostics.

For an offline edit the authority decides whether a grant and a base revision
are still current.

**Read first.** Open [FJELL_AGENT.json](FJELL_AGENT.json) beside this file. Check `distribution` against the application before selecting `start`, `checkout`, `edit`, `reconcile`. Use a checked source revision and its pinned schema dependency. A version label alone does not establish registry availability.

Pass the updated authority state back to reconciliation on retry. Test a replay with the same operation ID and a different payload, then a legitimate new operation against a stale base.

**Skip it when appropriate.** An always-online form with an atomic conditional write and no offline queue can use the store's native revision check.

**First test.** Revoke the grant before delivery or advance the authoritative revision. A stale or disallowed change must not overwrite the newer value.

Choose the [API references](agent/api.md), [integration guide](agent/use.md), [verification steps](agent/verify.md) or [task instructions](agent/SKILL.md). Use the source instructions only in a matching checkout. This guidance grants no access or permission to change a service.

---

## Working in the source repository

The following project notes apply to the source checkout. Some commands and links refer to tests or tools omitted from installed packages. Check the cited revision before comparing results.

# Working on python-sync

Reconcile disconnected edits with authoritative revisions and explicit conflicts. This is a source release. Read the [README](README.md) and
[playbook](docs/playbooks.md). Use only local synthetic data for checks.
A projection is insufficient for a replacement. Preserve typed IDs, including
zero, immediate-parent-first containment and independent references. Never
silently fill in missing fields or treat an unsupported guarantee as available.

## Before opening a change

1. Add a failing example and describe the expected observable behavior.
2. For wire changes, update the [specification](https://github.com/fjellgrunn/specification)
   and the [shared conformance suite](https://github.com/fjellgrunn/conformance).
   Apply equivalent tests to each implementation. Keep prior fixtures versioned.
3. Run the commands below from a clean checkout. Record failures, skips and
   environment differences. Use OpenSSL 3 and loopback for the peer tests.
   Never publish as a side effect of testing.

```sh
python -m pip install --upgrade pip
python -m pip install -e ".[dev]"
ruff check src tests && ruff format --check src tests
mypy src && python -m pytest && python examples/demo.py && python -m build
python examples/peers.py
```
