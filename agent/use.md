# Offline edits and peer reads in Python · fjell-sync 0.2.0

Start at [the peer guide](../docs/peers.md) when an application needs an exact
answer from multiple owners. Use `fjell_sync.peer.Replica` and
`fjell_sync.transport.Channel` through a trusted host. Check the authorized
audience, parent order, policy, required cut and disclosure level. Only
current undisputed owners support IDs. Keep all customer records private.

## Offline edits

A disconnected client edits what it saw. The authority must decide whether a grant and a base revision are still current.

## Check the fit

An always-online form with an atomic conditional write and no offline queue can use the store's native revision check.

Persist the outcome and record consistently in the host. An in-memory replay test cannot establish crash recovery across process restarts.

## Locate the implementation

In a wheel use the package's guides directory. In a source checkout start at the repository root. Verify the distribution with importlib.metadata before importing application code. The expected entry in the distributed project is `fjell_sync/guides/AGENTS.md`. If an older artifact has no guide, compare the version and revision with the [reference checkout](https://github.com/fjellgrunn/python-sync/tree/cc67a85a3551f283b4506501baa4347a18ea9051). Use the matching guide as an external reference.

Use a checked source revision and its pinned schema dependency. A version label alone does not establish registry availability.

## Start with the public surface

`start`, `checkout`, `edit`, `reconcile`

Pass the updated authority state back to reconciliation on retry. Test a replay with the same operation ID and a different payload, then a legitimate new operation against a stale base.

Find the relevant definitions in [the source map](api.md). Inspect [the source example or test](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/tests/test_sync.py) for concrete argument shapes. Confirm imports with the package's own exports. Avoid paths inside an implementation just because an example can reach them from its source checkout.

## Ask for a bounded change

Check out a permitted view. Queue one identified edit. Deliver it twice to the authority, then replay a different edit from the original base.

Keep application policy separate from what a library demonstrates. The repeated operation preserves the first accepted result without applying a second mutation. The authority chooses the revision. Confirm the counterexample in [the verification guide](verify.md) before enabling the change.

## Give the agent a starting point

In a project-aware coding tool such as Claude Code, point to the exact installed directory. In ChatGPT, share the contract file, public declarations or cited test, and a small synthetic input. Omit customer data and credentials. Without a runner, ask for a test and label its result as predicted.

> Read the installed fjell-sync manifest and FJELL_AGENT.json or the attached copies. State the revision and one reason to skip this dependency. Check out a permitted view. Queue one identified edit. Deliver it twice to the authority, then replay a different edit from the original base. First propose a failing check. Revoke the grant before delivery or advance the authoritative revision. A stale or disallowed change must not overwrite the newer value. Use only synthetic data. Ask before any external write or new service. Separate predictions from tests you actually ran. Show operation IDs, base and result revisions, and the number of committed effects. Keep actual user payloads out of the report.

[Read the machine contract](../FJELL_AGENT.json) · [Open the workflow](SKILL.md)
