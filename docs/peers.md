# Reading an exact build cut in Python

The [read-1 profile](https://github.com/fjellgrunn/specification/blob/eaea307349c9fc52f56a4ccca7fab1ab10fc7c38/docs/read-1.md)
answers a question about a specific revision at each owner. A cut has no
simultaneity guarantee. This implementation retains only the newest complete
snapshot per owner. It supports disjoint test partitions. A test belongs to
a build and a shard, so Linux test 0 and Mac test 0 are different tests.
Use a separate view when several owners can refer to the same record or a join determines eligibility.

## Run the synthetic example

In a fresh Python 3.11+ environment, install the reviewed source checkout with
`python -m pip install .`. Git fetches the pinned schema dependency. The
demo uses OpenSSL 3 and a loopback TCP socket. It creates private disposable
test certificates under a temporary directory.

```sh
python examples/peers.py
python examples/peers.py --feed
```

The first command reports rows and framed application bytes in each
direction, excluding TLS and TCP overhead. The second emits synthetic
host-to-host JSONL with `binding`, `answer` and `messages`. The scope and
required cut travel with the snapshots. This privileged feed may include
the latest revision even when a historical answer cannot use it. Never
route it to a model or a diagnostic server.

```mermaid
sequenceDiagram
  participant Host as Trusted host
  participant Device as SQLite device
  participant Origin as In-memory peer
  Host->>Device: Bind audience, owners, scope and write floor
  Device->>Origin: Mutual TLS, cut and known revisions
  Origin->>Origin: Verify grant and project missing rows
  Origin-->>Device: Recheck grant, send one bounded batch
  Device->>Device: Validate, merge and commit
  Host->>Device: Read an exact cut
  Device-->>Host: Confirmed count, supported IDs and gaps
```

The fixture is pinned at [conformance 36abd6c](https://github.com/fjellgrunn/conformance/blob/36abd6c9ae473c8739154ddcef70152aae141fa6/fixtures/fjell-adaptive-v1/read-1/build-84.json).
The [test](https://github.com/fjellgrunn/python-sync/blob/cc67a85a3551f283b4506501baa4347a18ea9051/tests/test_peer.py) checks its SHA-256. For Build 84 the
seven successive reads yield the following answers.

| Step | Confirmed | Supported IDs | Gaps |
|---|---|---|---|
| Two old results | unknown | none | Linux and Mac outdated, Windows missing |
| Current counts | 2/9 | Linux 1 | Mac needs detail |
| Detail complete | 2/9 | Linux 1 and Mac 2 | none |
| Linux r3 count | 2/9 | Mac 2 | Linux needs detail |
| New detail and replay | 2/9 | Linux 0 and Mac 2 | none |
| Request Linux r2 | unknown | Mac 2 | Linux history unavailable |
| Incompatible r3 reports | unknown | Mac 2 | Linux disputed |

## Bind the trusted side

Resolve the authenticated principal before any read, including a continuation.
Resolve the tenant, policy, permitted owners and record visibility before
counting. Mint an opaque nonsecret audience unique to that grant. Rotate the
audience on any policy, identity or visibility change. Use a dedicated replica
for each such scope. A host-provisioned `authorize` callback must return
exactly `True` only while the corresponding principal, policy and grant are
current. A callback failure denies access. An offline host must bound the
validity of its grant and fail closed after expiry. Revocation cannot erase
previously delivered data or notify a disconnected device instantaneously.

This minimal in-memory example uses synthetic authorization and an issuer
chosen by the test host. In a real service keep the replica private and expose
only an authorized wrapper around `read`.

```python
from fjell_sync.peer import Replica

scope = {
    "audience": "synthetic-1", "policy": "visible/1", "schema": "ci/1",
    "key": {"kt": "build", "pk": 84}, "filters": {}, "order": ["shard", "id"],
}
granted = True
peer = Replica(scope, ["linux"], lambda: granted, ids=True)
peer.accept("linux", [{"shard": "linux", "rev": 2, "failed": 1, "total": 3, "ids": [1]}])
page = peer.read("failed-tests/1", scope, {"linux": 2}, "ids")
assert page["answer"]["ids"] == [["linux", 1]]
peer.record_write("linux", 3)  # Only after a verified commit receipt.
assert peer.read("failed-tests/1", scope, {"linux": 3}, "ids")["answer"]["confirmedCount"] is None
granted = False
peer.close()
```

Pass a private SQLite `path` to persist latest rows and write floors across
restarts. Keep paths, policy decisions, endpoint addresses, private keys and
certificates in host configuration. Never trust a caller-supplied issuer.
Only a host-authorized writer may call `accept(issuer, batch)` or
`record_write(issuer, revision)`. A writer supplies factored rows without
`view` or `build` inside the already bound stream. The callback and SQLite
file are trusted host resources. The file provides transaction durability. The host must secure the file and
provide encryption at rest when required.

## Consistency and limits

| Operation | Guarantee |
|---|---|
| `accept` | Atomically validate and merge up to 256 snapshots for one authenticated owner. An older revision is ignored. A newer one replaces all support. A duplicate causes no second effect. |
| `read` | One local snapshot, exact by owner. A required revision below a pinned write floor fails with `BELOW_FLOOR`. A lagging replica reports an outdated or missing gap. |
| `record_write` | Monotonically raise the floor for this audience after an authoritative commit. Carry a verified floor to any fresh device before use. |
| `pull` | One authorized batch per connection, committed atomically after receipt. Repeat using the returned cursor until `next` is absent. While pages remain, local results only cover the evidence already received. |
| `snapshots` | Trusted latest-head export within the current scope. IDs require both an ID-capable replica and `detail=True`. The export blocks if any receipt floor is unmet. |
| `close` | Invalidate this instance and its cursors. Persistent state remains private. Reopen only after revalidating the live grant. |

Owner names match `[A-Za-z0-9][A-Za-z0-9_-]{0,63}`. Names such as
`constructor` are valid owner strings. Parent kinds use the portable schema
rules, must be distinct from one another and from `build`, and cannot use
reserved kind names. Preserve full immediate-parent-first keys, including
numeric zero and string "0". Scope labels use 1–256 Unicode code points,
excluding NUL and unpaired surrogates. Python requires exact integers in numeric fields
and rejects booleans and floats. The peer JSON decoder rejects noncanonical numbers such
as `-0`, fractions and exponent notation. The adapter accepts at most 64
owners with 4,096 tests each, including count-only rows. These limits keep
each aggregate below the portable safe integer ceiling.

At the same revision a compatible complete list enriches its count once.
Contradictory counts, totals or complete lists collapse to an absorbing
`disputed: true` marker for forwarding. Keep original evidence at the
authority. Only a newer authorized revision clears the dispute. A deletion
is a new empty snapshot with `failed: 0, total: 0, ids: []`. Evicting,
moving or indexing data must never mint a revision.

Read `confirmedCount` and `confirmedTotal` together. `observedCount` may
include old observations. Exact undisputed IDs from unaffected owners stay
available when another owner has a gap. Missing detail alone permits count
confirmation. Empty `ids` attests complete detail, even for zero failures.
Follow `next` for additional identity slices. Never add page counts.
Cursors are opaque, process-local, bounded to 128 entries per replica and
expire after 60 seconds. On `STALE_CURSOR`, discard partial read pages and
restart from the first page. A restarted pull reuses durable known revisions.

## Direct exchange

Both peers use a private CA and separately issued leaf certificates, mutual
TLS 1.3, a verified server hostname and SHA-256 pins from trusted host
configuration. Configure a `Channel(ca, certificate, key)` with host-managed
PEM paths. The leaf pin comes from `fingerprint(leaf_certificate)`. Keep the
CA signing key offline. The synthetic example generates short-lived local
certificates solely for testing.

The publishing host passes a TCP listener and a fresh fingerprint lookup to
`Channel.serve_once`. A grant returns `Offer(replica, ids=False)` by default.
Return `None` on revocation. The lookup must return the same authorized replica
and disclosure level before preparation and before delivery. Serialize grant
changes in the host and keep policy callbacks fast. Protect the listener with
host-managed connection limits, request quotas and shutdown controls.

The receiving host constructs a `Source` with a trusted numeric address,
verified hostname, server pin, explicit tuple of permitted issuer names and
a live authorization callback. Enable IDs explicitly on both sides. A peer
trusted to relay a partition can attest its state. There is no end-to-end
signature chain for an untrusted intermediary. Use separate sources for
independent owners when a relay lacks authority.

Use `Channel.pull(replica, source, required, "ids", limit=1)` to request a
single partition at a time. A source sees only its authorized cut. Its owner
set must match the receiving grant for that source. Each query carries the
known revisions and fingerprints of authorized projections. Treat these
fingerprints as sensitive. A digest of a small set can reveal its members.
Only exact, requested IDs can travel. A count exchange suppresses detail.
The framed JSON protocol `fjell.peer/read-1` uses a four-byte big-endian
length and a maximum of 128 KiB per body, eight owner rows per batch and a
five-second socket deadline. Use the returned `Transfer.next` as `cursor`
to fetch another batch. Disconnection before a complete response leaves
local state unchanged. Recheck the grant and retry with the current known
vector. Stop on denial, dispute or unavailable history. Do not spin on an
unchanged response.

## Deployment and rollback

1. Keep the new path disabled at the host. Verify the source revision and
   pinned schema dependency. Back up existing private edit journals and
   prepare a separate SQLite file for peer state. No edit migration is needed.
2. Enable one isolated synthetic audience. Check all seven steps, dual-tenant
   denial, TLS pins, active grants, write floors and restart behavior.
   Measure framed bytes separately from model disclosure. Add a receiving
   audience only after its policy and owner assignments have been reviewed.
3. Abort on a stale identity, changed count after replay, unexpected
   disclosure, accepted invalid grant, repeated cursor failure or excess
   transfer. Stop pulls and the listener, revoke offers, close replicas,
   discard in-flight cursors and keep the isolated store private for review.
4. Restore the previous application and the [0.1.0 source](https://github.com/fjellgrunn/python-sync/tree/a875816180acc2b40795b0e63a1c9c8ff5e8d57b)
   in a fresh environment. Replay the synthetic offline edit test. The
   previous edit API has no dependency on the peer table. Preserve all
   receipts. To resume peer reads, revalidate grants, floors and snapshots
   against the authoritative sources before enabling traffic.

The separate `python -m fjell_sync.consumer` command is a bounded synthetic
Build 84 regression runner using minimum revisions and all-or-none IDs.
Production exact reads use `Replica.read`. The runner has no authorization
boundary, storage, network endpoint or access to the peer state.
