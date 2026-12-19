# Incremental Merkle index

**How can a replica with 100,000 tickets find one stale ticket?** Each visible row has a fingerprint. A Merkle tree combines pairs of fingerprints until one 32-byte digest remains. This **root** summarizes the authorized collection. If two compatible roots match, the replicas agree on the hashed content, assuming no hash collision and intact indexes. If they differ, compare smaller parts of the tree to find the disagreement.

The [ring and journal](reference.md#where-responsibilities-live) answer “What happened since my cursor?” The tree answers “Which visible records differ now?” Projection Kit tries replay first. A repair can recover the final state even if intermediate changes have expired. Applications keep the same subscription API.

[One edit](#follow-one-edit) · [Hash math](#how-the-hashes-work) · [Repair cost](#what-a-replica-actually-reads) · [Reproduce](#reproduce-the-four-ticket-example) · [Measurements](performance.md#frozen-recovery-bucket-copies) · [Protocol](#scoped-targeted-repair)

## Follow one edit

Four tickets are open. **T002 closes.** Read from the bottom up. Only the
changed ticket and the three groups above it need a new fingerprint.

```mermaid
flowchart BT
    T["T002 closes"] --> A["Update pair"]
    C["Reuse T003"] --> A
    A --> B["Update group of three"]
    D["Reuse T004"] --> B
    B --> R["Update all-ticket summary"]
    E["Reuse T001"] --> R
    classDef reuse fill:#182334,stroke:#70839c,color:#e2e8f0
    classDef changed fill:#143451,stroke:#60a5fa,color:#eff6ff
    class C,D,E reuse
    class A,B,R changed
    style T fill:#064e3b,stroke:#34d399,color:#ecfdf5
```

The key determines placement. The content determines the fingerprint.
A bucket groups nearby paths for comparison. Each ticket still has its own leaf.

| Change | What happens in bucket 155 | What stays unchanged |
| --- | --- | --- |
| Insert T128 | A new branch joins T128 and T002 | The existing T002 leaf and other buckets |
| Close T128 | Replace its leaf and update the path to the root | Both ticket positions |
| Delete T128 | Drop the redundant branch and promote T002 | The surviving ticket contents |

The [tree implementation](../src/projection_kit/_sync/merkle.py) reuses
unchanged nodes across a batch. Updating a branch in memory does not
require a separate database write. [Follow recovery](#what-a-replica-actually-reads)
or continue below for the exact encoding.

## How the hashes work

Let $H$ be SHA-256, $\Vert$ mean byte concatenation, and $C$ be the [canonical v1 encoding](record-fingerprints.md#encoding). The formulas use raw 32-byte digests throughout. Hex is for display and transport. Each tag below is UTF-8 with one trailing zero byte.

**1. Position comes from the key.** Interpret the hash as an unsigned big-endian integer.

$$
p(k) = \mathrm{int}_{\mathrm{BE}}(H(\mathrm{UTF8}(k)))
$$

The implementation reads from bit 255 down to bit 0. A zero goes left and a one goes right. The tree compresses runs with only one child. For two distinct paths $x,y$, the first split is the highest set bit of their XOR.

$$
b = \lfloor \log_2(x \oplus y) \rfloor
$$

| Key | First byte of path | First eight bits |
| --- | --- | --- |
| T004 | `87` | `10000111` |
| T003 | `96` | `10010110` |
| T002 | `9b` | `10011011` |
| T001 | `e7` | `11100111` |

All four start with 1, so the root skips bit 255. Bit 254 separates T001. Within the other three, bit 253 is identical, so the next split is bit 252. Finally, `96 XOR 9b = 0d` in the first byte. Its highest set bit is 3, or $248 + 3 = 251$ in the full path. The code uses `bit_length() - 1` to compute this exactly. Equal paths require a key check. Distinct keys with the same path cause the index to reject the collision.

**2. Content determines the leaf.** With tag $T_L$ equal to `projection-kit/leaf/v1` followed by the zero byte, the portable v1 digest is

$$
L(k,t,v) = H(T_L \Vert C([k,t,v]))
$$

Here $t$ is the ordered topic set and $v$ is the projected value. Changing status, key or topic membership changes the fingerprint. Advancing only a source revision or cursor leaves it unchanged. Python workspace repair uses [py-v1](../src/projection_kit/_recovery/protocol.py), which applies a second hash over its own tag, the v1 digest and compact sorted JSON of the value to preserve distinctions such as `1` versus `1.0`. Compare roots only within the same encoding.

**3. Combine children in bit order.** With tag $T_B$ equal to `projection-kit/branch/v1` followed by the zero byte, the parent of left digest $l$ and right digest $r$ is

$$
B_b(l,r) = H(T_B \Vert \mathrm{uint8}(b) \Vert l \Vert r)
$$

The split byte records which bit separated the children. Their order records which path took the zero branch. For the example, writing $L_i$ for ticket $i$ gives

$$
R = B_{254}(B_{252}(L_4, B_{251}(L_3,L_2)), L_1)
$$

A single row is its own root. Deleting T002 promotes T003 into the former bit-251 position. An empty collection uses SHA-256 of the literal `projection-kit/empty/v1` **without** a trailing zero. A batch sorts changes by path and rebuilds each shared ancestor once.

## What a replica actually reads

The [wire protocol](#how-the-exchange-works) groups paths by their first byte. This bounds the offer at 256 nonempty subtree digests. T002 belongs to bucket 155 (hex `9b`). Its group happens to contain only one row in the diagram. A larger collection usually contains many keys sharing that byte.

```mermaid
flowchart TD
    A["Compare bucket summaries"] --> B{"Same contents?"}
    B -->|Yes| C["Skip bucket"]
    B -->|No| D{"Large proof and compatible peers?"}
    D -->|Yes| E["Compare smaller groups once"]
    D -->|No| F["Compare individual tickets"]
    E --> F
    F --> G["Send changed tickets and removed IDs"]
```

For $N$ visible keys with independent uniform paths, a specified prefix contains $N/256$ rows on average. The group containing a **known edited key** includes that key plus an expected $(N-1)/256$ others. At 100,000 rows this is about **392 rows**. This estimate describes local comparison work for one changed group with a usable index. Only the changed ticket body needs to cross the network in the patch. The offer and reply also carry metadata.

| Operation | Work | Assumptions |
| --- | --- | --- |
| Compare two stored roots | $O(1)$ | Both summaries are current and compatible |
| Update a known row in memory | $O(s+h)$ | $s$ counts bytes hashed, $h$ counts ancestors, at most 256 and typically about $\log_2 N$ |
| Store one nonempty tree | $2N-1$ nodes | $N$ leaves and $N-1$ binary branches, excluding retained versions |
| Compare indexed groups | Up to 256 summaries plus selected rows | Include dirty groups, payload hashing and indexed lookups |
| Rebuild from unsorted rows | $O(N\log N)$ plus hashing input bytes | Current builder sorts paths and uses $O(N)$ auxiliary space |

Why $N-1$ branches? With $I$ internal nodes there are $2I$ child edges. A tree with $N+I$ nodes has $N+I-1$ edges. Equating them gives $I=N-1$. At 100,000 rows, that is 199,999 logical nodes in a full in-memory tree. A replica can persist just the prefix summaries and indexed leaves.

The fixed 256 groups mean a selected group grows with the collection. The expected logarithmic path length applies to **updating the tree**. A reconnect can read many more rows. Missing indexes, high churn or an exceeded [repair budget](#operational-limits) can require a full authorized snapshot. Hashes cannot grant access, prove freshness or detect damage in an unvisited row whose stored hash was left intact.

## Reproduce the four-ticket example

Run from the repository root. This uses internal helpers solely to check the diagram. The assertions compare the complete v1 roots reconstructed from the four leaf hashes with the production tree builder.

```sh
uv run --locked --all-extras python - <<'PY'
from hashlib import sha256
from examples.tickets import edit
from projection_kit._sync.fingerprint import fingerprint
from projection_kit._sync.merkle import root_digest, tree

def branch(bit, left, right):
    return sha256(b"projection-kit/branch/v1\0" + bytes([bit]) + left + right).digest()

for status, revision in [("open", 7), ("closed", 8)]:
    leaves = {}
    for key in ("T001", "T002", "T003", "T004"):
        row = edit(key, revision if key == "T002" else 7,
                   status if key == "T002" else "open").row
        leaves[key] = bytes.fromhex(fingerprint(row))
    a = branch(251, leaves["T003"], leaves["T002"])
    b = branch(252, leaves["T004"], a)
    root = branch(254, b, leaves["T001"])
    assert root == root_digest(tree(leaves.items()))
    print(status, *(d.hex()[:12] for d in (leaves["T002"], a, b, root)))
PY
```

## Scope and ownership

The engine already selects the union of authorized topics and coalesces repeated keys. Use one index for a projection owner, tenant, policy version and exact grant set. Readers can share a summary when their visibility matches. Each reader still needs its own receipt. The replica checks the binding and sequence before applying changes. The repair protocol sends scoped digests to authenticated replicas. Authentication and grant checks still belong to the existing service. A binding alone cannot authenticate an untrusted frame.

The [tests](../tests/recovery/test_merkle.py) compare 100 deterministic mixed batches to an independent bit-string rebuild of each fresh authorized snapshot. They exercise overlapping grants, hidden edits, topic changes, deletions, wrong bindings, stale frames, forced key hash collisions and retry after failure.

## Atomic leaf persistence

Each server record and local item stores a nullable 32-byte `leaf_v1` beside its payload. SQLite and MySQL use a BLOB, PostgreSQL uses BYTEA. A journal tombstone clears the digest. A replica deletion removes it with the row. No additional table or per-reader database write is needed. The digest covers the exact projected content and excludes source revisions.

| Owner | Within one transaction | After commit |
| --- | --- | --- |
| SQLite, PostgreSQL or MySQL writer | Current rows and leaves, history, head and source watermark | Publish committed changes to the replay ring |
| Python SQLite replica | Items and leaves plus cursor or signed receipt | Expose committed state |

Branches depend on which records the reader can access. The replica builds
[scoped summaries](#snapshot-integrity) during installation and refreshes
changed buckets during repair. [Local audits](#incremental-local-integrity-checks)
recompute fingerprints from stored payloads so a stale cached leaf cannot
hide a changed value.

### Upgrade existing stores

Run the existing SQL `install(db)` step once with schema privileges before starting upgraded writers. Stop old writers before switching. An older SQL upsert could otherwise replace a payload while preserving a stale digest. SQLite owners add the column on open. Upgrade clients sharing the same database together. Older SQLite code uses positional inserts and cannot write the expanded schema.

Existing records keep their payload and receive a null digest. Unsupported numbers also produce a null digest. A missing or malformed digest makes the whole candidate root unavailable. Never silently exclude a record from a comparison. A replacement snapshot repopulates supported local leaves. Server leaves populate on subsequent writes. Adding the leaf column does not rehash existing payloads. Separately, the first server journal upgrade that adds SQLite’s indexed key prefix visits every live key and writes its prefix. Allow time and disk space for that one-time backfill before serving traffic. Subsequent opens reuse the index. PostgreSQL and MySQL already index the key hash. Any incompatible future encoding must use a new version. After replay expires, compatible peers can attempt [targeted repair](#scoped-targeted-repair) before replacement.

## Scoped targeted repair

A workspace reconnects with its last committed receipt. Live delivery, ring replay and journal replay stay on the existing path. When the engine starts a replacement snapshot for a compatible receipt, the kit can repair a sparse difference. No application callback beyond the existing authorization and query bindings is needed.

```mermaid
flowchart TD
    A{"Can the workspace resume?"} -->|No| B["Receive a fresh snapshot"]
    A -->|Yes| C{"History available?"}
    C -->|Yes| D["Replay missed changes"]
    C -->|No| E{"Repair fits the limits?"}
    E -->|No| B
    E -->|Yes| F{"Updated copy matches the server?"}
    F -->|No| G["Roll back and request a snapshot"]
    G --> B
    F -->|Yes| H["Save records and progress together"]
    D --> H
    B --> H
```

### How the exchange works

1. The Python workspace negotiates py-v1 on POST `/v1/sync`. Legacy clients receive ordinary frames. A signing key derived per channel, schema and negotiated format authenticates a cursor bound to the generation, tenant, reader, policy and grants. Changing formats can require a one-time bootstrap. Signing keys stay on the server.
2. The server pins a compatible in-memory index, restores a durable checkpoint or builds from a frozen scoped snapshot. It sends up to 256 nonempty first-byte branch hashes in a repair offer over SSE. It checks authorization again before each delivery. Neither the offer nor its hashes advance progress.
3. Each indexed replica hashes SQLite payloads in differing or dirty prefixes and checks cached leaves. A cold comparison can read the whole scope. Python additionally hashes sorted JSON values with the v1 digest to preserve integer 1 versus float 1.0. The internal verify variants can compare at the same sequence. Normal healthy reconnects skip this scan.
4. A short POST to the same URL returns differing prefixes and local key hashes within them. The server matches a single-use nonce, host-verified principal, request ID and channel. It selects upserts exclusively from the frozen authorized rows. Missing server keys become removals. The original stream carries the patch and signed receipt.
5. Python verifies the candidate in the SQLite write transaction and commits edits with progress. A failed root check keeps the old receipt intact and triggers replacement.

### Operational limits

Each app admits a cold repair while fewer than four exchanges are pending. Indexed exchanges can use up to 128 pending slots. A comparison accepts up to 100,000 rows and 64 MiB of serialized server frames. Client proofs and edits each allow up to 4,096 records. A serialized patch may occupy up to 4 MiB. These are guardrails, not measured performance thresholds. A decline, unsupported fingerprint, excess work or missing reply falls back to snapshot delivery. Route the reply to the same process as the stream. Otherwise the stream falls back after 20 seconds. Cross-origin deployments must allow the X-Projection-Repair and X-Projection-Snapshot request headers.

Sparse repair saves transferred row bodies and SQLite writes. Cold replicas and cold server owners can still read the full scope and rebuild trees in O(N log N) time with O(N) auxiliary space plus payload storage. The incremental index timings above exclude this work. Measure total bytes in both directions and end-to-end recovery time before choosing a crossover threshold.

[HTTP tests](../tests/recovery/test_repair_stream.py) exercise lost and repeated replies, revocation and concurrent writes. [Python workspace tests](../tests/workspace/test_workspace.py) cover repair after expiry.

### Recovery transfer budget

The [stream](../src/projection_kit/_recovery/stream.py) keeps live updates and replay first. For a frozen replacement it compares serialized UTF-8 JSON sizes. A warm index tracks the sum of row bytes as a conservative lower bound, avoiding a scan to size the replacement. If the offer alone reaches the size of all snapshot frames, it skips the exchange. After the [optional refinement](#optional-subdivision-for-large-proofs) it sends a patch only when all offers, replies and the patch fit strictly below the snapshot size and the existing work limits hold. The client API stays unchanged.

This comparison excludes HTTP, SSE framing, response acknowledgments, compression and transit time. When a reply reveals dense changes, the snapshot still incurs the already exchanged offer and answer. The budget cannot guarantee lower latency or fewer total wire bytes for every attempt.

### Indexed Python workspace repair

The [SQLite replica](../src/projection_kit/replica.py) stores the first byte of each hashed key with its row and indexes that column. A signed snapshot seeds at most 256 branch summaries and one root. The [snapshot checks](#snapshot-integrity) run before saving progress. Ordinary changes update the row and range index and mark each touched prefix dirty in the same transaction. No branch rebuild runs on each edit. Python and portable v1 roots use distinct cache entries because their numeric semantics differ. Both formats share the same two-entry, 64 MiB server payload budget.

On reconnect after replay expiry, a warm owner offers the authorized root and prefix hashes. The [local comparison](../src/projection_kit/_recovery/replica_index.py) reads only dirty or differing prefixes. After [maintenance](#recovery-maintenance), above 4,096 remaining candidate rows it declines after one overflow probe. On patch delivery the replica starts a write transaction, checks the previous receipt, applies the changed keys and reads dirty prefixes again. A root mismatch rolls back all edits. Success commits changed summaries, cleared dirty markers and the new receipt together. A concurrent deletion after comparison is covered by a regression test.

For B rows across P selected prefixes the indexed SQL reads cost O(P log N + B). Local rehashing also processes the selected payloads and sorts their paths. Uniform hashing places about N/256 rows in a prefix. Clean summaries assume intact SQLite pages and enabled triggers. Older databases with missing prefixes use full comparison until those rows are replaced. After restart the server first attempts [durable repair](#durable-server-repair) with the Python digest format.

### Durable server repair

[Checkpoints](../src/projection_kit/_recovery/checkpoint.py) store up to 256 branch hashes, row counts and byte totals per view. A view is keyed by generation, model schema, digest format, tenant, policy version and sorted topics. Python and portable v1 views use separate keys. Readers with equivalent grants can share a checkpoint. The existing reader-specific signed receipt and authorization checks still apply.

1. A complete authorized bootstrap seeds a checkpoint. Each projection partition retains up to 128 checkpoints. Only the journal stores durable ticket payloads.
2. Each commit records the most recent change sequence of each affected prefix in the same transaction as the rows, history and head. This includes removals and changes of visibility. The writer updates one fixed-size set of at most 256 sequence entries regardless of subscriber count.
3. After a restart, replay still takes precedence. If replay expired, compare the checkpoint sequence with the prefix sequences. Read only changed ranges, apply current grants and replace their summaries. Recombine up to 256 subtree hashes with the existing Merkle algorithm. Save the refreshed checkpoint. A crash before this save leaves the older checkpoint and committed prefix sequences available for retry.
4. Fetch requested branches and verify them against the offered summaries before computing edits. When the requested summaries still match, use those rows directly. Otherwise reconstruct the offered state from the first before-image per changed key, checking the ring first and the durable journal on a ring miss. Require a contiguous interval of at most 4,096 changes and recheck the selected summaries. A gap or mismatch requires a fresh authorized snapshot. After a successful patch, replay starts at the offered sequence so later edits remain visible. The shared branch cache holds at most 4,096 source rows and 8 MiB of encoded payloads per owner, excluding Python object overhead. Every published change clears it. Each reader filters these rows independently before deriving any hashes or patches.

A refresh and a subsequent selection each allow 4,096 source rows plus an overflow probe. Hidden rows count toward the budget. A missing or invalid checkpoint, incompatible schema, excessive churn, unavailable before-images or an interrupted build can require a full comparison or snapshot. Checksums detect accidental damage to metadata. They do not authenticate readers or replace storage integrity checks.

**Upgrade.** Run the existing SQLAlchemy schema installer before starting upgraded PostgreSQL or MySQL writers. It adds a nullable state column and a scoped checkpoint table. Range reads use the existing composite key on partition and SHA-256 identity. SQLite adds the state column, checkpoint table and indexed key prefix automatically. Its one-time migration backfills existing live keys. Subsequent opens reuse the index. Keep the journal and signing key across restarts. Existing replicas without a checkpoint may require one initial rebuild.

## Snapshot integrity

Signed SQLite snapshots scan the existing prefix index in first-byte order.
For each nonempty bucket, the replica runs the same Merkle builder used for
repair, keeps its root and releases its leaves. The existing branch combiner
calculates the final root. Empty snapshots use the canonical empty root.
Ordinary proof requests still collect the leaves they need for comparison.

The seed builds each root directly from digests. It retains at most 256
branch hashes and builds one bucket of up to 4,096 records plus one overflow
probe. A larger bucket disables the optional index for that installation.
SQLite counts the rows actually present after insertion, including the effects
of triggers. A missing row rolls back the full install and its receipt.
The 100,000-record limit applies to the whole inventory. If indexing stops,
the transaction still drains the validation iterator before saving progress.
See the [memory measurements](performance.md#snapshot-memory).

Single-frame and chunked snapshots use the same staging checks. Before
committing the records and cursor, the replica checks the installed bytes against
the values staged on receipt. A mismatch rolls back both, preserving the
previous view. An unsigned single frame skips the unused repair digest and
uses 32 zero bytes in its place when computing the checksum.

The replica checks every row even if it cannot build a Merkle index. For
example, a 513-character key or a 100,001st record stops index construction.
A damaged record later in the same snapshot must still cause a rollback.

```mermaid
flowchart TD
    A["Receive the final frame"] --> B["Check row count, keys, buckets and values"]
    B -->|Damage| C["Keep previous records and receipt"]
    B -->|All rows valid| D{"Can the replica index this view?"}
    D -->|Yes| E["Save records, summaries and receipt together"]
    D -->|No| F["Save records and receipt without summaries"]
```

SQLite batches up to 128 staging inserts at a time, respecting the connection's
parameter limit. Each row is round-trip validated on receipt. The temporary
guard holds the repair digest and a SHA-256 checksum of the length-prefixed
key, tagged leaf, digest and exact JSON bytes. During installation the replica
checks the stored types, prefix and checksum before reusing that digest. This
avoids a second model decode and portable hash. Subsequent audits recompute
from persisted data. The Python repair digest distinguishes integer `1` from
float `1.0`, which share a
portable fingerprint. For values outside the portable numeric range, the
replica checks a hash of the exact stored JSON. The temporary check values
disappear when staging ends. The portable format and persistent schema stay
unchanged.

These checks detect accidental corruption. They cannot authenticate a local
database where someone can rewrite both the data and the check values.

## Recovery maintenance

When at least eight indexed prefixes have accumulated, a repair offer first
refreshes local summaries on the SQLite worker. Each transaction validates at
most 32 prefixes and 4,096 rows plus an overflow probe. It clears only completed
markers while holding the write lock. A later edit marks its prefix again.
Progress stays unchanged. A failed batch rolls back without undoing earlier
maintenance. A normal edit or successful replay schedules no extra work.

The regression in test_maintenance.py marks 4,500 rows dirty, then changes
one server row. Before maintenance the workspace declined. Now it requests
only the changed prefix, including on a second comparison.

Local maintenance can process 16,384 rows per offer, across transactions.
Local comparison, server range reads, historical changes, proof entries and
patch operations have independent 4,096 defaults. Exceeding one budget does
not relax another. An oversized proof still declines. These are internal
bounds, not additional application settings.

Both repair encodings share one Pydantic JSON projection during fingerprinting.
The typed digest still distinguishes numeric types. SQLite independently
checks the serialized payload against the stored portable leaf before reuse.
The counting serializer test verifies a single projection and digest parity.

### Optional subdivision for large proofs

A Python workspace advertises `X-Projection-Refine: v1` alongside py-v1.
Original peers keep the original exchange. An empty detail map invites one
refinement request. Starting at 512 local candidates across up to 16
differing prefixes the workspace can request four more key bits. A second
offer uses a fresh nonce, the same frozen scope, base, target and root, and
up to 256 subtrees. The workspace sends individual leaves only inside
differing subdivisions. If all requested groups disappeared it answers
directly. This reduces large proofs at the cost of one extra reply and
another local read. It does not widen the initial comparison or source
limits. Both rounds count against the transfer budget.

The adaptive round-trip test lowers the threshold, changes T128 alongside
T002 in the same bucket and verifies only T128 appears in the proof. It
rejects a mismatched root and a reused nonce before verifying the commit.

### Estimating work before recovery

Before opening requested ranges, the restored server checks the sum of the
visible counts in its frozen manifest. It rejects work already above the
source budget. Hidden records still count during the actual read. The server
charges each reply before fetching rows and checks aggregate serialized upsert
bytes before decoding models. The final exact JSON budget remains authoritative.
These checks estimate work and bytes, not wall-clock latency. The checkpoint
test fails on any attempted read after the estimate rejects the request.

### Incremental local integrity checks

Signed deltas and empty, equal-sequence signed heartbeats share one audit
budget. The SQLite worker checks at most one clean, nonempty bucket per minute
after the frame transaction completes. The rotation pointer is in memory.
The check decodes up to 4,096 payloads plus one overflow probe. A healthy
heartbeat writes nothing. A digest mismatch, invalid UTF-8, a non-text key or payload,
or a row stored in the wrong bucket marks that bucket dirty and increments the repair_integrity error
count. The next check moves on to another clean bucket. If the replica
cannot build a valid proof, it declines repair so the server can send a snapshot.
An unreadable key requires snapshot replacement. A damaged payload with a
valid key can be replaced by repair. The audit itself never fetches data or
advances a receipt. An SQLite I/O failure rolls back the maintenance work
and leaves the completed frame committed. Unexpected audit failures increment
the `repair_maintenance` error count without changing the write outcome.
Stream interruptions, frequent restarts, dirty
groups and oversized buckets can delay coverage. This supplements storage
integrity checks. It does not guarantee a complete scan.
