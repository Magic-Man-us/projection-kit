# Historical benchmarks

## Propagation in 0.2.0

For the current measurements and reproduction commands, see [SSE performance](performance.md).

The [load suite](../examples/load.py) exercised 100 concurrent HTTP subscriptions over loopback for 60 seconds per backend. Each run started with 6,000 rows, 10 topic groups and 600 rows per reader. The writer committed 1,200 edits at 20 edits/s. Ten recipients matched each edit. One consumer disconnected for a second, exhausted the 16-entry ring and recovered through SQL replay. Repeated changes to its row coalesced. Each run recorded 11,998 regular recipient samples, excluding the reconnect sample. The client replicas used in-memory SQLite.

| Writer database | Mean | p50 | p95 | p99 |
| --- | ---: | ---: | ---: | ---: |
| SQLite memory | 4.32 ms | 2.87 ms | 8.59 ms | 45.88 ms |
| SQLite file | 6.05 ms | 3.06 ms | 16.88 ms | 71.72 ms |
| PostgreSQL 16.2 | 7.19 ms | 5.83 ms | 11.48 ms | 31.38 ms |
| MySQL 8.4.13 | 7.68 ms | 6.46 ms | 10.77 ms | 25.86 ms |

These single runs measure from commit invocation through SSE, validation and local receipt commit. They exclude upstream visibility, polling, WAN latency and browser paint. Both endpoints share one Python event loop. Use these numbers as local observations only. Set LOAD_DATABASE_URL to a disposable server database URL, LOAD_SQLITE_PATH to a new file, or neither for SQLite memory. Then run the following commands.

```sh
uv run --locked --extra server python -m examples.load
uv run --locked --extra server python -m pytest tests -v
```

Set PG_TEST_URL and MYSQL_TEST_URL for the integration suite. Use disposable instances only. Tests create isolated partitions and terminate their own writer sessions to verify takeover. Without the URLs those integration cases skip. The smaller [in-process benchmark](../examples/benchmark.py) isolates fan-out without sockets.

With uniformly timed edits and one fresh single-page scan every second, the expected residual wait is 500 ms. Add API visibility delay, request duration, processing, transport and rendering. Overlap can force pagination. At 20 distinct edits/s, a five-second overlap plus one second of new work can yield 120 observations. A 100-row source page then needs a second request. Measure actual window completion times before promising latency.

## Recovery measurements before incremental maintenance

These runs used different index layouts, client versions and timing boundaries. Use them to reproduce individual experiments. For current behavior see [recovery](merkle.md) and [the latest bucket measurements](performance.md#frozen-recovery-bucket-copies).

### Cost of incremental updates

Local Linux, CPython 3.12.16, using ticket status edits. Each size starts with 100 single edits to distinct keys sampled with seed 80. The test then applies batches with zero, 1% and 100% changed rows. After each batch it compares the root and count to a fresh rebuild. Timings cover index work alone. Source writes, frame creation, network, SQLite replication and rendering are excluded. Reads count visits to existing nodes including siblings. Writes count new immutable nodes allocated, excluding deallocation. These counts do not measure database I/O. Python tracemalloc starts after the source snapshot exists and stops before either timed operation, so retained bytes exclude pre-existing keys and model data.

Single-edit latency uses nearest-rank percentiles in milliseconds. Memory is additional Python heap during the initial build.

| Records | p50 ms | p95 ms | p99 ms | Node visits | Allocations | Retained MiB | Peak MiB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 6,000 | 0.055 | 0.093 | 0.178 | 23–33 | 12–17 | 2.05 | 2.32 |
| 100,000 | 0.066 | 0.115 | 0.191 | 31–39 | 16–20 | 31.99 | 38.74 |

Each batch size below is one observation. At full churn both strategies allocate every node, so a timing difference there does not establish a repeatable advantage.

| Records | Changed | Visits | Allocations | Incremental ms | Rebuild ms |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 6,000 | 0 | 0 | 0 | 0.004 | 87.622 |
| 6,000 | 60 | 861 | 490 | 1.859 | 78.054 |
| 6,000 | 6,000 | 11,999 | 11,999 | 85.297 | 84.299 |
| 100,000 | 0 | 0 | 0 | 0.005 | 1,935.207 |
| 100,000 | 1,000 | 14,051 | 8,025 | 38.516 | 2,277.471 |
| 100,000 | 100,000 | 199,999 | 199,999 | 1,529.491 | 2,251.924 |

```sh
uv run --locked --all-extras python -m pytest -q -s tests/recovery/test_merkle.py -m benchmark --run-benchmarks
```

These local observations support incremental maintenance. They do not establish a recovery latency target. At the observed size, 100 separate full-size indexes would retain roughly 3.1 GiB by linear extrapolation. A production owner should bound total index memory and fall back to snapshots for uncached grant sets. The server repair path retains up to two visibility groups per owner and shares each across compatible subscribers.

### SQLite write cost

One local CPython 3.12 run with 6,000 short tickets, 100-row ingestion batches and 100 individual status edits after a truncated WAL checkpoint. The control keeps the same nullable column but stores NULL. Each edit touches the current row, history and state. No history pruning occurs.

| SQLite measurement | Null control | SHA-256 leaves |
| --- | ---: | ---: |
| Main database bytes after checkpoint | 1,376,256 | 1,564,672 |
| Logical row changes across 100 edits | 300 | 300 |
| WAL bytes after 100 edits | 2,134,192 | 2,142,432 |

The main file grew by 188,416 bytes and the WAL by 8,240 bytes in this run. Page occupancy matters. These file sizes cannot predict physical device writes, RDS billing or PostgreSQL and MySQL log volume.

```sh
uv run --locked --all-extras python -m pytest -q -s tests/recovery/test_fingerprint_recovery.py --run-benchmarks
```

### Single-record measurements

Run from the repository root with Python 3.12 and the locked extras.

```sh
uv run --locked --all-extras python -m pytest -qs tests/recovery/test_repair_stream.py -k single_edit_cost --run-benchmarks
```

Before the Python replica gained persisted branch summaries, one local run on Linux with CPython 3.12.16 and in-memory SQLite on both sides gave the following results. Each ordinary sample includes journal commit, ring read and replica commit. The test updates the same key 100 times and interrupts an edit at approximately 5,000 SQLite VM instructions across the two connections to catch a full scan. Percentiles use nearest rank. Times exclude polling, network, signature generation and rendering.

| Visible records | Ordinary p50 / p95 / p99 (ms) | Repair JSON bytes | Snapshot JSON bytes | Cold repair (ms) | Replacement (ms) |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 6,000 | 0.179 / 0.347 / 0.402 | 20,843 | 430,969 | 458 | 127 |
| 100,000 | 0.148 / 0.203 / 0.310 | 49,777 | 7,400,669 | 9,283 | 2,419 |

Cold timings are single observations per size. Two hidden edits evict one visible edit from both histories. The test consumes the frozen stream, measures the three repair messages, verifies every repaired row and cursor against a fresh scoped read outside the timer, then times a full chunked replacement from the same head. Both paths include server snapshot construction and client apply. At 100,000 rows the patch itself was 360 bytes. The offer and answer consumed 49,417 bytes. Repair saved 99.33% of JSON bytes while spending about 6.86 seconds more on local work. Repeat on representative payloads and links before selecting a latency threshold.

### Reproduce the Python measurements

```sh
uv run --locked --all-extras python -m pytest -qs tests/recovery/test_repair_stream.py --run-benchmarks -k 'reopened or single_edit_cost'
```

A local Linux run with CPython 3.12.16 used 100,000 small ticket records. Each of 20 warm trials reopened the same SQLite file, changed one distinct visible key and used a hidden edit to expire both histories. The test rejects server inventory reads, checks the range query plan and verifies the final root against a fresh authorized snapshot. Nearest-rank percentiles follow.

| Warm repair | Minimum | p50 | p95 | Maximum |
| --- | ---: | ---: | ---: | ---: |
| In-process time (ms) | 20.49 | 22.98 | 31.65 | 32.46 |
| Local payload decodes across both passes | 690 | 766 | 814 | 816 |
| Records patched | 1 | 1 | 1 | 1 |

Timing covers the internal offer, comparison, patch and SQLite commit with read instrumentation. It excludes opening the file, source ingestion, signing, HTTP, polling, rendering and the final full comparison. The separate in-memory test measured 0.164 ms p50 for 100 ordinary edits. Single observations for a cold server with an indexed replica and a full snapshot replacement were 4.26 s and 5.89 s respectively. The warm and cold tests use different storage and timing boundaries. These are local measurements and cannot predict user-visible latency.

### Concurrent restart benchmark

Run the [benchmark](../tests/recovery/test_durable_repair.py) from the repository root.

```sh
uv run --locked --all-extras python -m pytest -qs tests/recovery/test_durable_repair.py --run-benchmarks
```

The fixture bootstraps 100 distinct grants against 100,000 tickets. Each reader sees 100 common tickets and 999 private tickets. One common edit and a hidden change expire both history windows. Each cohort reopens a copy of the same committed SQLite journal with empty server caches. A barrier holds every reply until all offers are outstanding. The test rejects any full inventory read, verifies each authorized root and requires exactly one upsert, no removals and the correct signed cursor binding.

Timing runs from ASGI request dispatch through the patch response. It includes the reply barrier and in-process HTTP proof submission. It excludes bootstrap, journal opening, sockets, browser execution and rendering. The row counter measures journal payloads returned by indexed branch queries across the entire cohort. Percentiles use nearest rank. Each size is one concurrent burst.

| Concurrent readers | p50 (ms) | p95 (ms) | Max (ms) | Whole burst (ms) | Journal ticket rows returned | Full inventories |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 44.60 | 47.87 | 47.87 | 49.42 | 817 | 0 |
| 50 | 196.41 | 203.11 | 204.55 | 207.15 | 817 | 0 |
| 100 | 384.48 | 580.80 | 583.79 | 589.35 | 817 | 0 |

In this local run, both affected prefixes fit the shared branch cache. The identical read counts depend on the overlap in requested ranges and a stable head. Filtering, hashing and proof handling still consume work per reader. A sustained capacity estimate requires a separate load test.


### Python recovery after eviction and reopen

```sh
uv run --locked --all-extras python -m pytest -q -s tests/recovery/test_durable_repair.py -k python_eviction_and_restart --run-benchmarks
```

A Python workspace keeps its SQLite replica while two unrelated grants displace its server index. It recovers, then reconnects again after the server closes and reopens the journal with a new engine. Each phase changes a different visible ticket and inserts one hidden ticket to expire replay. The test rejects full inventories, interrupts excessive SQLite work on the journal and verifies the resulting replica root independently after timing.

| Starting inventory | Recovery | Source rows returned | Visible upserts | Elapsed (ms) |
| ---: | --- | ---: | ---: | ---: |
| 6,000 | Eviction | 39 | 1 | 9.77 |
| 6,000 | Reopen | 55 | 1 | 10.29 |
| 100,000 | Eviction | 762 | 1 | 53.41 |
| 100,000 | Reopen | 733 | 1 | 47.69 |

These are single local measurements. The eviction timer starts after the edits. Reopen includes opening the existing journal and constructing the engine. Both stop after the Python replica applies the patch. The direct exchange uses synthetic receipts and excludes process startup, transport, authentication and rendering. The two phases touch different prefixes, so their timing difference does not isolate restart overhead.

In the same run, the concurrent ASGI test above returned 817 source rows per cohort. The p50/p95 pairs in milliseconds were 45.85/48.70 for 10 readers, 202.86/209.82 for 50 and 415.34/1180.92 for 100. Use repeated isolated trials for capacity planning.

PostgreSQL and MySQL isolate journal replay, inventory reads and checkpoint operations from the [writer session](operations.md). Cancelling an in-flight read leaves the writer available. Checkpoint saves skip identical manifests and reject older sequences.

A failure to load a scoped checkpoint leaves the normal authorized snapshot path available. A failure to save one leaves the current verified view usable. Both paths emit a structured `repair.checkpoint_failed` warning and increment `projection.errors` with `operation=repair_checkpoint` and `reason=load` or `reason=save`. This exception handling applies only to optional server checkpoint metadata. Writer loss, cancellation, source transaction failures and replica commit failures still propagate.

### Recovery on a limited downlink

Run only the [paced loopback cases](../tests/benchmarks/test_slow_recovery.py) with Python 3.12 or newer.

```sh
uv run --locked --all-extras python -m pytest -qs tests/benchmarks/test_slow_recovery.py --run-benchmarks
```

One Python client commits 80 rows to SQLite and goes offline for 130 edits to one key. We clear the server's in-memory repair index, use a two-change ring and end the first SSE offer halfway through. During recovery we edit the same key at 10 ms intervals, move another row outside the grant and delete a third. The server sends fragments of at most 512 bytes with a delay proportional to size.

| Simulated SSE cap | Additional edits to one key | 128 changes retained | 2 changes retained | Final sequence |
| --- | ---: | --- | --- | ---: |
| 32 KiB/s | 80 | One patch, no replacement | Replacement snapshot | 292 |
| 8 KiB/s | 600 | One patch, no replacement | Replacement snapshot | 812 |

All four local runs matched the 78 authorized rows from a fresh read and preserved the final cursor after reopening SQLite. The first gap exceeds both retention windows. Retention matters again when the second offer is in flight and newer writes displace its tail from the ring. These results check correctness for one replica on loopback. The cap is simulated and the edit interval excludes processing time. Omit `--run-benchmarks` for the two shorter cases.

### Cold recovery by change volume

Run `uv run --locked --all-extras python -m pytest -qs --run-benchmarks tests/recovery/test_repair_stream.py::test_single_edit_cost`. The test expires history with hidden writes, discards the warm engine index, runs the Python repair exchange and checks every row and cursor against a fresh authorized snapshot. It then applies a replacement at that same head. Counts are UTF-8 JSON body bytes, excluding transport and the common initial request. A fallback includes the declined exchange and all replacement frames.

| Rows | Changed | Result | Sent | Received | Replacement bytes | Negotiated ms | Direct replacement ms |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 6,000 | 0 | Patch | 141 | 19,091 | 430,968 | 303 | 416 |
| 6,000 | 1 | Patch | 1,689 | 19,156 | 430,971 | 359 | 546 |
| 6,000 | 60 | Patch | 97,848 | 23,210 | 431,149 | 372 | 389 |
| 6,000 | 6,000 | Fallback | 140 | 479,826 | 461,029 | 735 | 387 |
| 100,000 | 0 | Patch | 141 | 19,097 | 7,400,668 | 4,965 | 6,607 |
| 100,000 | 1 | Patch | 30,617 | 19,162 | 7,400,671 | 5,524 | 7,993 |
| 100,000 | 1,000 | Fallback | 140 | 7,424,469 | 7,405,669 | 12,510 | 7,355 |
| 100,000 | 100,000 | Fallback | 140 | 8,119,469 | 8,100,669 | 11,467 | 6,056 |

These are individual observations on CPython 3.12 and in-memory SQLite with other workloads running. They include local processing and exclude network latency. Negotiation always ran first. Across 100 ordinary edits, p50/p95/p99 were 0.370/0.596/0.742 ms at 6,000 rows and 0.491/0.568/0.632 ms at 100,000 rows.

A single edit at 100,000 rows used 49,779 bytes in both directions combined. A 1% change at that size declined repair and paid for both negotiation and replacement. A percentage alone cannot predict the number of touched branches or the cost of a proof. Retain the existing byte and work limits. Repeated trials with network delay, varied key distributions, concurrent writes and eviction are needed before selecting a latency threshold.

## Shared SQL snapshots with 100,000 source tickets

The [shared snapshot comparison](performance.md#concurrent-sql-cold-starts) used one dataset, 500 records per chunk and one SQL build slot. It measured full delivery separately from scoped database installation.

| 100 readers | Snapshot queries | p50 seconds | p95 seconds | p99 seconds |
| --- | ---: | ---: | ---: | ---: |
| All tickets over finite HTTP SSE | 1 | 349.080 | 350.282 | 350.288 |
| Scoped SQLite cold start | 50 | 16.505 | 31.062 | 32.307 |
| Scoped SQLite after edits | 0 | 1.954 | 2.034 | 2.071 |

All 100 streams checked 100,000 keys and titles in order and validated their own final receipts. There were 19,800 encoded chunk hits across 20,000 sends. Each delivery still reads bytes, constructs typed rows, refreshes the grant and transmits a complete page. The loopback readers parse and verify 10 million delivered rows in the same process. The result includes that client work.

The SQLite phase used 50 disjoint topic sets, two readers per set. Each of 100 files stored 2,000 tickets, verified before and after one edit per topic.
