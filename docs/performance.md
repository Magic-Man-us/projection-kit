# Projection Kit measurements

Runs dated 2026-12-12 unless otherwise indicated. These are local development observations from one Linux workspace. They are unsuitable as production latency promises.

## Local SQLite pages

Run `python -m pytest -qs --run-benchmarks tests/benchmarks/test_local_queries.py tests/benchmarks/test_load.py -k "local_pages or delta_behind_local_read"` with the development dependencies. [Page reads](../tests/benchmarks/test_local_queries.py) compare equal results on one file-backed replica. [Worker contention](../tests/benchmarks/test_load.py) queues one update behind a sorted read on a single workspace with idle transport.

On 2026-12-19, CPython 3.12.16 and SQLite 3.55.0 read 50 open tickets at a time, newest first. One in five rows matched. These are median milliseconds across seven warm reads. Index construction and finding the prior page are outside the timings. The cursor starts from the last row already displayed.

| Query | 10,000 rows | 100,000 rows |
| --- | ---: | ---: |
| First page, no field index | 8.41 | 86.34 |
| First page, sort field only | 0.58 | 0.49 |
| First page, separate filter and sort indexes | 3.63 | 36.01 |
| First page, [compound index](workspace.md#index-frequently-queried-fields) | 0.20 | 0.21 |
| Skip 1,500 or 15,000 matches, separate indexes | 5.29 | 109.16 |
| Same offset, compound index | 0.33 | 1.31 |
| Same page by position, compound index | 0.24 | 0.23 |

The sort-only plan worked well because matches were frequent. The compound index also stores the JSON types of equality fields so SQLite can check types while skipping rows. Use the actual distribution of your data to decide whether the extra storage and write cost are worthwhile.

On 20,000 rows, 20 updates waited a median 10.3 ms behind an unindexed sort and 0.4 ms behind an indexed sort. These timings exclude network delivery. The [watch tests](../tests/workspace/test_workspace.py) count SQL reads and check that overlapping consumers receive independent models.

**Startup remains a separate cost.** The [100-client startup check](../tests/benchmarks/test_workspace_startup.py) verified all 2,000 authorized rows per client. With other tests running, 22 of 100 clients exceeded the default 30-second cold wait. In isolation 14 exceeded it (p95 wait 34.04 s). All completed within the retry window. Neither run missed a resume deadline (isolated p95 wait 1.51 s). These runs used local disposable PostgreSQL and file-backed replicas. They do not isolate the cause of cold-start delays or compare identical machines with previous runs.

## Shared SQL delivery and bulk reads

On 2026-12-13 we compared installed wheels before and after deferred decoding on Linux with CPython 3.12, temporary storage on tmpfs and `MALLOC_ARENA_MAX=1`. PostgreSQL used fsync off. These synthetic loopback measurements include the Python server and clients together, excluding the database process. The host was shared and timings varied.

| 20 readers × 3,000 tickets | Before | After |
| --- | ---: | ---: |
| SQL snapshot queries per trial | 1 | 1 |
| Server row validations from snapshot bytes | 60,000 | 3,000 |
| Process CPU time | 1.034 s | 0.480 s |
| p95 time to receive the full stream | 1.015 s | 0.465 s |
| Delivered rows/s | 58,934 | 129,042 |
| Peak RSS through all trials | 127.69 MiB | 123.70 MiB |

**Delivery.** Start 20 finite SSE requests concurrently with distinct reader IDs, matching grants, 100 rows per chunk and [payload sharing](reference.md#shared-sse-payloads) enabled. Check ordered key and title pairs, request IDs and each final signed receipt. Count SQL snapshot selects and calls to the row model's `model_validate_json`. Discard one warm-up, then take the median of three trials for each timing and rate. The p95 is the 19th completion in each group of 20. [SQL regression tests](../tests/transport/test_server.py) cover validation counts, eviction and live handoff. Cache misses, oversized pages and independent repair seeds may require further decoding.

**Bulk queries.** In separate runs 20 local repositories each requested all 3,000 tickets with a 10,000-row limit. Two reads after cold start and one after each of five reopens produced seven rounds. Process peak RSS fell from 285.23 to 203.49 MiB. Median p95 fell from 4.664 to 2.883 seconds. Up to four workers construct large pages simultaneously. Applications still own every returned page and can retain unbounded results. The [worker cancellation test](../tests/workspace/test_workspace.py) checks that a cancelled await cannot free a busy worker's slot.

**Repeated reads.** Four clients completed 25 full reads apiece and 11 reconnects with one read each. Peak RSS reached 152.14 MiB during the first session and 154.42 MiB after the last reconnect. The sampled main database remained at 193 pages of 4,096 bytes with SQLite's cache setting at -2000. These are database size and cache configuration measurements. They do not measure resident cache pages or establish a long-term memory ceiling. We left SQLite cache settings unchanged.

## Snapshot memory

On 2026-12-13 we compared builds before and after the bucketed installation and stream lifetime changes. These are single-run observations on Linux with CPython 3.12.16, tmpfs SQLite files and `MALLOC_ARENA_MAX=1`. Other local checks shared the machine. Resident set size (RSS) includes native allocations and Python allocator reserves.

| Measurement | Before | After |
| --- | ---: | ---: |
| One workspace, peak RSS through signed installation | 124.97 MiB | 53.88 MiB |
| Database size | 21.5 MiB | 21.5 MiB |
| Hosted process RSS when 100 clients were ready | 172.2 MiB | 157.0 MiB |
| Hosted row objects above the 1,250 loaded records at readiness | 15,000 | 0 |

**Installation.** Fresh processes applied 200 chunks of 500 synthetic ticket records to one replica. Linux `VmHWM` was sampled after the final commit, before query verification. The final root was identical. The [regression test](../tests/recovery/test_fingerprint_recovery.py) uses the smaller example model and verifies every stored branch and the root against a full reconstruction. Run `python -m pytest -qs --run-benchmarks tests/recovery/test_fingerprint_recovery.py -k seed_builds_one` against the installed package. The 100,000-key case measured a largest bucket of 440 keys. The test checks actual working set counts, avoiding machine-specific RSS thresholds.

**Streaming.** The server and clients ran in separate processes. Each of 100 clients subscribed to 1,000 tickets and 250 directory records on one connection. Before the change each idle subscription held its last page, 100 ticket rows and 50 directory rows per connection. The [loopback test](../tests/transport/test_multiplex.py) checks weak references after both the final snapshot and a live edit, while the connection remains open. The server drops acknowledged frames before waiting again. Active sends, replay history and bounded caches still use memory.

The client process alone used 444.6 MiB at readiness and peaked at 593.4 MiB during concurrent full verification reads. A local query materializes its returned page. Keep views bounded and measure bulk exports separately from sync. These 100 clients shared a process and do not estimate the footprint of 100 deployed hosts.

## Concurrent SQL cold starts

On 2026-12-13 we compared locally installed wheels before and after the shared snapshot changes on Linux, CPython 3.12.16. A hosted PostgreSQL writer and all Python clients ran on one machine over loopback HTTP. The disposable PostgreSQL server used ten connections maximum, fsync off and a 1 MiB buffer pool. SQLite files were on tmpfs. Other local checks shared the host. Each time is a single run, with synthetic data and no deployed workspace proxy or external API in the timed path.

### Follow one cold start

Ten clients each opened one multiplexed stream with 1,000 ticket rows and 250 directory records. Each dataset allowed one SQL snapshot build at a time. We counted snapshot statements and timed the pinned read context, frame construction, SSE encoding, local apply and index work. Thread CPU seconds sum across calls. Staging includes verification, so the rows overlap.

| Measurement | Before | After |
| --- | ---: | ---: |
| SQL row snapshot queries | 20 | 2 |
| Cumulative pinned read wall seconds, including metadata | 2.206 | 0.341 |
| Frame construction CPU seconds | 0.071 | 0.063 |
| SSE encoding CPU seconds | 0.027 | 0.011 |
| SQLite staging CPU seconds | 5.076 | 2.670 |
| Snapshot verification and index seeding CPU seconds | 2.921 | 2.019 |
| Portable leaf calculations | 25,000 | 12,500 |
| Workspace query index setup CPU seconds | 0.039 | 0.038 |
| Median readiness seconds | 5.056 | 2.860 |

The first broad test repeated that workload with 100 independent clients. Each run checked both datasets after startup and again after one offline edit per dataset. Readiness starts when clients launch and includes the last signed update for both channels. Each client reads and checks its local data after its own timer stops. Those checks can overlap other clients' startup.

| 100 workspaces | p50 seconds | p95 seconds | p99 seconds |
| --- | ---: | ---: | ---: |
| Cold before | 45.830 | 68.770 | 69.047 |
| Cold after | 27.184 | 28.912 | 29.282 |
| Resume before | 2.769 | 2.883 | 3.071 |
| Resume after | 2.348 | 2.395 | 2.419 |

Cold process CPU fell from 90.15 to 52.32 seconds. Peak process RSS by the end of cold verification increased from 462,000 to 632,960 KiB. This includes the service and 100 clients doing concurrent local reads. The run does not isolate server memory. Budget for overlapping deliveries even with bounded files and a bounded JSON cache.

For earlier full delivery and scoped results, see the [historical comparison](historical-benchmarks.md#shared-sql-snapshots-with-100000-source-tickets). Even scoped cold starts exceeded the default 30-second readiness deadline on this machine. Persist the authorized workspace files for replay. Treat initial sync as a distinct startup state, show progress in the host, and set the host deadline from representative measurements. Changing the [send timeout](operations.md#configure-storage) cannot speed up initial sync.

## Scoped workspace startup

Run the [scoped benchmark](../tests/benchmarks/test_workspace_startup.py) with `PG_TEST_URL` pointing at a disposable PostgreSQL database. It creates a new partition on each run. Discard the database afterward.

```sh
uv run --locked --all-extras python -m pytest -s --run-benchmarks -m benchmark tests/benchmarks/test_workspace_startup.py
```

### Readiness under contention

In the local PostgreSQL loopback test, 100 clients opened 100 separate SQLite files. Each installed 2,000 of 100,000 records across 50 scopes, then read and verified every authorized row. On resume each scope had one offline edit. These are individual runs on CPython 3.12.16 with memory-backed storage. The benchmark first uses the default 30-second wait. On timeout it allows another 150 seconds to check eventual correctness. Cohort times start before launching the clients. Wait times start after each client opens.

| Run | Phase | Cohort p50 s | p95 s | p99 s | Wait p95 s | Default timeouts |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| Baseline | Cold | 29.994 | 32.904 | 32.989 | 31.931 | 41/100 |
| Shared bulk slots and SQL ownership checks | Cold | 18.518 | 23.901 | 24.083 | 22.782 | 0/100 |
| Final build with queued shutdown | Cold | 17.779 | 26.561 | 28.108 | 25.558 | 0/100 |
| Baseline | Resume | 1.444 | 1.457 | 1.458 | 0.966 | 0/100 |
| Shared bulk slots and SQL ownership checks | Resume | 1.716 | 1.845 | 1.847 | 1.235 | 0/100 |
| Final build with queued shutdown | Resume | 1.284 | 1.384 | 1.387 | 0.886 | 0/100 |

A separate instrumented cold run at baseline missed 67 deadlines. The median final SQLite verification took 20.6 seconds under contention. Limiting that stage to the four existing bulk slots in an isolated experiment reduced the median including queueing to 7.8 seconds. The implementation queues before opening the final transaction, retaining all verification. Small reads and deltas bypass this queue. Processes with a single client do not share capacity with other processes.

Cold readiness improved in these runs. Resume p95 ranged from 1.384 to 1.845 seconds with ownership checks enabled. These runs do not establish a consistent change in resume speed. The measurements include scheduling, transport and concurrent verification reads. They do not isolate the incremental cost of the ownership query or establish a production deadline. Use [startup metrics](observability.md#startup-timing) for deployment comparisons.

### Earlier topic index experiment

On 2026-12-13, 100 concurrent clients shared 100,000 source records across 50 teams. Each client installed four 500-row chunks into its own SQLite file. The test checks every authorized key, status and sequence, closes the clients, commits one edit per team and reopens the files. Both runs passed.

| Setup | Phase | p50 s | p95 s | p99 s |
| --- | --- | ---: | ---: | ---: |
| Baseline | Cold | 37.512 | 48.353 | 48.746 |
| Candidate with optional topic index | Cold | 39.425 | 50.060 | 50.937 |
| Baseline | Resume | 1.717 | 1.797 | 1.843 |
| Candidate with optional topic index | Resume | 1.847 | 1.907 | 1.948 |

These are single runs on Linux with CPython 3.12.16, PostgreSQL 16.2, temporary memory-backed storage, two snapshot build slots and a shared loopback process. Time starts at cohort launch and ends at each reader's readiness. Verification reads can overlap other readers' startup. This earlier benchmark allowed 180 seconds to observe completion. Cold p95 exceeded the 30-second application default in both runs.

For a single 2,000-row scope, PostgreSQL measured 36.3 ms for the original sequential scan and 20.7 ms with the indexed operator and a bitmap index scan. The full runs changed both code and indexing. They show no overall startup improvement and cannot isolate the index's effect. Measure write costs and readiness on your own workload before adding an index.

### Short memory checks

In separate eight-second load windows, 100 loopback subscribers followed 6,000 source rows across ten groups and then one group. Process RSS from readiness to cooldown was 216.1 to 216.4 MiB and 438.1 to 438.2 MiB respectively. Each case verified all 100 replicas and finished with zero subscribers. RSS includes allocator retention. These short samples cannot establish a long-term memory ceiling. Separate tests exercise [cache eviction and topic release](../tests/transport/test_server.py) and [writes during slow recovery](../tests/benchmarks/test_slow_recovery.py).

## Snapshot installation

A separate single-replica check installed 100,000 signed tickets in 200 chunks into fresh SQLite files. In two runs per version with a fixed hash seed, total CPU time inside `Replica.apply` fell from 3.75–3.84 s to 3.55–3.62 s. The final chunk, including verification and branch construction, fell from 1.66 s to 1.35–1.40 s. All four runs produced the same row count, receipt cursor and root digest. This measures client installation in isolation and excludes network time and frame construction.

On 2026-12-13, a local comparison timed one unchunked 2,000-ticket frame against fresh in-memory SQLite replicas. The unsigned path omits a redundant repair digest. The [integrity checks](merkle.md#snapshot-integrity) still run. Values are median CPU milliseconds per apply, with the range of process medians in parentheses.

| Snapshot | Before | After |
| --- | ---: | ---: |
| Unsigned | 64.35 (57.4–78.35) | 59.45 (48.2–68.5) |
| With signed receipt | 83.1 (70.7–98.9) | 79.8 (76.25–85.6) |

The ranges overlap. The [regression test](../tests/recovery/test_repair_stream.py) confirms that the unused digest work is gone. These short trials cannot establish a reliable latency improvement.

To reproduce, use the same [benchmark](../examples/benchmark.py) with each checkout's `src` on `PYTHONPATH`. Use Linux, CPython 3.12.16, a fixed CPU and `PYTHONHASHSEED=42`. Run `python -c 'from examples.benchmark import snapshot_samples; snapshot_samples()'` in fresh processes in order ABBA BAAB, where A is the baseline. Each mode discards one warm-up per process. Pool the remaining 40 samples per build and mode. Frame construction, connection setup, signing, network and disk sync are outside the timer.

## Shared SSE encoding

The [integration test](../tests/transport/test_shared_encoding.py) counts calls to a Pydantic field serializer after publication. For each of two single-row edits delivered to 100 equivalent readers, it observed 100 calls with sharing off and 1 with sharing on. The same test verifies 100 distinct bindings, per-reader signatures, a revoked reader and a move across topic grants. It excludes the source write and persistence encoding.

Local loopback on Linux with CPython 3.12.16 and SQLite. One run per setting, 100 replicas, 6,000 source rows, five seconds at 20 edits/s after setup. Times in milliseconds include the engine commit, SSE delivery and replica commit. Live samples exclude the paused reader and the first replayed row. All four runs verified every replica after a reconnect and a pause, with zero subscriptions left at shutdown.

| Matching readers | Share payloads | Live samples | p50 | p95 | p99 |
| ---: | --- | ---: | ---: | ---: | ---: |
| 10 | Off | 988 | 3.1 | 6.1 | 51.8 |
| 10 | On | 988 | 3.0 | 18.7 | 35.6 |
| 100 | Off | 9,778 | 19.4 | 43.0 | 127.9 |
| 100 | On | 9,683 | 19.9 | 44.6 | 150.2 |

Use these short runs to check correctness. They cannot establish sustained latency or a speedup. The benchmark uses small ticket values. Measure your own payloads before opting in.

```sh
for groups in 10 1; do
  for share in 0 1; do
    LOAD_GROUPS=$groups LOAD_SHARE_PAYLOADS=$share LOAD_SECONDS=5 uv run --locked --all-extras python -m examples.load
  done
done
```

## Per-reader delivery costs

The engine shares immutable topic sets and still deep-copies each reader's model. The fingerprint encoder reuses its JSON configuration without caching payloads. In 20 alternating pairs of 5,000 single-ticket operations, median CPU time per frame fell from 10.46 to 6.28 µs and per stored leaf from 7.88 to 5.03 µs. Both improved in all 20 pairs.

The [local benchmark](../examples/benchmark.py) measures from engine commit start through each recipient's in-memory SQLite commit. Values below are median p95 in milliseconds with the range of four runs. Each run had 100 readers. No network or disk sync was involved.

| Matching readers | Edits per run | Baseline | Optimized |
| ---: | ---: | ---: | ---: |
| 10 | 600 | 1.17 (0.96–1.75) | 1.10 (1.02–1.39) |
| 100 | 180 | 13.24 (11.43–17.55) | 9.48 (9.02–9.84) |

On Linux with CPython 3.12.16, pin one CPU and set `PYTHONHASHSEED=42`. Run `asyncio.run(measure(10, 600))` then `asyncio.run(measure(1, 180))` from `examples.benchmark` in each fresh process. Compare baseline A and optimized B in order ABBA BAAB. The ten-reader ranges overlap. These short trials do not establish a production latency guarantee.

## Shared live planning

We compared the baseline and shared planning builds on Linux with CPython 3.12.16. In the [100-reader test](../tests/publication/test_projection.py), two edits of one key before the readers drained caused 200 ring lookups on the baseline and 2 with shared planning. All 100 readers still receive independently bound frames. This counts ring lookups only. Authorization, row copies, frame construction, signing and network writes remain per reader.

The table shows **p50 / p95 / p99 in milliseconds** from just before the local engine commit through the receiving client’s SQLite commit in each short loopback trial. Each run used 100 replicas and 6,000 source rows. The first pair ran the baseline first and the second reversed the order. The host also handled other checks. These trials show variable tail latency and do not establish a delivery speedup.

| Matching readers per edit | Revision | Trial 1 | Trial 2 |
| ---: | --- | ---: | ---: |
| 100 | Baseline | 20.1 / 37.0 / 103.8 | 19.5 / 59.6 / 101.8 |
| 100 | Shared planning | 19.9 / 42.2 / 119.6 | 19.9 / 38.7 / 58.9 |
| 10 | Baseline | 3.0 / 5.4 / 11.9 | 3.0 / 5.0 / 19.6 |
| 10 | Shared planning | 2.9 / 5.0 / 21.0 | 3.0 / 7.1 / 108.4 |

All eight runs verified 100 final replicas against fresh snapshots, completed one reconnect and one pause, and closed with zero subscribers. To repeat, run the following at each revision. The five seconds cover live edits after setup. This excludes provider polling and sustained memory behavior.

```sh
for groups in 1 10; do
  LOAD_SECONDS=5 LOAD_GROUPS=$groups uv run --locked --all-extras python -m examples.load
done
```

## Live delivery

The [existing load harness](../examples/load.py) starts one writer, 100 real HTTP/SSE subscriptions and 100 in-memory SQLite replicas. Each run seeds 6,000 rows, rejects duplicate publication, then writes 1,200 edits at a target 20 per second. One reader disconnects for a second halfway through the run. The ring retains 16 changes. The harness checks the head, recipient keys, initial sizes, resumed delivery and the last changed row on every reader.

Ten topic groups give each reader 600 rows and each edit 10 recipients. A single group gives each reader 6,000 rows and each edit 100 recipients. The second case also changes the number of hot keys and bootstrap size. The writer updates one key per group. Compare these as two workloads.

Timing starts immediately before engine commit and ends after HTTP delivery, Pydantic validation and local SQLite apply. The reconnect sample is recorded separately. Intermediate versions of a key may collapse during catch-up. A delivery count measures row updates observed, not every revision published. The tests use a single Python 3.12 event loop and loopback networking. They exclude upstream polling, WAN delay, browser persistence and paint.

### Measured commit-to-replica time

| Recipients per edit | Setup | Live sample count | Mean | p50 | p95 | p99 | Reconnect edit age |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 4.61 s | 11,998 | 4.13 ms | 3.38 ms | 7.08 ms | 19.05 ms | 20.18 ms |
| 100 | 28.78 s | 117,480 | 29.69 ms | 23.17 ms | 80.78 ms | 137.82 ms | 43.42 ms |

Both runs completed with the expected final row on every replica. Setup covers all readers starting together. Live phases lasted 59.96 and 60.06 seconds respectively. Reconnect age measures the last replayed edit's age when applied after the forced pause. It excludes the full duration of disconnection. The mean rose about 7.2 times at full fan-out. Treat the two observations as workload-specific. A one-minute test does not establish sustained capacity over hours.

### Why delivery counts differ from write counts

In a separate exploratory transport check, 100 loopback HTTP clients validated Pydantic frames for one repeatedly edited key without applying them to SQLite. Each run lasted 60 seconds at 20 writes per second. Alongside browser work the clients received 117,600 updates, with a 20.22 ms mean and 35.28 ms p95. In isolation they received 117,400 updates, with a 19.41 ms mean and 41.00 ms p95. Every connection reached the final version. The temporary probe used one seed row and no deliberate disconnect. Use the maintained full load harness above for regression comparisons.

A projection can replace several intervening versions with the latest value of a key. This is appropriate for current-state views. An application that must process every transition needs a durable event log. Latency percentiles here describe delivered updates. Skipped intermediate versions have no individual delivery timestamp.

### Reproduce the live cases

Use a clean shell without LOAD_DATABASE_URL or LOAD_SQLITE_PATH for the in-memory defaults. Run these sequentially from the repository root.

```sh
LOAD_GROUPS=10 LOAD_SECONDS=60 uv run --locked --all-extras python -m examples.load
LOAD_GROUPS=1 LOAD_SECONDS=60 uv run --locked --all-extras python -m examples.load
```

## Interpreting user-visible latency

For a periodic poll every P seconds, a uniformly timed upstream change waits P/2 on average before the next poll, assuming the poller keeps up. A one-second cadence adds an estimated 500 ms mean wait. Actual field-to-paint latency also includes upstream visibility, polling duration, commit, transport, worker and render time. Measure that complete interval with correlated timestamps in the consuming application before setting a service target.

## Recovery after history expiry

Keep scoped replacement snapshots when the replay ring and durable history both miss. In this experiment, repairing a single edit sent 95% fewer bytes but took 36 ms longer locally. Replacing every row made repair more expensive on both measures. Ordinary replay remains the first choice while history is available.

| Visible changes out of 6,000 | Snapshot bytes | Repair bytes | Snapshot median ms | Repair median ms |
| ---: | ---: | ---: | ---: | ---: |
| 0 | 430,032 | 18,813 | 107.1 | 121.6 |
| 1 | 430,032 | 20,025 | 85.8 | 121.9 |
| 60 | 430,032 | 115,763 | 91.8 | 132.2 |
| 6,000 | 430,033 | 449,506 | 86.0 | 182.6 |

The [experiment](../tests/benchmarks/test_recovery_cost.py) starts both paths from the same in-memory SQLite replica. Two out-of-scope edits force expiry even when no visible rows change. Both paths read the same fresh authorized snapshot. For repair, the replica groups keys by the first byte of SHA-256 and sends 256 digests of its sorted ticket rows. The server returns the differing bucket numbers and their complete visible rows. The client removes absent keys from those buckets and applies the delta and cursor together. Tests cover topic changes, deletion and rejecting a changed scope before reading the old rows.

The saved bytes have to outweigh two full scans and hashing. For one edit, moving 410,007 fewer bytes would save about 33 ms at 100 Mbit/s if both directions ran at that rate. This estimate excludes compression and transport overhead. Slower links, larger values or incremental digest maintenance could change the result.

### Reproduce the comparison

```sh
uv run --locked --all-extras python -m pytest -q -s --run-benchmarks -m benchmark tests/benchmarks/test_recovery_cost.py
```

Measured on Linux x86-64 with CPython 3.12.16, Pydantic 2.14.4 and SQLite 3.53.1. For each case the runner alternates execution order, discards one warmup per path and reports six timed trials per path. It counts both UTF-8 JSON bodies. Timing includes local reads, snapshot creation, encoding, decoding and the replica transaction. Setup and checking every row and cursor against a fresh snapshot are outside timing.

This is a trusted, single-frame simulation using the existing ticket example. It excludes network, SSE framing, signed receipts, chunk staging and browser rendering. The digest format is specific to the fixture. Any future protocol would need cross-language canonicalization, authenticated scope binding, bounded requests and a snapshot fallback. No runtime protocol or storage change is required for this test.

## Frozen recovery bucket copies

Run `uv run --locked --all-extras python -m pytest -qs tests/recovery/test_maintenance.py -k frozen_bucket_cost --run-benchmarks`.
One Linux CPython 3.12 run measured 100 independent updates to a frozen
typed index per case. Median times are microseconds. Retained bytes are
the median of ten separately traced updates, excluding original data.
The baseline already includes shared fingerprint preparation.

| Rows | Change | Median before / after (µs) | Copied entries before / after | Retained bytes before / after |
| ---: | --- | ---: | ---: | ---: |
| 6,000 | Same | 30.4 / 24.2 | 24 / 0 | 14,137 / 0 |
| 6,000 | Edit | 51.1 / 84.7 | 24 / 24 | 16,228 / 16,189 |
| 100,000 | Same | 44.1 / 14.2 | 394 / 0 | 26,385 / 24 |
| 100,000 | Edit | 65.9 / 68.6 | 394 / 394 | 29,305 / 29,305 |

The identity test verifies that an unchanged batch preserves the entire
frozen view. Actual edits still copy one touched bucket per batch.
Short timings varied and the edits were slower in this run. These numbers
describe index operations only. Normal publishing already coalesces changes.

A follow-up paired run alternated the old and new update methods on the
same frozen index for 12 rounds of 500 records with garbage collection
disabled. Median per-operation batch averages in µs were 49.08 → 46.52
(6,000 rows, edit), 32.41 → 13.62 (6,000 rows, same), 80.78 → 78.54
(100,000 rows, edit) and 44.94 → 12.64 (100,000 rows, same).
The reliable benefit is avoiding copies for identical entries. The small
edit timing differences do not establish a general speedup.

### Replaying the dirty-prefix regression

In one local SQLite run, load decimal keys 0 through 99,999 as open, apply
11 closes (keys 0 through 10), and miss one further close (key 11). The 11
dirty buckets covered 4,149 rows, above the 4,096 comparison limit. With a
warm Python offer, maintenance left 396 fingerprints in the reply and one
upsert. Comparison through local commit took 146 ms. A separate complete
rebuild matched the offered root. This used synthetic receipts and excluded
index setup, transport and the final independent rebuild.
