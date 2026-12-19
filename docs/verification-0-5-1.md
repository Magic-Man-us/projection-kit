# Projection Kit 0.5.1 verification

## What changes for an application

Identical requests now sort sets inside nested dataclasses with inherited aliases and Pydantic `Json[set[str]]` fields consistently across Python processes. Record order and list order still matter. Reusing an ID for different content still raises a conflict. Non-finite document numbers return HTTP 422 before the batch reserves revisions.

No database migration or public import change is required for the release. A receipt contains only a digest. A historic digest from another process can still be unrecoverable if its iteration order matches none of the supported encodings. [Verify the original write](workspace.md#write-a-batch) before considering a new ID. See [model changes and rollback](operations.md#upgrade-and-roll-back-a-model) if changing application schemas at the same time.

## Scoped startup

On Ubuntu 24.04 x86-64 with CPython 3.14.0, PostgreSQL 16.11 and SQLite 3.50.4, the [startup test](../tests/benchmarks/test_workspace_startup.py) launched 100 workspaces sharing 50 scopes over 100,000 source rows. Each workspace verified its 2,000 rows and one offline edit on resume. No workspace missed the 30-second deadline.

| Phase | Cohort p50 | p95 | p99 | Readiness wait p95 |
| --- | ---: | ---: | ---: | ---: |
| Cold | 16.242 s | 23.052 s | 23.819 s | 22.107 s |
| Resumed | 1.330 s | 1.387 s | 1.388 s | 0.655 s |

These are single-machine results with other benchmarks running. Independent host measurements are still needed for capacity planning. See [startup methodology](performance.md#scoped-workspace-startup).

## Recovery after history expires

Each case below ran six times using [the cold SQLite comparison](../tests/recovery/test_repair_stream.py). To repeat, run `uv run --locked --all-extras python -m pytest -q -s --run-benchmarks tests/recovery/test_repair_stream.py -k single_edit_cost` six times. Both paths end at the same journal head. The benchmark checks the recovered rows and cursor against a fresh authorized view. Times include serialization and SQLite work on the same machine. Bytes count JSON bodies, excluding transport framing.

| Rows | Changed | Result | Reply bytes | Server bytes | Direct snapshot bytes | Recovery p50 ms | Snapshot p50 ms | Recovery max ms | Snapshot max ms |
| ---: | ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 6,000 | 0 | Patch | 141 | 19,105 | 430,968 | 227 | 388 | 278 | 430 |
| 6,000 | 1 | Patch | 1,689 | 19,170 | 430,971 | 215 | 415 | 262 | 471 |
| 6,000 | 60 | Patch | 97,848 | 23,224 | 431,149 | 316 | 399 | 382 | 462 |
| 6,000 | 6,000 | Fallback | 140 | 479,840 | 461,029 | 780 | 424 | 869 | 474 |
| 100,000 | 0 | Patch | 141 | 19,111 | 7,400,668 | 3,847 | 7,253 | 4,410 | 9,009 |
| 100,000 | 1 | Patch | 30,617 | 19,176 | 7,400,671 | 3,787 | 7,930 | 5,542 | 13,442 |
| 100,000 | 1,000 | Fallback | 140 | 7,424,483 | 7,405,669 | 10,887 | 7,905 | 14,775 | 9,092 |
| 100,000 | 100,000 | Fallback | 140 | 8,119,483 | 8,100,669 | 11,187 | 7,563 | 13,499 | 8,214 |

The p50 uses nearest rank. With six observations the p95 and p99 both select the maximum. Treat those columns as observed extremes. The first run and the remaining five used different builds with identical recovery code.

One visible edit favored repair at both sizes. At 1% changes the smaller case still benefited, while the larger one incurred both negotiation and replacement. A cursor gap alone cannot identify how many edits are visible. Keep the [existing transfer and work limits](merkle.md#recovery-transfer-budget) until representative network and storage measurements support a latency policy.

In a separate two-reader check, moving every tenth edited row out of one reader’s grant left 90,000 rows for that reader and 100,000 for the other after a full update. Both replicas and signed receipts matched fresh snapshots. Hidden edits appeared in neither replica.

The [index-only benchmark](../tests/recovery/test_merkle.py) retained 2.15 MB at 6,000 rows and 33.58 MB at 100,000. Its p95 single-edit update took 0.159 ms and 0.108 ms respectively. These measurements exclude database commits. For 20 reopened 100,000-row replicas the [single-edit repair test](../tests/recovery/test_repair_stream.py) read 690–816 rows per repair with p95 of 66.42 ms.

## Release matrix

The [release check](../scripts/check.py) ran with `--matrix --databases` on SQLite, PostgreSQL 16.11 and MySQL 8.4.13. Each row passed 516 tests and 68 subtests. Each skipped the 20 opt-in benchmarks.

| CPython | Dependency selection | Pydantic | SQLAlchemy |
| --- | --- | --- | --- |
| 3.12.12 | Locked | 2.14.4 | 2.0.59 |
| 3.13.0 | Locked | 2.14.4 | 2.0.59 |
| 3.14.0 | Locked | 2.14.4 | 2.0.59 |
| 3.12.12 | Lowest direct versions | 2.10.0 | 2.0.43 |

The databases used memory-backed storage, so these results exclude production disk costs. Only the minimum-version check required Cython below 3 to build PyYAML 6.0.

Ruff, strict mypy, installed exports, wheel contents, dependencies and isolated imports passed. The base install ran the offline demo. Separate HTTP and client environments verified live updates and resume after an offline edit.

To reproduce the wheel, check out the release tree, set `SOURCE_DATE_EPOCH=1797349979` and run `uv build`. After upstream changed the README, the distribution metadata and its checksum changed. All package files, entry names and dependency declarations matched the matrix wheel. The release wheel has SHA-256 `a1f3c8b37752cecf906a2283d1ec9f03a67b9e2bb1c55908608b918a6e2efaed`.

## Sustained delivery

At revision `1868673`, both [load profiles](../examples/load.py) ran concurrently on Ubuntu 24.04 x86-64 and CPython 3.14.0 with in-memory SQLite, loopback HTTP and allocation tracing. Run each command in its own terminal after `uv sync --locked --all-extras`. Unset `LOAD_DATABASE_URL`, `LOAD_SQLITE_PATH` and `LOAD_SHARE_PAYLOADS` first.

```sh
LOAD_SECONDS=1800 LOAD_GROUPS=10 LOAD_TRACE=1 .venv/bin/python -u -m examples.load
LOAD_SECONDS=1800 LOAD_GROUPS=1 LOAD_TRACE=1 .venv/bin/python -u -m examples.load
```

Each profile started 100 readers, seeded 6,000 records and delivered 36,000 edits at a target 20 per second. All 100 replicas in each profile matched fresh authorized snapshots. Each run performed 30 journal replays and 30 pauses, had zero overflows and finished with zero subscribers and one task. The live counts measure observations. Catch-up can collapse intermediate edits to the same key.

| Recipients per edit | Live seconds | Live observations | p50 ms | p95 ms | p99 ms | Reconnect p95 ms | Peak sampled RSS MB | Cooldown traced MB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 1,799.97 | 356,340 | 7.8 | 13.9 | 20.7 | 34.1 | 196.3 | 1.43 |
| 100 | 1,800.30 | 1,816,831 | 223.3 | 283.8 | 387.3 | 184.1 | 426.5 | 2.12 |

Between edits 6,000 and 30,000, traced allocations went from 2.98 to 3.64 MB for 10 recipients and 3.39 to 4.97 MB for 100. Both fell after shutdown. Resident memory at cooldown remained 173.8 and 407.1 MB respectively. These single runs overlap other tests. They do not establish a long-term memory or latency budget. The other 18 opt-in cases passed with `python -m pytest -q -s -m benchmark --run-benchmarks -k "not test_sustained"` in the all-extras environment with disposable PostgreSQL.
