# Projection Kit roadmap

## Stabilization baseline

- Preserve the [ten root imports](../tests/contracts/test_public_api.py), [module imports](reference.md#frozen-import-surface) and documented call patterns for publishing, subscribing and reading. Keep configuration sources and telemetry destinations application-owned.
- Keep request IDs mandatory for sync and document writes. The [configuration checks](../tests/configuration/test_configuration.py) verify that the SQLite path default stays local to storage, including on Pydantic 2.10.
- Keep existing journals, replica files, request receipts and signed cursors usable. Document any intentional migration or rebuild before shipping it.
- The [HTTP tests](../tests/transport/test_server.py) pin the required sync fields, event names, revocation error and a synthetic receipt captured from a wheel rebuilt from the 0.5.0 source. The tests reopen the replica and resume delivery. Preserve the old receipt as a compatibility check when adding a new version.
- Use one to ten workspaces for routine checks. Run the [release matrix](reference.md#maintenance-checks) before publishing. Record larger performance experiments separately when an application needs them.

## Primary goal for record-level synchronization

A projection is a collection of typed records with stable keys. A snapshot describes the records visible to one authorized scope at a committed sequence. Editing one ticket should update that record in every eligible replica and leave unrelated records untouched. The same contract applies to incidents, taxonomy entries and other models.

## Open work

- Investigate [cold-start deadline misses](performance.md#local-sqlite-pages) with 100 simultaneous readers. Measure server preparation, worker admission and local verification separately.

- Measure [durable recovery](merkle.md#durable-server-repair) during simultaneous reconnects with sustained writes, limited bandwidth and checkpoint eviction above 128 scopes.
- Test a browser client against a hosted publisher, including cancellation, permission changes and numeric precision limits.
- Define shared tests for durable installation, live subscriptions, multiplexing and repair before adding another client. See the [current client capabilities](clients.md#choose-an-integration).
- Have a new contributor follow the [ticket demo](getting-started.md#run-the-whole-path) and adapt it to a second model.

## Package organization

The [component map](reference.md#find-the-implementation) pairs the 16 owners with their tests. The [installed-package checks](../tests/contracts/test_architecture.py) reject implementation code in compatibility modules, private imports between owners and runtime import cycles. The [API checks](../tests/contracts/test_public_api.py) pin the ten root names and 30 documented module surfaces. No database or wire migration is required. Operators with per-module log filters can use the [logger migration table](observability.md).

- [Workspace regressions](../tests/workspace/test_workspace.py) preserve existing database filenames and verify that a failed multi-file startup releases acquired locks.
- [Replay regressions](../tests/synchronization/test_replay.py) check grant changes, journal gaps and changes of generation.
- All 17 TypeScript client tests passed. The six generated TypeScript files and JSON contract bundle matched the pre-move outputs byte for byte.
- With 100 simultaneous workspaces reading 2,000 authorized rows each from 100,000 source records, all readers verified their data. In one local run, 21 cold starts exceeded the default 30-second wait and no resumed reader did. The cold-start issue remains open.

## Prior verification

- [Local page tests](../tests/query/test_query.py) cover compound indexes, nulls, ties and deletion between reads. [Workspace tests](../tests/workspace/test_workspace.py) check concurrent watches and isolation. [Recovery tests](../tests/replica/test_maintenance.py) check in-place edits and interrupted staging. See [local measurements](performance.md#local-sqlite-pages).

The [local matrix](reference.md#maintenance-checks) passed 568 tests and 68 subtests per environment on Python 3.12–3.14 and on 3.12 with minimum direct dependencies. Each run used SQLite, PostgreSQL and MySQL. The 20 opt-in benchmarks were skipped. All 17 TypeScript tests passed.

Both archives passed `twine check --strict`. The [ticket demo](getting-started.md#run-the-whole-path) from the source archive produced the expected four lines against the installed wheel.

See [0.5.1 verification](verification-0-5-1.md) for the earlier compatibility checks and measurements.

## Release automation

The [publishing workflow](../.github/workflows/publish.yml) builds one pair of distributions for GitHub and PyPI. Local checks rejected four incorrect tags, verified both archives with Twine and ran the installed demo. A live release is required to verify the PyPI trust configuration.
