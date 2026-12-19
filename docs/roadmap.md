# Projection Kit roadmap

## Stabilization baseline

- Preserve the [ten root imports](../tests/contracts/test_public_api.py), [module imports](reference.md#public-imports) and documented call patterns for publishing, subscribing and reading. Keep configuration sources and telemetry destinations application-owned.
- Keep request IDs mandatory for sync and document writes. The [configuration checks](../tests/configuration/test_configuration.py) verify that the SQLite path default stays local to storage.
- Use the [0.7.0 upgrade guide](reference.md#upgrading-to-070) for Python API changes. For versions before 0.6.0, also check [imports and stored data](reference.md#migrating-existing-imports). Reject unsupported layouts without rewriting them.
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

## Version 0.7.0

See [breaking API changes](reference.md#upgrading-to-070) before upgrading. The installed Python 3.12 wheel retained ten root imports. Across all documented classes the number of distinct public package methods fell from 117 to 95, excluding properties, special methods and third-party code. All 25 internal implementation modules now declare empty exports. The [API checks](../tests/contracts/test_public_api.py) inspect every module.

- The [revision tests](../tests/ingestion/test_inventory.py) cover the final signed 64-bit position on SQLite, PostgreSQL and MySQL. The [delivery tests](../tests/emissions/test_emissions.py) reject swapped mappings and check snapshot and delta fields on PostgreSQL.
- The wheel and source distribution passed strict Twine checks with identical LICENSE and NOTICE files. All 17 TypeScript tests passed, including comparison with the Python schema export.
- In one [local startup run](../tests/benchmarks/test_workspace_startup.py), 100 readers each verified 2,000 authorized rows from 100,000 records. Cold and resumed readiness p95 were 22.76 and 1.85 seconds. Neither cohort missed the default deadline. Earlier misses remain under investigation.

## Package organization

Version 0.6.0 removes the 21 flat forwarding modules. The installed wheel and source archive contain the same 87 package files. All 21 retired paths failed to import in a clean installation. See the [upgrade guide](reference.md#migrating-existing-imports) for changes to imports, polling, stream settings and persisted state.

The [component map](reference.md#find-the-implementation) pairs the 16 owners with their tests. The [installed-package checks](../tests/contracts/test_architecture.py) reject forwarding modules, subpackage re-exports, private imports between owners and runtime import cycles. The [API checks](../tests/contracts/test_public_api.py) verify one documented path per public name and check editor help. Operators with per-module log filters can use the [logger migration table](observability.md).

- In a local upgrade from 0.5.2, SQLite, PostgreSQL and MySQL journals retained progress and served the next edit as a delta. A pending PostgreSQL emission kept its delivery ID and a repeated document request returned its original receipt.
- [Workspace regressions](../tests/workspace/test_workspace.py) check filenames against the defining model module and verify that a failed multi-file startup releases acquired locks.
- [Replay regressions](../tests/synchronization/test_replay.py) check grant changes, journal gaps and changes of generation.
- All 17 TypeScript client tests passed. The six generated TypeScript files and JSON contract bundle matched the pre-move outputs byte for byte.
- With 100 simultaneous workspaces reading 2,000 authorized rows each from 100,000 source records, all readers verified their data. In the 0.6.0 local run, 19 cold starts exceeded the default 30-second wait and no resumed reader did. The cold-start issue remains open.

## Prior verification

- [Local page tests](../tests/query/test_query.py) cover compound indexes, nulls, ties and deletion between reads. [Workspace tests](../tests/workspace/test_workspace.py) check concurrent watches and isolation. [Recovery tests](../tests/replica/test_maintenance.py) check in-place edits and interrupted staging. See [local measurements](performance.md#local-sqlite-pages).

The [local matrix](reference.md#maintenance-checks) passed 568 tests and 68 subtests per environment on Python 3.12–3.14 and on 3.12 with minimum direct dependencies. Each run used SQLite, PostgreSQL and MySQL. The 20 opt-in benchmarks were skipped. All 17 TypeScript tests passed.

Both archives passed `twine check --strict`. The [ticket demo](getting-started.md#run-the-whole-path) from the source archive produced the expected four lines against the installed wheel.

See [0.5.1 verification](verification-0-5-1.md) for the earlier compatibility checks and measurements.

## Release automation

The [publishing workflow](../.github/workflows/publish.yml) builds one pair of distributions for GitHub and PyPI. Local checks rejected four incorrect tags, verified both archives with Twine and ran the installed demo. Verify the release artifacts and PyPI listing after publishing.
