# Projection Kit engineering standards

**The network synchronizes the application. The local database serves the application. Consumers own presentation.**

This is the shared contract for contributors and agents across the repository. A requirement describes intended behavior. Check the implementation and tests on your branch before claiming support.

## Start each task

1. Read the [roadmap](docs/roadmap.md), [component map](docs/reference.md#where-responsibilities-live) and relevant tests. Inspect the current diff and related branches or pull requests. Preserve unrelated work.
2. Identify the existing owner of the behavior. Extend it, remove superseded paths and keep product-specific mapping, credentials and UI in adapters. Require a concrete second use case for a new public abstraction.
3. Write the smallest test that demonstrates the failure or missing behavior. Keep tests in `tests/` or the existing client package. Use deterministic synchronization and bounded waits for concurrency.

## Stabilization

Keep the [consumer baseline](docs/roadmap.md#stabilization-baseline) stable through the next release. Prioritize reproducible correctness defects, compatibility regressions and documentation that blocks adoption. Use a concrete application requirement to justify a new feature and a repeatable measurement to justify an optimization. Keep speculative refactors separate from fixes.

## Onboarding and reference

- Keep the [first run](docs/getting-started.md) short. Give prerequisites, one command, visible results and separate paths for publishers, subscribers and application code. Put advanced policy, migration and failure details behind stable links.
- Keep the first working publisher and subscriber in one copyable file. Explain which endpoint and identity inputs select the replica before the first restart.
- Run the copied application outside the checkout with only its advertised extras. Pair the named HTTP host and workspace, verify a live update and check that reconnect sends the stored receipt. Exercise the two processes independently when changing their commands.
- Use generated OpenAPI for HTTP shapes and installed Python docstrings for signatures. Explain application responsibilities, lifecycle and failure recovery in the guides. Keep the [symptom index](docs/troubleshooting.md) and [glossary](docs/getting-started.md#glossary) current.

## Public API design

Declare `__all__` in every Python implementation module. Use an empty tuple for internal modules. Match consumer exports to the reference and verify wildcard imports on the installed wheel. Keep framework validators and transport callbacks private. Give factory handles a narrow type and document intentional removals without forwarding aliases. Verify LICENSE and NOTICE against both build artifacts. Preserve integer constants when exporting schemas across runtimes. Keep host-only fixtures in `tests/support` and place regression tests with the behavior they protect. Run the benchmark marker across the entire suite so timed recovery cases stay included.

- Give each workflow one obvious starting point. Publish through `open_projection`, subscribe through `ProjectionClient.subscribe`, and query the returned repository with `get`, `read` or `watch`.
- Define data contracts with Pydantic. Applications supply integrations, identity, authorization, business rules and presentation. Projection Kit owns synchronization and recovery.
- Keep the [root API](docs/reference.md#choosing-imports) small. Put advanced features in the module that owns them. Link that module from the reference and show its import in examples.
- Justify every public abstraction with a concrete consumer use case. Check existing APIs before adding an option, wrapper or export. A feature can be public without a root re-export.
- Write docstrings at the definition so named imports and editor hovers explain when to use each public symbol. Document parameters and model fields, units, meaningful defaults, return or yield values and actionable failures. Check the installed package when changing public help.
- Describe nonempty results under Returns and streamed values or context-managed resources under Yields. State whether results are local, staged or committed and what empty results mean. Document actionable exceptions under Raises, including retry safety and partial progress. Keep property help concise.
- For application callbacks, document the argument types, accepted results and refusal behavior. Verify FastAPI dependency signatures in generated OpenAPI. Keep HTTP errors separate from Python exceptions and avoid including request data in diagnostics.
- Put constructor constraints and setup failures on the class. Document callable protocols, `*args` and `**kwargs` under their actual names. Explain context entry, readiness, cleanup, cancellation and what persists after exit.
- Verify installed signatures, model field descriptions under Args and directly raised public errors in [the API checks](tests/contracts/test_public_api.py). Review exceptions propagated from validators, callbacks and storage separately. Keep HTTP status codes in the transport documentation.
- Document ordering, ownership and recovery assumptions on complex private helpers. Extend the invariant checks when a new helper owns a critical transition. Avoid comments that merely repeat the code.
- When changing exports, audit named and wildcard imports, update consumers and examples, and verify the installed wheel with strict typing. Document compatibility effects.

- Freeze and validate subscription JSON once at registration. Use the same representation for local identity and reconnects. Exercise aliases, defaults and lossy serializers through the host boundary.
- Check configuration that needs no server metadata before opening resources. Normalize transport settings at the public boundary and pass validated settings internally.
- Keep maintenance outside committed writes. Test malformed SQLite types and bytes across consecutive audit buckets. Verify durable progress, repair fallback and genuine database failure handling separately.
- Test recovery with application HTTP hooks enabled and disabled. Scope expected response errors to the originating request. Preserve lone application exceptions through managed worker teardown and retain concurrent errors.

## Application boundaries

- Keep agent frameworks and dependency injection in the consuming application. Pass the authorized typed repository to tools, services and views. Keep model clients, identity resolution, business rules, settings sources and telemetry destinations in the host.
- Register subscriptions once per authorized workspace. Distinguish the time a host is willing to wait from the stream lifetime. Test both interrupted and resumed access before changing readiness semantics.
- Verify cached and durable reads across a real SQL takeover. Wake waiting streams on detected ownership loss. Keep worker admission until cancelled work finishes and release bootstrap rows before handing off the terminal page.
- Report caller deadline misses alongside time to first readiness. Test retry spacing with one monotonic clock across polling and reconciliation.
- Measure cold installation and reuse separately. Record source size, active workspaces, visible rows per workspace, completed local reads, concurrency and storage. Check slow readers, stalled sends and idle object retention. A count of cache entries alone cannot bound memory when keys reference entire grants.
- Verify the installed SQLite state before advancing a receipt. Bound repair work per bucket and across the complete snapshot. A skipped index must never skip validation.

## Package ownership

Use the [component map](docs/reference.md#where-responsibilities-live) to find the source directory and matching tests. Trace an ordinary edit and a reconnect before changing a boundary.

- Give each behavior one implementation. Extend the existing owner when a change shares its data, dependencies and lifecycle. Split a module when a separate invariant, resource lifetime or optional dependency needs its own tests. Avoid line-count splits, generic `utils`, `helpers` or `common` modules, and folders for individual classes.
- The root publishes ten names. Give every other public name one [documented import](docs/reference.md#public-imports) at its definition. Keep subpackage initializers to a docstring. Remove superseded paths in the same change as their callers. Do not add forwarding modules, re-export lists in subpackages, dynamic aliases or compatibility options.
- Inside the package, import directly from the owning module. Keep underscore-prefixed imports within their owner. Use named internal contracts for shared operations and leave them out of the public API. Keep package initializers light. Deferred imports must obey the same direction as eager imports.
- The [architecture tests](tests/contracts/test_architecture.py) check the installed module graph, including local imports, for cycles and forbidden dependencies. A new edge needs an explanation in the change and a review of both owners. Keep core contracts, visibility, history, receipts and tree operations independent of writers, recovery coordination, databases and HTTP.
- Protect startup with the [fresh-interpreter checks](tests/contracts/test_contracts.py). Importing the base API must leave SQLite, SQL drivers, network adapters, settings providers, exporters, pollers and repair indexes unloaded. Check cold imports separately from first-use costs. Verify affected extras in isolation.
- Verify annotation resolution, workspace file keys, durable receipts and generated schemas. Document breaking changes and offline migrations. Reject unsupported formats safely without runtime upgrade branches. Keep packaged resources beside their consumer and verify the wheel built from the source distribution. Check changes to logger names and update operator guidance.
- Keep journal encoding and continuity checks together. Validate durable positions before a transaction. Compare actual typed values across JSON round trips, including nested numeric unions and aliases. Exercise strict models through HTTP in JSON mode.
- Recovery owns scoped indexes, checkpoints and the repair exchange. Publication maintains warm indexes. Missing indexes must leave the authorized snapshot path available. Keep SQLite locks and replica handles on the owning worker through teardown.
- Isolate provider callbacks so failures preserve the original response or exception. Keep comparison implementations and benchmark helpers in tests.

## Record-level synchronization

Follow the [record-level synchronization goal](docs/roadmap.md#primary-goal-for-record-level-synchronization). Treat each projection as a keyed collection. A snapshot represents one authorized view at a committed sequence. An ordinary edit must leave unrelated replica records untouched.

- Extend the existing typed observation, row, change and frame contracts. Keep source revisions, projection sequences and content fingerprints distinct. Do not introduce a parallel record hierarchy.
- Projection Kit owns replay, reconciliation and recovery selection. Adapters own source mapping and authorization. Views and agents read committed local replicas without choosing transport or recovery strategies.
- When adding fingerprints, bind them to authorized content, commit them atomically with the corresponding data and verify persisted and reconstructed roots against the canonical vectors. Preserve scoped snapshot recovery until repair passes the roadmap checks.
- Check every snapshot row before publishing progress, even after reaching an index limit. Verify stored key types, bucket assignments and Python numeric types. Test rollback and retry with damage beyond the limit.

## Replica contract

| ID | Requirement | Evidence to require when changing it |
| --- | --- | --- |
| R1 | One logical sync stream per active replica, scoped by dataset, identity, tenant and grants. Multiple streams may share a transport. | Mount two views and reconnect. Count one active subscription per scope and verify independent receipts across datasets. |
| R2 | Filtering a committed replica issues no upstream requests. | Read a filtered view offline and verify its rows. |
| R3 | Sorting, paging and local search issue no upstream requests. | Traverse stable keys and page boundaries without opening another stream. |
| R4 | Persist replica data and revision progress in SQLite atomically. In-memory mode is available for tests and explicit ephemeral use. | Interrupt a write and a chunked snapshot. Reopen the file and verify the last complete data and receipt together. |
| R5 | Backend Pydantic models define the wire contract. Generate downstream schemas and types. | Regenerate from source, check for drift and decode saved fixtures. Keep wire DTOs out of handwritten UI code. |
| R6 | Compile queries in Python against the declared field catalog. | Reject unsupported fields and operators and bind operands. |
| R7 | Deliver snapshots, live changes and replay through the same SSE contract. | Exercise ring hits, durable replay, history gaps and snapshot replacement. Resume from committed progress only. |
| R8 | Consumers with identical grants share one committed replica. | Check reads across changes and revocation. |
| R9 | Keep SQLite execution off the workspace event loop. | Check the dedicated worker, restart persistence and shutdown. |
| R10 | Explicit application data requests are limited to authentication, synchronization, mutations and missing data. | Trace outbound requests. A local miss stays local unless the caller explicitly requests missing data. Never expand authorization through a filter. |

R2 and R3 apply between the Python workspace and the upstream projection service. A consuming application can expose authenticated model reads over its own API.

## Implementation boundaries

- Keep public APIs typed, generic and documented. Use strict mypy, Pydantic boundary validation and explicit protocols. Base imports must work without FastAPI, SQLAlchemy, drivers or the telemetry SDK.
- Keep one batch planner and one journal sequence validator. Commit rows, history and durable progress before publishing. Reject contradictory revisions independent of order. A failed or ambiguous writer must be retired. Recover from durable state and retry idempotently.
- Use the existing request, response and error envelopes. HTTP and SSE share failure classification. Preserve cancellation and exception causes. Log approved fields only. Never put actor IDs, secrets, raw exception text or request bodies in metric labels.
- Keep queues bounded. Measure changes to delivery latency under the same workload. Label estimates, observations and proposed targets separately.

## Configuration and telemetry

- Projection Kit owns behavior and validated Pydantic models. The application owns sources, credentials, provider lifetimes and telemetry destinations. Keep the base install independent of Pydantic Settings and exporter SDKs.
- Share defaults across constructors, group related policy in frozen models and reuse those models in optional settings integrations. Keep application-specific field names, credential lookups and source order in host code. Never load settings on import, require a file, replace a global provider or add a parallel source resolver.
- Update the [configuration inventory](docs/configuration.md) and runnable example when defaults or ownership change. State units, precedence, startup behavior, bounds and whether changes require reopening. Keep protocol limits distinct from deployment controls.
- Exercise constructor, environment, explicit dotenv, secret files and custom credential sources. Verify typed nested overrides, missing or invalid values, credential rotation and redaction. Check the installed wheel with and without optional dependencies.
- Validate finite timeouts and retry bounds together. Test reset, capping, cancellation, terminal failure and host HTTP timeout preservation. Check the active host telemetry in each new task and worker, including cleanup. Verify isolation after exit.

## Logging and audit

- Applications own logging. Use standard module loggers under `projection_kit`. Leave root and server settings alone. Do not add logger parameters throughout the API or attach output handlers on import. A standard NullHandler is appropriate for a library.
- Keep `configure_logging` optional and idempotent. Preserve host handlers, levels, filters, formatters and lifecycle. Configure JSON and context enrichment only on the kit's own destination.
- Keep operational diagnostics separate from restricted audit events. Support a synchronous audit sink and explicit opt-out. Skip event construction, query inspection and serialization when auditing is disabled. Keep request context, authorization, timing and counters working independently.
- Use metrics for throughput, latency and routine high-frequency activity. Reserve INFO for lifecycle transitions and enabled audits, DEBUG for detailed diagnostics. Avoid per-record and heartbeat logs. Bound repetitive failure reports and their memory use. Never sample audit callbacks or metric increments to reduce log volume.
- Include stable event names and safe error codes. Exclude credentials, raw inputs, record values, exception messages and tracebacks. Restrict actor and tenant IDs to the audit path. A broken handler or audit callback must leave commits, retries and original exceptions intact.
- Test host routing, idempotence, redaction, disabled work, suppression and sink failures. Document configuration and compatibility changes in [observability](docs/observability.md).

## Test ownership

Mirror the owner under `tests/` and put cross-package cases with the behavior they protect. Keep shared fixtures in `tests/support/`. Use pytest and the [registered test groups](docs/reference.md#test-groups). Mark new tests as exactly one of `unit`, `integration` or `live`. Add `database` for disposable database servers. Keep live I/O inside opted-in tests or fixtures. Never contact external services at collection time.

## Maintain code and guide contracts

- Before moving imports, check the [public imports](docs/reference.md#public-imports), examples and known consumers. Update callers, migration notes and [installed API checks](tests/contracts/test_public_api.py) together. Verify that a clean wheel omits retired paths.
- Document complex internal operations at their definitions. State what must remain true across awaits, which data can be shared, and what happens on partial failure or exhausted budgets.
- Review module boundaries by following callers. Keep a separate module for a distinct owner, optional dependency or shared algorithm. Reuse existing encoders, validators and recovery paths. Give each limit one owner and keep independent budgets separate even when their values match.
- Label diagrams with reader actions and outcomes. Move superseded measurements and their reproduction details to [historical benchmarks](docs/historical-benchmarks.md). Link to current results from active guides.
- Exercise new Python and JSON examples in [guide tests](tests/documentation/test_guides.py) against the installed wheel. Supply local host fixtures and assert visible outcomes. Identify any external setup or performance run that needs separate verification.

## Finish each task

Run `python scripts/check.py` and the applicable [maintenance checks](docs/reference.md#maintenance-checks). Storage, transaction and failover changes require disposable database coverage. Report missing infrastructure and skipped cases explicitly. Test Python model reads through the host boundary. Do not ship an application frontend or a second replica implementation.

Review the diff for duplicate implementations and unintended API or dependency changes. Update the roadmap with test evidence for completed work and leave unverified items open. Report changes, test results and remaining risks. Keep release, deployment and hosted CI separate from local checks.
