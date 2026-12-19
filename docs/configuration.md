# Application configuration

Projection Kit owns validated behavior. The application chooses configuration sources, credentials, deployment lifetimes and telemetry destinations.

For one embedded writer, omit settings for temporary SQLite or use `Settings(backend=SQLite(path="tickets.db"))` to keep the journal. For a workspace, supply a directory and identity to [ProjectionClient](workspace.md#subscribe-from-a-workspace). Keep database settings on the publisher.

[Defaults](#runtime-defaults-and-ownership) · [Settings precedence](#precedence-from-highest-to-lowest) · [Several datasets](#configure-multiple-datasets) · [Credentials](#custom-credentials) · [Telemetry](#telemetry-lifetime)

## Runtime defaults and ownership

| Owner | Defaults and controls |
| --- | --- |
| Writer Settings | Recent capacity 1,024 changes, journal retention 20,000 changes, snapshot chunks 100 rows. Direct engines and journals share these defaults. |
| SQLite and Server | SQLite path `:memory:`. Server requires a partition and URL, supports an optional CA file and permits 8 concurrent snapshot builds by default. Set `Server.snapshot_bytes` to bound each temporary file in bytes (default 256 MiB). See [storage limits](operations.md#configure-storage). |
| open_projection | No source by default. Both wait and initialize default to false. Waiting retries ownership every 250 ms. Set an application startup deadline if needed. SQLite creates new stores. See [existing schemas](operations.md#upgrade-existing-storage) before upgrading. |
| PollSettings | `interval` 1 s between requests, `scan_interval` and `reconcile_seconds` unset, overlap 5,000 ms and checkpoint 60,000 ms. Initial managed scan must succeed. Later connection, timeout and transient source errors back off from 1 s to 60 s, doubling until success. Other failures propagate. |
| Specialized adapters | SnapshotPoller interval 60 s. WindowPoller uses PollSettings with a default sweep every 86,400 s. Set `checkpoint_ms=0` to persist every page. Continuations and phase transitions always save immediately. ChangeFeed interval 1 s, 100 records per batch, up to 1,000 batches per scan. Pass adapter-specific options to their constructors. |
| Custom polling | Pass a retry callback to the managed writer or use `run_polling(job.scan, retry_delay=...)` or `WindowPoller.run(retry_delay=...)` for standalone scans. The application owns network timeouts and provider-specific retry headers. |
| HTTP host | Supply identity, authorization and at least 32 signing bytes. Audit defaults to the kit audit logger and can be disabled with None. Payload sharing defaults off. Multiplex grants use the heartbeat budget. The host bounds single-channel authorization. |
| StreamSettings | Server heartbeat 15 s, maximum 300 s. A blocked server write has its own `send_timeout` of 30 s per send. Workspace idle read 330 s, strictly longer than heartbeat. Repair POST budget 5 s within which HTTPX timeouts still apply. Stream connect, pool and write timeouts come from HTTPX. |
| Reconnection | Workspace and retry-enabled multiplex channels start at 0.25 s, double to 15 s and reset on successful progress. Terminal denials retire affected channels. Embedded `watch` accepts a positive finite heartbeat. |
| Workspace | Application supplies URL, identity, directory, dedicated HTTP client and subscriptions. Readiness timeout 30 s per call. Timeout leaves the stream running. Close retains replicas unless clear is requested. |
| Local views and documents | View offset 0, optional exclusive page position, limit 100 (maximum 10,000), expressions up to 128 nodes and membership up to 256 values. Managed final snapshot installs and local repository reads requesting over 1,000 rows share four worker slots per process. Smaller reads, intermediate chunks and live deltas bypass this limit. Final installs wait before opening the SQLite transaction. Closing a workspace withdraws a queued install and joins any install already in progress. Cancelling a queued request frees its workspace worker. An admitted query retains its slot until it finishes. Each client still serializes its own SQLite work. Up to 500 mutations per request. Receipt retention is unlimited unless configured. Explicit cleanup batches default to 500. |

### Set HTTP timing

Import `StreamSettings` from `projection_kit.configuration.timing`. In 0.6.0, pass `timing=StreamSettings(heartbeat=10)` to `create_app` or `create_multiplex_app` from `projection_kit.transport.api`. The HTTP factories no longer accept a separate `heartbeat` argument. Omit `timing` for defaults. Explicit `None` and dictionaries raise `TypeError`. On the workspace, keep `read_timeout` longer than the publisher heartbeat.

### Reuse one polling policy

Import `PollSettings` from `projection_kit.configuration.writer`. Create a policy such as `policy = PollSettings(interval=0.5, overlap_ms=5000, checkpoint_ms=60000)`.

- For a managed writer, pass `Settings(backend=backend, polling=policy)` to `open_projection`.
- For a standalone incremental job, use `Poller(writer, source, settings=policy)`.
- For [resumable windows](ingestion.md#resume-a-paged-window), use `WindowPoller(source, progress, settings=policy)`. Only this poller accepts a policy with `reconcile_seconds`. An incremental writer rejects it before opening storage.

In 0.6.0, move individual `Poller` and `WindowPoller` pacing arguments into `PollSettings`. Convert window overlap and checkpoint durations from seconds to milliseconds. Request and scan intervals remain in seconds.

Pass application code separately with `open_projection(Item, settings, source=source, retry_delay=delay)` or `job.running(retry_delay=delay)`. Startup must finish a successful scan before serving. A startup error propagates immediately. After startup, the callback replaces the default retry decision for each failed scan. It receives the exception and a one-based attempt number that resets after success. Return a finite positive delay in seconds, or `None` to propagate the error. Supplying a callback without a source raises `ValueError`. See the [retry and settings tests](../tests/configuration/test_configuration.py).

Direct constructors enforce the same units as the writer settings. Counts such as retention, snapshot limits and batch sizes require positive integers. Overlap and checkpoint windows accept zero and require whole units. Poll intervals and retry delays allow positive fractional seconds. Boolean flags are invalid for these arguments. For example, use `overlap_ms=0` to turn off overlap and return `None` from a custom retry callback to stop polling.

When the body of `async with open_projection(...)` raises, a lone application exception reaches the caller unchanged with or without a source. The same applies to `Poller.running()` and `ProjectionRegistry.running()`. A worker failure during shutdown can produce an `ExceptionGroup` containing both errors. Registry jobs record their own terminal failures in `failures`.

## Choose a source for a single writer

- For embedded use, pass `Settings(backend=SQLite())` or omit settings for temporary SQLite. Direct models validate strict Python values and never read the environment.
- For an existing JSON configuration, call `Settings.model_validate_json(...)` as in [operations](operations.md). The example's `PROJECTION_CONFIG` variable is an application convention. Individual environment overrides do not merge into this call.
- For Pydantic Settings, install `projection-kit[settings]`. Construct `EnvironmentSettings` in application startup. It inherits the writer fields from `Settings` and uses Pydantic's standard sources. Importing either module never reads a settings file or resolves credentials.

From the repository, try the [runnable example](../examples/configuration.py) in a disposable environment. It writes one example record. Use an empty SQLite database.

```sh
PROJECTION_BACKEND__KIND=sqlite PROJECTION_CAPACITY=4096 \
PROJECTION_POLLING__INTERVAL=0.5 PROJECTION_STREAM__HEARTBEAT=10 \
uv run --extra settings python -m examples.configuration
```

The example's `ServiceSettings` adds a `stream` field for hosts that also serve HTTP. Pass `timing=settings.stream` to the app factory and workspace client where appropriate. Each process resolves its own settings. Never send writer credentials to a workspace.

### Precedence from highest to lowest

1. Explicit constructor values.
2. Process environment. Nested values such as `PROJECTION_POLLING__INTERVAL` override the corresponding member of `PROJECTION_POLLING` JSON.
3. Dotenv files explicitly selected with `_env_file` or host model configuration. Later files override earlier files. Use `--env-file path` in the example. Unrelated prefixes are ignored. Reserve the chosen namespace for model fields in shared files.
4. Secret files in an explicitly selected `_secrets_dir`. A file named `PROJECTION_BACKEND` can contain the complete backend JSON object.
5. Field defaults. The backend remains required when constructing either writer model.

Use `_env_prefix="TICKETS_"` to isolate one writer from another. To use an existing host settings class, embed the plain models. Keep strict mode on the outer model so Pydantic Settings converts nested numeric environment strings before strict validation.

```python
from pydantic_settings import BaseSettings, SettingsConfigDict
from projection_kit import Settings
from projection_kit.configuration.timing import StreamSettings


class AppSettings(BaseSettings):
    model_config = SettingsConfigDict(strict=True, env_nested_delimiter="__")
    tickets: Settings
    stream: StreamSettings = StreamSettings()


# At startup with TICKETS__BACKEND__KIND=sqlite and TICKETS__CAPACITY=2048
app_settings = AppSettings()
```

### Custom credentials

The example's `MountedSettings` uses [Pydantic's source ordering](https://docs.pydantic.dev/latest/concepts/pydantic_settings/#customise-settings-sources). With `--mounted-url`, it reads a URL from `/run/secrets/writer-url` and contributes only `backend.url`. Supply `PROJECTION_BACKEND__KIND=postgresql` and `PROJECTION_BACKEND__PARTITION=demo` independently. Install the matching database extra and provision the schema first. Explicit constructor arguments win, followed by the credential source, then the remaining sources above. The mounted lookup is required whenever selected, even if another source has a URL. A lookup error aborts startup.

Replace the example's `database_url()` with your application's synchronous secret client. For an async credential broker, await it before construction and supply a typed `Server` directly. Use a trusted endpoint and matching driver. Keep URLs in `SecretStr` and avoid logging source mappings, raw validation errors or connection exceptions. Resolve new settings and reopen the writer when credentials rotate. The kit never polls a secret store. Use HTTPX authentication or request hooks for workspace renewal and keep the workspace identity stable.

## Configure multiple datasets

`DatasetPlan` copies and freezes the validated dataset mapping. To change it, edit a copy from `plan.model_dump()` and pass it to `DatasetPlan.model_validate` before startup. This checks names and the enabled channel limit again.

Polling overlap, checkpoint and reconciliation durations must fit a Python `timedelta`. For HTTP and workspace timing, pass a `StreamSettings` instance or omit the argument. Convert external dictionaries with `StreamSettings.model_validate` first.

For application-owned values, import `DatasetPlan` and `DatasetSettings` from `projection_kit.configuration.plans`. Pass `DatasetPlan(projections={"tickets": DatasetSettings()})` to `ProjectionClient(plan=...)` alongside the usual connection arguments. This reads no files or environment variables.

For environment overrides and YAML, install `projection-kit[settings]` and save this as `projections.yaml`. Both paths use the same validation. Supply at least one lowercase dataset name. An empty entry uses defaults.

```yaml
projections:
  tickets: {}
  users:
    polling: {scan_interval: 900}
    indexes: [employee_number]
```

```python
from projection_kit.configuration.environment import ProjectionPlan

plan = ProjectionPlan.load("projections.yaml")
users = plan.active["users"].writer(directory_backend)
```

The host supplies a private `SQLite` or `Server` backend per writer. Pass the resulting settings to `open_projection(StaffMember, users, source=directory_adapter)`. The host still supplies its Pydantic models, adapter and authorization. For optional datasets iterate over `plan.active.items()` or check membership before opening resources.

In the workspace, load the same nonsecret file and pass `plan=plan` to [ProjectionClient](workspace.md). Call `client.subscribe("users", StaffMember, DirectoryQuery())` once. The client takes its indexes from the plan. Registration checks serialized paths against the local model. The host catalog supplies the allowed scalar type for mixed values such as `dict[str, str | int]`. The workspace checks that type and the requested indexes before publishing readiness. A plan never grants access or subscribes on its own.

| Setting | Meaning |
| --- | --- |
| `enabled: false` | Skip this dataset in the active list and reject subscriptions to it |
| `polling.interval` | Minimum seconds between source request starts, including continuation pages, inventory sweeps and point verification, default 1 |
| `polling.scan_interval` | Minimum seconds between successful scan starts, default no extra delay. A 900-second schedule still fetches consecutive pages at the request interval. After restart the first resumed page anchors the next scheduled scan |
| `polling.overlap_ms`, `polling.checkpoint_ms` | Reread recent changes and control checkpoint frequency |
| `polling.reconcile_seconds` | Membership sweep delay for WindowPoller only |
| `capacity`, `retention`, `chunk_size` | In-memory history, journal history and snapshot chunk size in records |
| `snapshot_limit` | Cap concurrent SQL snapshot builds for one dataset. The lower of this value and the host’s `Server.snapshot_limit` applies. Omit for SQLite |
| `indexes` | Distinct paths or [compound index definitions](workspace.md#index-frequently-queried-fields) such as `[{fields: [status, updated_at], direction: desc}]` |

For several writers on one database, [budget connections](operations.md#configure-storage) across all processes. Each SQL writer needs up to its effective `snapshot_limit + 2` connections. Two writers capped at one snapshot each need up to six connections combined, plus any separate source or application sessions. The cap queues snapshot work while clients connect concurrently. It leaves the host's backend unchanged.

Set `PROJECTIONS__USERS__POLLING__SCAN_INTERVAL=300` to override one value at startup. Use `ProjectionPlan.load(path, prefix="TEST__")` for a namespace or `ProjectionPlan()` for environment-only deployments using `PROJECTIONS` JSON and nested overrides. Restart affected processes after changes. Keep credentials in the host and use identical enabled names and indexes on both sides.

## Internal limits

Keep resource and protocol bounds consistent across peers. The [recovery limits](../src/projection_kit/recovery/limits.py) have no environment overrides.

- Sync defaults to live delivery with catalog and channel retries off. Multiplex accepts 32 subscriptions. Each pump waits for acknowledgement, with queue space for one item and a completion marker per source.
- Repair waits 20 s for an answer. Allow network and processing headroom when setting the client repair budget. Pending limits are 4 and 128 for indexed repair. Recovery bounds include 100,000 indexed rows and 4 MiB of patch data. Proof rows, patch rows, source rows and history each have independent limits of 4,096. Oversized repairs fall back to snapshots.
- Index storage budget is 64 MiB with two warm views. Durable metadata tracks up to 128 views. Branch caching allows 8 MiB. SQL key lookups group 500 keys. [Local maintenance](merkle.md) processes up to 16,384 rows per offer in batches of 4,096. Signed deltas and idle heartbeats share a limit of one bucket audit per minute.
- Diagnostic repetition suppression uses a 60 s window and at most 128 keys. See [observability](observability.md) for measurement units, bucket boundaries and alert queries.

## Telemetry lifetime

Pass the application's meter and tracer providers to `Telemetry` as in [publish](../examples/configuration.py). Enter `with signals.activate()` before starting writers, registries and workspace clients. Keep the scope active through shutdown. Pass `signals=signals` to the HTTP factory for requests that start outside that scope. Setting HTTP signals alone cannot change an already running poller.

Child tasks capture their creation context. SQLite workspace calls copy the caller context on every submission. The host owns exporter configuration, sampling, flushing, shutdown and logging handlers. The optional `reporting()` helper reads OpenTelemetry exporter settings only when entered and manages private providers. It never replaces process providers.
