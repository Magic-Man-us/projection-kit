# From a committed document to a workspace query

The [loopback test](../tests/workspace/test_workspace.py) runs this path against SQLite, PostgreSQL and MySQL. It exercises a write through FastAPI, two subscriptions, a revoked grant, a deletion and a workspace restart.

```mermaid
flowchart TD
    A["Authorized write request"] --> C["Save the document"]
    B["Python producer"] --> C
    C --> D[("Source documents and receipts")]
    D --> E["Read committed changes"]
    E --> F["Transform into public rows"]
    F --> G[("Save public rows and recent changes")]
    G --> H["Stream allowed changes"]
    H --> I["Update the local copy"]
    I --> J[("Workspace SQLite files")]
    J --> K["Read from the workspace"]
```

## Choose only the pieces you need

[Choose installation extras](reference.md#choosing-an-installation) for each process.

- Already have complete public records? Send observations directly with `await engine.commit(batch)`.
- Own the source table? Use the [database adapter](ingestion.md).
- Need a separate source model or multiple writers? Use the [document repository](#write-a-batch).

## Subscribe from a workspace

Start with the [single-file application](../examples/demo.py). Register once per authorized workspace, enter the client, wait for readiness and pass the repository to your application. For a complete local host and client, follow the [five-minute guide](getting-started.md).

Both ends share a selection contract and the **public** model. Only the host needs the private source model.

```python
from projection_kit.contracts.models import Contract


class Selection(Contract):
    team: str


class Badge(Contract):
    status: str
```

Before running `show_failures()` in your application, supply these two inputs.

- Set `PROJECTION_SYNC_URL` to the full URL of the publisher’s multiplexed POST endpoint, including `/v1/sync`. Use it even for one channel.
- Define `application_auth` in this module or import it from your host. It can be an `httpx.Auth` instance or a function that accepts an `httpx.Request` and returns the authenticated request. The host handles credential renewal.

Use the authenticated reader’s identity in place of the sample values. Register subscriptions before entering the context. Open one client in the host application for this identity. Keep it open across individual tasks and agent sessions. Share the repositories in the same process. If agents run in separate processes, route their reads through the host API.

```python
import os
from pathlib import Path
import httpx
from projection_kit.query.models import Predicate, View
from projection_kit.workspace.client import ProjectionClient
from projection_kit.workspace.subscriptions import WorkspaceIdentity


def make_http() -> httpx.AsyncClient:
    return httpx.AsyncClient(auth=application_auth, trust_env=False)


async def show_failures() -> None:
    client = ProjectionClient(
        os.environ["PROJECTION_SYNC_URL"],  # https://host/v1/sync
        identity=WorkspaceIdentity(
            environment="prod",
            tenant="tenant-a",
            principal="reader-42",
            policy_version="3",
            schema_version="badge-v1",
        ),
        directory=Path.home() / ".workspace-replicas",
        http_factory=make_http,
    )
    builds = client.subscribe("builds", Badge, Selection(team="ci"), indexes=("status",))
    async with client:
        await client.wait_until_ready()
        page = await builds.read(
            View(
                filter=Predicate(field="status", op="eq", value="failed"),
                sort="status",
                limit=50,
            )
        )
        for row in page:
            print(row.key, row.value.status)
        selected = await builds.get("42")
        if selected is not None:
            print(selected.value.status)
```

### Read local data

In this example, `Selection(team="ci")` requests the team’s records from the publisher. The local `View` shows only failed builds. Changing the filter to passed builds reuses the same SQLite file and connection. A local filter cannot expand the server grant.

| Operation | Result |
| --- | --- |
| `await builds.get("42")` | A typed `Row[Badge]` or `None`, independent of the list filter. |
| `await builds.read(view)` | One page of rows from a single committed state. |
| `await builds.explain(view)` | SQLite's query plan without result rows or filter values. |
| [`builds.watch(view)`](#watch-a-local-query) | An async iterator of local query results. |

At startup, stored data stays hidden until the server confirms access. During a later outage, confirmed rows remain readable with status `offline`. The workspace cannot learn about permission changes while disconnected. Pass `require_ready=True` to `get` or `read` to reject offline data. Both raise `projection_kit.contracts.errors.WorkspaceUnavailable` if the subscription is unavailable, interrupted or replaced during the read. An empty result is still a successful read.

**Filters and ordering.** Use `Group(op="and", terms=(...))` or `Group(op="or", terms=(...))` to nest predicates. The catalog permits scalar fields and operators. Comparisons require the stored JSON type to match the catalog. For example, a numeric filter for `1` excludes `true` and `"1"`. Text `contains` is case-sensitive and literal. Missing and null fields match `is_null`. Without a sort field, `View(direction="desc")` returns keys in descending order. Field sort ties always use ascending keys. The page limit is 1–10,000. Expressions allow 128 nodes and `in` accepts up to 256 values.

**Next page.** For a “load more” button, keep the current `view`. When `page` is nonempty, set `view = view.following(page[-1])` and call `page = await builds.read(view)`. Stop on an empty page. For a jump to an arbitrary page, use `offset` instead.

The position holds the last row's serialized sort value and key. It survives deletion of that row. Nulls come first for ascending sorts and last for descending sorts. Each page reads current data, so an edit can move a record across the boundary. Restart from the first page when changing filters or order. Keep positions private to the view and user. They contain data and have no role in synchronization or authorization.

### Connection and storage

One background task manages the authenticated stream. One worker thread serializes SQLite work. Each dataset has its own file and signed receipt. There is no transaction spanning files. The owner lock prevents two clients from writing the same file. Use a [private persistent directory](#keep-a-stable-replica-across-restarts). Never include credentials in the identity, URL or query. SQLite files have no application-level encryption.

Use HTTPS outside loopback. Bind the client to one principal for its lifetime. Return a dedicated HTTPX client from the factory and allow two concurrent connections so repair can reply while SSE stays open. Redirects are disabled for both requests.

- **Timeouts.** Pass [StreamSettings](configuration.md#runtime-defaults-and-ownership) as `timing` to tune reconnects and timeouts. By default the stream uses the host’s connect, pool and write timeouts and a 330-second read timeout for heartbeats up to 300 seconds apart. A repair reply uses the host’s timeouts within a five-second total budget.
- **Retries.** If a request hook raises `httpx.HTTPStatusError` for HTTP 429 or 5xx, the workspace retries with the same backoff as sync. An HTTP 409 on the repair reply means the server rejected that answer. The workspace keeps reading the original stream for a replacement snapshot, even when a response hook raises. Other non-retryable callback HTTP errors stop the session. HTTPX response hooks that call `raise_for_status()` should first read error bodies to preserve channel names and cursor details.
- **Access changes.** Shutdown waits for denial cleanup to finish. A named denial retires the affected channel. A connection-wide or unreadable denial clears all active replicas.

### Startup, logout and shutdown

`wait_until_ready(seconds=30)` waits for all channels. Use a finite nonnegative value. Zero checks the current state without waiting. Failed or denied channels raise `ProjectionError`. Each repository exposes `status`, `sequence`, `catalog` and `wait_for_change()`. Check the condition again after waking. Waiting on a terminal handle raises `WorkspaceUnavailable`. Bound application waits with `asyncio.timeout`. If startup fails, the original exception propagates and registered handles close.

The host owns the asynchronous client context. Register subscriptions before entry, wait inside the context, and share the returned `LocalRepository[T]` with views, request handlers or agent tools for that identity. Give each identity its own workspace. On logout, call `await client.close(clear=True)` inside the active context. Ordinary shutdown keeps the committed files for replay. Concurrent callers wait for the same shutdown. Logout can request clearing until replica cleanup begins. If that opportunity has passed without clearing, `close(clear=True)` raises `ProjectionError`. A caller waiting for shutdown receives cancellation only after cleanup finishes, even when cancelled repeatedly. A cleanup failure still reaches the caller.

Cleanup attempts every affected database. If SQLite cannot clear a file, shutdown raises `StorageError` and the failed file can retain its rows and receipt. Cleanup covers registered replicas only and does not securely erase disk remnants.

Closing during startup cancels entry and joins cleanup before returning. If shutdown wins before the workspace acquires its files, a requested clear raises `ProjectionError`. For logout from an HTTPX request or response hook on the stream, `await client.close(clear=True)` starts shutdown and raises `asyncio.CancelledError` to unwind that request. Let cancellation propagate. The host joins cleanup on context exit and receives any storage error. Use the owning application task for logout when it needs confirmation before continuing.

Starting shutdown immediately marks subscriptions closed and interrupts watches and pending reads, even while HTTP cleanup is still running. Bulk reads waiting for a shared slot exit with `WorkspaceUnavailable` without starting SQLite work. Shutdown waits for running workers to finish before closing the files. Await `close()` to confirm cleanup has finished. If the background stream is cancelled independently, even before its first turn, its remaining subscriptions fail and wake waiting readers. Open a new client to resume after this terminal failure.

A slow first sync can exceed the caller's deadline. Catch `TimeoutError` **inside** the context if the application can show a pending state. Inspect each handle's `status` and wait again on the same client. Recreating it discards incomplete staging and repeats work. Use `require_ready=True` for operations that must reject offline data. The host can use its existing dependency injection mechanism. Projection Kit requires no agent framework.

The host validates HTTP bodies in Pydantic JSON mode, so strict dates, UUIDs, tuples and frozen sets can use their JSON representations. Validators that branch on `ValidationInfo.mode` see `json`. The workspace opens and closes its SQLite locks and replicas on the same worker thread.

Return a dedicated HTTPX client from `http_factory`. The workspace uses it for both sync and repair. The [hosted service](#configure-the-hosted-service) verifies the principal on each request and rechecks live access in the read callback.

### Register queries once

Use the same Pydantic query contract on the client and server. Registration freezes the JSON that identifies the local replica and sends that same selection on every reconnect. Changes to the original model after registration have no effect. Keep validators deterministic and idempotent. The kit validates a fresh JSON copy at registration and the server validates incoming requests.

Field names are preferred when the query round-trips. For example, a field declared with `Field(alias="teamId")` can require `teamId` on input. If field names lose information, the kit tries serialization aliases. A changed wire key selects a different workspace file and may require a fresh snapshot. If neither encoding preserves the query, registration raises `ValueError` before connecting. Excluded fields and input-only aliases can cause this error. Duplicate index paths also fail at registration. The server catalog determines which fields are available for indexing after connection.

### Keep a stable replica across restarts

Reuse the same private directory and exact sync URL. The client chooses a file from the URL, identity, channel name, model module and qualified name, and frozen query. Switching from `localhost` to `127.0.0.1`, changing the port or path, or moving a model can trigger a fresh snapshot. Keep models in a stable importable module across processes. A local `View` change leaves the file selection alone.

**Upgrading to 0.6.0.** The filename uses the payload class’s actual `__module__` and `__qualname__`. Moving a payload class, including a built-in Projection Kit model, selects a new file and starts a fresh sync. Changing only the imports in your application leaves the key unchanged if the payload class still lives in the same place. The client leaves old files and receipts untouched. For incompatible SQLite layouts, follow the [storage upgrade procedure](operations.md#upgrade-existing-storage).

Keep the same string or structured identity to reuse the file. Credentials can rotate independently. Switching identity formats creates a separate file. The workspace sorts serialized set and frozenset members when deriving the filename. Ordered lists and tuples retain their order. Custom serializers must produce deterministic JSON.

Register up to 32 distinct channel names per client before entry. The host and workspace accept Python identifiers up to 64 characters. For example, use `build_events` for a two-word name. Invalid names fail in `subscribe` before the client opens files. Share the returned handle when two consumers need the same dataset. Change filters at runtime with `read` or `watch`. For a different channel set, close the client and register the desired set on a new one using the same directory and identity. This releases file locks before reopening and lets unchanged selections offer their committed receipts.

### What happens on reconnect

Reconnects reuse the frozen query without rerunning client validators. A stale receipt triggers a new snapshot for its dataset. Interrupted chunks never advance progress. The server validates each new request.

During a chunked snapshot the replica tracks how many rows it received across all chunks. The final SQLite transaction checks the number copied into the new view before saving its receipt. A missing staged row raises `ReplayError` and preserves the previous view and receipt. This detects local staging loss. Only the publisher can establish whether its source inventory was complete.

The client retains the Pydantic validators for the active subscriptions. Each attempt still gets a fresh request ID, reads committed receipts, discards unfinished chunks and runs the application's HTTP hooks. Retiring a subscription rebuilds the validators for the remaining channels.

A matching catalog keeps its existing SQLite indexes. On first use or a catalog change, the client validates the model and requested indexes before serving any channel, then reconciles indexes after the first complete commit for that channel. A new client checks indexes again so an updated `indexes` argument takes effect on the same replica.

### When a subscription model disagrees with the server

The workspace checks the catalog before applying frames. A row may still fail validation if your local model requires an extra field. When the frame structure and routing are valid, the workspace marks that subscription as failed and reconnects healthy subscriptions from their committed receipts. The rejected row never reaches SQLite. An active watch can end during reconnection. Check the individual repository status before restarting it. Client-wide `wait_until_ready()` requires every subscription to succeed.

### Watch a local query

After the workspace is ready, a background agent can follow a filtered page using the existing subscription.

```python
from projection_kit.contracts.errors import WorkspaceUnavailable
from projection_kit.workspace.client import LocalRepository


async def watch_failures(builds: LocalRepository[Badge]) -> None:
    view = View(filter=Predicate(field="status", op="eq", value="failed"))
    try:
        async for rows in builds.watch(view):
            print([row.key for row in rows])
    except WorkspaceUnavailable:
        # Recheck access before starting another watch.
        return
```

The first read returns the current page, even when empty. Later reads use the same local SQLite handle. Overlapping watches of the same view with a limit of at most 1,000 can share a SQL query. Each receives independent models. Larger pages use the existing bulk reader. A slow consumer gets the latest committed state when it resumes and can skip intermediate versions. Edits outside the filter can produce an unchanged page. An interruption ends the watch with `WorkspaceUnavailable`, even if the channel recovered at the same sequence while the consumer was busy. The workspace client continues to own reconnection.

### Choose queryable fields

The host can derive a catalog from its public Pydantic model. Select paths explicitly. Adding a model field never makes it queryable automatically.

```python
from projection_kit.contracts.catalog import Catalog, LocalIndex


class Owner(Contract):
    name: str


class BuildSummary(Contract):
    owner: Owner | None
    custom: dict[str, int]
    active: bool


catalog = Catalog.from_model(BuildSummary, include={"owner.name", "custom.score", "active"})
view = View(filter=Predicate(field="custom.score", op="gte", value=80), sort="owner.name")
```

Check the [numeric storage limits](ingestion.md#supported-numeric-ranges) before choosing numeric indexes or writing large identifiers.

Use serialized names. Catalogs and workspace identity hashes follow the names in each model’s round-trip JSON dump. Projection Kit 0.6.0 requires Pydantic 2.12 or later in the 2.x series. Each nested model controls its own `serialize_by_alias` setting. For example, a child that emits `points` for its `score` field is queried as `details.points`. Each dot separates identifier segments such as `owner.name`. Array offsets and arbitrary JSON paths are unsupported. A typed dictionary provides the value type but cannot guarantee that a key exists in a particular record. Missing values match `is_null`. Strings support literal substring search, numbers support ranges, and all three scalar kinds support equality, inequality, membership and null checks.

Use explicit `FilterField` entries for custom labels, narrower operator lists or a specific scalar kind in mixed JSON. Channel registration validates the catalog before serving requests. A misspelled model field, incompatible type or read-only computed property fails at startup. A catalog limits local query capabilities. Authorization and projection still determine what data reaches disk.

Nested Pydantic dataclasses use their own serialization settings. Standard dataclasses without a configuration inherit the enclosing settings. Check `row.model_dump(mode="json", round_trip=True)` for the field names to use in filters and indexes. Pydantic stores `Json[T]` as text in that dump, so a field declared as `blob: Json[dict[str, int]]` supports string comparisons on `blob`. The path `blob.rank` is unavailable. Use a nested model or a typed dictionary directly when you need to query individual values.

For a model with `custom: dict[str, Any]`, the host must declare the type of each selected entry. The same declaration works for `dict[str, JsonValue]`. This example accepts numeric ranks and excludes boolean, text and array values from numeric comparisons. Missing and null ranks match `is_null`.

```python
from typing import Any

from pydantic import BaseModel
from projection_kit.contracts.catalog import Catalog, FilterField
from projection_kit.query.models import Predicate, View


class Ticket(BaseModel):
    custom: dict[str, Any]


catalog = Catalog(
    fields=(
        FilterField(key="custom.rank", label="Rank", kind="number", operators=("gte", "is_null")),
    )
)
catalog.validate_model(Ticket)
ranked = View(filter=Predicate(field="custom.rank", op="gte", value=1))
```

Pass a set even for one field, for example `include={"status"}`. An empty set exposes no fields. Use a typed nested model for deeper paths. `Catalog.from_model` can infer a scalar kind only if the schema supplies it. When using input aliases, make sure the model accepts its own round-trip JSON. For instance, `ConfigDict(populate_by_name=True)` permits reading a field by its Python name as well as its alias.

### Index frequently queried fields

Use `indexes=("status",)` for one field. Two strings request two separate indexes. For a query that filters by one field and sorts by another, request one compound index. For example, show active builds with the highest scores first using the `BuildSummary` catalog above.

```python
score_index = LocalIndex(fields=("active", "custom.score"), direction="desc")
leaderboard = View(
    filter=Predicate(field="active", op="eq", value=True),
    sort="custom.score",
    direction="desc",
    limit=50,
)
```

Pass `indexes=(score_index,)` to `client.subscribe` for that dataset, or set it in the [dataset plan](configuration.md). Put equality fields first and the sort field last. Direction applies only to the last field. The kit appends the ascending key for ties. For a standalone replica, call `projection_kit.query.sqlite.configure_indexes(replica, catalog, (score_index,))` on its owning thread.

Check `await builds.explain(leaderboard)` on the matching repository. Look for an index search and check for temporary sorts. Continuing from a position can sort a bounded merge of up to three page-sized ranges. An unindexed view can still scan the table. SQLite chooses the plan, and extra indexes cost disk space and write time. [Measure the actual view](performance.md#local-sqlite-pages) before adding more.

Registration rejects a bare string, duplicate definitions and invalid model paths. If the host catalog omits a requested field, the affected subscription fails, healthy subscriptions reconnect and `wait_until_ready()` reports the configuration error. The worker reconciles managed indexes before readiness. Changing indexes reuses the file and receipt. The empty tuple removes managed indexes. Reserve names starting with `pk_field_` for the kit.

## Configure the hosted service

This example uses separate source and projection storage. Supply the source engine, projection settings, signing key and both authorization callbacks from the application. Use one trusted partition per tenant. Keep read and write grants independent. A writer must be authorized for **every** mutation, including deletions. Route registration fixes the collection and partition on the server.

```python
from projection_kit import Row, open_projection
from projection_kit.configuration.timing import StreamSettings
from projection_kit.contracts.catalog import Catalog
from projection_kit.documents.repository import DocumentRepository
from projection_kit.ingestion.feed import ChangeFeed
from projection_kit.transport.api import create_multiplex_app
from projection_kit.transport.channels import channel
from projection_kit.transport.write_api import add_ingestion


class Build(Contract):
    status: str
    internal_notes: str


def project(key: str, value: Build) -> Row[Badge]:
    return Row(key=key, topics=frozenset({"ci"}), value=Badge(status=value.status))


# Inside the application's async lifecycle
documents = DocumentRepository(Build, db, partition="tenant-a", collection="builds")
await documents.install()  # Run serially in migrations before starting producers.
catalog = Catalog.from_model(Badge, include={"status"})
async with db.connect() as reader, open_projection(Badge, settings) as engine:
    feed = ChangeFeed(engine, documents.source(reader), project)
    async with feed.running():
        app = create_multiplex_app(
            [channel("builds", engine, Selection, authorize_read, catalog=catalog)],
            identify=identify,
            signing_key=signing_key,
            timing=StreamSettings(heartbeat=10),
        )
        add_ingestion(app, documents, authorize_write, identify=identify, drain=feed.drain)
        await serve(app)  # Application-owned ASGI host
```

The example sets a ten-second heartbeat using the [HTTP timing policy](configuration.md#set-http-timing).

The host supplies an async FastAPI dependency `identify(request)` returning a stable, tenant-qualified principal string or `None`. Verify the request before returning any principal. Never use unverified headers or a rotating secret as the principal. The asynchronous read callback accepts this principal and Selection and returns Scope or None. The write callback accepts the principal and WriteRequest[Build] and returns Writer(actor=..., tenant=...) or None. Writer fields provide audit identity. The callback must check tenant membership, keys and contents itself. The signing key must be stable and at least 32 random bytes. See [storage initialization](operations.md#configure-storage) for server-side projection migrations and [the tested callbacks](../tests/workspace/test_workspace.py).

The source engine uses SQLAlchemy async URLs such as sqlite+aiosqlite, postgresql+psycopg or mysql+asyncmy. Supply a file for SQLite, a dedicated reader and separate transactional writer connections. Use read committed for concurrent PostgreSQL producers or retry entire transactions on serialization failures. PostgreSQL stores native JSONB. SQLite and MySQL use SQLAlchemy JSON. All use SQL NULL for deletion.

## Write a batch

Document writes and reconnect queries try field names first, then serialization aliases. If neither choice works for the entire batch, the repository chooses a lossless representation for each record and validates the assembled batch before reserving revisions. For example, `Field(alias="teamId")` works even when the model only accepts `teamId`. A validation-only alias needs a matching serialization alias or validation by name. Projected rows must read their default serialization directly. All three paths reject a value that would restore as `True` instead of `1`.

```http
POST /v1/collections/builds/records
Content-Type: application/json

{
  "request_id": "job-42-attempt-7",
  "records": [
    {"key": "42", "value": {"status": "failed", "internal_notes": "retry queued"}},
    {"key": "41", "value": null}
  ]
}
```

A successful response includes request_id, first and last. Those positions describe committed source revisions. Consumers track independent projection sequences. A hidden field change can advance the source without generating a visible SSE update.

The same operation is available through `await documents.write(WriteRequest[Build](...))` with a tuple of Mutation objects. Use upsert or delete for a single record and pass request_id for retry safety. Reads and writes require nonempty string keys. Supply complete JSON object models that round-trip through Pydantic. A batch accepts 1–500 distinct keys. An omitted value fails validation. Limit HTTP body size at the serving boundary to match your deployment.

The repository atomically allocates positions, replaces current records and stores a request digest and receipt. Reuse a stable ID for the same batch, including record order, across retries. IDs are scoped to partition and collection. A matching request digest returns the original receipt even after later edits. A different digest for the same ID produces HTTP 409. Missing credentials yield 401 and a refused writer yields 403. Malformed requests, non-finite numbers and documents that cannot round-trip return HTTP 422 with `invalid_request`. A rejected batch writes no records and reserves no revisions or receipt. For HTTP 422, correct the payload and reuse the request ID. The optional drain runs **after commit**. If delivery fails, retry with the same ID. Startup and paced scans recover committed documents. External producers should use the same repository and counter.

Existing Pydantic documents and revision values follow their declared model’s `revalidate_instances` policy. Treat shared objects as read-only. Explicit revalidation requires validators that are safe to repeat. For document retries and reconnect queries, the kit sorts native set and frozenset values recursively, including nested dataclasses with inherited aliases, typed extra fields and Pydantic `Json[set[str]]` values. Lists, tuples and batch records remain ordered. Keep custom serializers deterministic.

**Retries across an upgrade.** Version 0.6.0 compares only the current canonical digest. A stored receipt created with a different serialization can produce a `RevisionConflict` (HTTP 409) even for a retry of the same logical write. The failed retry leaves the records, receipt and revision counter unchanged. Reconcile outstanding requests against the committed source before switching versions. Verify the result before issuing a new request ID, since a second write could overwrite a later edit.

## Retain deletes and request IDs

By default both are retained indefinitely. Run `await documents.install()` serially during migration to add the receipt ordering index to existing tables. Schedule cleanup explicitly in the trusted host. This example assumes two dependent feeds for the same collection and partition.

Read each consumer’s committed watermark while its engine is open. Pass those saved integers as `badges_checkpoint` and `history_checkpoint`.

```python
from projection_kit.documents.models import RetentionPolicy

policy = RetentionPolicy(
    consumers=frozenset({"badges", "history"}),
    keep_receipts=100_000,
    batch_size=500,
)
result = await documents.prune(
    policy,
    checkpoints={"badges": badges_checkpoint, "history": history_checkpoint},
)
```

- Configure the complete set of dependent projections independently of which ones are online. Supply their **durable source watermarks**. SSE sequences, replica receipts and source head cannot substitute for them. Omit a required checkpoint and the transaction fails. Use zero for a feed that has yet to advance. The host must ensure the roster and watermark origins are correct.
- Tombstones through the lowest watermark are eligible. An empty roster disables tombstone cleanup. After pruning, rebuild any older backup of a dependent projection from an empty state to avoid resurrecting deleted rows.
- The newest `keep_receipts` requests remain protected, counting each batch once in original commit order. Size this for peak request volume over the longest permitted retry interval. **An expired ID can apply a stale write again.** Leave this option unset if retries are unbounded.
- Each call serializes with producers, removes at most `batch_size` eligible rows per table and returns `result.tombstones` and `result.receipts`. Repeat on a schedule to drain a backlog. Cleanup leaves source revisions, live documents and projection replay history intact.
