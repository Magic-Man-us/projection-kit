# Independent sources and local joins

Run the [three-source example](../examples/multiple_sources.py) from the repository root.

```sh
uv sync --locked
uv run --no-sync python -m examples.multiple_sources
```

The first query returns ticket `t1`, product Delivery and incident `i1`. After the incident resolves, the same query returns an empty list. The incident replica alone receives the edit. The example uses synthetic sources, in-process synchronization and temporary SQLite files. It needs no credentials.

```mermaid
flowchart TD
    A[Ticket changes] --> B[Save tickets]
    C[Full product inventory] --> D[Save products]
    E[Incident changes] --> F[Save incidents]
    B --> G[(Local tickets)]
    D --> H[(Local products)]
    F --> I[(Local incidents)]
    G --> J[Match records by product]
    H --> J
    I --> J
    J --> K[Show affected tickets]
```

## Add a source

1. Define the consumer's Pydantic value model, stable keys and authorized topic assignments. Keep source credentials, upstream API calls and domain relationships in the application.
2. Open one engine with `open_projection(Model, settings)` per partition. Use distinct SQLite journal files or distinct server partition names for each environment, tenant and dataset. Acquire the writers before starting the registry.
3. Choose one polling strategy per partition. Register a unique name and keep the typed engine for subscriptions. The registry rejects duplicate names and engine generations.
4. Enter `registry.running()` inside the writer contexts. It starts workers concurrently. It does not guarantee initial data is ready. Wait for the first committed scan and complete replica snapshots before showing joined results.
5. Check `registry.failures` in readiness logic. Retries for transient upstream failures use the existing capped backoff. A terminal failure stops only that worker. Mark its data stale, repair the underlying cause and reacquire a lost writer before restarting. Do not expose raw exceptions to clients. Exiting the context cancels and awaits every worker.

```python
from projection_kit.configuration.writer import PollSettings

registry = ProjectionRegistry()
registry.register("tickets", Poller(tickets, ticket_api, settings=PollSettings(interval=1)))
registry.register("taxonomy", SnapshotPoller(products, catalog_api, interval=60))
registry.register("incidents", Poller(incidents, incident_api, settings=PollSettings(interval=5)))

async with registry.running():
    await serve()
```

## Reuse an existing SDK

Import your own models. A request represents one fixed change window. The response may be a single record or an envelope containing many records. The application decides which of those records may be replicated. Reuse an SDK model as the row value when every field is authorized and the model can read its own round-trip JSON without changing the record. A model allowing extras may also include future fields, so use a narrower public contract when necessary.

This example assumes an SDK whose `find` method accepts a `Search` model and returns a `Results` model. Its `items` contain approved `Item` models with stable IDs and monotone versions.

```python
from projection_kit import Observation, Page, Row
from projection_kit.ingestion.polling import RequestSource
# Item, Results, Search and client come from your application.


def changes(result: Results) -> Page[Item]:
    return Page[Item](
        observations=tuple(
            Observation[Item](
                key=item.id,
                revision=item.version,
                row=Row[Item](key=item.id, topics=frozenset({"catalog"}), value=item),
            )
            for item in result.items
        ),
        next_token=result.next_cursor,
    )


source = RequestSource(
    request=lambda start, end, cursor: Search(since=start, until=end, cursor=cursor),
    send=client.find,
    response=Results,
    page=changes,
)
```

Pass `source` to `open_projection(Item, settings, source=source)` or to a registry-managed `Poller`. Annotate the client and callback signatures so mypy can check that their types agree. Supply a concrete response class. The adapter rejects bare `BaseModel` at construction and non-model requests before dispatch.

By default, `RequestSource` passes an existing `Results` instance to the mapper and `Row[Item]` reuses an existing `Item` without rerunning its validators. Treat both objects as read-only. A retry may receive the same cached objects. Each declared model controls its own `revalidate_instances` policy. When a policy requires revalidation, the kit deep-copies that instance first so nested validators cannot change the cached record. Keep validators safe to repeat and keep non-copyable resources such as transports outside those models.

Raw values and stored JSON still undergo validation. The writer checks that a new row survives serialization and reconstruction before committing it. If the SDK model changes on JSON replay or contains private fields, map approved fields into a stable projection model.

The poller validates the mapped page against the writer model. No introspection can establish that an SDK honors the supplied time window or grants.

The example assumes an upsert-only feed. Map explicit deletions to observations with `row=None` and a newer revision. Do not infer a deletion from a missing page entry. The final page advances the durable checkpoint when due. Earlier successful pages may already be visible if a later page fails. The [retry test](../tests/ingestion/test_multi_source.py) checks safe replay. Use the source table below if the API lacks window or revision guarantees.

## Source contracts

| Source | Adapter responsibility | Durable watermark |
| --- | --- | --- |
| Incremental | Return complete observations in each fixed time window, including explicit deletion records. | Completed window boundary in Unix milliseconds |
| Full inventory | Return one complete, consistent `Snapshot[T]` with positive monotonic revision and authoritative total. | Last committed inventory revision |

The inventory adapter must finish all pages of a single revision. Reject mixed revisions, truncated results and upstream errors. Raise `TransientSourceError` for recoverable failures. Use an independent source count when available. Computing the total from a partial response cannot detect truncation. Only return an empty snapshot when the source confirms an empty inventory. If a source cannot guarantee completeness or ordering, use explicit changes or add source-specific staging first.

The poller validates unique keys and count before reading the previous inventory. It rejects older revisions and contradictory repeats. It compares the complete rows including topic grants. A newer revision commits upserts, removals and progress together. An unchanged newer inventory advances only the checkpoint. Reusing a partition across strategies would mix revision and time units. Never issue other writes to a snapshot-owned partition.

Reconciliation holds both inventories in memory and scans them in linear time for bounded datasets such as product catalogs. The journal writes and publishes only the changes plus checkpoint and retention work. Existing custom incremental engines can continue implementing `Projection`. A custom engine supporting complete inventories implements `SnapshotProjection._inventory` for the writer only.

## Read locally

Keep a separate replica file and cursor per identity, authorization scope and dataset. Resolve paths from trusted application configuration. Attach only the current reader's authorized files as read-only databases. The example binds filter values and validates result DTOs in Python. A production application should measure its joins and add indexes suited to its own schema. The JSON join shown here is a functional example.

Each replica commits its cursor with its rows. Independent upstream APIs have no global transaction. Missing related rows can be temporary during catch-up. The example uses an inner join, so missing relationships produce no match. On revoked access, stop the affected stream, close joined readers and clear the replica before serving more results.

## One connection for multiple projections

Choose `create_multiplex_app` for `ProjectionClient`, even with a single named dataset. The existing `create_app` still accepts the flat single-source request. Both factories serve `POST /v1/sync`. Register the engines you already use for polling. Each channel pairs a Pydantic query with a server-side authorization function.

```python
from projection_kit.transport.api import create_multiplex_app
from projection_kit.transport.channels import channel

app = create_multiplex_app(
    [
        channel("tickets", tickets, Team, authorize_tickets),
        channel("taxonomy", products, Catalog, authorize_catalog),
        channel("incidents", incidents, Team, authorize_incidents),
    ],
    identify=identify,
    signing_key=signing_key,
)
```

Use a stable secret of at least 32 random bytes. The host dependency `identify(request)` returns a verified principal or `None`. That principal must resolve to the same reader and tenant on every channel. Grants may differ. A request can select 1–32 distinct names. For example, a client can request just two of the three datasets.

```json
{
  "request_id": "r1",
  "live": true,
  "subscriptions": [
    {"projection": "tickets", "data": {"team": "payments"}},
    {"projection": "taxonomy", "data": {"region": "us"}}
  ]
}
```

With `live=false`, the response ends after all channels catch up. With `live=true`, each channel continues watching for changes. Each SSE projection event carries the name, request ID, typed frame and its own signed resume receipt. Partial snapshot chunks carry a null receipt. The server queues at most one outstanding frame per source and serves ready sources in arrival order. A slow socket or authorization refresh can delay the whole connection. Keep grant lookups fast.

### Resume from local SQLite

Use the [managed Python client](workspace.md#subscribe-from-a-workspace) for automatic HTTP, reconnects and local queries. The following lower-level interface lets the host own the transport.

```python
# Supply the same request_id on the request and every received event.
from projection_kit.replica.group import ReplicaGroup, destination

group = ReplicaGroup(
    destination("tickets", Team(team="payments"), ticket_replica),
    destination("taxonomy", Catalog(region="us"), catalog_replica),
)
body = group.request(request_id, live=True)
# POST body as application/json through the application HTTP client.
# For each decoded SSE event on a successful response:
error = group.apply(event, data)
```

The application owns the HTTP client, SSE parsing and retry policy. Each destination validates its own row type and commits its receipt with its rows. Close the old stream before calling `group.request` again with a fresh ID. The new body includes each destination's last committed receipt. A channel that exhausted its history can rebuild from a snapshot while another replays a few edits. Never use one shared Last-Event-ID.

- Before streaming, a denied or mixed identity returns HTTP 401, a bad receipt returns 409 and an invalid selection returns 422. The whole request fails. Stop serving unauthorized data, clear affected replicas and reauthorize. For 409, reset the named destination before retrying.
- During streaming, a named SSE error ends that channel. `apply` returns the error and clears the affected replica on access changes. Stop displaying affected joins, mark failed sources stale and let healthy channels continue. To restore a failed subscription on the same connection budget, reconnect the group with fresh receipts.

See the [live socket and replay tests](../tests/transport/test_multiplex.py) for a working HTTP client. [Database configuration](reference.md#choose-storage-once) is independent of transport. PostgreSQL and MySQL use async SQLAlchemy Core with a separate writer session per partition. Local SQLite uses Python's sqlite3 driver directly.

### Opt into per-channel recovery

For live multiplexed requests the Python client sends `"retry_channels": true`. When a source fails transiently after authorization, its named retryable SSE error signals a pause. Discard that channel's incomplete staging and keep its last committed rows and receipt. The server retries that watch after 250 ms, doubles the interval up to 15 seconds and resets it after a complete delivery. Other channels continue on the same stream. A retry replays from the last complete frame sent on this connection. A new connection always resumes from the client's signed receipts. A permanent writer loss still requires operational recovery of the writer.

The default remains false for existing clients, including Python `ReplicaGroup`. Finite catch-up keeps its terminal error behavior. A terminal channel error such as revoked access always ends that subscription.

## Remaining integration work

- [x] Run independently paced sources with isolated failures and durable per-source replay.
- [x] Reconcile complete inventories on SQLite, PostgreSQL and MySQL.
- [x] Demonstrate a typed local join across authorized replicas.
- [x] Multiplex the existing single-projection HTTP protocol with per-source receipts, bounded queues and fair scheduling.
- [ ] Define portable query contracts, indexes and dependent view invalidation.
- [ ] Benchmark against the server-filtered implementation under identical load.
