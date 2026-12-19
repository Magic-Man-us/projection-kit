# Using your own models and adapters

A ticket can contain private notes even when the dashboard only needs to know whether it is open. Choose the fields at each step. In this example, the notes stay in `SourceTicket` and never reach the workspace.

| Model | Owner | Example |
| --- | --- | --- |
| `SourceTicket` | Source adapter | ID, revision, status, internal notes |
| `Ticket` | Publisher and subscriber | Status only |
| `TicketResponse` | Application | ID and an open flag |

Start with the [working ticket demo](getting-started.md#install-outside-the-repository). The snippets below extend [demo.py](../examples/demo.py) and use its imports.

## Map private input to a public row

Add this below `edit()`. If your SDK already supplies a typed record, use it in place of `SourceTicket`.

```python
from projection_kit.contracts.adapters import ModelAdapter


class SourceTicket(BaseModel):
    id: str
    revision: int
    status: str
    internal_notes: str


adapter = ModelAdapter(
    source=SourceTicket,
    target=Ticket,
    key=lambda item: item.id,
    topics=lambda item: {"payments", item.id},
    revision=lambda item: item.revision,
)
```

Replace `edit("T1", 5, "closed")` in the demo with `adapter.adapt(source)`. Set `source = SourceTicket(id="T1", revision=5, status="closed", internal_notes="private")` just before that commit.

`Ticket` declares only `status`, so internal notes stay out of the projection. Choose topics from trusted membership data. Omit `target` only if the entire input model may be published. For a different field name or a computation, supply e.g. `transform=lambda item: Ticket(status=item.state.lower())` for a source with a `state` field. Use narrow nested models too. Validate incoming data with your SDK or Pydantic and ensure the public model [round-trips through JSON](record-fingerprints.md#encoding).

### How fields are selected

Source adapters and PostgreSQL reports use the same mapper. Exact model instances are reused. When mapping to a different model, the mapper deep-copies only the requested attributes so nested validators cannot mutate the source. This also applies to private subclasses of the public model. If a private SDK handle prevents copying, the kit rebuilds the model from its validated fields and extras, checks that their values are unchanged and initializes fresh private defaults. Keep runtime resources out of public fields. Custom transforms receive the original input and should treat it as read-only.

- **Matching names** — A field called `status` reads `source.status`. Defaults apply when there is no matching input.
- **Aliases** — With `alias="displayStatus"`, the mapper prefers `source.displayStatus` and falls back to `source.status`. Use `serialization_alias` if only the output name changes.
- **Multiple spellings** — Include the Python field name in `validation_alias=AliasChoices("displayStatus", "status")` when stored JSON may contain either spelling.

### Where does the revision come from?

A revision orders changes to one key. An older version is stale. Repeating an identical version is safe. Different data at the same revision raises `RevisionConflict`. The kit never guesses by field name or subtype.

| What your application knows | What to pass |
| --- | --- |
| Each record has a version | Configure the extractor above and call `adapter.adapt(item)`. |
| The response supplies a reliable version for the record | Omit the extractor and use `adapter.adapt(item, revision=response.version)`. |
| A complete inventory has one increasing version | Build [snapshot rows](multiple-sources.md#source-contracts) with `adapter.row(item)`. Set the version and total on the snapshot. |
| No source version exists and your application controls write order | Use the [document repository](workspace.md#configure-the-hosted-service). It allocates durable positions starting at 1 per partition and collection. |

For unversioned writes, call `await docs.upsert(item.id, item, request_id=operation_id)`. Reuse the ID for retries of that write and issue a fresh ID for each edit or delete. Keep receipts through your retry window. Use `feed = ChangeFeed(writer, docs.source(reader), lambda key, item: adapter.row(item))` and `await feed.drain()` with the [database setup](ingestion.md). The feed supplies the version and handles deletes. A counter records **write order**. If an API can return stale results, serialize authoritative reads or obtain an upstream ordering guarantee before storing them.

For direct commits, use `Observation[Ticket](key="T1", revision=7, row=None)` for deletion. Absence on an incremental page leaves a row unchanged. Keep one ordering convention per dataset.

## Connect the source

Choose one path per dataset.

| You have | Adapt it here |
| --- | --- |
| A paginated API | Implement [`fetch(since, until, token)`](#poll-a-fixed-window-across-pages). |
| A typed SDK | Use [`RequestSource`](multiple-sources.md#reuse-an-existing-sdk). Call `adapter.adapt` for each item in the page mapper and preserve the SDK cursor. |
| A complete inventory | Implement [`fetch_snapshot()`](multiple-sources.md#source-contracts) over one consistent revision. |
| An existing SQL table | Map committed changes with the [database adapter](ingestion.md#migrating-an-existing-sqlalchemy-source). |

### Poll a fixed window across pages

Replace the demo’s `main()` function with this block. Keep `asyncio.run(main())` at the end. The fixture lists changes in increasing revision order per key, with times in Unix milliseconds.

```python
from projection_kit import Page


class TicketFeed:
    changes = (
        (99, edit("T0", 1, "open")),
        (100, edit("T2", 1, "open")),
        (150, edit("T1", 1, "open")),
        (160, edit("T3", 1, "open")),
        (190, edit("T3", 2, "closed")),
        (200, Observation[Ticket](key="T2", revision=2, row=None)),
        (225, edit("T1", 2, "closed")),
    )

    async def fetch(self, since: int, until: int, token: str | None) -> Page[Ticket]:
        latest = {
            change.key: change for timestamp, change in self.changes if since <= timestamp < until
        }
        rows = tuple(latest.values())
        start = int(token or 0)
        end = start + 2
        return Page[Ticket](
            observations=rows[start:end],
            next_token=str(end) if end < len(rows) else None,
        )


async def main() -> None:
    scope = Scope(reader="demo", topics=frozenset({"payments"}), policy_version="1")
    async with open_projection(Ticket, source=TicketFeed()) as writer:
        async for frame in writer.catchup(scope):
            for row in frame.upserts:
                print(row.key, row.value.status)
```

**Filter before choosing the latest revision.** For `[100, 200)`, page one contains T2 and T1. Pass its `next_token` with the same bounds to get T3 closed on page two. The next window `[200, 226)` deletes T2 and closes T1. Choosing T1’s latest revision first would lose its open state at 150.

Run `uv run python demo.py`. The initial scan covers the entire history, including T0 at 99. Expect T0 open, T1 closed and T3 closed. T2 is absent. Restore the original `main()` before trying the workspace example below.

Offsets work here because the fixture is fixed. For a changing API, pass its stable continuation token through unchanged and map each upsert with `adapter.adapt`. Use `row=None` for deletions. Return `None` for the final token.

## Subscribe and combine datasets

For a second model such as `Product`, [register a separate writer and partition](multiple-sources.md#add-a-source). Expose each dataset as a [named channel](multiple-sources.md#one-connection-for-multiple-projections). The publisher checks the reader’s grants for each selection.

Register `client.subscribe("tickets", Ticket, Selection(team="payments"))` and the product subscription before entering the [workspace context](workspace.md#subscribe-from-a-workspace). Wait for readiness, then share the repositories. Use a [local filter or watch](workspace.md#watch-a-local-query) for changes to the view. For a [local join](multiple-sources.md#read-locally), see how [`affected()`](../examples/multiple_sources.py) projects tickets, products and incidents into `Impact`. Each dataset advances independently.

## Adapt local data for callers

Add the [`ticket_status` helper](getting-started.md#use-the-local-repository), then place this below it.

```python
class TicketResponse(BaseModel):
    id: str
    is_open: bool


async def ticket_response(repo: LocalRepository[Ticket], key: str) -> TicketResponse | None:
    status = await ticket_status(repo, key)
    return None if status is None else TicketResponse(id=key, is_open=status == "open")
```

Add `print(await ticket_response(repo, "T1"))` before `await show(repo)`. Expect `id='T1' is_open=True`. After reconnect, pass `reopened` instead of `repo` and expect `is_open=False`. A missing row returns `None`.

- **FastAPI** — Inject the caller’s authorized repository, declare `response_model=TicketResponse` and return the result. Raise `HTTPException(status_code=404)` for `None`.
- **Agent tools** — Pass only the selected result to the tool. The [agent example](clients.md#let-an-agent-read-the-committed-result) uses a frozen `TicketFact` and checks the typed output against it.

Changing the response alone leaves stored rows intact. For incompatible changes to `Ticket`, follow the [model upgrade procedure](operations.md#upgrade-and-roll-back-a-model).

## Mirror selected fields to PostgreSQL

Use the [SQL publisher](operations.md#configure-storage) to store the kit’s journal. To serve a separate application table from an authorized publisher, install the `postgresql` extra from this checkout. Give each view a **dedicated table**. Replacement deletes every key outside the view, even when it becomes empty.

Have your migration create `table` with `id TEXT PRIMARY KEY` and `is_open BOOLEAN NOT NULL`. Use a SQLAlchemy `Table` for that table and a separate transactional async PostgreSQL engine `db`. The host supplies the open publisher and a trusted reporting scope.

```python
from sqlalchemy import Table
from sqlalchemy.ext.asyncio import AsyncEngine

from projection_kit import Projection, Scope
from projection_kit.contracts.models import Cursor
from projection_kit.destinations.delivery import deliver
from projection_kit.destinations.postgresql import PostgreSQLDestination


class Report(BaseModel, frozen=True, extra="forbid"):
    is_open: bool


def report_sink(db: AsyncEngine, table: Table) -> PostgreSQLDestination[Ticket, Report]:
    return PostgreSQLDestination[Ticket, Report](
        db, table, Report, transform=lambda ticket: Report(is_open=ticket.status == "open")
    )


async def mirror(db: AsyncEngine, table: Table, writer: Projection[Ticket], scope: Scope) -> Cursor:
    sink = report_sink(db, table)
    await sink.install()
    return await deliver(writer, scope, sink)
```

Call `await mirror(db, table, writer, scope)` to catch up once. Only the key and flag reach the report. Omit `transform` to select matching fields. Unchanged values skip the update. Deletes and lost visibility remove rows.

### Prepare the reporting table

1. Use a single non-deferrable `TEXT` primary key with deterministic collation. `VARCHAR` also works if every ID fits. Fixed-width `CHAR` and case-insensitive `CITEXT` can merge distinct IDs and are rejected.
2. Declare only the columns you want in the output model. Omit unwanted fields entirely. Excluded fields are rejected at setup. Each selected value must fit its SQL column and support equality. Declare the actual `VARCHAR` lengths in SQLAlchemy. Overlong strings, even trailing spaces, reject the entire delivery. Use variable-width text in place of padded `CHAR`.
3. Run `install()` serially during migration and again after schema changes. It checks the installed key and selected text bounds and reserves progress in `pk_mirror_cursors` in the same schema. Move this call out of the worker when its database role lacks migration privileges. Rebuild the checkpoint with the table if you drop or truncate it.

Your migration owns native PostgreSQL enum types. The temporary staging table references them without recreating them. SQLAlchemy callable defaults such as `default=uuid4` run per staged row. Keep them free of side effects because existing keys can also be staged. Existing rows retain their unselected values. Repair any previously duplicated application IDs in a migration.

### Run and recover a mirror

For continuous updates, pass `live=True` to `deliver` in a supervised task per destination. Each write is awaited. Stop workers before closing the publisher. For transient retries use `run_polling(partial(deliver, writer, scope, sink, live=True), retry_delay=...)` with your driver’s retry policy.

Allow temporary tables and space for the selected snapshot columns. The worker stages the complete view, removes obsolete keys, then applies replacements and saves progress in one transaction. A unique value can move from a removed key to a new one. For swaps between retained rows, use a deferred unique constraint on the secondary column. Keep the primary key immediate.

- **Interrupted delivery** — Restart to reload committed progress, including after a lost acknowledgement. If the publisher is behind the saved position in the same generation, restore the current journal before retrying.
- **Changed access or mapping** — Stop the worker and restrict access before changing grants. Reopen with the new scope. Bump `scope.policy_version` for mapping changes to force replacement. Migrate obsolete columns yourself.
- **Previously lost values** — Correct the key schema or mapping first. If the publisher stored incorrect values, republish from the authoritative source at newer revisions. Force a fresh snapshot as described above.

Replacements can coalesce edits. Use a durable event log if every intermediate mutation matters.

## Optional outbound event bridge

For an in-memory callback, use [direct JSON emissions](#direct-json-emissions). Choose PostgreSQL for durable retries. **Workspace SSE, SQLite and the PostgreSQL mirror work without it.** The bridge delivers the latest selected state at least once. Capture events at the source if every transition must trigger an action.

The optional PostgreSQL sender and its SQL template ship in the package. Install the `postgresql` extra. Pass the schema-qualified [report table above](#mirror-selected-fields-to-postgresql) with its stable text primary key. Use simple SQL identifiers and match model fields to physical column names. Omit private fields entirely. The trigger references only selected columns.

Use a dedicated report for this managed destination. The host creates the report table and owns its database engine. Choose a stable receiver name unique in the schema. The queue is named `<destination>_outbox`. For every selected field, the Pydantic name, SQLAlchemy column key and physical column name must agree. Managed delivery rejects swapped keys and remapping aliases before installation. Standalone mirrors and outboxes retain their own mappings.

```python
from projection_kit.emissions.delivery import EmissionDestination, PostgreSQLDelivery
from projection_kit.emissions.events import Publish


def ticket_destination(
    db: AsyncEngine, table: Table, publish: Publish[Report]
) -> EmissionDestination[Report]:
    return EmissionDestination(
        model=Report,
        transform=lambda ticket: Report(is_open=ticket.status == "open"),
        publish=publish,
        delivery=PostgreSQLDelivery(engine=db, table=table, destination="ticket"),
    )
```

1. Create `destination = ticket_destination(db, table, bridge.publish)`. Run `await destination.install()` in a migration with workers stopped. Reinstalling a matching queue refreshes its trigger and preserves pending IDs and retry delays. See [upgrading a sender](#upgrade-a-postgresql-sender) for older queues. Choose the initial state below before registering a destination.
2. Run `await deliver(writer, scope, destination, live=True)`. The kit catches up before sending, then supervises the mirror and sender together. Cancelling the parent stops both. An independently cancelled child stops its sibling and reports failure. Stop and await the task before changing grants. Check current authorization at the receiving boundary.
3. For a finite run, omit `live=True`. This stages changes and attempts due deliveries until none are ready. The returned cursor confirms staging only. Read `await destination.status()` to see deferred retries. Resume with the same table and destination.
4. To share one report among multiple receivers, use one existing PostgreSQL mirror with separate `projection_kit.emissions.outbox.Outbox` instances. Install each queue in a migration transaction, catch up the mirror, then supervise one live mirror and one `forward(publish)` per queue. Never run multiple managed mirrors on the same table.

### Initialize a receiver

| Receiver | Migration with workers stopped |
| --- | --- |
| New report or future changes only | Use `await destination.install()`. Unchanged rows do not fire triggers. |
| Empty receiver joining a populated report | Use `await destination.install(seed_existing=True)` on first registration. PostgreSQL queues selected fields in the same transaction as trigger installation. Budget for a table scan and one pending entry per key. |
| Previously registered or populated receiver | Reinstallation preserves pending IDs and never seeds twice. Reconcile stale or missing rows explicitly. For a full reset, retire the old sender and use a fresh destination with an empty receiver. |

The same option applies to `await outbox.install(conn, seed_existing=True)` for a shared mirror. Catch up the authorized view before forwarding. Direct callbacks rebuild through `deliver` and have no queue to seed.

- **Payload** — Your async callback receives a frozen `Emission[Report]`. Send `update.model_dump_json()`. A [TypeScript receiver](clients.md#reproduce-the-contracts) can validate the same envelope. Merge only the fields present in `changes` by `record_id`. An explicit null field clears its value. A null `changes` removes the entire record on deletion or loss of visibility.
- **Delivery** — Use a bounded timeout and return after acknowledgement. Connection errors, timeouts and `TransientSourceError` delay only that delivery. PostgreSQL persists the delay across restarts, doubling from one second up to 60 seconds. A newer value resets the delay. Other errors stop the task group. An acknowledgement clears only the version sent.
- **Retries** — A crash after sending can repeat a message. Deduplicate by destination and `delivery_id`, reject older versions per key and keep the sequence stable across restarts.

The low-level `outbox.send_one(publish)` returns true after an attempt, including a deferred retry, and false when nothing is due.

### Coalesce edits per record

For a mirror containing `status`, `assignee` and private notes, use this selection with a separate `Outbox` for the receiver and `Publish[Changes]` for its callback. Keep the full report model for the shared mirror. Each selected column needs a default when a patch may omit it.

```python
class Changes(BaseModel, frozen=True, extra="forbid", strict=True):
    status: str | None = None
    assignee: str | None = None
```

| Committed edit before the next send | Pending changes for the ticket |
| --- | --- |
| Status becomes pending | `{"status":"pending"}` |
| Assignee becomes Grace | `{"status":"pending","assignee":"Grace"}` |
| Private notes change | Unchanged |
| Status becomes closed | `{"status":"closed","assignee":"Grace"}` |

An insert includes every selected field. After acknowledgement, changing only the assignee to null sends `{"assignee":null}`. When consuming in Python, use `update.changes.model_fields_set` to distinguish omission from clearing. Nested columns replace their entire value. The mirror and trigger compare stored JSONB text to distinguish nested `1` from `1.0`. PostgreSQL may normalize inputs before storage. No timer is needed. A field changed back before delivery keeps its latest value because a previous attempt may already have reached the receiver. Changes during a send can repeat fields in a newer delivery. Apply patches idempotently.

### Upgrade a PostgreSQL sender

Pause the sender and check each selected column’s `key` and `name` against the model. A previously accepted swap could have sent one field under another name. Reconcile affected report rows, pending deliveries and receiver state against the source before resuming. Correcting the table definition alone cannot repair events already delivered.

Reuse a complete 0.5.2 queue with the same destination, report table, selected columns and delivery sequence. The sender requires the `last_ack` column and a matching, non-null `wire_projection` in `pk_emission_targets`. The projection name defaults to the report table name. Installation no longer alters incomplete tables or adopts an unregistered queue.

For an older or incomplete installation, including a copied ticket example, use the following procedure.

1. Pause writes to the report and drain pending deliveries with the existing sender. Include deferred retries. Confirm the queue is empty, stop the sender and back up the reporting schema.
2. Migrate the schema offline or install a separate current report and queue under a new destination. If the metadata table itself is incomplete, use a fresh schema for the new installation. Preserve the original delivery sequence when keeping an existing destination.
3. Check the receiver’s event format before forwarding. Version 1 identifies records with `record_id` and sends selected fields under `changes`. Reconcile the receiver with the authorized report or [seed an empty receiver](#initialize-a-receiver). Start one sender for the chosen queue.

**Schema changes.** Stop workers before renaming or dropping selected columns. Use a fresh destination for a new selection and retire the old trigger in your migration. Reconcile existing receiver state before forwarding. Unchanged rows do not fire triggers. A trigger failure rolls back the mirror transaction and checkpoint. Permanent sender errors stop the paired workers in this example. Run them separately from the workspace service.

## Use another destination

Implement `Destination[Ticket]` from `projection_kit.destinations.delivery`. Return the saved cursor or `None` from `checkpoint()`. In `transaction(previous, through, *, replace)`, check the expected cursor and yield an async frame writer. Stage complete rows and removals in order. On replacement, reconcile all keys across all chunks. Commit the resulting state and `through` together on successful exit, including empty changes. Roll back on failure or cancellation.

For a remote API that cannot commit progress and writes together, first stage both in a transactional outbox. Let a separate sender retry with stable idempotency keys. The cursor then confirms staging only.

## Direct JSON emissions

Run `python -m examples.emissions` from the checkout for a [self-contained local example](../examples/emissions.py). Expect two upserts and a removal.

Use the base package for an in-process consumer that can rebuild on restart. The same async callback accepts direct and [durable](#optional-outbound-event-bridge) events. Choose one route per receiver. Both consume the existing authorized projection through `deliver`. The host supplies the grant and the external client.

```python
from pydantic import BaseModel
from projection_kit.destinations.delivery import deliver
from projection_kit.emissions.delivery import EmissionDestination
from projection_kit.emissions.events import Emission


class TicketPatch(BaseModel, frozen=True, strict=True, extra="forbid"):
    status: str


async def on_change(event: Emission[TicketPatch]) -> None:
    await receiver.publish(event.model_dump(mode="json"))


destination = EmissionDestination(model=TicketPatch, publish=on_change, projection="tickets")
await deliver(writer, scope, destination)
```

Pass `live=True` to keep following changes. Use one task and one instance per authorized view. Bound the receiver timeout. The first snapshot emits all selected fields. Later updates omit unchanged fields. Use `event.model_dump_json()` for JSON text. Treat `record.updated` as an upsert and `record.removed` as removal from the authorized view. A removal need not mean the upstream record was deleted.

Direct delivery keeps selected rows and progress in memory. It stages a complete replacement before sending and awaits one callback at a time. If a send fails or is cancelled, restart `deliver` on that instance. It reconciles a fresh snapshot and sends the uncertain key again, even after a reversion. Each attempt gets a new ID. Callbacks must tolerate repeated state. A new instance resets IDs and cannot infer previous removals. Rebuild or clear the receiver on restart, or use the durable outbox. Stop the old task before changing grants and enforce current access at the receiver.

### Select fields and inspect progress

For matching names, use `EmissionDestination.from_model(Ticket, include={"status"}, publish=on_change, projection="tickets")` instead of defining a second class. The generated model uses declared annotations and field constraints. Source validators and computed fields are not copied. Nested values travel whole. Use an explicit patch type for static typing, narrower nested fields or transforms. A transform must supply every selected field, including explicit nulls.

Use `event.is_removal`, `event.changed_fields` and `event.changed("status")` to inspect the patch. Serialize the entire event to preserve omitted fields. `Emission[TicketPatch].model_json_schema(mode="serialization")` exposes the patch contract to SDK generators.

Inspect `(await destination.status()).model_dump(mode="json")` for the worker state, delivery mode, checkpoint and counts. Direct pending counts an in-flight or uncertain send. Durable pending includes deferred rows and retrying counts keys with backoff. The last acknowledged ID records a single success. It cannot prove earlier IDs succeeded. A failed worker needs supervision. A stopped worker with a backlog needs another run.
