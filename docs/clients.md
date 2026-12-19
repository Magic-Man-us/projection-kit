# Read a projection from TypeScript or Pydantic AI

A host can serve one typed collection to several languages. The current publisher and durable replica SDK use Python 3.12+. The [TypeScript client](../clients/typescript/client.ts) is an experimental transport for finite reads and document writes. The [agent example](../clients/ticket_agent.py) uses a committed Python replica. Each works independently.

## Choose an integration

| Client or adapter | Writes | Finite sync | Live sync | Durable resume | Multiplex | Targeted repair |
| --- | --- | --- | --- | --- | --- | --- |
| Python workspace | Separate producer | Yes | Yes | SQLite | Yes | When configured |
| TypeScript catchUp | No | Yes | No | Caller stores receipt and rows | No | No |
| TypeScript writeDocuments | Current documents | No | No | Source receipts only | No | No |
| [Ordered ingestion](ingestion.md) | Source revisions | No | No | Feed checkpoint | No | No |

Use the Python workspace for offline reads. A [reporting mirror](models-and-adapters.md) gives SQL consumers selected columns. The [optional outbound bridge](models-and-adapters.md#optional-outbound-event-bridge) coalesces selected changes for external receivers. Neither replaces synchronization.

## Write current documents

The host registers a collection with [add_ingestion](../src/projection_kit/transport/write_api.py). It authenticates the producer and authorizes every mutation before committing the batch. Reading a view grants no write access. Supply the full collection URL and host headers.

```ts
import { writeDocuments } from "./client.ts";

const receipt = await writeDocuments(
  new URL("/v1/collections/tickets/records", origin),
  { request_id: persistedBatchId, records: [
    { key: "T1", value: { status: "open" } },
    { key: "T2", value: null },
  ] },
  { headers, signal: AbortSignal.timeout(10_000) },
);
```

Send plain JSON with 1–500 distinct keys. Only an explicit null deletes a record. The writer takes a structured clone before validation. Function properties, including custom serialization hooks, can cause a local rejection before any HTTP request. Persist the ID and ordered payload before sending. On response loss, retry the identical batch within the server's receipt retention window. A changed retry returns HTTP 409. A denied batch returns 403. After receipt pruning, the same ID can commit again, so reconcile against the source before retrying. The client never retries automatically. The inclusive first and last revisions describe the source commit. Readers still resume with their own signed receipts.

## Reproduce the contracts

The [Python exporter](../clients/typescript/schemas.py) writes the schema bundle with exact signed 64-bit limits. Preserve those bytes when distributing it. The Node generator compiles the types separately and preserves the integer literals in the embedded schemas. The check below uses the documents extra for generation. It emits `clients/typescript/generated/contracts.v1.json` with separate JSON Schemas for sync request, response, error, write request, write receipt and optional emission. Resolve each schema's local references independently. Version 1 describes the bundle layout. Regenerate with the host's models whenever their shape changes.

For [outbound events](models-and-adapters.md#optional-outbound-event-bridge), the exporter uses `Emission[Change]` from the [build example](../examples/emissions.py). Set `Change` to the actual receiver's selected patch model. Pass decoded JSON to `parseEmission(value)` before applying it. The function checks the envelope version, numeric bounds and agreement between event type and patch. The host checks the expected projection and current access, deduplicates within the sender lifetime and persists changes. Keep omitted fields, clear explicit nulls and remove the record on `record.removed`.

### Portable values

- The TypeScript client checks nested numeric values in outgoing queries, writes and incoming frames. It rejects non-finite numbers and integers outside ±9,007,199,254,740,991. A rejected write receipt can follow a successful commit. Reconcile before issuing another request ID.
- Use strings in both host and client models for exact decimals and larger identifiers. JavaScript can round fractions before validation. Treat optional nanosecond telemetry as approximate and never use it for progress.
- Use Pydantic `AwareDatetime` for timestamps. Send UTC or an explicit offset. The [strict validator](../clients/typescript/validation.ts) supports standard formats including date, date-time and UUID through `ajv-formats`. Register custom formats before compiling schemas. Test host-specific invariants separately.

[Shared fixtures](../clients/typescript/test/sync.v1.json) use synthetic signatures. The [Python oracle](../clients/typescript/test/vectors.py) applies the cases to SQLite. Node verifies the frozen file and compares accepted state, cursors and rejections. After an intentional contract change, review the diff from running `python test/vectors.py > test/sync.v1.json` in the client directory with the project and examples importable. The separate ASGI fixtures exercise real signatures and document transactions.

## Try both from a checkout

Install uv, Node.js 24 and npm. Run this from the repository root in Bash.

```sh
bash clients/check.sh
```

The script installs the locked Node dependencies in the client directory, generates types and validators, checks types and runs both examples. Installation may download packages. The fixtures need no provider, account, database server or long-running process. Expect ticket T1 with status open, then passing Node tests. The checks use a disposable SQLite database and a local model. They leave the installed package and project dependency lock unchanged.

## Single-channel protocol

[The HTTP contract](reference.md#one-http-contract) owns the endpoint and the [Pydantic models](../src/projection_kit/contracts/wire.py) own the messages. Start with a query and record type. The [schema exporter](../clients/typescript/schemas.py) binds the existing demo's Selection and Ticket. For a custom host, copy the client sources, generator, package files and TypeScript configuration into your project. Change the model imports, run `npm ci`, `npm run generate` and `npm run check` in that directory. The repository’s tests use the demo models. Supply fixtures matching your own models in your project. Keep generated artifacts with the client build. Python is needed for generation and publisher tests. The generated TypeScript transport uses fetch, streams, Ajv, ajv-formats and eventsource-parser at runtime.

1. Send a JSON POST to `/v1/sync` with a unique request ID, query data, `live=false` and `include_catalog=false`. Supply credentials through the host. The publisher derives the scope. On reconnect include only the last receipt committed with this exact dataset, identity and query.
2. Read UTF-8 server-sent events. Ignore comment lines. A projection event carries a matching request ID, a frame and a nullable receipt. An error event terminates the transfer. A JSON HTTP failure may precede the event stream. Stop on authorization failure. Hide and discard the old view on scope change, then reauthorize before bootstrapping.
3. A null start replaces the scope. Accumulate snapshot chunks from index zero with one transfer ID and one through cursor. Reject gaps, repeated keys and snapshot removals. Intermediate receipts must be null. Discard unfinished staging on interruption.
4. A numeric start is the exclusive sequence of the previous commit. Validate the binding, interval, keys and receipt even for a repeated frame. Ignore deltas already covered by the committed cursor. For an advancing delta, require the start to match that cursor and apply each complete row or removal once. An unchanged sequence permits no mutations. Advance even when changes were invisible to this reader.
5. A completed frame carries a signed receipt matching its through cursor. Keep the signature opaque. The publisher verifies it on reconnect. Install rows and progress in one transaction before reusing the receipt. A disconnect never makes a staged chunk current.

After generation, save this as `clients/typescript/read.ts` and run `node clients/typescript/read.ts` from the repository root. Set `SYNC_URL` to your single-channel publisher’s absolute URL (for example, `https://tickets.example.com/v1/sync`). This example uses a bearer token from `PROJECTION_TOKEN`.

```ts
import { catchUp } from "./client.ts";

const { SYNC_URL, PROJECTION_TOKEN } = process.env;
if (!SYNC_URL || !PROJECTION_TOKEN) throw new Error("Set SYNC_URL and PROJECTION_TOKEN");

const frames = await catchUp(
  new URL(SYNC_URL),
  { request_id: crypto.randomUUID(), data: { team: "payments" } },
  {
    headers: { Authorization: `Bearer ${PROJECTION_TOKEN}` },
    signal: AbortSignal.timeout(10_000),
  },
);
console.log("Frames received", frames.length);
```

The client returns ordered, validated envelopes after successful completion. A replay-only response can return an empty array. Keep the existing rows and receipt in that case. An empty stream is an error. A replacement snapshot with zero rows is a frame that clears the view. The client buffers at most 16 MiB per response. The host owns persistence, cancellation and credentials.

The [publisher fixture](../clients/typescript/test/publisher.py) calls the Python ASGI route twice with a signed receipt between calls. [Node tests](../clients/typescript/test/client.test.ts) feed those responses through a simulated fetch in one-byte chunks. They cover selection, replay, truncation, crossed messages, invalid rows, receipt mismatches and access changes. These tests do not exercise a browser or a network proxy.

## Let an agent read the committed result

The host selects a ticket inside an authorized view before starting the agent. It passes an immutable, field-limited fact into one Agent.run call. The tool receives that fact through RunContext. The model has no argument for changing the reader, choosing another key or opening a database. The typed output validator rejects a changed fact with ModelRetry. A local FunctionModel exercises the retry deterministically. The demo does not test a hosted model. For a direct status lookup, read the replica without invoking an agent.

The adapter uses Pydantic AI slim 1.107.10 as an optional host dependency. See the [tool context](https://pydantic.dev/docs/ai/api/pydantic-ai/tools/#runcontext), [output validator](https://pydantic.dev/docs/ai/api/pydantic-ai/agent/#output_validator) and [local model](https://pydantic.dev/docs/ai/api/models/function/#functionmodel) examples. Projection Kit itself has no AI runtime dependency.
