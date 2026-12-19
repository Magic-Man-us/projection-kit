import {
  ajv,
  checkNumbers,
  encodeRequest,
  requireValid,
} from "./validation.ts";
import {
  schema as emissionSchema,
  type Emission,
} from "./generated/Emission.ts";
import { EventSourceParserStream } from "eventsource-parser/stream";
import {
  schema as requestSchema,
  type SyncRequest,
} from "./generated/SyncRequest.ts";
import {
  schema as responseSchema,
  type SyncResponse,
  type Cursor,
} from "./generated/SyncResponse.ts";
import {
  schema as errorSchema,
  type SyncError,
} from "./generated/SyncError.ts";

import {
  schema as writeSchema,
  type WriteRequest,
} from "./generated/WriteRequest.ts";
import {
  schema as receiptSchema,
  type WriteReceipt,
} from "./generated/WriteReceipt.ts";

const isEmission = ajv.compile<Emission>(emissionSchema);
const isRequest = ajv.compile<SyncRequest>(requestSchema);
const isResponse = ajv.compile<SyncResponse>(responseSchema);
const isError = ajv.compile<SyncError>(errorSchema);
const isWrite = ajv.compile<WriteRequest>(writeSchema);
const isReceipt = ajv.compile<WriteReceipt>(receiptSchema);
const maxBytes = 16 * 1024 * 1024;

function same(a: Cursor, b: Cursor) {
  return a.binding === b.binding && a.seq === b.seq;
}

/** Check a decoded v1 event before the receiver applies or deduplicates it. */
export function parseEmission(value: unknown): Emission {
  requireValid(isEmission(value) && value.schema_version === 1);
  checkNumbers(value);
  requireValid(
    value.event_type === "record.removed"
      ? value.changes === null
      : value.changes !== null && Object.keys(value.changes).length > 0,
  );
  return value;
}

export class SyncFailure extends Error {
  readonly retryable: boolean;
  readonly status?: number;
  constructor(error: SyncError, status?: number) {
    super(error.code);
    this.status = status;
    this.retryable = error.retryable ?? false;
  }
}

function fail(value: unknown, id: string, status?: number): never {
  requireValid(
    isError(value) && (value.request_id == null || value.request_id === id),
  );
  throw new SyncFailure(value, status);
}

type RequestOptions = {
  fetch?: typeof fetch;
  headers?: HeadersInit;
  signal?: AbortSignal;
};

async function post(
  endpoint: string | URL,
  body: string,
  id: string,
  accept: string,
  options: RequestOptions,
) {
  const headers = new Headers(options.headers);
  headers.set("content-type", "application/json");
  headers.set("accept", accept);
  const response = await (options.fetch ?? fetch)(endpoint, {
    method: "POST",
    body,
    headers,
    signal: options.signal,
    redirect: "error",
  });
  const mime = response.headers
    .get("content-type")
    ?.split(";")[0]
    .trim()
    .toLowerCase();
  if (!response.body || mime !== (response.ok ? accept : "application/json")) {
    await response.body?.cancel();
    throw new Error("Unexpected projection response: " + response.status);
  }
  let received = 0;
  const bounded = response.body.pipeThrough(
    new TransformStream<Uint8Array<ArrayBuffer>, BufferSource>({
      transform(bytes, controller) {
        received += bytes.length;
        if (received > maxBytes)
          throw new Error("Projection transfer exceeds size limit");
        controller.enqueue(bytes);
      },
    }),
  );
  if (!response.ok)
    fail(await new Response(bounded).json(), id, response.status);
  return bounded;
}

/**
 * Submit one atomic batch to an authorized collection. Null deletes a document.
 * On ambiguous failure retry the identical batch only within receipt retention.
 * The returned revisions describe source writes, never reader progress.
 */
export async function writeDocuments(
  endpoint: string | URL,
  input: WriteRequest,
  options: RequestOptions = {},
): Promise<WriteReceipt> {
  // Capture values once. Reject function properties and strip custom prototypes
  // before serialization so a toJSON hook cannot manufacture a deletion.
  const batch = structuredClone(input);
  requireValid(isWrite(batch));
  const body = encodeRequest(batch);
  const request: unknown = JSON.parse(body);
  requireValid(isWrite(request));
  requireValid(
    request.records.every(
      (record, index) =>
        (record.value === null) === (batch.records[index].value === null),
    ),
  );
  const keys = new Set(request.records.map((record) => record.key));
  requireValid(keys.size === request.records.length);
  const stream = await post(
    endpoint,
    body,
    request.request_id,
    "application/json",
    options,
  );
  const receipt: unknown = await new Response(stream).json();
  requireValid(
    isReceipt(receipt) &&
      receipt.request_id === request.request_id &&
      Number.isSafeInteger(receipt.first) &&
      Number.isSafeInteger(receipt.last) &&
      receipt.first > 0 &&
      receipt.last - receipt.first === keys.size - 1,
  );
  return receipt;
}

/**
 * Fetch one finite transfer. Install rows and receipts atomically.
 * An empty result means only previously committed deltas were received.
 */
export async function catchUp(
  endpoint: string | URL,
  input: Omit<SyncRequest, "live" | "include_catalog">,
  options: RequestOptions = {},
): Promise<readonly SyncResponse[]> {
  const body = encodeRequest({
    ...input,
    live: false,
    include_catalog: false,
  });
  const request: unknown = JSON.parse(body);
  requireValid(isRequest(request));
  let cursor = request.resume?.cursor;
  const bounded = await post(
    endpoint,
    body,
    request.request_id,
    "text/event-stream",
    options,
  );
  // SSE parsers silently discard a partial last event. A finite transfer must end cleanly.
  let tail = "";
  const events = bounded
    .pipeThrough(new TextDecoderStream("utf-8", { fatal: true }))
    .pipeThrough(
      new TransformStream<string, string>({
        transform(text, controller) {
          tail = (tail + text).slice(-4);
          controller.enqueue(text);
        },
        flush() {
          requireValid(/(?:\r?\n){2}$/.test(tail));
        },
      }),
    )
    .pipeThrough(
      new EventSourceParserStream({
        onError: "terminate",
        maxBufferSize: maxBytes,
      }),
    );
  const frames: SyncResponse[] = [];
  const keys = new Set<string>();
  let transfer: string | undefined;
  let receivedReplay = false;
  for await (const event of events) {
    const value: unknown = JSON.parse(event.data);
    if (event.event === "error") fail(value, request.request_id);
    requireValid(
      event.event === "projection" &&
        isResponse(value) &&
        value.request_id === request.request_id,
    );
    const { data, resume } = value;
    const { chunk, start, through, upserts, removes = [] } = data;
    // Optional nanosecond telemetry sits outside the frame.
    checkNumbers(data);
    let replay = false;
    if (start === null) {
      requireValid(!receivedReplay);
      requireValid(!removes.length);
      requireValid(
        !cursor ||
          (cursor.binding === through.binding && cursor.seq <= through.seq),
      );
      if (frames.length) {
        requireValid(
          transfer &&
            chunk?.snapshot === transfer &&
            same(frames[0].data.through, through),
        );
      }
      requireValid(!chunk || chunk.index === frames.length);
      transfer = chunk && !chunk.final ? chunk.snapshot : undefined;
    } else {
      requireValid(
        !transfer && !chunk && cursor && through.binding === cursor.binding,
      );
      requireValid(
        start < through.seq ||
          (start === through.seq && !upserts.length && !removes.length),
      );
      // Replica.apply ignores stale and already committed changes. Validate the
      // entire frame and its receipt before dropping it, even on a retry.
      replay =
        through.seq < cursor.seq ||
        (through.seq === cursor.seq && start < through.seq);
      requireValid(replay || start === cursor.seq);
      keys.clear();
    }
    for (const key of [...upserts.map((row) => row.key), ...removes]) {
      requireValid(!keys.has(key));
      keys.add(key);
    }
    if (transfer) requireValid(resume === null);
    else {
      requireValid(resume && same(resume.cursor, through));
      if (replay) {
        receivedReplay = true;
        continue;
      }
      cursor = through;
    }
    frames.push(value);
  }
  requireValid((frames.length || receivedReplay) && !transfer);
  return frames;
}
