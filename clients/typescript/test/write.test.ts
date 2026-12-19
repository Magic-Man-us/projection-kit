import type { WriteRequest } from "../generated/WriteRequest.ts";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { writeDocuments } from "../client.ts";

const endpoint = "/v1/collections/tickets/records";
const put = { key: "T1", value: { status: "open" } };
const batch: WriteRequest = { request_id: "one", records: [put] };

test("Python ingestion, lost response, conflict, denial, deletion and expiry", async (t) => {
  const dir = mkdtempSync(join(tmpdir(), "projection-"));
  t.after(() => rmSync(dir, { recursive: true, force: true }));
  let stored: string | null = null;
  let lost = true;
  const options = {
    headers: { authorization: "Bearer producer" },
    fetch: async (path: RequestInfo | URL, init?: RequestInit) => {
      assert.equal(init?.method, "POST");
      const headers = Object.fromEntries(new Headers(init.headers));
      const result = JSON.parse(
        execFileSync(
          process.env.PYTHON ?? "python",
          ["test/ingest.py", join(dir, "test.db")],
          {
            input: JSON.stringify({ path, headers, body: init.body }),
            encoding: "utf8",
          },
        ),
      );
      stored = result.stored;
      if (lost) {
        lost = false;
        assert.equal(result.status, 200);
        throw new Error("lost response");
      }
      return Response.json(result.body, { status: result.status });
    },
  };
  await assert.rejects(
    writeDocuments(endpoint, batch, options),
    /lost response/,
  );
  assert.equal(stored, "open");
  const receipt = await writeDocuments(endpoint, batch, options);
  assert.deepEqual(receipt, { request_id: "one", first: 1, last: 1 });
  const remove = { key: "T1", value: null };
  await assert.rejects(
    writeDocuments(endpoint, { ...batch, records: [remove] }, options),
    { message: "invalid_request", status: 409 },
  );
  await assert.rejects(
    writeDocuments(
      endpoint,
      {
        request_id: "denied",
        records: [remove, { ...put, key: "private" }],
      },
      options,
    ),
    { message: "unauthorized", status: 403 },
  );
  assert.equal(stored, "open");
  assert.equal(
    (
      await writeDocuments(
        endpoint,
        {
          request_id: "two",
          records: [remove],
        },
        options,
      )
    ).first,
    2,
  );
  assert.equal(stored, null);
  // Deliberately replay after pruning to demonstrate the limit of deduplication.
  assert.equal((await writeDocuments(endpoint, batch, options)).first, 3);
  assert.equal(stored, "open");
});

test("reject malformed batches before sending and mismatched receipts after sending", async () => {
  let calls = 0;
  const ok = { request_id: "one", first: 1, last: 1 };
  for (const records of [
    [],
    [put, put],
    [{ key: "T1" }],
    Array(501).fill(put),
  ]) {
    await assert.rejects(
      writeDocuments(endpoint, { ...batch, records } as WriteRequest, {
        fetch: async () => {
          calls++;
          return Response.json(ok);
        },
      }),
      /Invalid projection/,
    );
  }
  assert.equal(calls, 0);
  for (const change of [
    { request_id: "other" },
    { first: 0 },
    { last: 2 },
    { first: 2 ** 53, last: 2 ** 53 },
    { last: null },
  ]) {
    await assert.rejects(
      writeDocuments(endpoint, batch, {
        fetch: async () => Response.json({ ...ok, ...change }),
      }),
      /Invalid projection/,
    );
  }
});

test("serialization cannot turn a replacement into a deletion or retarget a batch", async () => {
  let sent = false;
  const deletion = { key: "T1", value: null };
  for (const input of [
    { ...batch, toJSON: () => ({ ...batch, records: [deletion] }) },
    { ...batch, records: [{ ...put, toJSON: () => deletion }] },
    {
      ...batch,
      records: [{ ...put, value: { status: "open", toJSON: () => null } }],
    },
    { ...batch, records: [{ ...put, value: Number.NaN }] },
  ]) {
    await assert.rejects(
      writeDocuments(endpoint, input as WriteRequest, {
        fetch: async () => {
          sent = true;
          return Response.json({ request_id: "one", first: 1, last: 1 });
        },
      }),
    );
  }
  assert.equal(sent, false);
});

test("a mixed batch needs an exact, safe inclusive receipt", async () => {
  const mixed: WriteRequest = {
    ...batch,
    records: [put, { key: "T2", value: null }],
  };
  const last = Number.MAX_SAFE_INTEGER;
  const send = (first: number) =>
    writeDocuments(endpoint, mixed, {
      fetch: async (_, init) => {
        assert.deepEqual(JSON.parse(String(init?.body)), mixed);
        return Response.json({ request_id: mixed.request_id, first, last });
      },
    });
  assert.equal((await send(last - 1)).last, last);
  await assert.rejects(send(last), /Invalid projection/);
  await assert.rejects(send(last - 2), /Invalid projection/);
});

test("reject unsafe numbers in nested values before sending a write", async () => {
  let calls = 0;
  for (const count of [2 ** 53, -(2 ** 53), Infinity, NaN]) {
    const value = { status: "open", stats: [{ count }] };
    await assert.rejects(
      writeDocuments(
        endpoint,
        {
          request_id: "nested",
          records: [{ key: "T1", value }],
        },
        {
          fetch: async () => {
            calls++;
            return Response.json({ request_id: "nested", first: 1, last: 1 });
          },
        },
      ),
      /Invalid projection/,
    );
  }
  assert.equal(calls, 0);
});
