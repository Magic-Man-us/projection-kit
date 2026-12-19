import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { catchUp } from "../client.ts";

const [snapshot, replay]: string[] = JSON.parse(
  execFileSync(process.env.PYTHON ?? "python", ["test/publisher.py"], {
    encoding: "utf8",
  }),
);
const request = { request_id: "demo", data: { team: "payments" } };
function serve(text: string, status = 200): typeof fetch {
  return async (_, init) => {
    assert.equal(init?.method, "POST");
    assert.equal(JSON.parse(String(init?.body)).live, false);
    const bytes = new TextEncoder().encode(text);
    return new Response(
      new ReadableStream({
        start(controller) {
          for (const byte of bytes) controller.enqueue(Uint8Array.of(byte));
          controller.close();
        },
      }),
      {
        status,
        headers: { "content-type": "text/event-stream; charset=utf-8" },
      },
    );
  };
}
test("scoped Python snapshot and signed replay across fragmented UTF-8", async () => {
  const first = await catchUp("/v1/sync", request, { fetch: serve(snapshot) });
  assert.deepEqual(
    first[0].data.upserts.map((r) => [r.key, r.value.status]),
    [["T1", "opén"]],
  );
  const resume = first[0].resume!;
  const next = await catchUp(
    "/v1/sync",
    { ...request, resume },
    {
      fetch: async (url, init) => {
        assert.deepEqual(JSON.parse(String(init?.body)).resume, resume);
        return serve(replay)(url, init);
      },
    },
  );
  assert.equal(next[0].data.start, resume.cursor.seq);
  assert.equal(next[0].data.upserts[0].value.status, "done");
});

function frame() {
  return JSON.parse(snapshot.split("data: ")[1]);
}
function emit(value: unknown) {
  return "event: projection\ndata: " + JSON.stringify(value) + "\n\n";
}
test("chunk ordering, duplicate keys and atomic completion", async () => {
  const start = frame();
  start.data.chunk = { snapshot: "one", index: 0, final: false };
  start.resume = null;
  const end = frame();
  end.data.chunk = { snapshot: "one", index: 1, final: true };
  const read = (s: string) => catchUp("/v1/sync", request, { fetch: serve(s) });
  await assert.rejects(read(emit(start)));
  await assert.rejects(read(emit(end)));
  await assert.rejects(read(emit(start) + emit(end)));
  end.data.upserts[0].key = "T2";
  assert.equal((await read(emit(start) + emit(end))).length, 2);
  end.data.chunk.snapshot = "other";
  await assert.rejects(read(emit(start) + emit(end)));
});
test("reject invalid application data, receipts, stale positions and denial", async () => {
  for (const edit of [
    (v: ReturnType<typeof frame>) => (v.data.upserts[0].value.status = 4),
    (v: ReturnType<typeof frame>) => (v.request_id = "wrong"),
    (v: ReturnType<typeof frame>) => v.resume.cursor.seq++,
    (v: ReturnType<typeof frame>) =>
      (v.data.through.seq = v.resume.cursor.seq = 2 ** 53),
    (v: ReturnType<typeof frame>) => (v.data.removes = ["T1"]),
  ]) {
    const f = frame();
    edit(f);
    await assert.rejects(
      catchUp("/v1/sync", request, { fetch: serve(emit(f)) }),
      /Invalid projection/,
    );
  }
  await assert.rejects(catchUp("/v1/sync", request, { fetch: serve(replay) }));
  await assert.rejects(
    catchUp("/v1/sync", request, {
      fetch: serve(
        snapshot + 'event: error\ndata: {"code":"access_changed"}\n\n',
      ),
    }),
    /access_changed/,
  );
  await assert.rejects(catchUp("/v1/sync", request, { fetch: serve("", 403) }));
});
test("a partial last event cannot expose earlier frames", async () => {
  await assert.rejects(
    catchUp("/v1/sync", request, {
      fetch: serve(snapshot + "event: error\ndata: {"),
    }),
  );
});
test("structured HTTP denial preserves the retry policy", async () => {
  await assert.rejects(
    catchUp("/v1/sync", request, {
      fetch: async () =>
        Response.json(
          { code: "invalid_cursor", retryable: false },
          { status: 409 },
        ),
    }),
    { message: "invalid_cursor", retryable: false },
  );
});

test("replacement snapshots cannot cross readers or regress committed progress", async () => {
  const { resume } = frame();
  for (const cursor of [
    { ...resume.cursor, binding: "another-reader" },
    { ...resume.cursor, seq: resume.cursor.seq + 1 },
  ]) {
    await assert.rejects(
      catchUp(
        "/v1/sync",
        { ...request, resume: { ...resume, cursor } },
        { fetch: serve(snapshot) },
      ),
    );
  }
});

test("a repeated signed delta cannot reapply rows or move the receipt backwards", async () => {
  const { resume } = frame();
  const read = (body: string) =>
    catchUp("/v1/sync", { ...request, resume }, { fetch: serve(body) });
  const [update] = await read(replay);
  const later = structuredClone(update);
  later.data.start = update.data.through.seq;
  later.data.through.seq++;
  later.resume!.cursor.seq++;
  assert.deepEqual(await read(replay + replay + emit(later) + replay), [
    update,
    later,
  ]);
  assert.deepEqual(
    await catchUp(
      "/v1/sync",
      { ...request, resume: update.resume },
      { fetch: serve(replay) },
    ),
    [],
  );
  const malformed = structuredClone(update);
  malformed.data.removes = [malformed.data.upserts[0].key];
  await assert.rejects(read(replay + emit(malformed)), /Invalid projection/);
  await assert.rejects(
    read(replay + replay + "event: projection\ndata: {"),
    /Invalid projection/,
  );
  await assert.rejects(read(""), /Invalid projection/);
});

test("reject rounded application integers without treating timing as progress", async () => {
  const value = frame();
  value.commit_started_ns = 1800000000000000000;
  value.data.upserts[0].value.counts = [Number.MAX_SAFE_INTEGER, 0.5];
  const wire = emit(value);
  await catchUp("/v1/sync", request, { fetch: serve(wire) });
  for (const number of ["9007199254740993", "-9007199254740993", "1e400"]) {
    await assert.rejects(
      catchUp("/v1/sync", request, {
        fetch: serve(wire.replace("9007199254740991", number)),
      }),
      /Invalid projection/,
    );
  }
});
