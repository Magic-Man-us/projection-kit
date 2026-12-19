import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { catchUp } from "../client.ts";

test("v1 sync fixtures match Python validation and committed SQLite state", async () => {
  const frozen = readFileSync("test/sync.v1.json", "utf8");
  assert.equal(
    execFileSync(process.env.PYTHON ?? "python", ["test/vectors.py"], {
      encoding: "utf8",
    }),
    frozen,
  );
  const { snapshot, cases, expected } = JSON.parse(frozen);
  const read = (
    event: unknown,
    resume?: NonNullable<Parameters<typeof catchUp>[1]["resume"]>,
  ) =>
    catchUp(
      "/v1/sync",
      { request_id: "demo", data: { team: "payments" }, resume },
      {
        fetch: async () =>
          new Response(
            "event: projection\ndata: " + JSON.stringify(event) + "\n\n",
            { headers: { "content-type": "text/event-stream" } },
          ),
      },
    );
  const [first] = await read(snapshot);
  for (const [name, event] of Object.entries(cases)) {
    const result = read(event, first.resume!);
    if (expected[name] === null) {
      await assert.rejects(result, /Invalid projection/, name);
      continue;
    }
    const frames = await result;
    if (name === "already applied" || name === "old heartbeat")
      assert.equal(frames.length, 0, name);
    const [next = first] = frames;
    const rows = new Map(first.data.upserts.map((row) => [row.key, row.value]));
    if (next.data.start === null) rows.clear();
    for (const key of next.data.removes ?? []) rows.delete(key);
    for (const row of next.data.upserts) rows.set(row.key, row.value);
    assert.deepEqual(
      { seq: next.resume?.cursor.seq, status: rows.get("T1")?.status ?? null },
      expected[name],
      name,
    );
  }
});

test("v1 bundle matches a fresh export of every host schema", () => {
  const schemas = JSON.parse(
    execFileSync(process.env.PYTHON ?? "python", ["schemas.py"], {
      encoding: "utf8",
    }),
  );
  for (const name of Object.keys(schemas)) schemas[name].title = name;
  assert.equal(
    readFileSync("generated/contracts.v1.json", "utf8"),
    JSON.stringify({ version: 1, schemas }, null, 2) + "\n",
  );
});
