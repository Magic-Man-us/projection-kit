import assert from "node:assert/strict";
import { test } from "node:test";
import { execFileSync } from "node:child_process";
import { parseEmission } from "../client.ts";
import { ajv } from "../validation.ts";

test("validate standard wire formats and reject unknown formats", () => {
  for (const [format, valid, invalid] of [
    ["date-time", "2026-12-17T14:30:00.123456+01:00", "2026-12-17T14:30:00"],
    ["date", "2024-02-29", "2025-02-29"],
    ["uuid", "00a31855-7cc9-4c51-8c8a-4448355bd673", "not-a-uuid"],
  ]) {
    const accepts = ajv.compile({ type: "string", format });
    assert.ok(accepts(valid));
    assert.ok(!accepts(invalid));
  }
  assert.throws(() => ajv.compile({ type: "string", format: "unregistered" }));
});

test("accept the Python emission example and reject inconsistent events", () => {
  const output = execFileSync(
    process.env.PYTHON ?? "python",
    ["-m", "examples.emissions"],
    { encoding: "utf8" },
  );
  const events = output
    .trim()
    .split("\n")
    .map((line) => parseEmission(JSON.parse(line)));
  assert.deepEqual(
    events.map((event) => event.changes),
    [{ state: "queued" }, { state: "passed" }, null],
  );
  const first = events[0];
  for (const invalid of [
    { changes: null },
    { changes: {} },
    { changes: { state: 7 } },
    { changes: { state: "ok", notes: "private" } },
    { event_type: "record.removed" },
    { schema_version: 2 },
    { delivery_id: 2 ** 53 },
  ])
    assert.throws(
      () => parseEmission({ ...first, ...invalid }),
      /Invalid projection/,
    );
});
