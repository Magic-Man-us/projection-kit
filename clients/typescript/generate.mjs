import { execFileSync } from "node:child_process";
import { mkdir, writeFile } from "node:fs/promises";
import { compile } from "json-schema-to-typescript";

const bundle = execFileSync(process.env.PYTHON ?? "python", ["schemas.py"], {
  encoding: "utf8",
});
const { schemas } = JSON.parse(bundle);
// Keep the source spelling of 64-bit limits in the embedded schemas too.
// The compiler needs ordinary numbers, the serializer needs exact integers.
const exact = JSON.parse(bundle, (_key, value, context) =>
  Number.isInteger(value) && !Number.isSafeInteger(value)
    ? JSON.rawJSON(context.source)
    : value,
);
await mkdir("generated", { recursive: true });
for (const [name, schema] of Object.entries(schemas)) {
  const types = await compile(structuredClone(schema), name, {
    additionalProperties: true,
  });
  await writeFile(
    `generated/${name}.ts`,
    types + "\nexport const schema = " + JSON.stringify(exact.schemas[name]) + "\n",
  );
}
// Language-neutral artifact for the same host models as the generated client.
await writeFile(
  "generated/contracts.v1.json",
  bundle,
);
