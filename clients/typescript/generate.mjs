import { execFileSync } from "node:child_process";
import { mkdir, writeFile } from "node:fs/promises";
import { compile } from "json-schema-to-typescript";

const schemas = JSON.parse(
  execFileSync(process.env.PYTHON ?? "python", ["schemas.py"], {
    encoding: "utf8",
  }),
);
await mkdir("generated", { recursive: true });
for (const [name, schema] of Object.entries(schemas)) {
  schema.title = name;
  const types = await compile(structuredClone(schema), name, {
    additionalProperties: true,
  });
  await writeFile(
    `generated/${name}.ts`,
    types + "\nexport const schema = " + JSON.stringify(schema) + "\n",
  );
}
// Language-neutral artifact for the same host models as the generated client.
await writeFile(
  "generated/contracts.v1.json",
  JSON.stringify({ version: 1, schemas }, null, 2) + "\n",
);
