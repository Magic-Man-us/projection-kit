import { Ajv2020 } from "ajv/dist/2020.js";
import formats from "ajv-formats";

/** Validate generated schemas strictly, including timezone-aware timestamps. */
export const ajv = new Ajv2020({ strict: true }).addKeyword("audit");
formats.default(ajv);

export function requireValid(condition: unknown): asserts condition {
  if (!condition) throw new Error("Invalid projection transfer");
}

/** Reject unsafe integers at any depth, including numbers in untyped JSON fields. */
export function checkNumbers(value: unknown): void {
  if (typeof value === "number") {
    requireValid(
      Number.isFinite(value) &&
        (!Number.isInteger(value) || Number.isSafeInteger(value)),
    );
  } else if (value !== null && typeof value === "object") {
    for (const item of Object.values(value)) checkNumbers(item);
  }
}

export function encodeRequest(input: unknown): string {
  // JSON.stringify would silently convert non-finite numbers to null.
  return JSON.stringify(input, (_, value: unknown) => {
    if (typeof value === "number") checkNumbers(value);
    return value;
  });
}
