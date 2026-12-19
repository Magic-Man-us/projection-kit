# Record fingerprints v1

A leaf compares one authorized row between the server and the Python workspace. Each new record write includes the binary digest in the same transaction. After replay expires, compatible peers can use [scoped repair](merkle.md#scoped-targeted-repair).

| Identifier | Question it answers |
| --- | --- |
| Projection name and row key | Which record changed? |
| Observation revision | Is this incoming source version newer for that key? |
| Scope binding and sequence | Through which projection commit is this replica current? |
| Leaf hash | Does this visible record have the same content? |

For example, the source can advance ticket T2 from revision 7 to 8. If its visible status changes, the projection might advance from sequence 100000 to 100001. Only T2 needs a new leaf. A source-only change can advance the revision without changing the leaf. Tickets and incidents can both use T2 as a key. Compare leaves only within one compatible projection, schema and authorization scope. Never share a root across different visible datasets or disclose hidden topic membership.

## Retrying a source revision

Round-trip checks compare every declared field in nested dataclasses, even fields marked `compare=False`. If a serializer drops a non-default value, registration of a query or storage of a row fails. Datetime comparisons use wall time and UTC offset, including datetimes nested inside set members and dictionary keys. Both occurrences of a repeated local hour can round-trip independently. If two distinct set members serialize to the same timestamp and decode as one member, the kit rejects the row before storage. Use a stable identifier to distinguish records that share a timestamp.

The writer compares native Python sets and frozensets by membership, including nested sets. It preserves list and tuple order and distinguishes JSON booleans from numbers. A higher source revision with identical visible data keeps the committed payload and produces no new sequence. This comparison applies to ingestion only. Keep a deterministic field serializer for unordered fields so independent processes emit the same arrays for wire fingerprints.

Workspace identities and document retries use the serialized field name when normalizing native sets, including explicit and generated aliases on standard dataclass fields. Lists and tuples retain their order. If an older client created a replica using a different set order, its first connection after upgrading may create a new file and synchronize again. Keep the old file until the new replica is ready.

## Stable sets in a host model

Use a Pydantic JSON serializer on each unordered field. This reusable annotation
keeps a frozen set in Python and emits sorted strings in JSON. Apply it to both
the publisher and the workspace. Lists such as the ordered steps stay untouched.

```python
from typing import Annotated

from pydantic import BaseModel, PlainSerializer

Labels = Annotated[frozenset[str], PlainSerializer(sorted, return_type=list[str], when_used="json")]


class Task(BaseModel):
    labels: Labels
    steps: list[str]
```

A set without a stable serializer can iterate differently after a restart. The
same records can then fail checkpoint verification. For structured members,
choose a stable ordering covering every serialized field. When changing an
existing serializer, start a new projection generation and rebuild its replicas
and checkpoints. A revision-only retry preserves the original stored bytes.
The v1 digest continues to cover arrays exactly as delivered.

## Encoding

Hash the UTF-8 bytes of the literal `projection-kit/leaf/v1`, one zero byte, then the encoded array `[key, topics, value]` with SHA-256. Return 64 lowercase hexadecimal characters. The input is a validated, already authorized Row. Do not add request IDs, source metadata, receipts or sequence numbers.

- Use Pydantic round-trip JSON-mode fields as delivered. An input alias resolves to the emitted field name. Excluded fields disappear. A missing output member differs from an explicit null. If the model materializes a default for both, they compare equal.
- Use compact JSON punctuation and string escaping, literal Unicode and no normalization. Reject lone surrogates. Sort object keys and distinct topics by UTF-16 code units. Arrays retain their order. Unordered model fields must use a deterministic serializer, as in the host model above.
- Write booleans and null as JSON literals. Encode each number as the unquoted letter n followed by 16 lowercase hex digits for its big-endian IEEE 754 binary64 bits. Normalize negative zero to positive zero. This avoids dependence on decimal printer conventions. The encoded stream is for hashing only.
- Reject nonfinite numbers and magnitudes above 9007199254740991. Project exact decimals and large identifiers as strings. Require deterministic, lossless JSON serialization. Unsupported values must bypass repair and use ordinary synchronization.

## Verification

[Python tests](../tests/recovery/test_fingerprints.py) verify the [canonical records](../tests/recovery/records.json) across hash seeds.

```sh
for seed in 1 423; do
  PYTHONHASHSEED=$seed uv run --locked --all-extras python -m pytest tests/recovery/test_fingerprints.py
done
```

## Indexing

The [Merkle walkthrough](merkle.md#follow-one-edit) traces a single edit from leaf to root. Placement depends only on the key so a status edit never moves a leaf. The durable leaves are stored with each record. An indexed replica also persists summaries grouped by the first byte of the key hash.
