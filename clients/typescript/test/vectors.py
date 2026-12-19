"""Build deterministic, synthetic v1 sync cases using the Python replica as oracle."""

import json
from typing import Any

from pydantic import ValidationError

from examples.demo import Ticket
from projection_kit.contracts.errors import ReplayError
from projection_kit.contracts.wire import ResponseEnvelope
from projection_kit.replica.sqlite import Replica


def event(seq: int, start: int | None, status: str | None) -> dict[str, Any]:
    cursor = {"binding": "demo", "seq": seq}
    row = {"key": "T1", "topics": ["payments"], "value": {"status": status}}
    return {
        "request_id": "demo",
        "resume": {"cursor": cursor, "signature": "0" * 64},
        "data": {
            "start": start,
            "through": cursor,
            "upserts": [row] if status else [],
            "removes": ["T1"] if start is not None and start != seq and status is None else [],
        },
    }


def vectors() -> dict[str, Any]:
    first = event(1, None, "opén")
    duplicate = event(2, 1, "done")
    duplicate["data"]["removes"] = ["T1"]
    wrong_receipt = event(1, 0, "old")
    wrong_receipt["resume"]["cursor"] = {"binding": "demo", "seq": 2}
    crossed = event(1, 0, "old")
    crossed["data"]["through"]["binding"] = "other"
    cases = {
        "already applied": event(1, 0, "old"),
        "old heartbeat": event(0, 0, None),
        "crossed replay": crossed,
        "bad replay receipt": wrong_receipt,
        "current heartbeat": event(1, 1, None),
        "largest exact revision": event(2**53 - 1, 1, "last"),
        "update": event(2, 1, "done"),
        "remove": event(2, 1, None),
        "empty replacement": event(2, None, None),
        "gap": event(3, 2, "late"),
        "duplicate": duplicate,
        "backwards": event(2, 3, "early"),
    }
    results: dict[str, dict[str, int | str | None] | None] = {}
    for name, candidate in cases.items():
        with Replica(Ticket) as replica:
            for raw in (first, candidate):
                try:
                    frame = ResponseEnvelope[Ticket].model_validate_json(json.dumps(raw))
                    replica.apply(frame.data, resume=frame.resume)
                except (ReplayError, ValidationError):
                    if raw is first:
                        raise
                    break
            else:
                row = replica.get("T1")
                assert replica.cursor
                results[name] = {
                    "seq": replica.cursor.seq,
                    "status": row.value.status if row else None,
                }
                continue
            results[name] = None
    return {"version": 1, "snapshot": first, "cases": cases, "expected": results}


if __name__ == "__main__":
    print(json.dumps(vectors(), sort_keys=True, indent=2))
