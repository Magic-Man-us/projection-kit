"""Specialize the public wire models with the host's selection and record."""

import json

from examples.demo import Selection, Ticket
from examples.emissions import Change
from projection_kit.contracts.wire import ErrorEnvelope, RequestEnvelope, ResponseEnvelope
from projection_kit.documents.models import WriteReceipt, WriteRequest
from projection_kit.emissions.events import Emission

schemas = {
    "Emission": Emission[Change].model_json_schema(mode="serialization", by_alias=False),
    "WriteRequest": WriteRequest[Ticket].model_json_schema(),
    "WriteReceipt": WriteReceipt.model_json_schema(mode="serialization"),
    "SyncRequest": RequestEnvelope[Selection].model_json_schema(),
    "SyncResponse": ResponseEnvelope[Ticket].model_json_schema(mode="serialization"),
    "SyncError": ErrorEnvelope.model_json_schema(mode="serialization"),
}
for name, schema in schemas.items():
    schema["title"] = name

# Keep exact integer bounds in the cross-language artifact.
print(json.dumps({"version": 1, "schemas": schemas}, ensure_ascii=False, indent=2))
