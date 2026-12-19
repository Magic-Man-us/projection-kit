"""Specialize the public wire models with the host's selection and record."""

import json

from examples.demo import Selection, Ticket
from examples.emissions import Change
from projection_kit.documents import WriteReceipt, WriteRequest
from projection_kit.emissions import Emission
from projection_kit.wire import ErrorEnvelope, RequestEnvelope, ResponseEnvelope

print(
    json.dumps(
        {
            "Emission": Emission[Change].model_json_schema(mode="serialization", by_alias=False),
            "WriteRequest": WriteRequest[Ticket].model_json_schema(),
            "WriteReceipt": WriteReceipt.model_json_schema(mode="serialization"),
            "SyncRequest": RequestEnvelope[Selection].model_json_schema(),
            "SyncResponse": ResponseEnvelope[Ticket].model_json_schema(mode="serialization"),
            "SyncError": ErrorEnvelope.model_json_schema(mode="serialization"),
        }
    )
)
