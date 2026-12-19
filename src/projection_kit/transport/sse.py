"""SSE serialization. Only deterministic row bodies can be shared across readers."""

from collections import OrderedDict
from sys import getsizeof
from weakref import WeakKeyDictionary

from pydantic import BaseModel

from ..contracts.models import Chunk, Frame, Key
from ..contracts.wire import ResponseMetadata
from ..observability.middleware import Exchange
from ..observability.signals import duration
from ..publication.live import LivePlan, SnapshotPage
from ..recovery.delivery import DeliveryPlan, Message
from ..recovery.protocol import Offer, Patch
from ..synchronization.receipts import sign

__all__: tuple[str, ...] = ()

# Per channel. Never retain a whole large transfer just for a lagging client.
_MAX_BODY_BYTES = 8 * 1024 * 1024
_MAX_CHUNKS = 256


class _Header(ResponseMetadata):
    """The projection tag is present only on named channels."""

    projection: Key | None = None


class EventEncoder[T: BaseModel]:
    def __init__(self, response_type: type[BaseModel], name: str, share_payloads: bool):
        self.response_type = response_type
        self.tag = {"projection": name} if name else {}
        self.share_payloads = share_payloads
        self._pages: OrderedDict[Chunk, tuple[str, int]] = OrderedDict()
        self._bytes = 0
        self.encoded: WeakKeyDictionary[LivePlan[T], str] = WeakKeyDictionary()

    def event(self, frame: Message[T], plan: DeliveryPlan[T], exchange: Exchange) -> str:
        if isinstance(frame, Offer):
            return f"event: repair_offer\ndata: {frame.model_dump_json(exclude_none=True)}\n\n"
        if isinstance(frame, Patch):
            exchange.pending = ("delta", len(frame.upserts) + len(frame.removes))
            return f"event: repair_patch\ndata: {frame.model_dump_json(round_trip=True)}\n\n"
        cursor = frame.commit_cursor
        resume = sign(plan.key, cursor) if cursor else None

        body: str | None
        if isinstance(frame, SnapshotPage):
            kind = "snapshot"
            body, count = self._page(frame)
        else:
            count = len(frame.upserts) + len(frame.removes)
            kind = "snapshot" if frame.start is None else ("delta" if count else "progress")
            body = (
                self._live_body(frame, plan)
                if self.share_payloads and plan.live and kind == "delta"
                else None
            )

        started = plan.reader.commit_started_ns if plan.reader and kind == "delta" else None
        exchange.pending = (kind, count)
        exclude = set() if started is not None else {"commit_started_ns"}
        metadata = dict(
            request_id=plan.request_id, resume=resume, commit_started_ns=started, **self.tag
        )
        if body is None:
            response = self.response_type(data=frame, **metadata)
            return f"event: projection\ndata: {response.model_dump_json(round_trip=True, exclude=exclude)}\n\n"

        # Only join Pydantic-produced JSON objects at their closing braces.
        # Even a hit gets a freshly validated header, cursor and signature.
        outer = _Header.model_validate(metadata).model_dump_json(
            exclude=exclude, exclude_unset=True, round_trip=True
        )[:-1]
        return "".join(
            (
                "event: projection\ndata: ",
                outer,
                ',"data":',
                body,
                ',"through":',
                frame.through.model_dump_json(),
                "}}\n\n",
            )
        )

    @staticmethod
    def _body(frame: Frame[T]) -> str:
        return frame.model_dump_json(exclude={"through"}, round_trip=True)[:-1]

    def _expire(self, snapshot: str) -> None:
        """The last reader releases the spool and all its remaining encoded bodies."""
        for chunk in list(self._pages):
            if chunk.snapshot == snapshot:
                self._bytes -= getsizeof(self._pages.pop(chunk)[0])

    def _page(self, page: SnapshotPage[T]) -> tuple[str, int]:
        """A unique spool ID already binds the writer, observed head and exact grants."""
        chunk = page.chunk
        if chunk in self._pages:
            self._pages.move_to_end(chunk)
            return self._pages[chunk]
        with duration("snapshot_encode"):
            frame = page.frame
            body = self._body(frame)
        result = (body, len(frame.upserts))
        size = getsizeof(body)
        if size <= _MAX_BODY_BYTES:
            while len(self._pages) >= _MAX_CHUNKS or self._bytes + size > _MAX_BODY_BYTES:
                self._bytes -= getsizeof(self._pages.popitem(last=False)[1][0])
            self._pages[chunk] = result
            self._bytes += size
            page.on_close.add(self._expire)
        return result

    def _live_body(self, frame: Frame[T], plan: DeliveryPlan[T]) -> str | None:
        shared = plan.engine._live_plan(plan.scope, frame)
        if shared is None:
            return None
        cached = self.encoded.get(shared)
        if cached is None:
            cached = self._body(frame)
            self.encoded[shared] = cached
        return cached
