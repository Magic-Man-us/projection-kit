"""Choose replay, repair or replacement for one authorized subscription."""

from collections.abc import AsyncGenerator
from contextlib import aclosing
from dataclasses import dataclass

from pydantic import BaseModel

from ..configuration.timing import StreamSettings
from ..contracts.models import Cursor, Frame, Scope
from ..publication.live import Projection, Reader, SnapshotPage
from ..synchronization.receipts import sign
from .bootstrap import prime
from .checkpoint import lookup
from .protocol import Offer, Patch
from .stream import Session, repair

__all__: tuple[str, ...] = ()

type Message[T: BaseModel] = Frame[T] | SnapshotPage[T] | Offer | Patch[T]


@dataclass(slots=True, repr=False)
class DeliveryPlan[T: BaseModel]:
    engine: Projection[T]
    name: str
    scope: Scope
    request_id: str
    key: bytes
    live: bool
    timing: StreamSettings
    position: Cursor | None
    session: Session | None
    reader: Reader | None = None

    def acknowledge(self, message: Message[T]) -> bool:
        """Retain the previous receipt during negotiation, never during replacement."""
        if isinstance(message, (Frame, SnapshotPage)):
            self.position = message.commit_cursor
        elif isinstance(message, Patch):
            self.position = message.resume.cursor
        else:
            return False
        self.session = None
        return self.position is not None

    def _frames(self, start: Cursor | None) -> AsyncGenerator[Frame[T]]:
        if self.live:
            if self.reader is not None:
                return self.engine._watch(self.scope, start, self.timing.heartbeat, self.reader)
            return self.engine.watch(self.scope, start, self.timing.heartbeat)
        return self.engine.catchup(self.scope, start)

    def messages(self, *, share_payloads: bool = False) -> AsyncGenerator[Message[T]]:
        """Defer SQL decoding only on an explicitly shareable initial replacement."""
        if self.name:
            self.engine.ensure_active()
        if self.session and self.position and self.session.snapshot == self.name.encode().hex():
            self.position = self.session = None
        if self.position is not None:
            return (
                self._recover(self.session, self.position)
                if self.session
                else self._frames(self.position)
            )

        pages = self.engine._snapshot_pages(self.scope) if share_payloads else None
        stream: AsyncGenerator[Frame[T] | SnapshotPage[T]]
        if pages is None:
            stream = self._frames(None)
        elif self.live:
            stream = self.engine._watch(
                self.scope, None, self.timing.heartbeat, self.reader or Reader(), pages
            )
        else:
            stream = pages
        return (
            prime(self.engine, self.scope, stream, self.session.typed) if self.session else stream
        )

    async def _recover(self, session: Session, base: Cursor) -> AsyncGenerator[Message[T]]:
        """Try an indexed exchange first. An abandoned offer leaves the old receipt in force."""
        if indexed := await self._indexed(session, base):
            async with aclosing(indexed):
                async for item in indexed:
                    yield item
                    del item
            # A failed exchange raises before this point. Retry it with a fresh nonce.
            # A completed exchange without a patch requires a full replacement.
            if self.session is not None:
                self.position = self.session = None
            elif not self.live:
                return

        start = None if self.session and self.session.verify else self.position
        async with aclosing(self._frames(start)) as stream:
            async for frame in stream:
                if self.session and frame.start is None:
                    parts = repair(
                        self.session,
                        self.name,
                        self.request_id,
                        base,
                        self.engine,
                        self.scope,
                        sign(self.key, frame.through),
                        (frame, stream),
                    )
                    async with aclosing(parts):
                        async for part in parts:
                            yield part
                            del part
                else:
                    yield frame
                del frame

    async def _indexed(self, session: Session, base: Cursor) -> AsyncGenerator[Message[T]] | None:
        """Pin a compatible view only for an expired replay interval or explicit verification."""
        if base.seq > self.engine.head or not (session.verify or self.engine._expired(base.seq)):
            return None
        cached = await lookup(self.engine, self.scope, session.typed)
        if cached is None:
            return None
        self.engine.ensure_active()
        frozen = Cursor(binding=self.engine.binding(self.scope), seq=self.engine.head)
        return repair(
            session,
            self.name,
            self.request_id,
            base,
            self.engine,
            self.scope,
            sign(self.key, frozen),
            cached,
        )
