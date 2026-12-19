"""Bounded rendezvous between a frozen SSE snapshot and its one-use HTTP reply."""

import asyncio
import hashlib
import hmac
from collections.abc import AsyncGenerator, AsyncIterator, Mapping
from dataclasses import dataclass
from uuid import uuid4

from pydantic import BaseModel

from ..contracts.models import Cursor, Frame, Resume, Scope, continues_snapshot, specialize
from ..observability.signals import telemetry
from ..publication.live import Projection
from .bootstrap import build_index, seed_size
from .checkpoint import Restored
from .index import Index
from .limits import ANSWER_SECONDS, MAX_BYTES, MAX_INDEXED_PENDING, MAX_PENDING
from .protocol import Answer, Offer, Patch, Tree, difference

__all__: tuple[str, ...] = ()

type Pending = dict[tuple[str, str, str], tuple[bytes, asyncio.Future[Answer]]]


@dataclass(slots=True)
class Session:
    pending: Pending
    principal_digest: bytes
    verify: bool
    typed: bool = False
    refine: bool = False
    snapshot: str | None = None

    @classmethod
    def create(
        cls,
        pending: Pending,
        principal: str,
        verify: bool,
    ) -> "Session":
        return cls(pending, hashlib.sha256(principal.encode()).digest(), verify)

    @classmethod
    def negotiate(
        cls, pending: Pending, principal: str, headers: Mapping[str, str]
    ) -> "Session | None":
        """Bind repair capabilities to this authenticated request only."""
        mode = headers.get("x-projection-repair")
        session = (
            cls.create(pending, principal, mode in ("verify-v1", "py-verify-v1"))
            if mode in ("v1", "verify-v1", "py-v1", "py-verify-v1")
            else None
        )
        if session:
            session.typed = mode in ("py-v1", "py-verify-v1")
            session.refine = session.typed and headers.get("x-projection-refine") == "v1"
            session.snapshot = headers.get("x-projection-snapshot")
        return session

    def accept(self, answer: Answer) -> bool:
        """Resolve one pending reply only for its bound principal, nonce, request and channel."""
        entry = self.pending.get((answer.nonce, answer.request_id, answer.projection))
        if not entry or not hmac.compare_digest(entry[0], self.principal_digest) or entry[1].done():
            return False
        entry[1].set_result(answer)
        return True


def _size(message: BaseModel) -> int:
    """Uncompressed UTF-8 JSON bytes. Transport headers and framing are excluded."""
    return len(
        message.model_dump_json(round_trip=True, exclude_none=isinstance(message, Offer)).encode()
    )


def _patch[T: BaseModel](
    owner: Projection[T],
    receipt: Resume,
    summary: Index,
    peer: Answer,
    remaining: int,
    detail: Tree | None = None,
) -> Patch[T] | None:
    """Construct a patch from the frozen server view and a scoped reply.

    The remaining byte budget already accounts for every offer and answer.
    Only server-selected keys may supply payloads. Return None if the proof
    is unusable or the exact patch would cost as much as replacement.
    """
    selected = detail or summary.select(peer.prefixes)
    if selected is None or (diff := difference(selected, peer)) is None:
        return None
    payloads = [summary.payload(k) for k in diff[0]]
    if sum(map(len, payloads)) > min(MAX_BYTES, remaining - 1):
        return None
    upserts = tuple(owner.contracts.row.model_validate_json(raw) for raw in payloads)
    patch: Patch[T] = specialize(Patch, owner.contracts.model)(
        request_id=peer.request_id,
        projection=peer.projection,
        nonce=peer.nonce,
        resume=receipt,
        upserts=upserts,
        removes=tuple(diff[1]),
    )
    return patch if _size(patch) <= min(MAX_BYTES, remaining - 1) else None


async def repair[T: BaseModel](
    session: Session,
    name: str,
    rid: str,
    base: Cursor,
    owner: Projection[T],
    scope: Scope,
    receipt: Resume,
    source: Index | Restored[T] | tuple[Frame[T], AsyncIterator[Frame[T]]],
) -> AsyncGenerator[Offer | Patch[T] | Frame[T]]:
    """Reserve before buffering. A cold decline reuses the exact frozen frames."""
    if (
        len(session.pending) >= (MAX_PENDING if isinstance(source, tuple) else MAX_INDEXED_PENDING)
        or receipt.cursor.seq < base.seq
        or receipt.cursor.binding != base.binding
    ):
        telemetry()._count("repair_decisions", reason="ineligible")
        if isinstance(source, tuple):
            yield source[0]
        return
    nonce = uuid4().hex
    answer = asyncio.get_running_loop().create_future()
    session.pending[nonce, rid, name] = (session.principal_digest, answer)
    frames: list[Frame[T]] = []
    try:
        summary: Index | Restored[T] | None = None
        if not isinstance(source, tuple):
            summary = source
            size = source.size  # Sum of row JSON bytes is a lower bound on replacement.
        else:
            frame, stream = source
            size = count = 0
            while True:
                frames.append(frame)
                total = seed_size(frame, count, size)
                if total is None:
                    break
                count += len(frame.upserts)
                size = total
                if frame.commit_cursor is not None:
                    rows = (row for f in frames for row in f.upserts)
                    summary = await build_index(
                        owner, scope, frame.through.seq, rows, session.typed
                    )
                    break
                await asyncio.sleep(0)
                assert frame.chunk is not None
                nxt = await anext(stream)
                if not continues_snapshot(frame, nxt):
                    raise ValueError("inconsistent snapshot during repair")
                frame = nxt
        reason = "index_unavailable"
        if summary is not None:
            reason = "offer_cost"
            offer = Offer(
                request_id=rid,
                projection=name,
                nonce=nonce,
                base=base,
                through=receipt.cursor,
                root=summary.root,
                branches=summary.branches,
                detail={} if session.refine else None,
            )
            remaining = size
            detail: Tree | None = None
            for round_number in range(2):
                remaining -= _size(offer)
                if remaining <= 0:
                    reason = "offer_cost"
                    break
                telemetry()._count("repair_work", len(offer.branches), kind="offered_buckets")
                yield offer
                try:
                    peer = await asyncio.wait_for(answer, timeout=ANSWER_SECONDS)
                except TimeoutError:
                    reason = "timeout"
                    break
                if peer.decline:
                    reason = "declined"
                    break
                remaining -= _size(peer)
                if remaining <= 0:
                    reason = "answer_cost"
                    break
                if (round_number == 1) != (peer.kind == "detail-v1") or (
                    peer.kind == "refine-v1" and not session.refine
                ):
                    reason = "unexpected_reply"
                    break
                if isinstance(summary, Restored):
                    summary = await summary.select(peer.prefixes)
                    if summary is None:
                        reason = "source_unavailable"
                        break
                if peer.kind == "refine-v1":
                    coarse = summary.select(peer.prefixes)
                    if not coarse or not coarse.leaves:
                        reason = "source_unavailable"
                        break
                    detail = coarse.subdivide()
                    session.pending.pop((nonce, rid, name))
                    nonce = uuid4().hex
                    answer = asyncio.get_running_loop().create_future()
                    session.pending[nonce, rid, name] = (session.principal_digest, answer)
                    offer = offer.model_copy(update={"nonce": nonce, "detail": detail.branches})
                    continue
                patch = _patch(owner, receipt, summary, peer, remaining, detail)
                if patch is None:
                    reason = "patch_budget"
                    break
                telemetry()._count(
                    "repair_work", len(patch.upserts) + len(patch.removes), kind="patch_rows"
                )
                telemetry()._count("repair_decisions", reason="patch")
                yield patch
                return
        telemetry()._count("repair_decisions", reason=reason)
    finally:
        session.pending.pop((nonce, rid, name), None)
        answer.cancel()
    for frame in frames:
        yield frame
