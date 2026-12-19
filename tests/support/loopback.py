"""ASGI helpers for streaming tests."""

import asyncio

from starlette.types import Message, Receive

from examples.demo import serve as serve


def receive_once(body: bytes) -> Receive:
    """Deliver one ASGI request, then suspend until the disconnect listener is cancelled."""
    delivered = False

    async def receive() -> Message:
        nonlocal delivered
        if delivered:
            await asyncio.Event().wait()
        delivered = True
        return {"type": "http.request", "body": body, "more_body": False}

    return receive
