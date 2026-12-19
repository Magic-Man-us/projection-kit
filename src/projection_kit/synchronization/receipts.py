"""Shared server-side receipt handling for single and multiplexed projections."""

import hmac

from ..contracts.models import Cursor, Resume

__all__: tuple[str, ...] = ()


def channel_key(secret: bytes, name: str) -> bytes:
    return hmac.digest(secret, b"projection:" + name.encode(), "sha256") if name else secret


def sign(key: bytes, cursor: Cursor) -> Resume:
    signature = hmac.digest(key, cursor.model_dump_json().encode(), "sha256").hex()
    return Resume(cursor=cursor, signature=signature)


def valid(key: bytes, receipt: Resume, binding: str) -> bool:
    return receipt.cursor.binding == binding and hmac.compare_digest(
        receipt.signature, sign(key, receipt.cursor).signature
    )
