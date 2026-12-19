"""Fixture host. Tests use synthetic reader names as the wire credential."""

from fastapi import Request
from fastapi.security import HTTPBearer

_scheme = HTTPBearer(auto_error=False)


async def identify(request: Request) -> str | None:
    value = await _scheme(request)
    return value.credentials if value else None
