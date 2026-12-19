"""Opt-in write route for a Projection Kit FastAPI application."""

from collections.abc import Awaitable, Callable
from typing import Annotated

from pydantic import BaseModel

from ..contracts.errors import RevisionConflict, optional_dependency
from ..contracts.identity import IdentityError
from ..contracts.models import Contract, Key
from ..contracts.wire import ErrorEnvelope
from ..documents.models import WriteReceipt, WriteRequest
from ..documents.repository import DocumentRepository
from ..observability.middleware import Exchange
from .api import Identify, error_response, json_body

with optional_dependency("http,documents", "fastapi"):
    from fastapi import Depends, FastAPI, Request
    from fastapi.responses import JSONResponse
    from fastapi.routing import APIRoute

__all__ = ["Writer", "add_ingestion"]


class Writer(Contract):
    """Audit identity granted by the host after checking every operation.

    Args:
        actor: Authorized producer identity.
        tenant: Optional tenant for the restricted audit sink.
    """

    actor: Key
    tenant: Key | None = None


def add_ingestion[T: BaseModel](
    app: FastAPI,
    repository: DocumentRepository[T],
    authorize: Callable[[str, WriteRequest[T]], Awaitable[Writer | None]],
    *,
    identify: Identify,
    drain: Callable[[], Awaitable[int]] | None = None,
) -> None:
    """Register one fixed collection with an independent write permission check.

    Args:
        app: Projection Kit FastAPI application.
        repository: Installed document collection.
        authorize: Await authorize(principal, batch) after identification. Return
            a Writer only if every mutation is permitted. None rejects the whole batch.
        identify: Async FastAPI dependency returning a verified principal or None
            to reject the request. For direct request access, import Request from
            fastapi and declare async def identify(request: Request) -> str | None.
            Without the annotation FastAPI expects a query parameter named request.
        drain: Optional async callback after commit. If it fails, retry the
            identical batch with the same request ID to avoid a second write.

    Raises:
        ValueError: The collection path is already registered on this application.
    """
    path = f"/v1/collections/{repository.collection}/records"
    if any(isinstance(route, APIRoute) and route.path == path for route in app.routes):
        raise ValueError("collection already registered")

    async def ingest(
        request: Request,
        body: WriteRequest[T],
        principal: Annotated[str | None, Depends(identify)],
    ) -> WriteReceipt | JSONResponse:
        """Write one batch and return its request ID and revision range.

        Retry unchanged records with the same request ID. A conflicting reuse
        returns 409. Missing identity returns 401 and a refused write returns 403.
        Invalid documents or request parameters can return 422.
        """
        exchange: Exchange = request.state.projection_exchange
        exchange.envelope_id = body.request_id
        if not principal or not principal.strip():
            return error_response(
                401, ErrorEnvelope(request_id=body.request_id, code="unauthorized")
            )
        writer = await authorize(principal, body)
        if writer is None:
            return error_response(
                403, ErrorEnvelope(request_id=body.request_id, code="unauthorized")
            )
        exchange.authorize(writer.actor, writer.tenant, body, False, False)
        try:
            receipt = await repository.write(body)
        except (IdentityError, RevisionConflict) as exc:
            exchange.outcome = "invalid"
            status = 409 if isinstance(exc, RevisionConflict) else 422
            return error_response(
                status, ErrorEnvelope(request_id=body.request_id, code="invalid_request")
            )
        if drain is not None:
            await drain()
        return receipt

    ingest.__annotations__["body"] = json_body(repository.request)
    app.add_api_route(
        path,
        ingest,
        methods=["POST"],
        response_model=WriteReceipt,
        responses={status: {"model": ErrorEnvelope} for status in (401, 403, 409, 422, 500, 503)},
    )
