"""Runnable local HTTP host. Replace the fixture and authorization callback in your application."""

import argparse
import asyncio
import os
from contextlib import nullcontext

import uvicorn

from examples.demo import Ticket, ticket_app
from examples.tickets import Fixture
from projection_kit import Settings, open_projection
from projection_kit.observability.logs import configure_logging
from projection_kit.observability.reporting import reporting


async def main() -> None:
    configure_logging()
    # This local demo bootstraps its own tables. Migrate separately in production.
    settings = Settings.model_validate_json(
        os.environ.get("PROJECTION_CONFIG", '{"backend":{"kind":"sqlite"}}')
    )
    token = os.environ["PROJECTION_TOKEN"].encode()
    signing_key = bytes.fromhex(os.environ["PROJECTION_SIGNING_HEX"])
    async with open_projection(Ticket, settings, source=Fixture(), initialize=True) as engine:
        app = ticket_app(engine, token, signing_key)
        server = uvicorn.Server(
            uvicorn.Config(
                app, host="127.0.0.1", port=8000, access_log=False, timeout_graceful_shutdown=5
            )
        )
        await server.serve()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--telemetry", action="store_true", help="Export metrics and traces using OTEL settings"
    )
    with reporting() if parser.parse_args().telemetry else nullcontext():
        asyncio.run(main())
