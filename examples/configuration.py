"""Run PROJECTION_BACKEND__KIND=sqlite python -m examples.configuration."""

import argparse
import asyncio
from pathlib import Path

from opentelemetry import metrics, trace
from pydantic import SecretStr
from pydantic_settings import BaseSettings, InitSettingsSource, PydanticBaseSettingsSource

from examples.tickets import Ticket, edit
from projection_kit import Settings, open_projection
from projection_kit.configuration.environment import EnvironmentSettings
from projection_kit.configuration.timing import StreamSettings
from projection_kit.observability.signals import Telemetry


class ServiceSettings(EnvironmentSettings):
    """Read PROJECTION_STREAM__* alongside the writer fields."""

    stream: StreamSettings = StreamSettings()


class MountedSettings(ServiceSettings):
    """Prefer a deployment credential over environment and dotenv values."""

    @classmethod
    def database_url(cls) -> SecretStr:
        """Replace this application hook with a synchronous secret manager lookup."""
        return SecretStr(Path("/run/secrets/writer-url").read_text(encoding="utf-8").strip())

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        credentials = InitSettingsSource(settings_cls, {"backend": {"url": cls.database_url()}})
        return init_settings, credentials, env_settings, dotenv_settings, file_secret_settings


async def publish(
    settings: Settings, meters: metrics.MeterProvider, traces: trace.TracerProvider
) -> None:
    """Use the application's providers for the writer and its children."""
    signals = Telemetry(meter_provider=meters, tracer_provider=traces)
    with signals.activate():
        async with open_projection(Ticket, settings) as writer:
            await writer.commit([edit("A", 1, "open")], mark=1)
            print(f"Committed sequence {writer.head}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--env-file", type=Path)
    parser.add_argument("--mounted-url", action="store_true")
    args = parser.parse_args()
    model = MountedSettings if args.mounted_url else ServiceSettings
    settings = model(_env_file=args.env_file)
    asyncio.run(publish(settings, metrics.get_meter_provider(), trace.get_tracer_provider()))


if __name__ == "__main__":
    main()
