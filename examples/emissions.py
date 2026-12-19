"""Run python -m examples.emissions with the base package and no external services."""

import asyncio

from pydantic import BaseModel

from projection_kit import Observation, Scope, open_projection
from projection_kit.contracts.adapters import ModelAdapter
from projection_kit.destinations.delivery import deliver
from projection_kit.emissions.delivery import EmissionDestination
from projection_kit.emissions.events import Emission


class Build(BaseModel):
    state: str
    notes: str


class Change(BaseModel, frozen=True, strict=True, extra="forbid"):
    state: str


async def main() -> None:
    async def publish(event: Emission[Change]) -> None:
        print(event.model_dump_json())

    adapter = ModelAdapter(source=Build, key=lambda _: "B1", topics=lambda _: {"team"})
    scope = Scope(reader="example", topics=frozenset({"team"}), policy_version="1")
    destination = EmissionDestination(model=Change, publish=publish, projection="builds")
    async with open_projection(Build) as writer:
        for version, state in enumerate(("queued", "passed"), 1):
            await writer.commit(
                [adapter.adapt(Build(state=state, notes="private"), revision=version)]
            )
            await deliver(writer, scope, destination)
        await writer.commit([Observation[Build](key="B1", revision=3, row=None)])
        await deliver(writer, scope, destination)


if __name__ == "__main__":
    asyncio.run(main())
