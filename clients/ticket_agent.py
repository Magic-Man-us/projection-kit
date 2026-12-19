"""Run a scoped Pydantic AI tool against committed local data without a provider."""

import asyncio
from contextlib import closing

from pydantic import BaseModel, ConfigDict
from pydantic_ai import Agent, ModelRetry, RunContext
from pydantic_ai.messages import (
    ModelMessage,
    ModelResponse,
    RetryPromptPart,
    ToolCallPart,
    ToolReturnPart,
)
from pydantic_ai.models.function import AgentInfo, FunctionModel

from examples.demo import Ticket, edit
from projection_kit import Scope
from projection_kit.publication.engine import Engine
from projection_kit.replica.sqlite import Replica
from projection_kit.storage.journal import Journal


class TicketFact(BaseModel):
    """Only the fields this host allows the model to see."""

    model_config = ConfigDict(frozen=True, extra="forbid")
    key: str
    status: str


agent = Agent(
    deps_type=TicketFact,
    output_type=TicketFact,
    instructions="Read the selected ticket and return exactly its key and current status.",
    retries=1,
)


@agent.tool
async def current_ticket(ctx: RunContext[TicketFact]) -> TicketFact:
    """Read the selected ticket from this turn's committed snapshot."""
    return ctx.deps


@agent.output_validator
async def check_fact(ctx: RunContext[TicketFact], result: TicketFact) -> TicketFact:
    """Never accept model-generated changes to projected facts."""
    if result != ctx.deps:
        raise ModelRetry("Use the exact ticket returned by current_ticket.")
    return result


async def main() -> None:
    scope = Scope(reader="demo", policy_version="1", topics=frozenset({"payments"}))
    with Journal(Ticket) as journal, closing(Replica(Ticket)) as local:
        engine = Engine(journal)
        engine.apply([edit("T1", 1, "open"), edit("T2", 1, "restricted", "other")])
        local.apply(engine.sync(scope, None))
        assert local.get("T2") is None
        row = local.get("T1")
        if row is None:
            raise LookupError("Ticket unavailable")
        selected = TicketFact(key=row.key, status=row.value.status)

    # Exercise tool dispatch, structured output and one rejected answer without network I/O.
    calls = 0

    async def respond(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        nonlocal calls
        calls += 1
        parts = [part for message in messages for part in message.parts]
        returned = [part for part in parts if isinstance(part, ToolReturnPart)]
        if not returned:
            return ModelResponse(parts=[ToolCallPart(info.function_tools[0].name, {})])
        fact = TicketFact.model_validate(returned[-1].content)
        assert fact == selected
        answer = fact.model_dump()
        if not any(isinstance(part, RetryPromptPart) for part in parts):
            answer["status"] = "invented"
        return ModelResponse(parts=[ToolCallPart(info.output_tools[0].name, answer)])

    result = await agent.run(
        "Check the selected ticket.", deps=selected, model=FunctionModel(respond)
    )
    assert calls == 3 and result.output == selected
    print(result.output.model_dump_json())


if __name__ == "__main__":
    asyncio.run(main())
