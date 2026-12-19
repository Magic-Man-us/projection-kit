# Projection Kit

[![Unit tests](https://github.com/Magic-Man-us/projection-kit/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/Magic-Man-us/projection-kit/actions/workflows/tests.yml)

[Quick start](#quick-start) · [Installation](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/getting-started.md#install-outside-the-repository) · [Examples](https://github.com/Magic-Man-us/projection-kit/tree/main/examples/) · [API reference](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/reference.md) · [LLM quickstart](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/llm-quickstart.md) · [llms.txt](https://github.com/Magic-Man-us/projection-kit/blob/main/llms.txt)

**Projection Kit keeps a local copy of the records each user can access and updates it as things change.**

Your Python app fetches the data, defines the public fields and decides who can see each record. Projection Kit delivers changes to the workspace and catches up after a disconnect.

## Why use it?

Imagine a support system with 100,000 tickets. A dashboard and an agent both need the same team’s queue. They can share one subscription and read from the same local SQLite database.

| When you… | What happens |
| --- | --- |
| Open the queue | The workspace receives matching tickets the user can access. |
| Filter, sort, page or open a ticket | The workspace reads locally. No extra request goes to the publisher. |
| Close a ticket | Once your app publishes the change, the ticket drops out of the live open list. |
| Reconnect | The workspace catches up from its saved position or gets a fresh copy if needed. |

## Quick start

**Upgrading to 0.7.0?** Review the [breaking Python API changes](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/reference.md#upgrading-to-070) and check managed PostgreSQL column mappings before restarting senders.

With Python 3.12+ and [uv](https://docs.astral.sh/uv/getting-started/installation/), install the base package with `uv add projection-kit`. For the ticket service and workspace, use `uv add "projection-kit[client,http]"`.

**[Install from a wheel](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/getting-started.md#install-outside-the-repository)** or run the [ticket demo](https://github.com/Magic-Man-us/projection-kit/blob/main/examples/demo.py) from the repository root.

```sh
uv run --locked --no-dev --extra http --extra client python -m examples.demo
```

The demo closes `T1` while connected and `T2` while offline. After reconnecting, the last line should read `Open tickets ['T3', 'T4']`. [Follow the output step by step](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/getting-started.md#run-the-whole-path).

## How the pieces fit together

```mermaid
flowchart TD
    A["API, database or Python app"] --> B["Your app publishes records"]
    B --> C["Projection Kit applies your access rules"]
    C -->|Live updates| D[("Workspace SQLite")]
    D --> E["Dashboard or agent"]
    C -->|Optional| F[("PostgreSQL report")]
    C -->|Optional| G["JSON callback"]
```

## How do I use it?

1. **Define the data.** Choose a stable key and a [Pydantic model](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/models-and-adapters.md#map-private-input-to-a-public-row) for the fields readers need. A ticket can expose its status and keep internal notes private.
2. **Publish changes.** [Connect an API, database or application](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/ingestion.md). [Add, update or delete records](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/getting-started.md#publish-records) using the same key and increasing revisions.
3. **Choose where to use the data.** For a live Python app, start with a workspace. Other destinations are optional.

| I want to… | Use |
| --- | --- |
| Build a dashboard or agent | [Subscribe once over HTTP and server-sent events](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/getting-started.md#subscribe-from-python), then [read or watch local data](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/getting-started.md#use-the-local-repository) |
| Query selected fields with SQL | [PostgreSQL reporting table](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/models-and-adapters.md#mirror-selected-fields-to-postgresql) |
| Send JSON to another system | [Direct callback](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/models-and-adapters.md#direct-json-emissions) or [PostgreSQL bridge for retries across restarts](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/models-and-adapters.md#optional-outbound-event-bridge) |
| Write to another store | [Custom destination](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/models-and-adapters.md#use-another-destination) |
| Read or write from TypeScript | [Experimental client for finite reads and writes](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/clients.md) |

## Embed a projection

For a single process, the base package is enough. Save this as `builds.py` and run `python builds.py` in the environment where you installed Projection Kit. Expect `42 passed`.

```python
import asyncio
from pydantic import BaseModel
from projection_kit import Observation, Page, Row, Scope, open_projection


class Build(BaseModel):
    status: str


class Builds:
    async def fetch(self, since: int, until: int, token: str | None) -> Page[Build]:
        row = Row(key="42", topics=frozenset({"ci"}), value=Build(status="passed"))
        return Page[Build](observations=(Observation(key=row.key, revision=1, row=row),))


async def main():
    scope = Scope(reader="alice", policy_version="1", topics=frozenset({"ci"}))
    async with open_projection(Build, source=Builds()) as builds:
        async for frame in builds.catchup(scope):
            for row in frame.upserts:
                print(row.key, row.value.status)  # 42 passed


asyncio.run(main())
```

If your application already has typed SDK requests and responses, [bind them with RequestSource](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/multiple-sources.md#reuse-an-existing-sdk). Otherwise replace `fetch` with your API call. Read the window `[since, until)` in Unix milliseconds and return `next_token` while more pages remain. For deletions, send `row=None`.

The first scan completes before the block starts. Polling continues until exit. For durable storage, pass [settings](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/operations.md#configure-storage) as the second argument. Derive reader permissions on the server.

## Guides

See [troubleshooting](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/troubleshooting.md) for connection and restart issues.

- **Data sources** · [Settings and credentials](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/configuration.md) · [Database ingestion](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/ingestion.md) · [Multiple sources](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/multiple-sources.md)
- **Synchronization** · [HTTP and SSE](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/reference.md#one-http-contract) · [Workspace lifecycle](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/workspace.md#subscribe-from-a-workspace) · [Resume after restart](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/workspace.md#keep-a-stable-replica-across-restarts)
- **Operations** · [Storage and capacity](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/operations.md) · [Metrics and alerts](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/observability.md) · [Performance](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/performance.md)
- **Reference** · [Python imports](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/reference.md#choosing-imports) · [API docs](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/reference.md#generated-reference) · [Import migrations](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/reference.md#migrating-existing-imports) · [Glossary](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/getting-started.md#glossary)
- **Contributors** · [Package ownership](https://github.com/Magic-Man-us/projection-kit/blob/main/AGENTS.md#package-ownership) · [Component map](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/reference.md#where-responsibilities-live) · [Merkle trees](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/merkle.md) · [Tests](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/reference.md#test-groups) · [Roadmap](https://github.com/Magic-Man-us/projection-kit/blob/main/docs/roadmap.md)

## Contributing

See [how to test and submit a change](https://github.com/Magic-Man-us/projection-kit/blob/main/CONTRIBUTING.md) or [report a security concern privately](https://github.com/Magic-Man-us/projection-kit/blob/main/SECURITY.md).

## License

[Copyright 2026 Magic-Man-us](https://github.com/Magic-Man-us/projection-kit/blob/main/NOTICE). The Python package and TypeScript client are licensed under the [Apache License, Version 2.0](https://github.com/Magic-Man-us/projection-kit/blob/main/LICENSE).
