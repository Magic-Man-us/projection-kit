# Projection Kit

[![Unit tests](https://github.com/Magic-Man-us/projection-kit/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/Magic-Man-us/projection-kit/actions/workflows/tests.yml)

[Quick start](#quick-start) · [Installation](docs/getting-started.md#install-outside-the-repository) · [Examples](examples/) · [API reference](docs/reference.md) · [LLM quickstart](docs/llm-quickstart.md) · [llms.txt](llms.txt)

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

**[Install from a wheel](docs/getting-started.md#install-outside-the-repository)** or run the [ticket demo](examples/demo.py) from the repository root. Both paths require Python 3.12+ and [uv](https://docs.astral.sh/uv/getting-started/installation/).

```sh
uv run --locked --no-dev --extra http --extra client python -m examples.demo
```

The demo closes `T1` while connected and `T2` while offline. After reconnecting, the last line should read `Open tickets ['T3', 'T4']`. [Follow the output step by step](docs/getting-started.md#run-the-whole-path).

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

1. **Define the data.** Choose a stable key and a [Pydantic model](docs/models-and-adapters.md#map-private-input-to-a-public-row) for the fields readers need. A ticket can expose its status and keep internal notes private.
2. **Publish changes.** [Connect an API, database or application](docs/ingestion.md). [Add, update or delete records](docs/getting-started.md#publish-records) using the same key and increasing revisions.
3. **Choose where to use the data.** For a live Python app, start with a workspace. Other destinations are optional.

| I want to… | Use |
| --- | --- |
| Build a dashboard or agent | [Subscribe once over HTTP and server-sent events](docs/getting-started.md#subscribe-from-python), then [read or watch local data](docs/getting-started.md#use-the-local-repository) |
| Query selected fields with SQL | [PostgreSQL reporting table](docs/models-and-adapters.md#mirror-selected-fields-to-postgresql) |
| Send JSON to another system | [Direct callback](docs/models-and-adapters.md#direct-json-emissions) or [PostgreSQL bridge for retries across restarts](docs/models-and-adapters.md#optional-outbound-event-bridge) |
| Write to another store | [Custom destination](docs/models-and-adapters.md#use-another-destination) |
| Read or write from TypeScript | [Experimental client for finite reads and writes](docs/clients.md) |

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

If your application already has typed SDK requests and responses, [bind them with RequestSource](docs/multiple-sources.md#reuse-an-existing-sdk). Otherwise replace `fetch` with your API call. Read the window `[since, until)` in Unix milliseconds and return `next_token` while more pages remain. For deletions, send `row=None`.

The first scan completes before the block starts. Polling continues until exit. For durable storage, pass [settings](docs/operations.md#configure-storage) as the second argument. Derive reader permissions on the server.

## Guides

See [troubleshooting](docs/troubleshooting.md) for connection and restart issues.

- **Data sources** · [Settings and credentials](docs/configuration.md) · [Database ingestion](docs/ingestion.md) · [Multiple sources](docs/multiple-sources.md)
- **Synchronization** · [HTTP and SSE](docs/reference.md#one-http-contract) · [Workspace lifecycle](docs/workspace.md#subscribe-from-a-workspace) · [Resume after restart](docs/workspace.md#keep-a-stable-replica-across-restarts)
- **Operations** · [Storage and capacity](docs/operations.md) · [Metrics and alerts](docs/observability.md) · [Performance](docs/performance.md)
- **Reference** · [Python imports](docs/reference.md#choosing-imports) · [API docs](docs/reference.md#generated-reference) · [Import migrations](docs/reference.md#migrating-existing-imports) · [Glossary](docs/getting-started.md#glossary)
- **Contributors** · [Component map](docs/reference.md#where-responsibilities-live) · [Merkle trees](docs/merkle.md) · [Tests](docs/reference.md#test-groups) · [Roadmap](docs/roadmap.md)

## Contributing

See [how to test and submit a change](CONTRIBUTING.md) or [report a security concern privately](SECURITY.md).

## License

Projection Kit is licensed under the [Apache License, Version 2.0](LICENSE).
