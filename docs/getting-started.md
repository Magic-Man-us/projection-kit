# Five minutes to a local projection

[Run from a checkout](../README.md#quick-start) · [Connect to an existing service](#subscribe-from-python) · [Read local tickets](#use-the-local-repository)

Run a ticket service and a workspace on your machine. You’ll see one update arrive live and another arrive after reconnecting.

## Install outside the repository

Use Python 3.12+, Pydantic 2.12+ within 2.x and [uv](https://docs.astral.sh/uv/getting-started/installation/).

For a released version, install with `uv add "projection-kit[client,http]"` or `python -m pip install "projection-kit[client,http]"`. The [GitHub releases](https://github.com/Magic-Man-us/projection-kit/releases) also include wheels and checksums.

To build from source, run `uv build --wheel` from the project root. Copy the wheel from `dist/` and [demo.py](../examples/demo.py) into an empty directory. If you already have a wheel, use the demo from the same version.

Run these commands in that directory. Substitute your wheel’s filename if it differs. The demo uses loopback and needs no external credentials.

```sh
uv venv --python 3.12
uv pip install "./projection_kit-0.7.0-py3-none-any.whl[client,http]"
uv run python demo.py
```

For your application, [choose extras by task](reference.md#choosing-an-installation).

## Run the whole path

Both the installed demo and the checkout command print the same four lines.

```text
Open tickets ['T1', 'T2', 'T3', 'T4']
Live update ['T2', 'T3', 'T4']
After reconnect T2 closed
Open tickets ['T3', 'T4']
```

**Why are only two tickets left?** The list shows open tickets. Closing a ticket changes its status. The ticket still exists.

| Change | What the workspace sees |
| --- | --- |
| `T1` closes while connected | The live query removes `T1` from the list. |
| `T2` closes while disconnected | The local copy still has the last confirmed status until sync resumes. |
| The workspace reconnects | A lookup finds `T2` closed. Only `T3` and `T4` match the query. |

Each run uses a temporary directory that the demo removes on exit.

**To resume across runs**, keep the workspace directory, identity, model, channel, selection and exact sync URL stable. Even a different port selects a [new SQLite file](workspace.md#keep-a-stable-replica-across-restarts).

## Publish records

If a service already publishes your records, [skip to subscribing](#subscribe-from-python). Otherwise, start at `main()` in [demo.py](../examples/demo.py).

1. **Choose the public fields.** Replace `Ticket` with [your Pydantic model](models-and-adapters.md#map-private-input-to-a-public-row). In `edit()`, assign each record a stable key and topics that control who can see it.
2. **Send changes.** The demo uses `await writer.commit(batch)`. For an API, SDK or database, [choose a source](ingestion.md).
3. **Set access rules.** In `ticket_app()`, register the channel, selection model and allowed query fields. Verify the caller and grant topics on the server. Replace the demo credentials and fixed grant before deployment.

For each key, [increase the revision](models-and-adapters.md#where-does-the-revision-come-from) on every change, including deletion.

| Operation | What you send | Result for an authorized subscriber |
| --- | --- | --- |
| Insert | A new key and a complete row | The ticket appears if it matches the selection. |
| Update | The same key and a complete replacement row | The local copy updates. A filtered list can gain or lose the ticket. |
| Delete | The same key with `row=None` | The workspace removes the ticket from its local copy. |

If your FastAPI callback reads the request, import `Request` at module scope and declare `async def identify(request: Request) -> str | None`. An untyped `request` becomes a required query parameter and can cause [HTTP 422](troubleshooting.md).

## Subscribe from Python

Get the full sync URL, channel name, public model, selection model and authentication requirements from the publisher. `ProjectionClient` expects a named channel served by `create_multiplex_app`, even for one subscription.

Follow [the workspace example](workspace.md#subscribe-from-a-workspace) or adapt `tickets()` in [demo.py](../examples/demo.py). Supply your own identity and HTTP client factory. The demo’s `local_tickets()` supplies these for loopback only.

1. Register the subscription with `ProjectionClient.subscribe` before entering the client context.
2. Inside the context, wait for readiness and share the returned repository across handlers and tools.
3. Close the client when the session ends. Closing preserves the local copy. [Logout clears it explicitly](workspace.md#startup-logout-and-shutdown).

## Use the local repository

Add this function below `Ticket` in `demo.py`. Pass the repository to it from inside the workspace context.

```python
from projection_kit.workspace.client import LocalRepository


async def ticket_status(repo: LocalRepository[Ticket], key: str) -> str | None:
    row = await repo.get(key, require_ready=True)
    return row.value.status if row else None
```

Just before `await show(repo)`, `await ticket_status(repo, "T1")` returns `"open"`. For a list, see `show()`. For live results, [watch a query](workspace.md#watch-a-local-query). Avoid opening a client per request. A second client can conflict with the workspace lock.

## Run two processes

For a longer session use the polling fixture. Run these commands from the checkout in a POSIX shell. The service binds to loopback on port 8000. Use local disposable credentials only.

```sh
export PROJECTION_TOKEN="$(python -c 'import secrets; print(secrets.token_hex(32))')"
export PROJECTION_SIGNING_HEX="$(python -c 'import secrets; print(secrets.token_hex(32))')"
uv run --locked --no-dev --extra http --extra client python -m examples.service &
host_pid=$!
```

Wait for Uvicorn to report startup. In the same shell run the subscriber twice. It prints four open tickets each time because this fixture stays unchanged. Keep the service running to inspect [Swagger UI and ReDoc](reference.md#generated-reference).

```sh
uv run --locked --no-dev --extra http --extra client python -m examples.workspace
uv run --locked --no-dev --extra http --extra client python -m examples.workspace
kill "$host_pid"
unset PROJECTION_TOKEN PROJECTION_SIGNING_HEX
```

The subscriber keeps its local files in `replicas/`. The demo publisher uses memory by default. For restarts use [persistent storage](operations.md#configure-storage) and keep the signing key stable. For deployment, replace the fixture, static demo credential and fixed grant. Supply [settings](configuration.md), [logging and telemetry](observability.md#custom-providers-and-audit-fields) in the host.

## Glossary

| Term | Meaning |
| --- | --- |
| Projection | Current public rows and their ordered changes. |
| Channel | The name that connects a subscription to a publisher. |
| Scope | Server-approved reader, topics and policy version. |
| Snapshot | A complete authorized starting view at one position. |
| Replica | The workspace’s committed SQLite copy. |
| Cursor | A position bound to a particular stream. |
| Receipt | A signed cursor saved alongside the committed rows for resume. |
| View | A local filter, order and page over the authorized replica. |

[Diagnose a problem](troubleshooting.md) · [Understand recovery](workspace.md#what-happens-on-reconnect) · [Explore the Python API](reference.md#choosing-imports)
