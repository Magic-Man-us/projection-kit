# LLM quickstart

Start with the object the application already has. Follow the matching row and reuse the existing integration. For a new project, [install the package](getting-started.md#install-outside-the-repository) and check the [extras for each process](reference.md#choosing-an-installation).

| The application has | Start here |
| --- | --- |
| A `LocalRepository` | [Read a row or page](workspace.md#read-local-data) or [watch a view](workspace.md#watch-a-local-query). Changing a filter needs no new subscription. |
| A running `ProjectionClient` | Reuse the host’s repositories. To add a dataset, [change the channel set when reopening the client](workspace.md#keep-a-stable-replica-across-restarts). |
| A sync URL and channel | [Connect a workspace](workspace.md#subscribe-from-a-workspace). Get the public model, selection contract and authentication requirements from the publisher. |
| An in-process JSON consumer | [Direct callbacks](models-and-adapters.md#direct-json-emissions) |
| A receiver that needs durable retries | [Optional outbound event bridge](models-and-adapters.md#optional-outbound-event-bridge) |
| Custom source or output models | [Map input, choose revisions and mirror selected fields to PostgreSQL](models-and-adapters.md). |
| A typed API client | [Bind its request and response models](multiple-sources.md#reuse-an-existing-sdk). Check the [source contract](multiple-sources.md#source-contracts) for updates and deletions. |
| An existing SQLAlchemy table | [Map the existing inventory](ingestion.md#migrating-an-existing-sqlalchemy-source). |
| Complete changes ready to publish | [Commit batches](getting-started.md#publish-records). For remote readers, [configure the hosted service](workspace.md#configure-the-hosted-service). |

## Check the integration

- Confirm [imports](reference.md#choosing-imports) against the installed version. Keep credentials, access decisions and provider mapping in the application.
- Check that [one host owns the client](workspace.md#startup-logout-and-shutdown) across sessions for the same identity. Keep [replica inputs stable](workspace.md#keep-a-stable-replica-across-restarts) on restart.
- Run the [existing demo](../README.md#quick-start) and compare its [expected output](getting-started.md#run-the-whole-path). In the application, verify that a live edit appears and an edit made while disconnected arrives after reconnect.
