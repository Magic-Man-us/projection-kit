# Troubleshoot by symptom

Start with the [local demo](getting-started.md#run-the-whole-path). If it works, compare the endpoint, subscription and identity with your deployment. Record the request ID, channel, repository status and sequence. Keep credentials, raw records and signing keys out of logs.

| Symptom | Check first | Next action |
| --- | --- | --- |
| Import fails | Print the active interpreter and check the missing dependency. | [Install the matching extra](getting-started.md#install-outside-the-repository) into that environment. The examples live in the checkout. |
| Connection refused | Check that the service is listening and the URL ends in `/v1/sync`. | Use HTTPS outside loopback. Inspect the host’s [OpenAPI schema](reference.md#generated-reference). |
| HTTP 422 on subscribe | Does the request schema expect `subscriptions` or a flat `data` field? | Pair `ProjectionClient` with `create_multiplex_app`. Match the channel and selection fields. If OpenAPI shows a required query parameter named `request`, import `Request` from `fastapi` and annotate `identify(request: Request)`. See the [host callback](getting-started.md#publish-records). |
| HTTP 401 or denied channel | Check the application’s authenticated principal and current grant. | Renew credentials through the host. Stop displaying denied data. See [authorization and cleanup](workspace.md#startup-logout-and-shutdown). |
| Readiness times out | Inspect each repository’s `status` and `sequence`. | For a progressing initial sync, wait again inside the same context. For failed or denied channels resolve the cause before reopening. |
| Duplicate writer or locked file | Look for a second writer or client using the same partition or workspace. | Share the existing repository or await owner shutdown. Leave lock files in place while owners are active. |
| Row missing from a page | Compare `get(key)` with the view, page limit and server-approved topics. | Check source revisions, deletions and [catalog fields](workspace.md#choose-queryable-fields). A filtered row can still exist locally. |
| Watch stops or data looks stale | Check readiness and the publisher’s polling health. | Use `require_ready=True` where offline data is unacceptable. Restart the watch after recovery. See [alerts](observability.md#delivery-dashboard-and-alerts). |
| Reconnect repeatedly downloads a snapshot | Compare directory, identity, query, server history and signing key across restarts. | Keep inputs stable for the same user. Follow [recovery behavior](workspace.md#what-happens-on-reconnect) when history expires or policy changes. |
| Environment override ignored | Check which model the application constructs. | Plain `Settings` validates supplied data. Select [Pydantic Settings sources](configuration.md#precedence-from-highest-to-lowest) explicitly. |
