# Contributing to Projection Kit

Start with the [ticket demo](README.md#quick-start). Use the [component map](docs/reference.md#where-responsibilities-live) to find the module that owns the behavior you want to change.

## Choose where the change belongs

Follow the [write and reconnect paths](docs/reference.md#follow-a-write-and-a-reconnect). Put the implementation and its tests in the matching directories. For example, change SQL compilation in [query/compiler.py](src/projection_kit/query/compiler.py) and exercise it in [query tests](tests/query/). Import from the defining module and update callers in the same change. Document breaking changes in the [upgrade guide](docs/reference.md#migrating-existing-imports). See [package ownership](AGENTS.md#package-ownership) for dependency rules and [the import checks](tests/contracts/test_architecture.py) for the enforced boundaries.

## Verify your changes

Read the [engineering standards](AGENTS.md) and run `uv run --locked --all-extras pytest` for local tests. Before submitting changes, run `python scripts/check.py` to check formatting and types, build the wheel and test the installed package. See [maintenance checks](docs/reference.md#maintenance-checks) for the release matrix and disposable databases.

## Send a focused change

Use the [pull request checklist](.github/pull_request_template.md) to record what changed, what you tested and which checks you skipped. Use synthetic records in examples, tests and logs.

For sensitive reports, follow the [private reporting guidance](SECURITY.md).
