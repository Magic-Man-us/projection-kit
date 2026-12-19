#!/usr/bin/env bash
# Offline fixtures. uv and npm may download packages during installation.
set -euo pipefail
cd "$(dirname "$0")/.."
export PYTHONPATH="$PWD"
unset PYTHON
uv run --isolated --locked --with 'pydantic-ai-slim==1.107.10' python -m clients.ticket_agent
uv run --isolated --locked --all-extras --with 'pydantic-ai-slim==1.107.10' mypy clients
npm --prefix clients/typescript ci --ignore-scripts --no-audit --no-fund
uv run --isolated --locked --all-extras npm --prefix clients/typescript test
