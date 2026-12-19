#!/bin/bash
set -euo pipefail

if ! command -v uv >/dev/null 2>&1; then
	curl -LsSf https://astral.sh/uv/install.sh | sh
	export PATH="$HOME/.local/bin:$PATH"
fi

cd /workspace
uv sync --all-extras

# Database setup runs last and may fail without leaving the container
# without a Python environment.
/bin/bash /workspace/.devcontainer/setup_database.sh || echo "Database setup failed; rerun .devcontainer/setup_database.sh once SQL Server is up"
