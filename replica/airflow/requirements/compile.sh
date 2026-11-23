#!/usr/bin/env bash
# Regenerate the lock files. Runs uv in a Linux container so the result matches
# the image platform regardless of the host OS.
#
#   ./requirements/compile.sh            # re-lock keeping current pins where possible
#   ./requirements/compile.sh --upgrade  # re-lock to the newest allowed versions
set -euo pipefail

AIRFLOW_VERSION=3.0.0
PYTHON_VERSION=3.12
UV_VERSION=0.8.17
CONSTRAINTS_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

cd "$(dirname "$0")/.."
MSYS_NO_PATHCONV=1 docker run --rm -v "$(pwd -W 2>/dev/null || pwd):/src" -w /src \
  "ghcr.io/astral-sh/uv:${UV_VERSION}-python${PYTHON_VERSION}-bookworm-slim" bash -c "
    set -euo pipefail
    curl -sSfL '${CONSTRAINTS_URL}' -o /tmp/airflow-constraints.txt 2>/dev/null \
      || python -c \"import urllib.request; urllib.request.urlretrieve('${CONSTRAINTS_URL}', '/tmp/airflow-constraints.txt')\"
    # An override replaces Airflow's pin, so drop that package from the constraints.
    names=\$(sed -E 's/#.*//; s/[[:space:]]//g; s/[=<>!~;\[].*//' requirements/overrides.txt | grep -v '^\$' | tr '[:upper:]_' '[:lower:]-' | paste -sd'|' || true)
    if [ -n \"\$names\" ]; then
      grep -viE \"^(\$names)==\" /tmp/airflow-constraints.txt > /tmp/constraints-filtered.txt
    else
      cp /tmp/airflow-constraints.txt /tmp/constraints-filtered.txt
    fi
    common=(--python-version ${PYTHON_VERSION} --python-platform x86_64-manylinux_2_28 --no-header --annotation-style line $*)
    uv pip compile requirements/runtime.in -c /tmp/constraints-filtered.txt \
      --override requirements/overrides.txt -o requirements/runtime.txt \"\${common[@]}\"
  "
echo "Wrote requirements/runtime.txt"
