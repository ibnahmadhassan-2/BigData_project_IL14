#!/bin/bash
set -eu
umask 077
install -d -m 700 "$HOME/.ssh"
install -m 600 /run/secrets/airflow_key "$HOME/.ssh/il14_spark_key"
install -m 600 /run/secrets/known_hosts "$HOME/.ssh/known_hosts"
# Seed the default UI account privately on first API startup.
if [ "${1:-}" = api-server ]; then
    python - <<'PY'
import json
import os
import secrets
from pathlib import Path

path = Path(os.environ["AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE"])
if not path.exists():
    with path.open("x", encoding="utf-8") as stream:
        json.dump({"admin": secrets.token_urlsafe(32)}, stream)
PY
fi
exec /entrypoint "$@"
