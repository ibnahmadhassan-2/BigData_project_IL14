#!/usr/bin/env bash
set -euo pipefail

: "${TRACKER_DEPLOY_DIR:?Set TRACKER_DEPLOY_DIR to the existing tracker directory}"
tracker_dir=$(realpath -- "$TRACKER_DEPLOY_DIR")
test -f "$tracker_dir/compose.yaml"

state_dir=${IL14_DEPLOY_STATE_DIR:-/var/lib/il14-autodeploy}
active=$(python3 - "$state_dir/state.json" <<'PY'
import json
from pathlib import Path
import re
import sys

state = json.loads(Path(sys.argv[1]).read_text())
if state.get("pending"):
    raise SystemExit("Application release is switching. Retry after it settles.")
active = state["active"]
if not re.fullmatch(r"[a-f0-9]{40}", active["sha"]):
    raise SystemExit("Invalid active release SHA")
print(active["sha"])
print(active["path"])
PY
)
export IL14_IMAGE_TAG=${active%%$'\n'*}
release_dir=${active#*$'\n'}
compose_file="$release_dir/deploy/vps/tracker/compose.exports.yaml"
if [[ ! -f "$compose_file" ]]; then
    echo "Waiting for an application release with the tracker export service."
    exit 0
fi

repo=${IL14_GITHUB_REPO:-ibnahmadhassan-2/BigData_project_IL14}
export IL14_IMAGE_PREFIX="ghcr.io/${repo,,}"
export IL14_EXPORT_SCRIPTS="$release_dir/web/scripts"
export IL14_EXPORT_DATA="$tracker_dir/.data"
mkdir -p -- "$IL14_EXPORT_DATA"
exec 9> "$IL14_EXPORT_DATA/.refresh.lock"
if ! flock -n 9; then
    echo "A tracker export is already running."
    exit 0
fi

env_files=(--env-file "${IL14_VPS_ENV_FILE:-/root/il14-app/.env.vps}")
if [[ -f "$tracker_dir/.env.exports" ]]; then
    env_files+=(--env-file "$tracker_dir/.env.exports")
fi
compose=(docker compose "${env_files[@]}" -f "$compose_file")
"${compose[@]}" config --quiet
# Older Compose releases do not support a --pull option on `compose run`.
spark_image="$IL14_IMAGE_PREFIX-spark:$IL14_IMAGE_TAG"
if ! docker image inspect "$spark_image" >/dev/null 2>&1; then
    printf 'The active Spark image is unavailable locally: %s\n' "$spark_image" >&2
    exit 1
fi
run_export() {
    "${compose[@]}" run --rm --no-deps spark-export python -u "$@"
}

history_options=()
if [[ -n ${TRACKER_EXPORT_ROUTE:-} ]]; then
    history_options+=(--route "$TRACKER_EXPORT_ROUTE")
fi
result=0
run_export /app/web/scripts/export-hudi-history.py --snapshots 3 "${history_options[@]}" \
    --output /exports/hudi-history.json || result=1
run_export /app/web/scripts/export-performance.py --latest-days "${TRACKER_EXPORT_PERFORMANCE_DAYS:-7}" \
    --output /exports/observed-performance.json || result=1
exit "$result"
