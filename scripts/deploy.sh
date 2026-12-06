#!/usr/bin/env bash
# Operator deploy for the VPS. Run by hand on main after a PR is merged.
# It verifies everything before touching the running services and never changes paper settings.
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PY="$REPO_DIR/.venv/bin/python"
DB="${SENTINEL_DB:-data/sentinel.db}"
HEALTH_URL="http://127.0.0.1:8787/api/health"
SNAPSHOT_URL="http://127.0.0.1:8787/api/snapshot"
SERVICES=(sentinel-engine.service sentinel-web.service)

step() { printf '\n==> %s\n' "$*"; }
before=""
fail() {
  printf 'deploy aborted: %s\n' "$*" >&2
  if [[ -n "$before" && "$(git -C "$REPO_DIR" rev-parse HEAD)" != "$before" ]]; then
    printf 'the checkout moved to new code; the running services were not restarted.\n' >&2
    printf 'to return the checkout to the deployed commit: git -C %q checkout --detach %s\n' "$REPO_DIR" "$before" >&2
  fi
  exit 1
}
trap 'fail "command failed at line $LINENO"' ERR

execution_mode() {
  local body
  body="$(curl -fsS --max-time 5 "$SNAPSHOT_URL" 2>/dev/null)" || { echo unavailable; return 0; }
  printf '%s' "$body" | "$PY" -c 'import json,sys
try:
    print(json.load(sys.stdin).get("settings", {}).get("execution_mode", "unknown"))
except ValueError:
    print("unavailable")'
}

cd "$REPO_DIR"
[[ -x "$PY" ]] || fail "missing virtualenv python at $PY"
command -v curl >/dev/null || fail "curl is required"

step "Checking the working tree"
branch="$(git rev-parse --abbrev-ref HEAD)"
[[ "$branch" == "main" ]] || fail "on branch '$branch', expected main"
[[ -z "$(git status --porcelain)" ]] || fail "working tree has uncommitted changes"

step "Pulling main (fast-forward only)"
before="$(git rev-parse HEAD)"
git pull --ff-only
after="$(git rev-parse HEAD)"
echo "commit: ${before:0:12} -> ${after:0:12}"

step "Verifying dependencies and tests before touching services"
"$PY" -m pip check
"$PY" -m pytest -q

step "Rehearsing migrations on a read-only copy of $DB"
[[ -f "$DB" ]] || fail "live database $DB not found; refusing to rehearse against a fresh database"
"$PY" -m sentinel --check-migrations --db "$DB" || fail "migration rehearsal failed; services were not restarted"

step "Recording the current execution mode"
mode_before="$(execution_mode)"
echo "execution_mode before restart: $mode_before"

step "Taking a verified online backup"
backup_out="$("$PY" -m sentinel --backup)"
echo "$backup_out"
archive="${backup_out#Verified backup: }"
[[ -f "$archive" ]] || fail "could not find the backup archive in: $backup_out"

step "Rehearsing a restore from $archive"
restore_dir="$(mktemp -d)"
gunzip -c "$archive" > "$restore_dir/restored.db"
"$PY" -m sentinel --check-migrations --db "$restore_dir/restored.db" \
  || { rm -rf "$restore_dir"; fail "restore rehearsal failed; services were not restarted"; }
rm -rf "$restore_dir"

step "Restarting services"
systemctl --user restart "${SERVICES[@]}"

step "Waiting for $HEALTH_URL"
healthy=""
for _ in $(seq 1 15); do
  if curl -fsS --max-time 2 "$HEALTH_URL" >/dev/null 2>&1; then healthy=1; break; fi
  sleep 1
done
[[ -n "$healthy" ]] || fail "web health did not come back within 15s (check: journalctl --user -u sentinel-web -n 50)"

step "Deployed"
echo "commit: $(git rev-parse HEAD)"
schema="$("$PY" -m sentinel --check-migrations --db "$DB" | "$PY" -c 'import json,sys; print(json.load(sys.stdin).get("schema_version"))')"
echo "schema: $schema"
echo "web health: $(curl -fsS --max-time 5 "$HEALTH_URL")"
echo "dashboard: HTTP $(curl -s -o /dev/null -w '%{http_code}' --max-time 5 http://127.0.0.1:8787/)"
echo "rollback point: commit ${before} and backup ${archive}"
for service in "${SERVICES[@]}"; do
  echo "$service: $(systemctl --user is-active "$service") pid $(systemctl --user show -p MainPID --value "$service")"
done
mode_after="$(execution_mode)"
echo "execution_mode: $mode_after"
[[ "$mode_after" != "unavailable" ]] || fail "could not read execution_mode from $SNAPSHOT_URL after restart"
if [[ "$mode_before" != "unavailable" && "$mode_after" != "$mode_before" ]]; then
  fail "execution_mode changed from $mode_before to $mode_after during deploy; investigate before trading"
fi
