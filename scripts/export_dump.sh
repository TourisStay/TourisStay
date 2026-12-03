#!/usr/bin/env bash
# Dump the TourisStay database for teammates (same behaviour as export_dump.ps1).
#
#   bash scripts/export_dump.sh
#
# Writes data/exports/datapath_<YYYYMMDD_HHMM>.dump, .dump.sha256 and
# .manifest.json, plus data/exports/README.txt. The staging schema is left
# out. Read-only: the database is not modified. Only POSTGRES_USER and
# POSTGRES_DB are read from .env; the password is never read or printed.
set -euo pipefail
export MSYS_NO_PATHCONV=1          # Git Bash: keep /tmp/... container paths as-is

CONTAINER=datapath
TMP_IN_CONTAINER=/tmp/datapath.dump
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="$ROOT/.env"
OUT_DIR="$ROOT/data/exports"

die() { echo "ERROR $*" >&2; exit 1; }

env_value() {   # env_value KEY -> value from .env (last assignment wins)
    local line
    line="$(grep -E "^[[:space:]]*$1[[:space:]]*=" "$ENV_FILE" | tail -n 1 || true)"
    line="${line#*=}"
    line="${line%$'\r'}"
    line="$(echo "$line" | sed -e 's/^[[:space:]]*//' -e 's/[[:space:]]*$//' -e 's/^"\(.*\)"$/\1/' -e "s/^'\(.*\)'$/\1/")"
    printf '%s' "$line"
}

[ -f "$ENV_FILE" ] || die ".env not found in $ROOT (copy .env.example to .env)."
PGUSER_="$(env_value POSTGRES_USER)"
PGDB_="$(env_value POSTGRES_DB)"
[ -n "$PGUSER_" ] && [ -n "$PGDB_" ] || die "POSTGRES_USER and POSTGRES_DB must be set in .env."

state="$(docker inspect -f '{{.State.Status}} {{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$CONTAINER" 2>/dev/null || true)"
if [ "$state" != "running healthy" ]; then
    echo "ERROR container '$CONTAINER' is not running and healthy (state: ${state:-not found})." >&2
    echo "Start it with:  docker compose up -d db" >&2
    exit 1
fi

STAMP="$(date +%Y%m%d_%H%M)"
NAME="datapath_${STAMP}.dump"
DUMP="$OUT_DIR/$NAME"
[ -e "$DUMP" ] && die "$DUMP already exists; wait a minute and run again."

cleanup() {
    docker exec "$CONTAINER" rm -f "$TMP_IN_CONTAINER" >/dev/null 2>&1 || true
}
fail() {
    cleanup
    rm -f "$DUMP" "$DUMP.sha256" "$OUT_DIR/datapath_${STAMP}.manifest.json"
}
trap fail ERR INT TERM

echo "dumping database '$PGDB_' (staging schema excluded) ..."
docker exec "$CONTAINER" pg_dump -U "$PGUSER_" -d "$PGDB_" -Fc --no-owner \
    --exclude-schema=staging -f "$TMP_IN_CONTAINER"
mkdir -p "$OUT_DIR"
# docker.exe on Windows needs a Windows path (MSYS_NO_PATHCONV disables conversion).
DUMP_FOR_DOCKER="$DUMP"
command -v cygpath >/dev/null 2>&1 && DUMP_FOR_DOCKER="$(cygpath -m "$DUMP")"
docker cp -q "$CONTAINER:$TMP_IN_CONTAINER" "$DUMP_FOR_DOCKER"
cleanup

SIZE="$(wc -c < "$DUMP" | tr -d '[:space:]')"
SHA="$(sha256sum "$DUMP" | cut -d' ' -f1)"
printf '%s  %s\n' "$SHA" "$NAME" > "$DUMP.sha256"

IMAGE="$(docker inspect -f '{{.Config.Image}}' "$CONTAINER")"
CREATED="$(date +%Y-%m-%dT%H:%M:%S%z | sed -E 's/([0-9]{2})([0-9]{2})$/\1:\2/')"
MANIFEST="$OUT_DIR/datapath_${STAMP}.manifest.json"
docker exec -i "$CONTAINER" psql -X -q -U "$PGUSER_" -d "$PGDB_" \
    -v created_at="$CREATED" -v dump_file="$NAME" -v dump_size="$SIZE" \
    -v sha256="$SHA" -v image="$IMAGE" \
    < "$ROOT/scripts/export_manifest.sql" | tr -d '\r' > "$MANIFEST"
[ -s "$MANIFEST" ] || { fail; die "could not build the manifest."; }

cp "$ROOT/scripts/exports_README.txt" "$OUT_DIR/README.txt"
trap - ERR INT TERM

echo "written:"
for f in "$DUMP" "$DUMP.sha256" "$MANIFEST" "$OUT_DIR/README.txt"; do
    printf '  %-80s %14s bytes\n' "$f" "$(wc -c < "$f" | tr -d '[:space:]')"
done
