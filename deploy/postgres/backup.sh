#!/bin/sh
set -eu
umask 077

project_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
cd "$project_dir"
mkdir -p backups
chmod 700 backups
stamp=$(date -u +%Y%m%dT%H%M%SZ)
backup="backups/harness_bridge-${stamp}-$$.dump"
partial="${backup}.partial"
trap 'rm -f "$partial"' EXIT HUP INT TERM

# Peer authentication inside this container; no password in argv or output.
docker compose -p harness-bridge-pg -f compose.yaml exec -T --user postgres postgres \
  pg_dump --format=custom --dbname=harness_bridge > "$partial"
test -s "$partial"
docker compose -p harness-bridge-pg -f compose.yaml exec -T --user postgres postgres \
  pg_restore --list < "$partial" > /dev/null
mv "$partial" "$backup"
sha256sum "$backup" > "${backup}.sha256"
echo "$project_dir/$backup"
