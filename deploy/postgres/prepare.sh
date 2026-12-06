#!/bin/sh
set -eu
umask 077

source_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
case "${1:-dsm}" in
  dsm)
    if [ "$(id -u)" != 0 ]; then
      echo 'DSM directory preparation requires its administrator; PostgreSQL runs as uid 999.' >&2
      exit 1
    fi
    bind_address=127.0.0.1
    data_gid=999
    project_dir=/volume1/docker/harness-bridge-pg
    if [ ! -d /volume1/docker ] || [ "$(realpath /volume1/docker)" != /volume1/docker ]; then
      echo 'Expected a real /volume1/docker directory on the verified volume.' >&2
      exit 1
    fi
    ;;
  linux)
    if [ "$(id -u)" = 0 ]; then
      echo 'Run linux preparation as the deploying user, without sudo.' >&2
      exit 1
    fi
    data_gid=$(id -g)
    bind_address=${HB_PG_BIND_ADDRESS:?Set HB_PG_BIND_ADDRESS to this host\'s LAN IPv4 address.}
    ip -4 -o addr show scope global | awk -v selected="$bind_address" '
      { split($4, address, "/"); if (address[1] == selected) found=1 }
      END { exit !found }
    ' || { echo 'HB_PG_BIND_ADDRESS must match a local LAN IPv4 address.' >&2; exit 1; }
    service_dir="${HB_SERVICE_DIR:-${HOME:?}/service}"
    deployment_dir="$service_dir/harness-bridge"
    for directory in "$service_dir" "$deployment_dir"; do
      if [ ! -e "$directory" ]; then mkdir -m 700 "$directory"; fi
      if [ ! -d "$directory" ] || [ "$(realpath "$directory")" != "$directory" ] || [ ! -O "$directory" ]; then
        echo 'Expected deployment-user-owned real service directories.' >&2
        exit 1
      fi
    done
    project_dir="$deployment_dir/postgres"
    ;;
  *) echo 'Usage: sh prepare.sh [dsm|linux]' >&2; exit 1 ;;
esac

# Never overwrite an existing deployment or rotate live credentials implicitly.
if [ -e "$project_dir" ]; then
  echo 'Project directory already exists; inspect it before continuing.' >&2
  exit 1
fi
mkdir -m 700 "$project_dir"
mkdir -m 700 "$project_dir/secrets" "$project_dir/data" "$project_dir/backups"
# The server always starts as uid 999. On linux it also receives the private
# deployment group, so it can create its own 0700 PGDATA under this 0770 parent.
# No root helper or recursive chown of PostgreSQL files is needed on linux.
case "${1:-dsm}" in
  dsm) chown 999:999 "$project_dir/data" ;;
  linux) chmod 770 "$project_dir/data" ;;
esac
cp "$source_dir/compose.yaml" "$project_dir/compose.yaml"
cp "$source_dir/init-app.sh" "$project_dir/init-app.sh"
cp "$source_dir/backup.sh" "$project_dir/backup.sh"
chmod 600 "$project_dir/compose.yaml"
chmod 644 "$project_dir/init-app.sh"
chmod 700 "$project_dir/backup.sh"
printf 'HB_PG_BIND_ADDRESS=%s\n' "$bind_address" > "$project_dir/.env"
printf 'HB_PG_DATA_GID=%s\n' "$data_gid" >> "$project_dir/.env"
chmod 600 "$project_dir/.env"
for role in admin app; do
  openssl rand -base64 36 > "$project_dir/secrets/${role}_password"
  # Host traversal is private. The server reads only its individually mounted
  # file through the deployment group (or postgres group on DSM).
  if [ "${1:-dsm}" = dsm ]; then chown 0:999 "$project_dir/secrets/${role}_password"; fi
  chmod 640 "$project_dir/secrets/${role}_password"
done
echo 'Prepared project files. No container started; verify permissions before starting the project.'
