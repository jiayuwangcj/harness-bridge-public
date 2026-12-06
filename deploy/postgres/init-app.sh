#!/bin/sh
set -eu

if [ ! -r /run/secrets/app_password ] || [ ! -s /run/secrets/app_password ]; then
  echo 'Application password file is missing, empty, or unreadable.' >&2
  exit 1
fi

# psql reads the password file itself: no credential in process arguments.
psql --no-psqlrc --set=ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<'SQL'
\set app_password `cat /run/secrets/app_password`
CREATE ROLE hb_app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION PASSWORD :'app_password';
ALTER DATABASE harness_bridge OWNER TO hb_app;
REVOKE ALL ON DATABASE harness_bridge FROM PUBLIC;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
ALTER SCHEMA public OWNER TO hb_app;
SQL
