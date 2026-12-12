#!/bin/sh
# Extension-script hygiene: every table the extension's scripts create is
# heap, whatever the session's default access method.
#
# default_table_access_method = lakehouse is a real session setting once the
# extension exists — this tree's pg_dump sets it around a managed table's
# CREATE TABLE — and an upgrade script that names no access method creates a
# MANAGED table there, which refuses the indexes these scripts build (CI met
# that on the identity-by-name table). The scripts declare their tables heap,
# the 1.34 script first. This installs at the oldest version, then upgrades to
# the top in such a session: the upgrade goes through, and no table of the
# extension comes out managed. (An install cannot be given that setting: a
# session may not name lakehouse as its default before the extension's access
# method exists.)
#
# Environment: PGHOST/PGPORT/PGUSER of a server with the lakehouse library
# preloaded; the publisher off; createdb and dropdb on PATH. Offline. POSIX
# sh: CI runs it with sh. Creates one database and drops it by exact name.
set -eu
db=hygiene_$(date +%s)_$$
PSQL=${PSQL:-psql}
psql() { command "$PSQL" -XqAt -v ON_ERROR_STOP=1 "$@"; }
createdb -T template0 "$db"
trap 'dropdb --if-exists "$db"' EXIT

psql -d "$db" -c "CREATE EXTENSION lakehouse VERSION '1.0';"
oldest=$(psql -d "$db" -c "SELECT am.amname FROM pg_class c JOIN pg_am am ON am.oid = c.relam
     WHERE c.oid = 'lakehouse.managed_tables'::regclass;")
[ "$oldest" = "heap" ] || { echo "managed_tables installed as: $oldest"; exit 1; }

psql -d "$db" -c "SET default_table_access_method = lakehouse; ALTER EXTENSION lakehouse UPDATE;"
managed=$(psql -d "$db" -c "SELECT count(*) FROM pg_class c JOIN pg_am am ON am.oid = c.relam
     WHERE c.relnamespace = 'lakehouse'::regnamespace
       AND c.relkind IN ('r', 'p') AND am.amname <> 'heap';")
[ "$managed" = "0" ] || { echo "extension tables that are not heap: $managed"; exit 1; }
tables=$(psql -d "$db" -c "SELECT count(*) FROM pg_class c
     WHERE c.relnamespace = 'lakehouse'::regnamespace AND c.relkind = 'r';")
version=$(psql -d "$db" -c "SELECT extversion FROM pg_extension WHERE extname = 'lakehouse';")
# the chain from 1.0 creates more than fifteen of them: a count below that
# means the upgrade did not cross the scripts that create tables
[ "$tables" -ge 15 ] || { echo "too few extension tables: $tables"; exit 1; }
echo "extension-script-hygiene: installed at 1.0 and upgraded to $version under default_table_access_method = lakehouse; $tables extension tables, none managed"
