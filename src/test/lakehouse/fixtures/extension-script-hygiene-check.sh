#!/bin/sh
# Extension-script hygiene: every table the extension's scripts create is
# heap, whatever the session's default access method.
#
# default_table_access_method = lakehouse is a real session setting once the
# extension exists — this tree's pg_dump sets it around a managed table's
# CREATE TABLE — and an upgrade script that names no access method creates a
# MANAGED table there, which refuses the indexes these scripts build (CI met
# that on the identity-by-name table). The install script and every upgrade
# script (lakehouse--<v>--<w>.sql) declare their tables heap. An install
# cannot be given that setting (a session may not name lakehouse as its
# default before the extension's access method exists), so the install is
# checked as installed. The extension is installed at its base version, 0.1,
# so that every later upgrade script then runs under the setting, and no
# table may come out managed. Every script is also read statically
# (extension_script_tables.py, which carries its own self-test): each
# CREATE TABLE names USING heap.
#
# The scripts are plain ASCII (scripts/check_extension_ascii.py), and install
# and update in databases that are not UTF-8: PostgreSQL reads a script in the
# encoding of the database, where a dash of UTF-8 in a comment can be an error.
#
# Environment: PGHOST/PGPORT/PGUSER of a server with the lakehouse library
# preloaded; the publisher off; createdb and dropdb on PATH. Offline. POSIX
# sh: CI runs it with sh. Creates three databases and drops them by exact name.
set -eu
db=hygiene_$(date +%s)_$$
PSQL=${PSQL:-psql}
psql() { command "$PSQL" -XqAt -v ON_ERROR_STOP=1 "$@"; }
createdb -T template0 "$db"
trap 'for d in "$db" "${db}_euc_jp" "${db}_latin1"; do dropdb --if-exists "$d"; done' EXIT

# the base of the upgrade chain: every later upgrade script runs below
psql -d "$db" -c "CREATE EXTENSION lakehouse VERSION '0.1';"
oldest=$(psql -d "$db" -c "SELECT am.amname FROM pg_class c JOIN pg_am am ON am.oid = c.relam
     WHERE c.oid = 'lakehouse.managed_tables'::regclass;")
[ "$oldest" = "heap" ] || { echo "managed_tables installed as: $oldest"; exit 1; }

# every CREATE TABLE of every script names its access method
here=$(dirname "$0")
sharedir=$(pg_config --sharedir)/extension
python3 -B "$here/extension_script_tables.py" --self-test
python3 -B "$here/extension_script_tables.py" "$sharedir"/lakehouse--*.sql

# and is ASCII, so that it also loads where the encoding is another one
python3 -B "$here/../../../../scripts/check_extension_ascii.py"
for encoding in EUC_JP LATIN1; do
	other=${db}_$(echo "$encoding" | tr 'A-Z' 'a-z')
	createdb -T template0 -E "$encoding" --locale=C "$other"
	psql -d "$other" -c "CREATE EXTENSION lakehouse; DROP EXTENSION lakehouse;
	     CREATE EXTENSION lakehouse VERSION '0.1'; ALTER EXTENSION lakehouse UPDATE;"
done

base=$(psql -d "$db" -c "SELECT extversion FROM pg_extension WHERE extname = 'lakehouse';")
psql -d "$db" -c "SET default_table_access_method = lakehouse; ALTER EXTENSION lakehouse UPDATE;"
# the extension's own tables, wherever a script put them: its members
members="FROM pg_class c JOIN pg_depend d ON d.classid = 'pg_class'::regclass
     AND d.objid = c.oid AND d.deptype = 'e'
     JOIN pg_extension e ON e.oid = d.refobjid AND e.extname = 'lakehouse'"
managed=$(psql -d "$db" -c "SELECT count(*) $members JOIN pg_am am ON am.oid = c.relam
     WHERE c.relkind IN ('r', 'p') AND am.amname <> 'heap';")
[ "$managed" = "0" ] || {
	echo "extension tables that are not heap: $managed"
	psql -d "$db" -c "SELECT c.oid::regclass $members JOIN pg_am am ON am.oid = c.relam
	     WHERE c.relkind IN ('r', 'p') AND am.amname <> 'heap';"
	exit 1
}
tables=$(psql -d "$db" -c "SELECT count(*) $members WHERE c.relkind = 'r';")
version=$(psql -d "$db" -c "SELECT extversion FROM pg_extension WHERE extname = 'lakehouse';")
if [ "$version" = "$base" ]; then
	update="no update from $base is available yet"
else
	update="updated from $base to $version under default_table_access_method = lakehouse"
fi
# the install creates more than fifteen of them: a count below that means
# the install script lost the parts that create tables
[ "$tables" -ge 15 ] || { echo "too few extension tables: $tables"; exit 1; }
echo "extension-script-hygiene: installed at $base; $update; $tables extension tables, none managed; every script's CREATE TABLE names heap; installs and updates in EUC_JP and LATIN1"
