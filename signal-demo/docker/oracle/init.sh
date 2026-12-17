#!/usr/bin/env bash
set -euo pipefail

admin_password=${DEMO_ORACLE_ADMIN_PASSWORD:?Set a demo Oracle administrator password}
app_password=${DEMO_ORACLE_APP_PASSWORD:?Set a demo Oracle application password}
enable_ann=${DEMO_ENABLE_ANN:-true}
for password in "$admin_password" "$app_password"; do
    if ! [[ "$password" =~ ^[A-Za-z0-9_#-]{8,30}$ ]]; then
        printf '%s\n' 'Use 8–30 ASCII letters, digits, underscores, hashes, or hyphens for the demo Oracle passwords.' >&2
        exit 2
    fi
done
if [[ "$enable_ann" != true && "$enable_ann" != false ]]; then
    printf '%s\n' 'DEMO_ENABLE_ANN must be true or false.' >&2
    exit 2
fi

script_dir=$(cd -- "$(dirname -- "$0")" && pwd)
ddl=$(mktemp)
log=$(mktemp)
trap 'rm -f -- "$ddl" "$log"' EXIT

if [[ "$enable_ann" == true ]]; then
    printf '%s\n' 'ALTER SYSTEM SET vector_memory_size=128M SCOPE=BOTH;' >> "$ddl"
fi
cat >> "$ddl" <<SQL
ALTER SESSION SET CONTAINER=FREEPDB1;
CREATE USER IF NOT EXISTS signal_app IDENTIFIED BY "$app_password" QUOTA UNLIMITED ON users;
GRANT CREATE SESSION, CREATE TABLE, CREATE PROPERTY GRAPH TO signal_app;
SQL
if [[ "$enable_ann" == true ]]; then
    printf '%s\n' 'ALTER SYSTEM SET vector_memory_size=64M SCOPE=BOTH;' >> "$ddl"
fi
printf 'CONNECT signal_app/"%s"@//oracle:1521/FREEPDB1\n' "$app_password" >> "$ddl"

# Install the production DDL with the supported 26ai existence clauses.
sed -e 's/^CREATE TABLE /CREATE TABLE IF NOT EXISTS /' \
    -e 's/^CREATE INDEX /CREATE INDEX IF NOT EXISTS /' \
    -e 's/^CREATE PROPERTY GRAPH /CREATE PROPERTY GRAPH IF NOT EXISTS /' \
    "$script_dir/sql/schema.sql" >> "$ddl"

if [[ "$enable_ann" == true ]]; then
    cat >> "$ddl" <<'SQL'
DECLARE
    index_count PLS_INTEGER;
BEGIN
    SELECT COUNT(*) INTO index_count FROM user_indexes WHERE index_name = 'BS_GRAPH_EMBEDDING_HNSW';
    IF index_count = 0 THEN
        EXECUTE IMMEDIATE q'~
SQL
    sed -e '/^--/d' -e 's/;[[:space:]]*$//' "$script_dir/sql/vector-index.sql" >> "$ddl"
    cat >> "$ddl" <<'SQL'
~';
    END IF;
END;
/
SQL
fi

# Supply passwords on stdin so they are absent from SQL*Plus process arguments.
if ! sqlplus -s -L /nolog > "$log" 2>&1 <<SQL
WHENEVER OSERROR EXIT FAILURE
WHENEVER SQLERROR EXIT FAILURE ROLLBACK
SET ECHO OFF VERIFY OFF DEFINE OFF
CONNECT sys/"$admin_password"@//oracle:1521/FREE AS SYSDBA
@"$ddl"
SELECT COUNT(*) AS visible_vertices
FROM GRAPH_TABLE (bs_transaction_graph
    MATCH (v IS graph_entity)
    COLUMNS (v.entity_id AS entity_id)
);
EXIT SUCCESS
SQL
then
    cat "$log" >&2
    exit 1
fi

# SQL*Plus command errors do not always affect the process exit status.
if grep -Eq '^[[:space:]]*(SP2|ORA|TNS)-[0-9]+' "$log"; then
    cat "$log" >&2
    exit 1
fi
printf '%s\n' 'Oracle demo schema is ready.'
