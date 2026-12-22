#!/usr/bin/env bash
set -euo pipefail

app_password=${DEMO_ORACLE_APP_PASSWORD:?Set a demo Oracle application password}
enable_hnsw=${DEMO_ENABLE_HNSW_INDEX:-false}
local_admin=false
if [[ "${1:-}" == --local ]]; then
    local_admin=true
    shift
fi
mode=${1:-install}
if (( $# > 1 )) || [[ "$mode" != install && "$mode" != prepare-vector && "$mode" != repair-app-login ]]; then
    printf '%s\n' 'Usage: init.sh [--local] [install|prepare-vector|repair-app-login]' >&2
    exit 2
fi
if [[ "$mode" == repair-app-login && "$local_admin" == false ]]; then
    printf '%s\n' 'Run repair-app-login with --local inside the Oracle container.' >&2
    exit 2
fi

passwords=("$app_password")
if [[ "$local_admin" == true ]]; then
    admin_connect='CONNECT / AS SYSDBA'
else
    admin_password=${DEMO_ORACLE_ADMIN_PASSWORD:?Set a demo Oracle administrator password}
    passwords+=("$admin_password")
    admin_connect="CONNECT sys/\"$admin_password\"@//oracle:1521/FREE AS SYSDBA"
fi
for password in "${passwords[@]}"; do
    if ! [[ "$password" =~ ^[A-Za-z0-9_#-]{8,30}$ ]]; then
        printf '%s\n' 'Use 8–30 ASCII letters, digits, underscores, hashes, or hyphens for the demo Oracle passwords.' >&2
        exit 2
    fi
done
if [[ "$enable_hnsw" != true && "$enable_hnsw" != false ]]; then
    printf '%s\n' 'DEMO_ENABLE_HNSW_INDEX must be true or false.' >&2
    exit 2
fi
script_dir=$(cd -- "$(dirname -- "$0")" && pwd)
ddl=$(mktemp)
log=$(mktemp)
trap 'rm -f -- "$ddl" "$log"' EXIT
app_connect="CONNECT signal_app/\"$app_password\"@//oracle:1521/FREEPDB1"

if [[ "$mode" == repair-app-login ]]; then
    cat > "$ddl" <<SQL
ALTER SESSION SET CONTAINER=FREEPDB1;
ALTER USER signal_app IDENTIFIED BY "$app_password" ACCOUNT UNLOCK;
$app_connect
SELECT USER FROM dual;
SQL
elif [[ "$mode" == prepare-vector ]]; then
    # A running instance with a zero startup vector pool cannot grow it with SCOPE=BOTH.
    cat > "$ddl" <<'SQL'
SET SERVEROUTPUT ON
DECLARE
    vector_size NUMBER;
BEGIN
    SELECT TO_NUMBER(value) INTO vector_size FROM v$parameter WHERE name = 'vector_memory_size';
    IF vector_size = 0 THEN
        EXECUTE IMMEDIATE 'ALTER SYSTEM SET vector_memory_size=128M SCOPE=SPFILE';
        DBMS_OUTPUT.PUT_LINE('Vector pool saved. Restart the Oracle container before creating the HNSW index.');
    ELSE
        DBMS_OUTPUT.PUT_LINE('The Oracle vector pool is already enabled.');
    END IF;
END;
/
SQL
else
    cat > "$ddl" <<SQL
ALTER SESSION SET CONTAINER=FREEPDB1;
-- Some Graph Quickstart images ship FREEPDB1 without USERS and default to SYSTEM.
CREATE TABLESPACE IF NOT EXISTS users DATAFILE '/opt/oracle/oradata/FREE/FREEPDB1/bs_users.dbf'
    SIZE 64M AUTOEXTEND ON NEXT 64M;
CREATE USER IF NOT EXISTS signal_app IDENTIFIED BY "$app_password" DEFAULT TABLESPACE users QUOTA UNLIMITED ON users;
GRANT CREATE SESSION, CREATE TABLE, CREATE SEQUENCE, CREATE PROPERTY GRAPH, CREATE VIEW, CREATE TRIGGER TO signal_app;
SQL
    printf '%s\n' "$app_connect" >> "$ddl"

    # Install the production DDL with the supported 26ai existence clauses.
    sed -e 's/^CREATE TABLE /CREATE TABLE IF NOT EXISTS /' \
        -e 's/^CREATE INDEX /CREATE INDEX IF NOT EXISTS /' \
        -e 's/^CREATE PROPERTY GRAPH /CREATE PROPERTY GRAPH IF NOT EXISTS /' \
        "$script_dir/sql/schema.sql" >> "$ddl"
    cat "$script_dir/sql/delivery.sql" >> "$ddl"
    cat "$script_dir/sql/customer-profile.sql" >> "$ddl"
    cat >> "$ddl" <<'SQL'
SELECT COUNT(*) AS profile_probe FROM bs_customer_profile_v WHERE 1 = 0;
SELECT COUNT(*) AS attribution_probe FROM bs_tx_customer_v WHERE 1 = 0;
SELECT COUNT(*) AS visible_vertices
FROM GRAPH_TABLE (bs_transaction_graph
    MATCH (v IS graph_entity)
    COLUMNS (v.entity_id AS entity_id)
);
SQL

    if [[ "$enable_hnsw" == true ]]; then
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
fi

# Supply passwords on stdin so they are absent from SQL*Plus process arguments.
status=0
sqlplus -s -L /nolog > "$log" 2>&1 <<SQL || status=$?
WHENEVER OSERROR EXIT FAILURE
WHENEVER SQLERROR EXIT FAILURE ROLLBACK
SET ECHO OFF VERIFY OFF DEFINE OFF
$admin_connect
@"$ddl"
EXIT SUCCESS
SQL

# SQL*Plus command errors do not always affect the process exit status.
if (( status != 0 )) || grep -Eq '^[[:space:]]*(SP2|ORA|TNS)-[0-9]+' "$log"; then
    if [[ "$mode" == repair-app-login ]]; then
        # SQL*Plus can echo the failed SQL line, including the password.
        printf '%s\n' 'Oracle demo application login repair failed.' >&2
        grep -Eo '^[[:space:]]*(SP2|ORA|TNS)-[0-9]+' "$log" >&2 || true
    else
        cat "$log" >&2
    fi
    exit 1
fi
if [[ "$mode" == prepare-vector ]]; then
    cat "$log"
elif [[ "$mode" == repair-app-login ]]; then
    printf '%s\n' 'Oracle demo application login verified.'
else
    printf '%s\n' 'Oracle demo schema is ready.'
fi
