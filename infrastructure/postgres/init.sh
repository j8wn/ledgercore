#!/bin/sh
set -eu
for role in ledger transaction fraud audit; do
    case "$role" in
        ledger) password="$DB_LEDGER_PASSWORD" ;;
        transaction) password="$DB_TRANSACTION_PASSWORD" ;;
        fraud) password="$DB_FRAUD_PASSWORD" ;;
        audit) password="$DB_AUDIT_PASSWORD" ;;
    esac
    psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
        -v role="$role" -v password="$password" <<'SQL'
CREATE ROLE :"role" LOGIN PASSWORD :'password';
CREATE DATABASE :"role" OWNER :"role";
REVOKE CONNECT ON DATABASE :"role" FROM PUBLIC;
SQL
done
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
    -v runtime_password="$DB_LEDGER_RUNTIME_PASSWORD" <<'SQL'
CREATE ROLE ledger_runtime LOGIN PASSWORD :'runtime_password';
GRANT CONNECT ON DATABASE ledger TO ledger_runtime;
SQL
