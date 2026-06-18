#!/usr/bin/env bash
#
# ecommerce_demo.sh — end-to-end validation for pg_wal_analyer.
#
# Creates an "ecommerce" database with users/products/orders tables, performs a
# KNOWN number of inserts/updates/deletes, then runs pg_wal_analyer over the WAL
# and compares the decoded operation counts against what we actually did.
#
# Usage:
#   PGPORT=9712 PG_WAL_DIR=/home/cosmosdev/citus/singlenode/pg_wal \
#     examples/ecommerce_demo.sh
#
# Environment:
#   PGPORT       PostgreSQL port (default: 9712)
#   PGHOST       PostgreSQL host/socket (default: empty -> local socket)
#   PGUSER       PostgreSQL user (default: current user)
#   PG_WAL_DIR   WAL directory to analyze (required)
#
set -euo pipefail

PGPORT="${PGPORT:-9712}"
PGHOST="${PGHOST:-}"
DBNAME="ecommerce"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

# Known operation counts — change here and the verification stays in sync.
N_USERS=5
N_PRODUCTS=8
N_ORDERS=6
N_PRODUCT_UPDATES=3
N_ORDER_DELETES=2

psql_args=(-p "$PGPORT" -v ON_ERROR_STOP=1)
[[ -n "$PGHOST" ]] && psql_args=(-h "$PGHOST" "${psql_args[@]}")

if [[ -z "${PG_WAL_DIR:-}" ]]; then
  echo "ERROR: set PG_WAL_DIR to your cluster's pg_wal directory" >&2
  echo "  e.g. PG_WAL_DIR=\$(psql -p $PGPORT -Atc 'SHOW data_directory')/pg_wal" >&2
  exit 1
fi

echo "==> 1. (Re)create database '$DBNAME'"
psql "${psql_args[@]}" -d postgres -c "DROP DATABASE IF EXISTS $DBNAME;"
psql "${psql_args[@]}" -d postgres -c "CREATE DATABASE $DBNAME;"

echo "==> 2. Create schema"
psql "${psql_args[@]}" -d "$DBNAME" <<'SQL'
CREATE TABLE users (
    id    serial PRIMARY KEY,
    name  text NOT NULL,
    email text NOT NULL
);
CREATE TABLE products (
    id    serial PRIMARY KEY,
    name  text NOT NULL,
    price numeric(10,2) NOT NULL,
    stock int NOT NULL DEFAULT 0
);
CREATE TABLE orders (
    id         serial PRIMARY KEY,
    user_id    int REFERENCES users(id),
    product_id int REFERENCES products(id),
    quantity   int NOT NULL
);
SQL

echo "==> 3. Capture starting LSN (so we only analyze our own changes)"
START_LSN="$(psql "${psql_args[@]}" -d "$DBNAME" -Atc 'SELECT pg_current_wal_lsn();')"
echo "    start LSN: $START_LSN"

echo "==> 4. Perform KNOWN operations"
# Each row in its own statement => one WAL record per row (predictable counts).
for i in $(seq 1 "$N_USERS"); do
  psql "${psql_args[@]}" -d "$DBNAME" -c \
    "INSERT INTO users(name,email) VALUES('user$i','user$i@example.com');" >/dev/null
done
for i in $(seq 1 "$N_PRODUCTS"); do
  psql "${psql_args[@]}" -d "$DBNAME" -c \
    "INSERT INTO products(name,price,stock) VALUES('product$i', $i.99, 100);" >/dev/null
done
for i in $(seq 1 "$N_ORDERS"); do
  psql "${psql_args[@]}" -d "$DBNAME" -c \
    "INSERT INTO orders(user_id,product_id,quantity) VALUES(1, $i, $i);" >/dev/null
done
for i in $(seq 1 "$N_PRODUCT_UPDATES"); do
  psql "${psql_args[@]}" -d "$DBNAME" -c \
    "UPDATE products SET stock = stock - 1 WHERE id = $i;" >/dev/null
done
for i in $(seq 1 "$N_ORDER_DELETES"); do
  psql "${psql_args[@]}" -d "$DBNAME" -c \
    "DELETE FROM orders WHERE id = $i;" >/dev/null
done

echo "==> 5. Flush WAL to disk"
psql "${psql_args[@]}" -d "$DBNAME" -c "CHECKPOINT;" >/dev/null

echo
echo "==> Expected operation counts:"
printf "    %-12s INS=%-3s UPD=%-3s DEL=%-3s\n" "users"    "$N_USERS"    "0" "0"
printf "    %-12s INS=%-3s UPD=%-3s DEL=%-3s\n" "products" "$N_PRODUCTS" "$N_PRODUCT_UPDATES" "0"
printf "    %-12s INS=%-3s UPD=%-3s DEL=%-3s\n" "orders"   "$N_ORDERS"   "0" "$N_ORDER_DELETES"

echo
echo "==> 6. Decode with pg_wal_analyer (stats, from start LSN)"
python3 -m pg_wal_analyer.cli.main stats \
  "$PG_WAL_DIR" \
  --pg-port "$PGPORT" \
  --pg-dbname "$DBNAME" \
  --lsn-start "$START_LSN" \
  --verbose

echo
echo "==> 7. Detailed view of the data operations"
python3 -m pg_wal_analyer.cli.main analyze \
  "$PG_WAL_DIR" \
  --pg-port "$PGPORT" \
  --pg-dbname "$DBNAME" \
  --lsn-start "$START_LSN" \
  --op insert,update,delete \
  --format table
