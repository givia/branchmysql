#!/bin/sh
# Drives the proxy with the stock mysql 8.4 command-line client.
# Usage: docker compose up -d --build && scripts/cli-acceptance.sh
set -eu
MYSQL="docker compose exec -T mysql mysql --protocol=TCP -hproxy -P3307 --table"
q() { user=$1; shift; echo "-- [$user] $*"; $MYSQL -u"$user" -papp app -e "$*" 2>&1 | { grep -v 'Using a password' || true; }; }
docker compose exec -T mysql mysql -uroot -proot app -e "
  DROP TABLE IF EXISTS customer;
  CREATE TABLE customer (id BIGINT NOT NULL, name VARCHAR(100) NOT NULL, city VARCHAR(100) NOT NULL,
    PRIMARY KEY (id), INDEX city_lookup (city));
  INSERT INTO customer VALUES (42, 'Ann', 'Amsterdam'), (43, 'Ben', 'Amsterdam');
  DELETE FROM _bm_tables WHERE name = 'customer'; DELETE FROM _bm_branches WHERE id > 1; UPDATE _bm_branches SET head_revision = 0;" 2>/dev/null
docker compose restart proxy >/dev/null 2>&1; sleep 1
q app "BRANCH MANAGE customer"
q app "BRANCH CREATE A"
q app "BRANCH CREATE C FROM A"
q app+A "UPDATE customer SET city = 'Rotterdam' WHERE id = 42; DELETE FROM customer WHERE id = 43; SELECT * FROM customer WHERE city = 'Amsterdam'; SELECT * FROM customer WHERE id = 42"
q app+C "SELECT * FROM customer"
q app "SELECT * FROM customer; BRANCH LIST"
q app+A "BEGIN; SELECT * FROM customer WHERE id = 42 FOR UPDATE; UPDATE customer SET city = 'Utrecht' WHERE id = 42; COMMIT; SELECT * FROM customer"
q app+A "SHOW CREATE TABLE customer" | head -3 >/dev/null
q app+A "BRANCH CURRENT"
echo "-- physical rows (backend, for inspection only)"
docker compose exec -T mysql mysql -uroot -proot app --table -e "SELECT * FROM customer ORDER BY branch_id, id, revision" 2>/dev/null
