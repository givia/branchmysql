"""Driver smoke test: PyMySQL and MySQL Connector/Python against the proxy.

Run (with the compose stack up):
  docker run --rm --network host -v $PWD/test/drivers:/t python:3.12 \
    sh -c 'pip -q install pymysql mysql-connector-python && python /t/smoke.py'
"""
import os
import sys

HOST = os.environ.get("BM_HOST", "127.0.0.1")
PORT = int(os.environ.get("BM_PORT", "3307"))
BACKEND_PORT = int(os.environ.get("BM_BACKEND_PORT", "13306"))
failures = []


def check(name, got, want):
    if got != want:
        failures.append(f"{name}: got {got!r}, want {want!r}")
        print("FAIL", name, got, want)
    else:
        print("ok  ", name)


def run(label, connect, **cursor_kw):
    # Fresh table: dropping a branched table through the proxy is refused,
    # so reset it on the backend directly.
    import pymysql
    be = pymysql.connect(host=HOST, port=BACKEND_PORT, user="root", password="root", database="app", autocommit=True)
    bc = be.cursor()
    bc.execute("DROP TABLE IF EXISTS drv_item")
    bc.execute("DELETE FROM _bm_tables WHERE name = 'drv_item'")
    bc.execute("CREATE TABLE drv_item (id INT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(50) NOT NULL, price DECIMAL(10,2), created DATETIME)")
    bc.execute("UPDATE _bm_catalog SET version = version + 1")  # the proxy reloads its catalog
    be.close()
    import time
    time.sleep(2)
    admin = connect("app")
    cur = admin.cursor()
    cur.execute("BRANCH MANAGE drv_item")
    cur.execute("INSERT INTO drv_item (name, price, created) VALUES ('base', 1.50, '2024-01-02 03:04:05')")
    admin.commit()
    import random
    branch = f"drv_{label}_{random.randrange(1 << 30)}"
    cur.execute(f"BRANCH CREATE {branch}")
    admin.close()

    c = connect(f"app+{branch}")
    cur = c.cursor(**cursor_kw)
    # parameters, autocommit off by default in DB-API drivers
    cur.execute("INSERT INTO drv_item (name, price, created) VALUES (%s, %s, %s)", ("p1", "2.25", "2024-05-06 07:08:09"))
    check(f"{label} lastrowid", cur.lastrowid > 0, True)
    cur.executemany("INSERT INTO drv_item (name, price) VALUES (%s, %s)", [("m1", 1), ("m2", 2), ("m3", 3)])
    check(f"{label} executemany rowcount", cur.rowcount, 3)
    c.commit()
    cur.execute("SELECT name, price, created FROM drv_item WHERE name = %s", ("p1",))
    row = cur.fetchone()
    check(f"{label} decimal", str(row[1]), "2.25")
    check(f"{label} datetime", str(row[2]), "2024-05-06 07:08:09")
    cur.execute("UPDATE drv_item SET price = price * 2 WHERE name LIKE %s", ("m%",))
    check(f"{label} update rowcount", cur.rowcount, 3)
    c.rollback()
    cur.execute("SELECT SUM(price) FROM drv_item WHERE name LIKE 'm%'")
    check(f"{label} rollback", str(cur.fetchone()[0]), "6.00")
    cur.execute("SELECT COUNT(*) FROM drv_item")
    check(f"{label} branch rows", cur.fetchone()[0], 5)
    c.close()

    root = connect("app")
    cur = root.cursor()
    cur.execute("SELECT COUNT(*) FROM drv_item")
    check(f"{label} root untouched", cur.fetchone()[0], 1)
    cur.execute("SHOW COLUMNS FROM drv_item")
    check(f"{label} SHOW COLUMNS", [r[0] for r in cur.fetchall()], ["id", "name", "price", "created"])
    root.close()


import pymysql  # noqa: E402

run("pymysql", lambda user: pymysql.connect(host=HOST, port=PORT, user=user, password="app", database="app"))

import mysql.connector  # noqa: E402

run("connector", lambda user: mysql.connector.connect(host=HOST, port=PORT, user=user, password="app", database="app", use_pure=True))
run("connector_prepared", lambda user: mysql.connector.connect(host=HOST, port=PORT, user=user, password="app", database="app", use_pure=True), prepared=True)


if failures:
    print(f"{len(failures)} failure(s)")
    sys.exit(1)
print("all driver checks passed")
