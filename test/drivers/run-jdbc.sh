#!/bin/sh
# JDBC smoke test with MySQL Connector/J (needs the compose stack).
set -eu
cd "$(dirname "$0")"
V=9.1.0
docker run --rm --network host -v "$PWD":/t -w /tmp eclipse-temurin:21 sh -c "
  curl -fsSLo cj.jar https://repo1.maven.org/maven2/com/mysql/mysql-connector-j/$V/mysql-connector-j-$V.jar &&
  javac -d . /t/Smoke.java && java -cp .:cj.jar Smoke"
