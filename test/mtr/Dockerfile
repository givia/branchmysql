# Image bm-mtr:8.4 used by test/mtr/run.sh: mysql:8.4 (mysqltest, mysql
# client) plus MySQL's regression test files.
#   docker build -t bm-mtr:8.4 test/mtr
FROM mysql:8.4
ARG V=8.4.13-1.el9.x86_64
RUN set -e; mkdir -p /tmp/rpm && cd /tmp/rpm; \
    curl -fsSLO https://repo.mysql.com/yum/mysql-8.4-community/el/9/x86_64/mysql-community-test-$V.rpm; \
    curl -fsSL https://repo.mysql.com/RPM-GPG-KEY-mysql-2023 -o key && rpm --import key; \
    rpm -K mysql-community-test-$V.rpm; rpm -i --nodeps mysql-community-test-$V.rpm; rm -rf /tmp/rpm; \
    microdnf install -y diffutils && microdnf clean all
