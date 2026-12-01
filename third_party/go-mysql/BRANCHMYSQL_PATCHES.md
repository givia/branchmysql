# Local patches to go-mysql v1.16.0

Vendored from github.com/go-mysql-org/go-mysql@v1.16.0 (via `replace` in the
root go.mod). Both changes are candidates for upstream pull requests.

1. `server/server_conf.go`: `CLIENT_FOUND_ROWS` is user-configurable, so a
   server built on the library can advertise it. Drivers only send flags the
   server advertises; without this, `clientFoundRows=true` (go-sql-driver) or
   JDBC's default `useAffectedRows=false` silently stop working through a proxy.
2. `server/stmt.go` (`bindStmtArgs`): skip parameters already supplied with
   COM_STMT_SEND_LONG_DATA. The execute packet carries their type but no value;
   the library tried to read one and failed with "Malform packet".

Found by running the go-sql-driver/mysql test suite through BranchMySQL
(`TestFoundRows2`, `TestLongData`).
3. `client/resp.go` (`readResultRows`): with `CLIENT_DEPRECATE_EOF` (always
   requested by the library), read the warning count from the OK packet that
   terminates a resultset. It was dropped, so `SELECT 1/0` through the proxy
   reported no warnings (found by MySQL's own `null.test`).
4. Multi-statement support (`server/server_conf.go`, `server/command.go`,
   `server/resp.go`): `CLIENT_MULTI_STATEMENTS` may be advertised, and a
   handler implementing `MultiQueryHandler` can answer COM_QUERY with a
   `*MultiResult` (several results flagged `SERVER_MORE_RESULTS_EXISTS`,
   optionally ending in an error packet).

Trimmed for vendoring: upstream tests (`*_test.go`), `test_util/`, `docker/`
(which contained test TLS keys), `examples/`, `cmd/` and images were removed;
nothing BranchMySQL builds depends on them.
5. `server/resp.go` (`writeOK`): send the OK packet's info string to clients
   without `CLIENT_SESSION_TRACK` (it was only written inside the
   session-tracking suffix), e.g. "Records: 5  Duplicates: 2  Warnings: 0"
   (found by MySQL's `insert_update.test`).
6. `client/resp.go` (`handleOKPacket`): read the info string when
   `CLIENT_SESSION_TRACK` is not negotiated (the client library never requests
   it, so the info of every backend OK packet was dropped before it could be
   forwarded; patch 5 alone was not enough). MySQL sends it length-prefixed
   even then, contrary to the protocol documentation (`string<EOF>`).
7. `client/branchmysql.go` (`SetMultiStatements`): COM_SET_OPTION from the
   client side, so the proxy can run a multi-statement text it cannot parse
   (e.g. one containing `CREATE PROCEDURE ... BEGIN ... END`) natively.
8. `server/command.go` (`PendingMultiHandler`): COM_STMT_EXECUTE can be
   answered with several results (prepared `CALL` of a procedure returning
   result sets).
9. `server/conn.go`: the initial handshake reports `SERVER_STATUS_AUTOCOMMIT`
   like MySQL. Without it PyMySQL believed autocommit was off, skipped
   `SET autocommit = 0`, and its `rollback()` undid nothing (found by the
   Python driver smoke test).
10. `client/branchmysql.go` (`ResetConnection`): COM_RESET_CONNECTION from
    the client side, so a client's reset reaches the backend session.
