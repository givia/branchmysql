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
