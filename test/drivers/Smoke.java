// JDBC smoke test (MySQL Connector/J) against the proxy. See test/drivers/run-jdbc.sh.
import java.sql.*;
import java.util.*;

public class Smoke {
    static int failures = 0;
    static void check(String name, Object got, Object want) {
        if (!Objects.equals(String.valueOf(got), String.valueOf(want))) {
            failures++;
            System.out.println("FAIL " + name + ": got " + got + ", want " + want);
        } else {
            System.out.println("ok   " + name);
        }
    }

    public static void main(String[] a) throws Exception {
        String host = System.getenv().getOrDefault("BM_HOST", "127.0.0.1");
        String base = "jdbc:mysql://" + host + ":3307/app?sslMode=DISABLED&allowPublicKeyRetrieval=true";
        String be = "jdbc:mysql://" + host + ":13306/app?sslMode=DISABLED&allowPublicKeyRetrieval=true";
        try (Connection root = DriverManager.getConnection(be, "root", "root"); Statement s = root.createStatement()) {
            s.execute("DROP TABLE IF EXISTS jdbc_item");
            s.execute("DELETE FROM _bm_tables WHERE name = 'jdbc_item'");
            s.execute("CREATE TABLE jdbc_item (id BIGINT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(50) NOT NULL, qty INT, note TEXT, created TIMESTAMP NULL)");
            s.execute("UPDATE _bm_catalog SET version = version + 1");
        }
        Thread.sleep(2000);
        String branch = "jdbc_" + new Random().nextInt(1 << 30);
        try (Connection c = DriverManager.getConnection(base, "app", "app"); Statement s = c.createStatement()) {
            s.execute("BRANCH MANAGE jdbc_item");
            s.execute("INSERT INTO jdbc_item (name, qty) VALUES ('base', 1)");
            s.execute("BRANCH CREATE " + branch);
        }
        for (String mode : new String[]{"client", "server"}) {
            String url = base + (mode.equals("server") ? "&useServerPrepStmts=true&cachePrepStmts=true" : "") + "&rewriteBatchedStatements=true";
            try (Connection c = DriverManager.getConnection(url, "app+" + branch, "app")) {
                c.setAutoCommit(false);
                PreparedStatement ins = c.prepareStatement("INSERT INTO jdbc_item (name, qty, note, created) VALUES (?, ?, ?, ?)", Statement.RETURN_GENERATED_KEYS);
                ins.setString(1, mode); ins.setInt(2, 5); ins.setString(3, "né"); ins.setTimestamp(4, Timestamp.valueOf("2024-01-02 03:04:05"));
                check(mode + " insert", ins.executeUpdate(), 1);
                ResultSet k = ins.getGeneratedKeys();
                check(mode + " generated key", k.next() && k.getLong(1) > 0, true);
                PreparedStatement batch = c.prepareStatement("INSERT INTO jdbc_item (name, qty) VALUES (?, ?)");
                for (int i = 0; i < 3; i++) { batch.setString(1, mode + "-b" + i); batch.setInt(2, i); batch.addBatch(); }
                int[] counts = batch.executeBatch();
                check(mode + " batch", counts.length, 3);
                c.commit();
                PreparedStatement sel = c.prepareStatement("SELECT name, qty, note, created FROM jdbc_item WHERE name = ?");
                sel.setString(1, mode);
                ResultSet r = sel.executeQuery();
                check(mode + " row", r.next(), true);
                check(mode + " text", r.getString(3), "né");
                check(mode + " timestamp", r.getTimestamp(4), Timestamp.valueOf("2024-01-02 03:04:05"));
                ResultSetMetaData md = r.getMetaData();
                check(mode + " metadata", md.getColumnName(1) + "," + md.getColumnCount(), "name,4");
                check(mode + " metadata table", md.getTableName(1), "jdbc_item");
                PreparedStatement up = c.prepareStatement("UPDATE jdbc_item SET qty = qty + 10 WHERE name LIKE ?");
                up.setString(1, mode + "-b%");
                check(mode + " update count", up.executeUpdate(), 3);
                c.rollback();
                Statement st = c.createStatement();
                ResultSet sum = st.executeQuery("SELECT SUM(qty) FROM jdbc_item WHERE name LIKE '" + mode + "-b%'");
                sum.next();
                check(mode + " rollback", sum.getInt(1), 3);
                DatabaseMetaData dm = c.getMetaData();
                ResultSet cols = dm.getColumns("app", null, "jdbc_item", null);
                List<String> names = new ArrayList<>();
                while (cols.next()) names.add(cols.getString("COLUMN_NAME"));
                check(mode + " getColumns", names, List.of("id", "name", "qty", "note", "created"));
                ResultSet pk = dm.getPrimaryKeys("app", null, "jdbc_item");
                List<String> pks = new ArrayList<>();
                while (pk.next()) pks.add(pk.getString("COLUMN_NAME"));
                check(mode + " getPrimaryKeys", pks, List.of("id"));
                c.commit();
            }
        }
        try (Connection c = DriverManager.getConnection(base, "app", "app"); Statement s = c.createStatement()) {
            ResultSet r = s.executeQuery("SELECT COUNT(*) FROM jdbc_item");
            r.next();
            check("root untouched", r.getInt(1), 1);
        }
        if (failures > 0) { System.out.println(failures + " failure(s)"); System.exit(1); }
        System.out.println("all JDBC checks passed");
    }
}
