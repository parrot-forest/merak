package merak.cluster.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.*;
import java.util.*;
import javax.sql.DataSource;

/**
 * Durable JDBC implementation of {@link OperationLedger} (compatible with H2, PostgreSQL, and
 * MySQL) providing atomic {@link #tryBeginInProgress} mutual exclusion, terminal failure
 * persistence, MySQL {@code LONGTEXT} support, {@code autoCommit=false} pool compatibility, and
 * strict non-duplicate error propagation.
 */
public final class JdbcOperationLedger implements OperationLedger {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final int MAX_ERROR_LEN = 1024;

    private final DataSource dataSource;

    public JdbcOperationLedger(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        initSchema();
    }

    private void initSchema() {
        try (Connection conn = dataSource.getConnection()) {
            String product = "";
            try {
                DatabaseMetaData md = conn.getMetaData();
                if (md != null && md.getDatabaseProductName() != null) {
                    product = md.getDatabaseProductName().toLowerCase(Locale.ROOT);
                }
            } catch (SQLException ignored) {
            }
            String textType = product.contains("mysql") ? "LONGTEXT" : "TEXT";
            String ddl =
                    "CREATE TABLE IF NOT EXISTS merak_remote_operations ("
                            + "operation_key VARCHAR(256) PRIMARY KEY, "
                            + "status VARCHAR(32) NOT NULL, "
                            + "worker_id VARCHAR(128) NOT NULL, "
                            + "output_json " + textType + " NOT NULL, "
                            + "error_msg VARCHAR(1024) NOT NULL, "
                            + "updated_epoch_ms BIGINT NOT NULL"
                            + ")";
            try (Statement st = conn.createStatement()) {
                st.execute(ddl);
            }
            commitIfNeeded(conn);
        } catch (SQLException err) {
            throw new IllegalStateException("Failed to initialize merak_remote_operations schema", err);
        }
    }

    @Override
    @SuppressWarnings("unchecked")
    public Optional<RemoteTaskResult> find(String operationKey) {
        String sql =
                "SELECT status, worker_id, output_json, error_msg FROM merak_remote_operations WHERE operation_key = ?";
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, operationKey);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return Optional.empty();
                RemoteTaskResult.Status st = RemoteTaskResult.Status.valueOf(rs.getString(1));
                String workerId = rs.getString(2);
                String json = rs.getString(3);
                String err = rs.getString(4);
                Map<String, Object> out =
                        (json == null || json.isBlank())
                                ? Map.of()
                                : MAPPER.readValue(json, LinkedHashMap.class);
                return Optional.of(new RemoteTaskResult(operationKey, st, workerId, out, err));
            }
        } catch (Exception err) {
            throw new IllegalStateException("Failed to read operation ledger: " + operationKey, err);
        }
    }

    @Override
    public boolean tryBeginInProgress(String operationKey, String workerId) {
        String insertSql =
                "INSERT INTO merak_remote_operations (operation_key, status, worker_id, output_json, error_msg, updated_epoch_ms) "
                        + "VALUES (?, 'IN_PROGRESS', ?, '{}', '', ?)";
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(insertSql)) {
            ps.setString(1, operationKey);
            ps.setString(2, workerId == null ? "" : workerId);
            ps.setLong(3, System.currentTimeMillis());
            ps.executeUpdate();
            commitIfNeeded(conn);
            return true;
        } catch (SQLException err) {
            if (isDuplicateKey(err)) {
                return false;
            }
            throw new IllegalStateException("Failed to claim IN_PROGRESS operation: " + operationKey, err);
        }
    }

    @Override
    public void recordInProgress(String operationKey, String workerId) {
        tryBeginInProgress(operationKey, workerId);
    }

    @Override
    public void recordCompleted(String operationKey, String workerId, Map<String, Object> output) {
        String json;
        try {
            json = MAPPER.writeValueAsString(output == null ? Map.of() : output);
        } catch (Exception err) {
            throw new IllegalStateException("Failed to serialize operation output", err);
        }
        upsertStatus(operationKey, "COMPLETED", workerId, json, "");
    }

    @Override
    public void recordFailed(String operationKey, String workerId, String errorMessage) {
        upsertStatus(operationKey, "FAILED", workerId, "{}", truncateError(errorMessage));
    }

    @Override
    public void recordFencedNotStarted(String operationKey, String workerId, String reason) {
        String insertSql =
                "INSERT INTO merak_remote_operations (operation_key, status, worker_id, output_json, error_msg, updated_epoch_ms) "
                        + "VALUES (?, 'NOT_STARTED', ?, '{}', ?, ?)";
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(insertSql)) {
            ps.setString(1, operationKey);
            ps.setString(2, workerId == null ? "" : workerId);
            ps.setString(3, truncateError(reason));
            ps.setLong(4, System.currentTimeMillis());
            ps.executeUpdate();
            commitIfNeeded(conn);
        } catch (SQLException err) {
            if (!isDuplicateKey(err)) {
                throw new IllegalStateException("Failed to record fenced tombstone: " + operationKey, err);
            }
        }
    }

    private void upsertStatus(
            String operationKey, String status, String workerId, String json, String errorMsg) {
        long now = System.currentTimeMillis();
        String safeWorker = workerId == null ? "" : workerId;
        String updateSql =
                "UPDATE merak_remote_operations SET status = ?, worker_id = ?, output_json = ?, error_msg = ?, updated_epoch_ms = ? "
                        + "WHERE operation_key = ? AND status <> 'COMPLETED'";
        String insertSql =
                "INSERT INTO merak_remote_operations (operation_key, status, worker_id, output_json, error_msg, updated_epoch_ms) "
                        + "VALUES (?, ?, ?, ?, ?, ?)";
        try (Connection conn = dataSource.getConnection()) {
            try (PreparedStatement up = conn.prepareStatement(updateSql)) {
                up.setString(1, status);
                up.setString(2, safeWorker);
                up.setString(3, json);
                up.setString(4, errorMsg);
                up.setLong(5, now);
                up.setString(6, operationKey);
                if (up.executeUpdate() == 1) {
                    commitIfNeeded(conn);
                    return;
                }
            }
            try (PreparedStatement ins = conn.prepareStatement(insertSql)) {
                ins.setString(1, operationKey);
                ins.setString(2, status);
                ins.setString(3, safeWorker);
                ins.setString(4, json);
                ins.setString(5, errorMsg);
                ins.setLong(6, now);
                ins.executeUpdate();
                commitIfNeeded(conn);
            } catch (SQLException race) {
                rollbackQuietly(conn);
                if (!isDuplicateKey(race)) {
                    throw race;
                }
            }
        } catch (SQLException err) {
            throw new IllegalStateException("Failed to persist operation status (" + status + "): " + operationKey, err);
        }
    }

    private static String truncateError(String msg) {
        if (msg == null) return "";
        return msg.length() <= MAX_ERROR_LEN ? msg : msg.substring(0, MAX_ERROR_LEN);
    }

    private static boolean isDuplicateKey(SQLException err) {
        SQLException cur = err;
        while (cur != null) {
            String state = cur.getSQLState();
            if ("23505".equals(state) || "23000".equals(state)) return true;
            cur = cur.getNextException();
        }
        return false;
    }

    private static void commitIfNeeded(Connection conn) throws SQLException {
        if (!conn.getAutoCommit()) {
            conn.commit();
        }
    }

    private static void rollbackQuietly(Connection conn) {
        try {
            if (!conn.getAutoCommit()) conn.rollback();
        } catch (SQLException ignored) {
        }
    }
}
