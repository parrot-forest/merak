package merak.cluster.api;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.*;
import java.util.*;
import javax.sql.DataSource;

/**
 * Durable JDBC implementation of {@link OperationLedger} (compatible with H2, PostgreSQL, and
 * MySQL) so {@code Effect.WRITE} reconciliation survives worker JVM restarts and crashes.
 */
public final class JdbcOperationLedger implements OperationLedger {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private static final String DDL =
            """
            CREATE TABLE IF NOT EXISTS merak_remote_operations (
                operation_key VARCHAR(256) PRIMARY KEY,
                status VARCHAR(32) NOT NULL,
                worker_id VARCHAR(128) NOT NULL,
                output_json TEXT NOT NULL,
                error_msg VARCHAR(1024) NOT NULL,
                updated_epoch_ms BIGINT NOT NULL
            )
            """;

    private final DataSource dataSource;

    public JdbcOperationLedger(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        initSchema();
    }

    private void initSchema() {
        try (Connection conn = dataSource.getConnection();
                Statement st = conn.createStatement()) {
            st.execute(DDL);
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
    public void recordInProgress(String operationKey, String workerId) {
        String insertSql =
                "INSERT INTO merak_remote_operations (operation_key, status, worker_id, output_json, error_msg, updated_epoch_ms) "
                        + "VALUES (?, 'IN_PROGRESS', ?, '{}', '', ?)";
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(insertSql)) {
            ps.setString(1, operationKey);
            ps.setString(2, workerId == null ? "" : workerId);
            ps.setLong(3, System.currentTimeMillis());
            ps.executeUpdate();
        } catch (SQLException alreadyExists) {
            // Already recorded (idempotent)
        }
    }

    @Override
    public void recordCompleted(String operationKey, String workerId, Map<String, Object> output) {
        String json;
        try {
            json = MAPPER.writeValueAsString(output == null ? Map.of() : output);
        } catch (Exception err) {
            throw new IllegalStateException("Failed to serialize operation output", err);
        }
        long now = System.currentTimeMillis();
        String updateSql =
                "UPDATE merak_remote_operations SET status = 'COMPLETED', worker_id = ?, output_json = ?, error_msg = '', updated_epoch_ms = ? "
                        + "WHERE operation_key = ?";
        String insertSql =
                "INSERT INTO merak_remote_operations (operation_key, status, worker_id, output_json, error_msg, updated_epoch_ms) "
                        + "VALUES (?, 'COMPLETED', ?, ?, '', ?)";
        try (Connection conn = dataSource.getConnection()) {
            try (PreparedStatement up = conn.prepareStatement(updateSql)) {
                up.setString(1, workerId == null ? "" : workerId);
                up.setString(2, json);
                up.setLong(3, now);
                up.setString(4, operationKey);
                if (up.executeUpdate() == 1) return;
            }
            try (PreparedStatement ins = conn.prepareStatement(insertSql)) {
                ins.setString(1, operationKey);
                ins.setString(2, workerId == null ? "" : workerId);
                ins.setString(3, json);
                ins.setLong(4, now);
                ins.executeUpdate();
            } catch (SQLException race) {
                // Concurrent completion already persisted
            }
        } catch (SQLException err) {
            throw new IllegalStateException("Failed to persist completed operation: " + operationKey, err);
        }
    }
}
