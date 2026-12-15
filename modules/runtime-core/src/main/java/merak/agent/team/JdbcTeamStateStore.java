package merak.agent.team;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.sql.*;
import java.util.*;
import javax.sql.DataSource;
import merak.api.Values;

/**
 * Durable JDBC persistence store for multi-agent team state ({@link TeamBudgetLedger},
 * {@link PeerMailbox}, and cumulative spawn counters), closing the crash-durability gap across
 * JVM restarts on H2, PostgreSQL, and MySQL.
 */
public final class JdbcTeamStateStore {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public record PersistedTeamState(
            String teamRunId,
            Values budgetSnapshot,
            Values mailboxSnapshot,
            int totalSpawned,
            Map<String, Integer> roleSpawnCounts) {}

    private final DataSource dataSource;

    public JdbcTeamStateStore(DataSource dataSource) {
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
                    "CREATE TABLE IF NOT EXISTS merak_team_state ("
                            + "team_run_id VARCHAR(128) PRIMARY KEY, "
                            + "budget_json " + textType + " NOT NULL, "
                            + "mailbox_json " + textType + " NOT NULL, "
                            + "total_spawned INTEGER NOT NULL, "
                            + "role_counts_json " + textType + " NOT NULL, "
                            + "updated_epoch_ms BIGINT NOT NULL"
                            + ")";
            try (Statement st = conn.createStatement()) {
                st.execute(ddl);
            }
            if (!conn.getAutoCommit()) conn.commit();
        } catch (SQLException err) {
            throw new IllegalStateException("Failed to initialize merak_team_state schema", err);
        }
    }

    public void save(PersistedTeamState state) {
        Objects.requireNonNull(state, "state");
        try {
            String budgetJson = MAPPER.writeValueAsString(state.budgetSnapshot().asMap());
            String mailboxJson = MAPPER.writeValueAsString(state.mailboxSnapshot().asMap());
            String roleJson = MAPPER.writeValueAsString(state.roleSpawnCounts());
            long now = System.currentTimeMillis();
            try (Connection conn = dataSource.getConnection()) {
                String updateSql =
                        "UPDATE merak_team_state SET budget_json=?, mailbox_json=?, total_spawned=?, role_counts_json=?, updated_epoch_ms=? WHERE team_run_id=?";
                try (PreparedStatement up = conn.prepareStatement(updateSql)) {
                    up.setString(1, budgetJson);
                    up.setString(2, mailboxJson);
                    up.setInt(3, state.totalSpawned());
                    up.setString(4, roleJson);
                    up.setLong(5, now);
                    up.setString(6, state.teamRunId());
                    if (up.executeUpdate() == 1) {
                        if (!conn.getAutoCommit()) conn.commit();
                        return;
                    }
                }
                String insertSql =
                        "INSERT INTO merak_team_state (team_run_id, budget_json, mailbox_json, total_spawned, role_counts_json, updated_epoch_ms) VALUES (?,?,?,?,?,?)";
                try (PreparedStatement ins = conn.prepareStatement(insertSql)) {
                    ins.setString(1, state.teamRunId());
                    ins.setString(2, budgetJson);
                    ins.setString(3, mailboxJson);
                    ins.setInt(4, state.totalSpawned());
                    ins.setString(5, roleJson);
                    ins.setLong(6, now);
                    ins.executeUpdate();
                }
                if (!conn.getAutoCommit()) conn.commit();
            }
        } catch (Exception err) {
            throw new IllegalStateException("Failed to persist team state for " + state.teamRunId(), err);
        }
    }

    @SuppressWarnings("unchecked")
    public Optional<PersistedTeamState> load(String teamRunId) {
        String sql =
                "SELECT budget_json, mailbox_json, total_spawned, role_counts_json FROM merak_team_state WHERE team_run_id=?";
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, teamRunId);
            try (ResultSet rs = ps.executeQuery()) {
                if (!rs.next()) return Optional.empty();
                Map<String, Object> budgetMap = MAPPER.readValue(rs.getString(1), LinkedHashMap.class);
                Map<String, Object> mailboxMap = MAPPER.readValue(rs.getString(2), LinkedHashMap.class);
                int totalSpawned = rs.getInt(3);
                Map<String, Object> rawRoles = MAPPER.readValue(rs.getString(4), LinkedHashMap.class);
                Map<String, Integer> roleCounts = new LinkedHashMap<>();
                rawRoles.forEach((k, v) -> roleCounts.put(k, ((Number) v).intValue()));
                return Optional.of(
                        new PersistedTeamState(
                                teamRunId,
                                Values.copyOf(budgetMap),
                                Values.copyOf(mailboxMap),
                                totalSpawned,
                                Collections.unmodifiableMap(roleCounts)));
            }
        } catch (Exception err) {
            throw new IllegalStateException("Failed to load team state for " + teamRunId, err);
        }
    }
}
