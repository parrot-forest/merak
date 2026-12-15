package merak.cluster.api;

import java.sql.*;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import javax.sql.DataSource;

/**
 * Production-grade JDBC distributed {@link RunLease} store with atomic fencing-token
 * {@code generation} CAS guards, database server clock alignment (eliminating multi-node NTP skew
 * split-brain), indexed bounded expired-lease scans, expiry-checked {@link #verifyGeneration},
 * generation-advancing {@link #expireForRetry}, and {@code autoCommit=false} pool compatibility
 * (H2, PostgreSQL, and MySQL).
 */
public final class JdbcRunLeaseStore {
    public static final int DEFAULT_SCAN_LIMIT = 200;

    private static final String DDL =
            """
            CREATE TABLE IF NOT EXISTS merak_run_leases (
                run_id VARCHAR(128) PRIMARY KEY,
                owner_node_id VARCHAR(128) NOT NULL,
                owner_endpoint VARCHAR(256) NOT NULL,
                generation BIGINT NOT NULL,
                lease_expires_epoch_ms BIGINT NOT NULL,
                status VARCHAR(32) NOT NULL
            )
            """;

    private static final String INDEX_DDL =
            "CREATE INDEX IF NOT EXISTS idx_merak_run_leases_status_exp "
                    + "ON merak_run_leases (status, lease_expires_epoch_ms)";

    private enum Dialect {
        POSTGRESQL,
        MYSQL,
        H2,
        OTHER
    }

    private final DataSource dataSource;
    private final Clock clock;
    private final boolean useDatabaseClock;
    private final Dialect dialect;

    /** Production constructor using the authoritative database server clock for lease timing. */
    public JdbcRunLeaseStore(DataSource dataSource) {
        this(dataSource, Clock.systemUTC(), true);
    }

    /** Deterministic constructor using an explicit {@link Clock} (ideal for clock-skew/expiry tests). */
    public JdbcRunLeaseStore(DataSource dataSource, Clock clock) {
        this(dataSource, clock, false);
    }

    private JdbcRunLeaseStore(DataSource dataSource, Clock clock, boolean useDatabaseClock) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.useDatabaseClock = useDatabaseClock;
        this.dialect = initSchemaAndDetectDialect();
    }

    private Dialect initSchemaAndDetectDialect() {
        try (Connection conn = dataSource.getConnection()) {
            Dialect detected = Dialect.OTHER;
            try {
                DatabaseMetaData md = conn.getMetaData();
                if (md != null && md.getDatabaseProductName() != null) {
                    String name = md.getDatabaseProductName().toLowerCase(Locale.ROOT);
                    if (name.contains("postgres")) detected = Dialect.POSTGRESQL;
                    else if (name.contains("mysql") || name.contains("mariadb")) detected = Dialect.MYSQL;
                    else if (name.contains("h2")) detected = Dialect.H2;
                }
            } catch (SQLException ignored) {
            }
            try (Statement st = conn.createStatement()) {
                st.execute(DDL);
                try {
                    st.execute(INDEX_DDL);
                } catch (SQLException ignored) {
                    // Some MySQL versions lack CREATE INDEX IF NOT EXISTS
                }
            }
            commitIfNeeded(conn);
            return detected;
        } catch (SQLException err) {
            throw new IllegalStateException("Failed to initialize merak_run_leases schema", err);
        }
    }

    /** Returns authoritative current epoch milliseconds (DB server clock in production, or injected Clock). */
    public long currentEpochMillis() {
        if (!useDatabaseClock) return clock.millis();
        try (Connection conn = dataSource.getConnection()) {
            return dbEpochMillis(conn);
        } catch (SQLException err) {
            throw new IllegalStateException("Failed to read database server clock", err);
        }
    }

    private long dbEpochMillis(Connection conn) throws SQLException {
        if (!useDatabaseClock) return clock.millis();
        String sql =
                switch (dialect) {
                    case POSTGRESQL -> "SELECT CAST(EXTRACT(EPOCH FROM CURRENT_TIMESTAMP) * 1000 AS BIGINT)";
                    case MYSQL -> "SELECT CAST(UNIX_TIMESTAMP(CURRENT_TIMESTAMP(3)) * 1000 AS SIGNED)";
                    case H2 -> "SELECT DATEDIFF('MILLISECOND', TIMESTAMP '1970-01-01 00:00:00', CURRENT_TIMESTAMP())";
                    case OTHER -> null;
                };
        if (sql == null) return clock.millis();
        try (Statement st = conn.createStatement();
                ResultSet rs = st.executeQuery(sql)) {
            if (rs.next()) return rs.getLong(1);
            return clock.millis();
        }
    }

    /** Atomically acquires initial generation-1 lease for a brand-new {@code runId}. */
    public Optional<RunLease> tryAcquire(
            String runId, String ownerNodeId, String ownerEndpoint, Duration leaseDuration) {
        String safeEndpoint = ownerEndpoint == null ? "" : ownerEndpoint;
        String sql =
                "INSERT INTO merak_run_leases (run_id, owner_node_id, owner_endpoint, generation, lease_expires_epoch_ms, status) "
                        + "VALUES (?, ?, ?, 1, ?, 'RUNNING')";
        try (Connection conn = dataSource.getConnection()) {
            long expiresMs = dbEpochMillis(conn) + Math.max(1L, leaseDuration.toMillis());
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setString(1, runId);
                ps.setString(2, ownerNodeId);
                ps.setString(3, safeEndpoint);
                ps.setLong(4, expiresMs);
                ps.executeUpdate();
            }
            commitIfNeeded(conn);
            return Optional.of(
                    new RunLease(
                            runId,
                            ownerNodeId,
                            safeEndpoint,
                            1L,
                            Instant.ofEpochMilli(expiresMs),
                            RunLease.Status.RUNNING));
        } catch (SQLException err) {
            if (isDuplicateKey(err)) {
                return Optional.empty();
            }
            throw new IllegalStateException("Failed to acquire lease for " + runId, err);
        }
    }

    /** Renews an active lease ONLY if {@code ownerNodeId} and {@code expectedGeneration} still match. */
    public boolean renew(
            String runId, String ownerNodeId, long expectedGeneration, Duration leaseDuration) {
        String sql =
                "UPDATE merak_run_leases SET lease_expires_epoch_ms = ? "
                        + "WHERE run_id = ? AND owner_node_id = ? AND generation = ? AND status = 'RUNNING'";
        try (Connection conn = dataSource.getConnection()) {
            long expiresMs = dbEpochMillis(conn) + Math.max(1L, leaseDuration.toMillis());
            int updated;
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setLong(1, expiresMs);
                ps.setString(2, runId);
                ps.setString(3, ownerNodeId);
                ps.setLong(4, expectedGeneration);
                updated = ps.executeUpdate();
            }
            commitIfNeeded(conn);
            return updated == 1;
        } catch (SQLException err) {
            throw new IllegalStateException("Failed to renew lease for " + runId, err);
        }
    }

    /**
     * Atomically claims an expired {@code RUNNING} lease for failover takeover inside a single
     * connection/transaction, incrementing {@code generation = generation + 1} so any surviving
     * stale owner is fenced out.
     */
    public Optional<RunLease> tryFailoverClaim(
            String runId, String newOwnerNodeId, String newOwnerEndpoint, Duration leaseDuration) {
        String safeEndpoint = newOwnerEndpoint == null ? "" : newOwnerEndpoint;
        String sql =
                "UPDATE merak_run_leases "
                        + "SET owner_node_id = ?, owner_endpoint = ?, generation = generation + 1, lease_expires_epoch_ms = ? "
                        + "WHERE run_id = ? AND status = 'RUNNING' AND lease_expires_epoch_ms <= ?";
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            if (prevAuto) conn.setAutoCommit(false);
            try {
                long nowMs = dbEpochMillis(conn);
                long expiresMs = nowMs + Math.max(1L, leaseDuration.toMillis());
                int updated;
                try (PreparedStatement ps = conn.prepareStatement(sql)) {
                    ps.setString(1, newOwnerNodeId);
                    ps.setString(2, safeEndpoint);
                    ps.setLong(3, expiresMs);
                    ps.setString(4, runId);
                    ps.setLong(5, nowMs);
                    updated = ps.executeUpdate();
                }
                Optional<RunLease> result =
                        updated == 1
                                ? findOnConnection(conn, runId).filter(l -> newOwnerNodeId.equals(l.ownerNodeId()))
                                : Optional.empty();
                conn.commit();
                return result;
            } catch (SQLException err) {
                rollbackQuietly(conn);
                throw err;
            } finally {
                restoreAutoCommit(conn, prevAuto);
            }
        } catch (SQLException err) {
            throw new IllegalStateException("Failed failover claim for " + runId, err);
        }
    }

    /**
     * Atomically forces takeover for Sharding rebalance (e.g. Akka Cluster Sharding reactivation),
     * incrementing {@code generation = generation + 1} regardless of lease timer.
     */
    public Optional<RunLease> claimOrAdvanceGeneration(
            String runId, String ownerNodeId, String ownerEndpoint, Duration leaseDuration) {
        Optional<RunLease> acquired = tryAcquire(runId, ownerNodeId, ownerEndpoint, leaseDuration);
        if (acquired.isPresent()) return acquired;

        String safeEndpoint = ownerEndpoint == null ? "" : ownerEndpoint;
        String sql =
                "UPDATE merak_run_leases "
                        + "SET owner_node_id = ?, owner_endpoint = ?, generation = generation + 1, lease_expires_epoch_ms = ? "
                        + "WHERE run_id = ? AND status = 'RUNNING'";
        try (Connection conn = dataSource.getConnection()) {
            boolean prevAuto = conn.getAutoCommit();
            if (prevAuto) conn.setAutoCommit(false);
            try {
                long expiresMs = dbEpochMillis(conn) + Math.max(1L, leaseDuration.toMillis());
                int updated;
                try (PreparedStatement ps = conn.prepareStatement(sql)) {
                    ps.setString(1, ownerNodeId);
                    ps.setString(2, safeEndpoint);
                    ps.setLong(3, expiresMs);
                    ps.setString(4, runId);
                    updated = ps.executeUpdate();
                }
                Optional<RunLease> result =
                        updated == 1
                                ? findOnConnection(conn, runId).filter(l -> ownerNodeId.equals(l.ownerNodeId()))
                                : Optional.empty();
                conn.commit();
                return result;
            } catch (SQLException err) {
                rollbackQuietly(conn);
                throw err;
            } finally {
                restoreAutoCommit(conn, prevAuto);
            }
        } catch (SQLException err) {
            throw new IllegalStateException("Failed generation advance for " + runId, err);
        }
    }

    /**
     * Verifies BOTH fencing token ownership AND non-expired lease validity before committing any
     * side effect or dispatching remote work.
     */
    public boolean verifyGeneration(String runId, String ownerNodeId, long expectedGeneration) {
        String sql =
                "SELECT 1 FROM merak_run_leases "
                        + "WHERE run_id = ? AND owner_node_id = ? AND generation = ? "
                        + "AND status = 'RUNNING' AND lease_expires_epoch_ms > ?";
        try (Connection conn = dataSource.getConnection()) {
            long nowMs = dbEpochMillis(conn);
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setString(1, runId);
                ps.setString(2, ownerNodeId);
                ps.setLong(3, expectedGeneration);
                ps.setLong(4, nowMs);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next();
                }
            }
        } catch (SQLException err) {
            throw new IllegalStateException("Failed to verify generation for " + runId, err);
        }
    }

    /** Verifies that {@code expectedGeneration} is the active non-expired generation for {@code runId}. */
    public boolean verifyActiveGeneration(String runId, long expectedGeneration) {
        String sql =
                "SELECT 1 FROM merak_run_leases "
                        + "WHERE run_id = ? AND generation = ? AND status = 'RUNNING' AND lease_expires_epoch_ms > ?";
        try (Connection conn = dataSource.getConnection()) {
            long nowMs = dbEpochMillis(conn);
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setString(1, runId);
                ps.setLong(2, expectedGeneration);
                ps.setLong(3, nowMs);
                try (ResultSet rs = ps.executeQuery()) {
                    return rs.next();
                }
            }
        } catch (SQLException err) {
            throw new IllegalStateException("Failed to verify active generation for " + runId, err);
        }
    }

    /** Updates the endpoint metadata for an owned lease (e.g. attaching persisted Merak UUID). */
    public boolean updateEndpoint(
            String runId, String ownerNodeId, long expectedGeneration, String ownerEndpoint) {
        String sql =
                "UPDATE merak_run_leases SET owner_endpoint = ? "
                        + "WHERE run_id = ? AND owner_node_id = ? AND generation = ? AND status = 'RUNNING'";
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, ownerEndpoint == null ? "" : ownerEndpoint);
            ps.setString(2, runId);
            ps.setString(3, ownerNodeId);
            ps.setLong(4, expectedGeneration);
            int updated = ps.executeUpdate();
            commitIfNeeded(conn);
            return updated == 1;
        } catch (SQLException err) {
            throw new IllegalStateException("Failed to update lease endpoint: " + runId, err);
        }
    }

    /**
     * Immediately expires an owned lease AND advances {@code generation = generation + 1} so the
     * failed owner is fenced out and another healthy peer can immediately retry takeover without
     * leaving an orphaned {@code RUNNING} lease.
     */
    public boolean expireForRetry(String runId, String ownerNodeId, long expectedGeneration) {
        String sql =
                "UPDATE merak_run_leases SET lease_expires_epoch_ms = 0, generation = generation + 1 "
                        + "WHERE run_id = ? AND owner_node_id = ? AND generation = ? AND status = 'RUNNING'";
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, runId);
            ps.setString(2, ownerNodeId);
            ps.setLong(3, expectedGeneration);
            int updated = ps.executeUpdate();
            commitIfNeeded(conn);
            return updated == 1;
        } catch (SQLException err) {
            throw new IllegalStateException("Failed to expire lease for retry: " + runId, err);
        }
    }

    public boolean markFinished(
            String runId, String ownerNodeId, long expectedGeneration, RunLease.Status terminalStatus) {
        if (terminalStatus == RunLease.Status.RUNNING) {
            throw new IllegalArgumentException("Terminal status cannot be RUNNING");
        }
        String sql =
                "UPDATE merak_run_leases SET status = ? "
                        + "WHERE run_id = ? AND owner_node_id = ? AND generation = ? AND status = 'RUNNING'";
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, terminalStatus.name());
            ps.setString(2, runId);
            ps.setString(3, ownerNodeId);
            ps.setLong(4, expectedGeneration);
            int updated = ps.executeUpdate();
            commitIfNeeded(conn);
            return updated == 1;
        } catch (SQLException err) {
            throw new IllegalStateException("Failed to mark lease finished for " + runId, err);
        }
    }

    public List<RunLease> findExpiredRunning() {
        return findExpiredRunning(DEFAULT_SCAN_LIMIT);
    }

    public List<RunLease> findExpiredRunning(int limit) {
        int capped = Math.max(1, Math.min(1000, limit));
        String sql =
                "SELECT run_id, owner_node_id, owner_endpoint, generation, lease_expires_epoch_ms, status "
                        + "FROM merak_run_leases WHERE status = 'RUNNING' AND lease_expires_epoch_ms <= ? "
                        + "ORDER BY lease_expires_epoch_ms ASC LIMIT ?";
        List<RunLease> out = new ArrayList<>();
        try (Connection conn = dataSource.getConnection()) {
            long nowMs = dbEpochMillis(conn);
            try (PreparedStatement ps = conn.prepareStatement(sql)) {
                ps.setLong(1, nowMs);
                ps.setInt(2, capped);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        out.add(mapRow(rs));
                    }
                }
            }
            return List.copyOf(out);
        } catch (SQLException err) {
            throw new IllegalStateException("Failed to query expired leases", err);
        }
    }

    public Optional<RunLease> find(String runId) {
        try (Connection conn = dataSource.getConnection()) {
            return findOnConnection(conn, runId);
        } catch (SQLException err) {
            throw new IllegalStateException("Failed to query lease for " + runId, err);
        }
    }

    private static Optional<RunLease> findOnConnection(Connection conn, String runId) throws SQLException {
        String sql =
                "SELECT run_id, owner_node_id, owner_endpoint, generation, lease_expires_epoch_ms, status "
                        + "FROM merak_run_leases WHERE run_id = ?";
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(mapRow(rs)) : Optional.empty();
            }
        }
    }

    private static RunLease mapRow(ResultSet rs) throws SQLException {
        return new RunLease(
                rs.getString(1),
                rs.getString(2),
                rs.getString(3),
                rs.getLong(4),
                Instant.ofEpochMilli(rs.getLong(5)),
                RunLease.Status.valueOf(rs.getString(6)));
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

    private static void restoreAutoCommit(Connection conn, boolean prevAuto) {
        try {
            if (conn.getAutoCommit() != prevAuto) conn.setAutoCommit(prevAuto);
        } catch (SQLException ignored) {
        }
    }
}
