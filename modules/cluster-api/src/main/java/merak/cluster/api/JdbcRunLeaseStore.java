package merak.cluster.api;

import java.sql.*;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import javax.sql.DataSource;

/**
 * Production-grade JDBC distributed {@link RunLease} store with atomic fencing-token
 * {@code generation} CAS guards (compatible with H2, PostgreSQL, and MySQL).
 *
 * <p>Guarantees at most one active owner per {@code runId}: failover atomically increments
 * {@code generation}, and any split-brain stale owner fails {@link #verifyGeneration} or
 * {@link #renew} immediately.
 */
public final class JdbcRunLeaseStore {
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

    private final DataSource dataSource;
    private final Clock clock;

    public JdbcRunLeaseStore(DataSource dataSource) {
        this(dataSource, Clock.systemUTC());
    }

    public JdbcRunLeaseStore(DataSource dataSource, Clock clock) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
        this.clock = Objects.requireNonNull(clock, "clock");
        initSchema();
    }

    private void initSchema() {
        try (Connection conn = dataSource.getConnection();
                Statement st = conn.createStatement()) {
            st.execute(DDL);
        } catch (SQLException err) {
            throw new IllegalStateException("Failed to initialize merak_run_leases schema", err);
        }
    }

    /** Atomically acquires initial generation-1 lease for a brand-new {@code runId}. */
    public Optional<RunLease> tryAcquire(
            String runId, String ownerNodeId, String ownerEndpoint, Duration leaseDuration) {
        long expiresMs = clock.millis() + Math.max(1L, leaseDuration.toMillis());
        String sql =
                "INSERT INTO merak_run_leases (run_id, owner_node_id, owner_endpoint, generation, lease_expires_epoch_ms, status) "
                        + "VALUES (?, ?, ?, 1, ?, 'RUNNING')";
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, runId);
            ps.setString(2, ownerNodeId);
            ps.setString(3, ownerEndpoint == null ? "" : ownerEndpoint);
            ps.setLong(4, expiresMs);
            ps.executeUpdate();
            return Optional.of(
                    new RunLease(
                            runId,
                            ownerNodeId,
                            ownerEndpoint,
                            1L,
                            Instant.ofEpochMilli(expiresMs),
                            RunLease.Status.RUNNING));
        } catch (SQLException dup) {
            return Optional.empty();
        }
    }

    /** Renews an active lease ONLY if {@code ownerNodeId} and {@code expectedGeneration} still match. */
    public boolean renew(
            String runId, String ownerNodeId, long expectedGeneration, Duration leaseDuration) {
        long expiresMs = clock.millis() + Math.max(1L, leaseDuration.toMillis());
        String sql =
                "UPDATE merak_run_leases SET lease_expires_epoch_ms = ? "
                        + "WHERE run_id = ? AND owner_node_id = ? AND generation = ? AND status = 'RUNNING'";
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, expiresMs);
            ps.setString(2, runId);
            ps.setString(3, ownerNodeId);
            ps.setLong(4, expectedGeneration);
            return ps.executeUpdate() == 1;
        } catch (SQLException err) {
            throw new IllegalStateException("Failed to renew lease for " + runId, err);
        }
    }

    /**
     * Atomically claims an expired {@code RUNNING} lease for failover takeover, incrementing
     * {@code generation = generation + 1} so any surviving stale owner is fenced out.
     */
    public Optional<RunLease> tryFailoverClaim(
            String runId, String newOwnerNodeId, String newOwnerEndpoint, Duration leaseDuration) {
        long nowMs = clock.millis();
        long expiresMs = nowMs + Math.max(1L, leaseDuration.toMillis());
        String sql =
                "UPDATE merak_run_leases "
                        + "SET owner_node_id = ?, owner_endpoint = ?, generation = generation + 1, lease_expires_epoch_ms = ? "
                        + "WHERE run_id = ? AND status = 'RUNNING' AND lease_expires_epoch_ms <= ?";
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, newOwnerNodeId);
            ps.setString(2, newOwnerEndpoint == null ? "" : newOwnerEndpoint);
            ps.setLong(3, expiresMs);
            ps.setString(4, runId);
            ps.setLong(5, nowMs);
            if (ps.executeUpdate() == 1) {
                return find(runId).filter(l -> newOwnerNodeId.equals(l.ownerNodeId()));
            }
            return Optional.empty();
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

        long expiresMs = clock.millis() + Math.max(1L, leaseDuration.toMillis());
        String sql =
                "UPDATE merak_run_leases "
                        + "SET owner_node_id = ?, owner_endpoint = ?, generation = generation + 1, lease_expires_epoch_ms = ? "
                        + "WHERE run_id = ? AND status = 'RUNNING'";
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, ownerNodeId);
            ps.setString(2, ownerEndpoint == null ? "" : ownerEndpoint);
            ps.setLong(3, expiresMs);
            ps.setString(4, runId);
            if (ps.executeUpdate() == 1) {
                return find(runId).filter(l -> ownerNodeId.equals(l.ownerNodeId()));
            }
            return Optional.empty();
        } catch (SQLException err) {
            throw new IllegalStateException("Failed generation advance for " + runId, err);
        }
    }

    /** Verifies fencing token ownership before committing any side effect or checkpoint. */
    public boolean verifyGeneration(String runId, String ownerNodeId, long expectedGeneration) {
        String sql =
                "SELECT 1 FROM merak_run_leases "
                        + "WHERE run_id = ? AND owner_node_id = ? AND generation = ? AND status = 'RUNNING'";
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, runId);
            ps.setString(2, ownerNodeId);
            ps.setLong(3, expectedGeneration);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next();
            }
        } catch (SQLException err) {
            throw new IllegalStateException("Failed to verify generation for " + runId, err);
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
            return ps.executeUpdate() == 1;
        } catch (SQLException err) {
            throw new IllegalStateException("Failed to update lease endpoint: " + runId, err);
        }
    }

    /**
     * Immediately expires an owned lease so another healthy peer (or next poll) can retry takeover
     * if {@code engine.resume()} failed transiently, preventing orphaned {@code RUNNING} leases.
     */
    public boolean expireForRetry(String runId, String ownerNodeId, long expectedGeneration) {
        String sql =
                "UPDATE merak_run_leases SET lease_expires_epoch_ms = 0 "
                        + "WHERE run_id = ? AND owner_node_id = ? AND generation = ? AND status = 'RUNNING'";
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, runId);
            ps.setString(2, ownerNodeId);
            ps.setLong(3, expectedGeneration);
            return ps.executeUpdate() == 1;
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
            return ps.executeUpdate() == 1;
        } catch (SQLException err) {
            throw new IllegalStateException("Failed to mark lease finished for " + runId, err);
        }
    }

    public List<RunLease> findExpiredRunning() {
        long nowMs = clock.millis();
        String sql =
                "SELECT run_id, owner_node_id, owner_endpoint, generation, lease_expires_epoch_ms, status "
                        + "FROM merak_run_leases WHERE status = 'RUNNING' AND lease_expires_epoch_ms <= ?";
        List<RunLease> out = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setLong(1, nowMs);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    out.add(mapRow(rs));
                }
            }
            return List.copyOf(out);
        } catch (SQLException err) {
            throw new IllegalStateException("Failed to query expired leases", err);
        }
    }

    public Optional<RunLease> find(String runId) {
        String sql =
                "SELECT run_id, owner_node_id, owner_endpoint, generation, lease_expires_epoch_ms, status "
                        + "FROM merak_run_leases WHERE run_id = ?";
        try (Connection conn = dataSource.getConnection();
                PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, runId);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? Optional.of(mapRow(rs)) : Optional.empty();
            }
        } catch (SQLException err) {
            throw new IllegalStateException("Failed to query lease for " + runId, err);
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
}
