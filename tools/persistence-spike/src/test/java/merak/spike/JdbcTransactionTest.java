package merak.spike;

import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.io.*;
import java.nio.file.Path;
import java.sql.*;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

/** 选型探针；不作为Merak运行时恢复的完成证据。 */
@Timeout(25)
public class JdbcTransactionTest {
    @TempDir Path directory;

    private String url() {
        return "jdbc:h2:file:"
                + directory.resolve("run")
                + ";WRITE_DELAY=0;DB_CLOSE_ON_EXIT=FALSE;LOCK_TIMEOUT=3000";
    }

    private static void schema(String url) throws SQLException {
        try (var connection = DriverManager.getConnection(url);
                var sql = connection.createStatement()) {
            sql.execute(
                    "CREATE TABLE merak_run (id VARCHAR(64) PRIMARY KEY, revision BIGINT NOT NULL, epoch BIGINT NOT NULL, payload VARCHAR(1024) NOT NULL)");
            sql.execute(
                    "CREATE TABLE merak_outbox (event_id VARCHAR(64) PRIMARY KEY, run_id VARCHAR(64) NOT NULL, revision BIGINT NOT NULL, payload VARCHAR(1024) NOT NULL)");
            sql.execute("INSERT INTO merak_run VALUES ('run', 0, 1, 'initial')");
        }
    }

    private static int update(Connection connection, long revision, long epoch)
            throws SQLException {
        try (var update =
                connection.prepareStatement(
                        "UPDATE merak_run SET revision=revision+1, payload='next' WHERE id='run' AND revision=? AND epoch=?")) {
            update.setLong(1, revision);
            update.setLong(2, epoch);
            return update.executeUpdate();
        }
    }

    private static void outbox(Connection connection, long revision) throws SQLException {
        try (var insert =
                connection.prepareStatement(
                        "INSERT INTO merak_outbox VALUES ('event', 'run', ?, 'state.changed')")) {
            insert.setLong(1, revision);
            insert.executeUpdate();
        }
    }

    private static long revision(String url) throws SQLException {
        try (var connection = DriverManager.getConnection(url);
                var sql = connection.createStatement();
                var rows = sql.executeQuery("SELECT revision FROM merak_run WHERE id='run'")) {
            assertTrue(rows.next());
            return rows.getLong(1);
        }
    }

    private static long events(String url) throws SQLException {
        try (var connection = DriverManager.getConnection(url);
                var sql = connection.createStatement();
                var rows = sql.executeQuery("SELECT COUNT(*) FROM merak_outbox")) {
            assertTrue(rows.next());
            return rows.getLong(1);
        }
    }

    @Test
    void snapshotAndOutboxCommitTogetherAndRollbackTogetherAcrossReopen() throws Exception {
        var url = url();
        schema(url);
        try (var connection = DriverManager.getConnection(url)) {
            connection.setAutoCommit(false);
            assertEquals(1, update(connection, 0, 1));
            outbox(connection, 1);
            connection.rollback();
        }
        assertEquals(0, revision(url));
        assertEquals(0, events(url));
        try (var connection = DriverManager.getConnection(url)) {
            connection.setAutoCommit(false);
            assertEquals(1, update(connection, 0, 1));
            outbox(connection, 1);
            connection.commit();
        }
        assertEquals(1, revision(url));
        assertEquals(1, events(url));
    }

    @Test
    void takeoverEpochRejectsOldOwnerEvenWhenItKnowsTheLatestRevision() throws Exception {
        var url = url();
        schema(url);
        try (var connection = DriverManager.getConnection(url);
                var sql = connection.createStatement()) {
            assertEquals(
                    1,
                    sql.executeUpdate(
                            "UPDATE merak_run SET epoch=2, revision=1 WHERE id='run' AND epoch=1 AND revision=0"));
        }
        try (var connection = DriverManager.getConnection(url)) {
            connection.setAutoCommit(false);
            assertEquals(0, update(connection, 1, 1));
            connection.rollback();
            assertEquals(0, update(connection, 0, 2));
            connection.rollback();
            assertEquals(1, update(connection, 1, 2));
            outbox(connection, 2);
            connection.commit();
        }
        assertEquals(2, revision(url));
        assertEquals(1, events(url));
    }

    @Test
    void eventUniquenessFailureRollsBackItsStateUpdate() throws Exception {
        var url = url();
        schema(url);
        try (var connection = DriverManager.getConnection(url)) {
            connection.setAutoCommit(false);
            assertEquals(1, update(connection, 0, 1));
            outbox(connection, 1);
            connection.commit();
            assertEquals(1, update(connection, 1, 1));
            assertThrows(SQLException.class, () -> outbox(connection, 2));
            connection.rollback();
        }
        assertEquals(1, revision(url));
        assertEquals(1, events(url));
    }

    @ParameterizedTest
    @ValueSource(strings = {"before_commit", "after_commit"})
    void forceKilledJvmRecoversOnlyCommittedStateAndOutbox(String boundary) throws Exception {
        var url = url();
        schema(url);
        var process =
                new ProcessBuilder(
                                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                                "-cp",
                                System.getProperty("java.class.path"),
                                JdbcTransactionTest.class.getName(),
                                url,
                                boundary)
                        .redirectErrorStream(true)
                        .start();
        try {
            var output =
                    CompletableFuture.supplyAsync(
                            () -> {
                                try {
                                    return new BufferedReader(
                                                    new InputStreamReader(process.getInputStream()))
                                            .readLine();
                                } catch (IOException failure) {
                                    throw new UncheckedIOException(failure);
                                }
                            });
            assertEquals(boundary, output.get(10, TimeUnit.SECONDS));
            process.destroyForcibly();
            assertTrue(process.waitFor(5, TimeUnit.SECONDS));
            long expected = boundary.equals("after_commit") ? 1 : 0;
            assertEquals(expected, revision(url));
            assertEquals(expected, events(url));
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                assertTrue(process.waitFor(5, TimeUnit.SECONDS));
            }
        }
    }

    public static void main(String[] args) throws Exception {
        try (var connection = DriverManager.getConnection(args[0])) {
            connection.setAutoCommit(false);
            if (update(connection, 0, 1) != 1) throw new IllegalStateException("CAS failed");
            outbox(connection, 1);
            if (args[1].equals("after_commit")) connection.commit();
            System.out.println(args[1]);
            System.out.flush();
            new CountDownLatch(1).await();
        }
    }
}
