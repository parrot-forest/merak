package merak.store;

import javax.sql.DataSource;
import java.io.*;
import java.security.*;
import java.sql.*;
import java.time.Instant;
import java.time.Clock;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;

/** JDBC事务存储；支持H2与PostgreSQL。借入DataSource，close不关闭宿主连接池。 */
public final class JdbcRunStore implements RunStore {
    private static final String CREATE_SCHEMA =
            "CREATE TABLE IF NOT EXISTS merak_schema (singleton INTEGER PRIMARY KEY CHECK (singleton=1), format_version INTEGER NOT NULL)";
    private static final String COLUMNS =
            "run_id, revision, owner_epoch, payload, payload_hash, event_count, receipt_count, last_sequence";
    private static final String LIFE_COLUMNS =
            "c.run_id AS life_id,c.touched_millis AS life_touched,c.phase AS life_phase,c.terminal AS life_terminal,c.revision AS life_revision,c.owner_epoch AS life_epoch,c.payload_hash AS life_payload,c.archive_hash AS life_archive,c.last_sequence AS life_sequence";
    private static final String JOIN_COLUMNS =
            "r.run_id,r.revision,r.owner_epoch,r.payload,r.payload_hash,r.event_count,r.receipt_count,r.last_sequence,"
                    + LIFE_COLUMNS;
    private static final String JOIN =
            " FROM merak_run r LEFT JOIN merak_lifecycle c ON c.run_id=r.run_id";
    private final DataSource source;
    private final StoreLimits limits;
    private final Clock clock;
    private final AtomicBoolean closed = new AtomicBoolean();
    private volatile boolean initialized;

    public JdbcRunStore(DataSource source) {
        this(source, StoreLimits.defaults());
    }

    public JdbcRunStore(DataSource source, StoreLimits limits) {
        this(source, limits, Clock.systemUTC());
    }

    public JdbcRunStore(DataSource source, StoreLimits limits, Clock clock) {
        this.source = Objects.requireNonNull(source);
        this.limits = Objects.requireNonNull(limits);
        this.clock = Objects.requireNonNull(clock);
    }

    public StoreLimits limits() {
        return limits;
    }

    private static final long PG_INIT_ADVISORY_LOCK_KEY = 7281946502314L;

    @Override
    public synchronized void initialize() {
        checkOpen();
        if (initialized) return;
        try (var connection = source.getConnection()) {
            boolean originalAutoCommit = connection.getAutoCommit();
            String product = connection.getMetaData().getDatabaseProductName();
            boolean postgres = "PostgreSQL".equalsIgnoreCase(product);
            if (!"H2".equals(product) && !postgres)
                throw new RunStoreException(RunStoreException.Code.UNSUPPORTED_DATABASE);
            // H2 2.3.232 can silently restore an older state during close-time compaction.
            if ("H2".equals(product)
                    && connection
                            .getMetaData()
                            .getDatabaseProductVersion()
                            .matches("2\\.3\\.232(?:\\s.*)?"))
                throw new RunStoreException(RunStoreException.Code.UNSUPPORTED_DATABASE_VERSION);
            String binaryColumnType = postgres ? "BYTEA" : "BLOB";
            try {
                if (postgres) {
                    // Serialize concurrent PostgreSQL cold-start DDL across JVM nodes via
                    // transaction-scoped advisory lock, eliminating pg_type_typname_nsp_index 23505 races.
                    connection.setAutoCommit(false);
                    try (var lockStmt = connection.prepareStatement("SELECT pg_advisory_xact_lock(?)")) {
                        lockStmt.setLong(1, PG_INIT_ADVISORY_LOCK_KEY);
                        try (var ignored = lockStmt.executeQuery()) {
                            // Advisory lock held until commit/rollback
                        }
                    }
                } else {
                    connection.setAutoCommit(true);
                }
                boolean schemaVisible = tableExists(connection, "merak_schema");
                if (!schemaVisible) execute(connection, CREATE_SCHEMA);
                columns(
                        connection,
                        "merak_schema",
                        Map.of("singleton", Types.INTEGER, "format_version", Types.INTEGER),
                        Map.of());
                Integer version = version(connection);
                if (version != null && version != 2)
                    throw new RunStoreException(RunStoreException.Code.INCOMPATIBLE_SCHEMA);
                if (!postgres && schemaVisible && version == null) {
                    // H2先发布表、后创建约束。空版本头表用同一DDL取得数据库元数据锁，等并发创建真正结束；
                    // 已发布或不支持的版本不执行这条语句，IF NOT EXISTS也不会修复现有结构。
                    execute(connection, CREATE_SCHEMA);
                    version = version(connection);
                    if (version != null && version != 2)
                        throw new RunStoreException(RunStoreException.Code.INCOMPATIBLE_SCHEMA);
                }
                primaryKey(connection, "merak_schema", Set.of("singleton"));
                if (version == null) {
                    execute(
                            connection,
                            "CREATE TABLE IF NOT EXISTS merak_run (run_id VARCHAR(36) PRIMARY KEY, revision BIGINT NOT NULL, owner_epoch BIGINT NOT NULL, payload "
                                    + binaryColumnType
                                    + " NOT NULL, payload_hash VARCHAR(64) NOT NULL, event_count INTEGER NOT NULL, receipt_count INTEGER NOT NULL, last_sequence BIGINT NOT NULL)");
                    // 与建表同一schema操作，避开H2独立CREATE INDEX IF NOT EXISTS的并发竞争。
                    execute(
                            connection,
                            "CREATE TABLE IF NOT EXISTS merak_outbox (run_id VARCHAR(36) NOT NULL, event_id VARCHAR(36) NOT NULL, sequence_no BIGINT NOT NULL, revision BIGINT NOT NULL, event_type VARCHAR(128) NOT NULL, payload "
                                    + binaryColumnType
                                    + " NOT NULL, payload_hash VARCHAR(64) NOT NULL, acknowledged BOOLEAN NOT NULL, PRIMARY KEY(run_id,event_id), CONSTRAINT merak_outbox_sequence UNIQUE(run_id,sequence_no), CONSTRAINT merak_outbox_pending UNIQUE(run_id,acknowledged,sequence_no), FOREIGN KEY(run_id) REFERENCES merak_run(run_id))");
                    execute(
                            connection,
                            "CREATE TABLE IF NOT EXISTS merak_received (run_id VARCHAR(36) NOT NULL, event_id VARCHAR(36) NOT NULL, direction SMALLINT NOT NULL, revision BIGINT NOT NULL, PRIMARY KEY(run_id,event_id,direction), FOREIGN KEY(run_id) REFERENCES merak_run(run_id))");
                    execute(
                            connection,
                            "CREATE TABLE IF NOT EXISTS merak_lifecycle (run_id VARCHAR(36) PRIMARY KEY, touched_millis BIGINT NOT NULL, phase VARCHAR(16) NOT NULL, terminal BOOLEAN NOT NULL, revision BIGINT NOT NULL, owner_epoch BIGINT NOT NULL, payload_hash VARCHAR(64) NOT NULL, archive_hash VARCHAR(64) NOT NULL, last_sequence BIGINT NOT NULL, CONSTRAINT merak_lifecycle_retention UNIQUE(phase,terminal,touched_millis,run_id))");
                    validateSchema(connection);
                    validateLifecycleSchema(connection);
                    try {
                        execute(connection, "INSERT INTO merak_schema VALUES (1,2)");
                    } catch (SQLException failure) {
                        if (!duplicate(failure)) throw failure;
                    }
                }
                validateSchema(connection);
                if (!Integer.valueOf(2).equals(version(connection)))
                    throw new RunStoreException(RunStoreException.Code.INCOMPATIBLE_SCHEMA);
                validateLifecycleSchema(connection);
                if (postgres) {
                    connection.commit();
                }
            } catch (SQLException | RuntimeException failure) {
                if (postgres) {
                    try {
                        connection.rollback();
                    } catch (SQLException ignored) {
                    }
                }
                throw failure;
            } finally {
                try {
                    if (connection.getAutoCommit() != originalAutoCommit) {
                        connection.setAutoCommit(originalAutoCommit);
                    }
                } catch (SQLException ignored) {
                }
            }
        } catch (SQLException failure) {
            throw unavailable(failure);
        }
        checkOpen();
        initialized = true;
    }

    private static String escapeMetadataPattern(DatabaseMetaData metadata, String literal)
            throws SQLException {
        String esc = metadata.getSearchStringEscape();
        if (esc == null || esc.isEmpty()) return literal;
        return literal.replace(esc, esc + esc).replace("_", esc + "_").replace("%", esc + "%");
    }

    private static boolean tableExists(Connection connection, String table) throws SQLException {
        var metadata = connection.getMetaData();
        String name =
                metadata.storesUpperCaseIdentifiers() ? table.toUpperCase(Locale.ROOT) : table;
        String schema = connection.getSchema();
        String schemaPat = schema == null ? null : escapeMetadataPattern(metadata, schema);
        try (var tables =
                metadata.getTables(
                        connection.getCatalog(),
                        schemaPat,
                        escapeMetadataPattern(metadata, name),
                        new String[] {"TABLE"})) {
            while (tables.next()) {
                if (name.equals(tables.getString("TABLE_NAME"))
                        && (schema == null || schema.equals(tables.getString("TABLE_SCHEM")))) {
                    return true;
                }
            }
            return false;
        }
    }

    private void validateLifecycleSchema(Connection connection) throws SQLException {
        columns(
                connection,
                "merak_lifecycle",
                Map.of(
                        "run_id",
                        Types.VARCHAR,
                        "touched_millis",
                        Types.BIGINT,
                        "phase",
                        Types.VARCHAR,
                        "terminal",
                        Types.BOOLEAN,
                        "revision",
                        Types.BIGINT,
                        "owner_epoch",
                        Types.BIGINT,
                        "payload_hash",
                        Types.VARCHAR,
                        "archive_hash",
                        Types.VARCHAR,
                        "last_sequence",
                        Types.BIGINT),
                Map.of("run_id", 36, "phase", 16, "payload_hash", 64, "archive_hash", 64));
        primaryKey(connection, "merak_lifecycle", Set.of("run_id"));
        uniqueIndex(
                connection,
                "merak_lifecycle",
                Set.of("phase", "terminal", "touched_millis", "run_id"));
    }

    private Integer version(Connection connection) throws SQLException {
        try (var query =
                        statement(
                                connection,
                                "SELECT format_version FROM merak_schema WHERE singleton=1");
                var rows = query.executeQuery()) {
            return rows.next() ? rows.getInt(1) : null;
        }
    }

    private void validateSchema(Connection connection) throws SQLException {
        try {
            execute(connection, "SELECT " + COLUMNS + " FROM merak_run WHERE 1=0");
            execute(
                    connection,
                    "SELECT run_id,event_id,sequence_no,revision,event_type,payload,payload_hash,acknowledged FROM merak_outbox WHERE 1=0");
            execute(
                    connection,
                    "SELECT run_id,event_id,direction,revision FROM merak_received WHERE 1=0");
            columns(
                    connection,
                    "merak_run",
                    Map.of(
                            "run_id",
                            Types.VARCHAR,
                            "revision",
                            Types.BIGINT,
                            "owner_epoch",
                            Types.BIGINT,
                            "payload",
                            Types.BLOB,
                            "payload_hash",
                            Types.VARCHAR,
                            "event_count",
                            Types.INTEGER,
                            "receipt_count",
                            Types.INTEGER,
                            "last_sequence",
                            Types.BIGINT),
                    Map.of("run_id", 36, "payload_hash", 64));
            columns(
                    connection,
                    "merak_outbox",
                    Map.of(
                            "run_id",
                            Types.VARCHAR,
                            "event_id",
                            Types.VARCHAR,
                            "sequence_no",
                            Types.BIGINT,
                            "revision",
                            Types.BIGINT,
                            "event_type",
                            Types.VARCHAR,
                            "payload",
                            Types.BLOB,
                            "payload_hash",
                            Types.VARCHAR,
                            "acknowledged",
                            Types.BOOLEAN),
                    Map.of("run_id", 36, "event_id", 36, "event_type", 128, "payload_hash", 64));
            columns(
                    connection,
                    "merak_received",
                    Map.of(
                            "run_id",
                            Types.VARCHAR,
                            "event_id",
                            Types.VARCHAR,
                            "direction",
                            Types.SMALLINT,
                            "revision",
                            Types.BIGINT),
                    Map.of("run_id", 36, "event_id", 36));
            primaryKey(connection, "merak_run", Set.of("run_id"));
            primaryKey(connection, "merak_outbox", Set.of("run_id", "event_id"));
            primaryKey(connection, "merak_received", Set.of("run_id", "event_id", "direction"));
            uniqueOutboxSequence(connection);
        } catch (SQLException failure) {
            throw new RunStoreException(
                    RunStoreException.Code.INCOMPATIBLE_SCHEMA, failure.getSQLState());
        }
    }

    private static void columns(
            Connection connection,
            String table,
            Map<String, Integer> expected,
            Map<String, Integer> lengths)
            throws SQLException {
        var metadata = connection.getMetaData();
        boolean postgres = "PostgreSQL".equalsIgnoreCase(metadata.getDatabaseProductName());
        String name =
                metadata.storesUpperCaseIdentifiers() ? table.toUpperCase(Locale.ROOT) : table;
        String schema = connection.getSchema();
        String schemaPat = schema == null ? null : escapeMetadataPattern(metadata, schema);
        var found = new HashSet<String>();
        try (var columns =
                metadata.getColumns(
                        connection.getCatalog(),
                        schemaPat,
                        escapeMetadataPattern(metadata, name),
                        "%")) {
            while (columns.next()) {
                if (!name.equals(columns.getString("TABLE_NAME"))) continue;
                if (schema != null && !schema.equals(columns.getString("TABLE_SCHEM"))) continue;
                String column = columns.getString("COLUMN_NAME").toLowerCase(Locale.ROOT);
                Integer expectedType = expected.get(column);
                int actualType = columns.getInt("DATA_TYPE");
                String typeName = columns.getString("TYPE_NAME");
                if (!matchesColumnType(expectedType, actualType, typeName, postgres)
                        || columns.getInt("NULLABLE") != DatabaseMetaData.columnNoNulls
                        || lengths.containsKey(column)
                                && columns.getInt("COLUMN_SIZE") != lengths.get(column))
                    throw new RunStoreException(RunStoreException.Code.INCOMPATIBLE_SCHEMA);
                found.add(column);
            }
        }
        if (!found.equals(expected.keySet()))
            throw new RunStoreException(RunStoreException.Code.INCOMPATIBLE_SCHEMA);
    }

    private static boolean matchesColumnType(
            Integer expected, int actual, String typeName, boolean postgres) {
        if (expected == null) return false;
        if (expected.intValue() == actual) return true;
        if (!postgres) return false;
        if (expected == Types.BLOB && actual == Types.BINARY) return true;
        if (expected == Types.BOOLEAN) {
            return actual == Types.BIT
                    || (typeName != null
                            && ("bool".equalsIgnoreCase(typeName)
                                    || "boolean".equalsIgnoreCase(typeName)));
        }
        return false;
    }

    private static void uniqueOutboxSequence(Connection connection) throws SQLException {
        uniqueIndex(connection, "merak_outbox", Set.of("run_id", "sequence_no"));
        uniqueIndex(connection, "merak_outbox", Set.of("run_id", "acknowledged", "sequence_no"));
    }

    private static void uniqueIndex(Connection connection, String table, Set<String> expected)
            throws SQLException {
        var metadata = connection.getMetaData();
        String name =
                metadata.storesUpperCaseIdentifiers() ? table.toUpperCase(Locale.ROOT) : table;
        var indexes = new HashMap<String, Set<String>>();
        try (var rows =
                metadata.getIndexInfo(
                        connection.getCatalog(), connection.getSchema(), name, true, false)) {
            while (rows.next()) {
                String index = rows.getString("INDEX_NAME"), column = rows.getString("COLUMN_NAME");
                if (index != null && column != null)
                    indexes.computeIfAbsent(index, ignored -> new HashSet<>())
                            .add(column.toLowerCase(Locale.ROOT));
            }
        }
        if (indexes.values().stream().noneMatch(expected::equals))
            throw new RunStoreException(RunStoreException.Code.INCOMPATIBLE_SCHEMA);
    }

    private static void primaryKey(Connection connection, String table, Set<String> expected)
            throws SQLException {
        var metadata = connection.getMetaData();
        String name =
                metadata.storesUpperCaseIdentifiers() ? table.toUpperCase(Locale.ROOT) : table;
        var actual = new HashSet<String>();
        try (var keys =
                metadata.getPrimaryKeys(connection.getCatalog(), connection.getSchema(), name)) {
            while (keys.next()) actual.add(keys.getString("COLUMN_NAME").toLowerCase(Locale.ROOT));
        }
        if (!actual.equals(expected))
            throw new RunStoreException(RunStoreException.Code.INCOMPATIBLE_SCHEMA);
    }

    @Override
    public boolean create(StoredRun initial) {
        return commit(StoreCommit.initial(Objects.requireNonNull(initial), List.of(), Set.of()))
                == WriteResult.APPLIED;
    }

    @Override
    public Optional<StoredRun> load(UUID runId) {
        Objects.requireNonNull(runId);
        return transaction(connection -> row(connection, runId, false).map(Row::run));
    }

    @Override
    public Optional<StoredRun> claim(UUID runId, long expectedRevision, long expectedOwnerEpoch) {
        Objects.requireNonNull(runId);
        expected(expectedRevision, expectedOwnerEpoch);
        return transaction(
                connection -> {
                    var current = row(connection, runId, true);
                    if (current.isEmpty()
                            || !active(current.get())
                            || current.get().run().revision() != expectedRevision
                            || current.get().run().ownerEpoch() != expectedOwnerEpoch
                            || current.get().run().state().terminal()) return Optional.empty();
                    long revision = Math.incrementExact(expectedRevision),
                            epoch = Math.incrementExact(expectedOwnerEpoch);
                    try (var update =
                            statement(
                                    connection,
                                    "UPDATE merak_run SET revision=?,owner_epoch=? WHERE run_id=? AND revision=? AND owner_epoch=?")) {
                        update.setLong(1, revision);
                        update.setLong(2, epoch);
                        update.setString(3, runId.toString());
                        update.setLong(4, expectedRevision);
                        update.setLong(5, expectedOwnerEpoch);
                        if (update.executeUpdate() != 1) return Optional.empty();
                    }
                    var old = current.get().run();
                    var claimed =
                            new StoredRun(
                                    old.runId(),
                                    revision,
                                    epoch,
                                    old.graph(),
                                    old.codec(),
                                    old.createdAt(),
                                    old.deadline(),
                                    old.state(),
                                    old.suspended(),
                                    old.checkpoint());
                    touch(
                            connection,
                            current.get(),
                            claimed,
                            current.get().digest(),
                            current.get().lastSequence());
                    return Optional.of(claimed);
                });
    }

    @Override
    public WriteResult commit(StoreCommit commit) {
        return write(commit, null);
    }

    @Override
    public WriteResult reconcile(StateReconciliation reconciliation) {
        Objects.requireNonNull(reconciliation);
        return write(reconciliation.commit(), reconciliation);
    }

    @Override
    public boolean supportsTerminalStateReconciliation() {
        return true;
    }

    private WriteResult write(StoreCommit commit, StateReconciliation reconciliation) {
        Objects.requireNonNull(commit);
        var next = commit.next();
        if (commit.outbox().size() > limits.maxEventsPerCommit()
                || commit.receivedEventIds().size() > limits.maxEventsPerCommit()) throw limit();
        byte[] payload = encode(next);
        long total = payload.length;
        var events = new ArrayList<byte[]>();
        for (var event : commit.outbox()) {
            var encoded = StoreEncoding.encode(event.metadata(), limits.maxEventBytes());
            total += encoded.length;
            if (total > limits.maxTransactionBytes()) throw limit();
            events.add(encoded);
        }
        return transaction(
                connection -> {
                    boolean initial = commit.expectedRevision() == -1;
                    if (initial) {
                        if (lifecycle(connection, next.runId()).isPresent())
                            return WriteResult.CONFLICT;
                        try (var insert =
                                statement(
                                        connection,
                                        "INSERT INTO merak_run VALUES (?,0,1,?,?,0,0,0)")) {
                            insert.setString(1, next.runId().toString());
                            insert.setBytes(2, payload);
                            insert.setString(3, hash(payload));
                            insert.executeUpdate();
                        } catch (SQLException failure) {
                            if (!duplicate(failure)) throw failure;
                            connection.rollback();
                            return WriteResult.CONFLICT;
                        }
                        if (lifecycle(connection, next.runId()).isPresent()) {
                            connection.rollback();
                            return WriteResult.CONFLICT;
                        }
                        try {
                            insertLifecycle(connection, next, hash(payload));
                        } catch (SQLException failure) {
                            if (!duplicate(failure)) throw failure;
                            connection.rollback();
                            return WriteResult.CONFLICT;
                        }
                    }
                    var found = row(connection, next.runId(), true);
                    if (found.isEmpty()) return WriteResult.CONFLICT;
                    var current = found.get();
                    if (!active(current)) return WriteResult.CONFLICT;
                    if (!initial
                            && (current.run().revision() != commit.expectedRevision()
                                    || current.run().ownerEpoch() != next.ownerEpoch()
                                    || current.run().state().terminal()
                                            != (reconciliation != null)))
                        return WriteResult.CONFLICT;
                    stable(current.run(), next);
                    if (reconciliation != null) reconciliation.validate(current.run());
                    for (var id : commit.receivedEventIds())
                        if (hasId(connection, next.runId(), id, 0))
                            return WriteResult.DUPLICATE_EVENT;
                    for (var event : commit.outbox())
                        if (hasId(connection, next.runId(), event.eventId(), 1))
                            return WriteResult.DUPLICATE_EVENT;
                    if ((long) current.events() + events.size() > limits.maxRetainedEventsPerRun()
                            || (long) current.receipts()
                                            + commit.receivedEventIds().size()
                                            + events.size()
                                    > limits.maxDeduplicationIdsPerRun()) throw limit();
                    if (!commit.outbox().isEmpty()
                            && commit.outbox().get(0).sequence() <= current.lastSequence())
                        throw new IllegalArgumentException("Outbox sequence must increase");
                    try {
                        for (var id : commit.receivedEventIds()) {
                            receiveId(connection, next, id, 0);
                        }
                        for (int i = 0; i < events.size(); i++) {
                            var event = commit.outbox().get(i);
                            byte[] bytes = events.get(i);
                            receiveId(connection, next, event.eventId(), 1);
                            try (var insert =
                                    statement(
                                            connection,
                                            "INSERT INTO merak_outbox VALUES (?,?,?,?,?,?,?,FALSE)")) {
                                insert.setString(1, event.runId().toString());
                                insert.setString(2, event.eventId().toString());
                                insert.setLong(3, event.sequence());
                                insert.setLong(4, event.revision());
                                insert.setString(5, event.type());
                                insert.setBytes(6, bytes);
                                insert.setString(7, hash(bytes));
                                insert.executeUpdate();
                            }
                        }
                    } catch (SQLException failure) {
                        if (!duplicate(failure)) throw failure;
                        connection.rollback();
                        return WriteResult.DUPLICATE_EVENT;
                    }
                    try (var update =
                            statement(
                                    connection,
                                    "UPDATE merak_run SET revision=?,payload=?,payload_hash=?,event_count=?,receipt_count=?,last_sequence=? WHERE run_id=? AND revision=? AND owner_epoch=?")) {
                        update.setLong(1, next.revision());
                        update.setBytes(2, payload);
                        update.setString(3, hash(payload));
                        update.setInt(4, current.events() + events.size());
                        update.setInt(
                                5,
                                current.receipts()
                                        + commit.receivedEventIds().size()
                                        + events.size());
                        update.setLong(
                                6,
                                events.isEmpty()
                                        ? current.lastSequence()
                                        : commit.outbox().get(events.size() - 1).sequence());
                        update.setString(7, next.runId().toString());
                        update.setLong(8, initial ? 0 : commit.expectedRevision());
                        update.setLong(9, next.ownerEpoch());
                        if (update.executeUpdate() != 1) {
                            connection.rollback();
                            return WriteResult.CONFLICT;
                        }
                    }
                    touch(
                            connection,
                            current,
                            next,
                            hash(payload),
                            events.isEmpty()
                                    ? current.lastSequence()
                                    : commit.outbox().get(events.size() - 1).sequence());
                    return WriteResult.APPLIED;
                });
    }

    @Override
    public boolean hasReceived(UUID runId, UUID eventId) {
        Objects.requireNonNull(runId);
        Objects.requireNonNull(eventId);
        return transaction(connection -> hasId(connection, runId, eventId, 0));
    }

    private boolean hasId(Connection connection, UUID runId, UUID eventId, int direction)
            throws SQLException {
        try (var query =
                statement(
                        connection,
                        "SELECT revision FROM merak_received WHERE run_id=? AND event_id=? AND direction=?")) {
            query.setString(1, runId.toString());
            query.setString(2, eventId.toString());
            query.setInt(3, direction);
            try (var rows = query.executeQuery()) {
                return rows.next();
            }
        }
    }

    private void receiveId(Connection connection, StoredRun next, UUID id, int direction)
            throws SQLException {
        try (var insert = statement(connection, "INSERT INTO merak_received VALUES (?,?,?,?)")) {
            insert.setString(1, next.runId().toString());
            insert.setString(2, id.toString());
            insert.setInt(3, direction);
            insert.setLong(4, next.revision());
            insert.executeUpdate();
        }
    }

    @Override
    public List<StoredEvent> pendingEvents(UUID runId, long afterSequence, int limit) {
        Objects.requireNonNull(runId);
        page(limit);
        if (afterSequence < 0) throw new IllegalArgumentException("Negative outbox cursor");
        return transaction(
                connection -> {
                    var result = new ArrayList<StoredEvent>();
                    long bytes = 0;
                    try (var query =
                            statement(
                                    connection,
                                    "SELECT event_id,sequence_no,revision,event_type,payload,payload_hash FROM merak_outbox WHERE run_id=? AND acknowledged=FALSE AND sequence_no>? ORDER BY sequence_no FETCH FIRST ? ROWS ONLY")) {
                        query.setString(1, runId.toString());
                        query.setLong(2, afterSequence);
                        query.setInt(3, limit);
                        try (var rows = query.executeQuery()) {
                            while (rows.next()) {
                                byte[] payload = payload(rows, "payload", limits.maxEventBytes());
                                if (bytes + payload.length > limits.maxTransactionBytes()) break;
                                bytes += payload.length;
                                checksum(payload, rows.getString("payload_hash"));
                                try {
                                    result.add(
                                            new StoredEvent(
                                                    UUID.fromString(rows.getString("event_id")),
                                                    runId,
                                                    rows.getLong("sequence_no"),
                                                    rows.getLong("revision"),
                                                    rows.getString("event_type"),
                                                    StoreEncoding.decode(
                                                            payload, limits.maxEventBytes())));
                                } catch (IllegalArgumentException invalid) {
                                    throw corrupt();
                                }
                            }
                        }
                    }
                    return List.copyOf(result);
                });
    }

    @Override
    public boolean acknowledge(UUID runId, long ownerEpoch, UUID eventId) {
        Objects.requireNonNull(runId);
        Objects.requireNonNull(eventId);
        expected(0, ownerEpoch);
        return transaction(
                connection -> {
                    var current = row(connection, runId, true);
                    if (current.isEmpty()
                            || !active(current.get())
                            || current.get().run().ownerEpoch() != ownerEpoch) return false;
                    try (var update =
                            statement(
                                    connection,
                                    "UPDATE merak_outbox SET acknowledged=TRUE WHERE run_id=? AND event_id=? AND acknowledged=FALSE")) {
                        update.setString(1, runId.toString());
                        update.setString(2, eventId.toString());
                        boolean changed = update.executeUpdate() == 1;
                        if (changed)
                            touch(
                                    connection,
                                    current.get(),
                                    current.get().run(),
                                    current.get().digest(),
                                    current.get().lastSequence());
                        return changed;
                    }
                });
    }

    @Override
    public int pruneAcknowledged(UUID runId, long ownerEpoch, long throughSequence, int limit) {
        Objects.requireNonNull(runId);
        expected(0, ownerEpoch);
        page(limit);
        if (throughSequence < 0) throw new IllegalArgumentException("Negative outbox cursor");
        return transaction(
                connection -> {
                    var current = row(connection, runId, true);
                    if (current.isEmpty()
                            || !active(current.get())
                            || current.get().run().ownerEpoch() != ownerEpoch) return 0;
                    var ids = new ArrayList<String>();
                    try (var query =
                            statement(
                                    connection,
                                    "SELECT event_id FROM merak_outbox WHERE run_id=? AND acknowledged=TRUE AND sequence_no<=? ORDER BY sequence_no FETCH FIRST ? ROWS ONLY")) {
                        query.setString(1, runId.toString());
                        query.setLong(2, throughSequence);
                        query.setInt(3, limit);
                        try (var rows = query.executeQuery()) {
                            while (rows.next()) ids.add(rows.getString(1));
                        }
                    }
                    for (var id : ids)
                        try (var delete =
                                statement(
                                        connection,
                                        "DELETE FROM merak_outbox WHERE run_id=? AND event_id=? AND acknowledged=TRUE")) {
                            delete.setString(1, runId.toString());
                            delete.setString(2, id);
                            delete.executeUpdate();
                        }
                    try (var update =
                            statement(
                                    connection,
                                    "UPDATE merak_run SET event_count=event_count-? WHERE run_id=?")) {
                        update.setInt(1, ids.size());
                        update.setString(2, runId.toString());
                        update.executeUpdate();
                    }
                    if (!ids.isEmpty())
                        touch(
                                connection,
                                current.get(),
                                current.get().run(),
                                current.get().digest(),
                                current.get().lastSequence());
                    return ids.size();
                });
    }

    @Override
    public boolean supportsRetention() {
        return true;
    }

    @Override
    public List<StoredRun> scanRuns(Optional<UUID> afterExclusive, int limit) {
        Objects.requireNonNull(afterExclusive);
        page(limit);
        return transaction(
                connection -> {
                    var result = new ArrayList<StoredRun>();
                    long bytes = 0;
                    try (var query =
                            statement(
                                    connection,
                                    "SELECT "
                                            + JOIN_COLUMNS
                                            + JOIN
                                            + (afterExclusive.isPresent()
                                                    ? " WHERE r.run_id>?"
                                                    : "")
                                            + " ORDER BY r.run_id FETCH FIRST ? ROWS ONLY")) {
                        int parameter = 1;
                        if (afterExclusive.isPresent())
                            query.setString(parameter++, afterExclusive.get().toString());
                        query.setInt(parameter, limit);
                        try (var rows = query.executeQuery()) {
                            while (rows.next()) {
                                var row = readRow(rows);
                                if (bytes + row.payload().length > limits.maxTransactionBytes())
                                    break;
                                bytes += row.payload().length;
                                result.add(row.run());
                            }
                        }
                    }
                    return List.copyOf(result);
                });
    }

    @Override
    public Optional<RunArchive> prepareArchive(UUID runId, long revision, long ownerEpoch) {
        Objects.requireNonNull(runId);
        expected(revision, ownerEpoch);
        return transaction(
                connection -> {
                    var found = row(connection, runId, true);
                    if (found.isEmpty()) return Optional.empty();
                    var row = found.get();
                    if (!active(row)
                            || !row.run().state().terminal()
                            || row.run().revision() != revision
                            || row.run().ownerEpoch() != ownerEpoch
                            || pending(connection, runId)) return Optional.empty();
                    return Optional.of(archive(row));
                });
    }

    private static RunArchive archive(Row row) {
        return RunArchive.create(
                row.run(), row.lastSequence(), row.lifecycle().touched(), row.payload());
    }

    private boolean pending(Connection connection, UUID id) throws SQLException {
        try (var query =
                statement(
                        connection,
                        "SELECT event_id FROM merak_outbox WHERE run_id=? AND acknowledged=FALSE FETCH FIRST 1 ROW ONLY")) {
            query.setString(1, id.toString());
            try (var rows = query.executeQuery()) {
                return rows.next();
            }
        }
    }

    @Override
    public boolean isRetired(UUID runId) {
        Objects.requireNonNull(runId);
        return transaction(
                connection ->
                        lifecycle(connection, runId)
                                .map(life -> !life.phase().equals("ACTIVE"))
                                .orElse(false));
    }

    @Override
    public RunRetirement retire(RunArchiveReceipt receipt, Instant touchedBefore, int maxEntries) {
        Objects.requireNonNull(receipt);
        Objects.requireNonNull(touchedBefore);
        page(maxEntries);
        return transaction(
                connection -> {
                    var found = row(connection, receipt.runId(), true);
                    if (found.isEmpty()) {
                        var life = lifecycle(connection, receipt.runId());
                        if (life.isEmpty()) return retirement(RunRetirement.Status.MISSING, 0);
                        if (!life.get().phase().equals("PURGED")) throw corrupt();
                        return retirement(
                                matches(life.get(), receipt)
                                        ? RunRetirement.Status.PURGED
                                        : RunRetirement.Status.CONFLICT,
                                0);
                    }
                    var row = found.get();
                    if (active(row)) {
                        if (!row.run().state().terminal()
                                || Instant.ofEpochMilli(row.lifecycle().touched())
                                        .isAfter(touchedBefore)
                                || pending(connection, receipt.runId()))
                            return retirement(RunRetirement.Status.NOT_ELIGIBLE, 0);
                        if (!archive(row).receipt().equals(receipt))
                            return retirement(RunRetirement.Status.CONFLICT, 0);
                        phase(connection, receipt.runId(), "RETIRING", receipt.archiveSha256());
                    } else if (!matches(row.lifecycle(), receipt))
                        return retirement(RunRetirement.Status.CONFLICT, 0);
                    int events = deleteEvents(connection, row, maxEntries);
                    int received = deleteReceipts(connection, row, maxEntries - events);
                    int remainingEvents = row.events() - events,
                            remainingReceipts = row.receipts() - received;
                    if (remainingEvents < 0 || remainingReceipts < 0) throw corrupt();
                    boolean children = hasChildren(connection, receipt.runId());
                    if (remainingEvents == 0 && remainingReceipts == 0) {
                        if (children) throw corrupt();
                        try (var delete =
                                statement(connection, "DELETE FROM merak_run WHERE run_id=?")) {
                            delete.setString(1, receipt.runId().toString());
                            if (delete.executeUpdate() != 1) throw corrupt();
                        }
                        phase(connection, receipt.runId(), "PURGED", receipt.archiveSha256());
                        return retirement(RunRetirement.Status.PURGED, events + received);
                    }
                    if (!children) throw corrupt();
                    try (var update =
                            statement(
                                    connection,
                                    "UPDATE merak_run SET event_count=?,receipt_count=? WHERE run_id=?")) {
                        update.setInt(1, remainingEvents);
                        update.setInt(2, remainingReceipts);
                        update.setString(3, receipt.runId().toString());
                        if (update.executeUpdate() != 1) throw corrupt();
                    }
                    return retirement(RunRetirement.Status.IN_PROGRESS, events + received);
                });
    }

    private static RunRetirement retirement(RunRetirement.Status status, int removed) {
        return new RunRetirement(status, removed);
    }

    private static boolean matches(Lifecycle life, RunArchiveReceipt receipt) {
        return life.revision() == receipt.revision()
                && life.epoch() == receipt.ownerEpoch()
                && life.sequence() == receipt.lastSequence()
                && life.payload().equals(receipt.payloadSha256())
                && life.archive().equals(receipt.archiveSha256());
    }

    private void phase(Connection connection, UUID id, String phase, String digest)
            throws SQLException {
        try (var update =
                statement(
                        connection,
                        "UPDATE merak_lifecycle SET phase=?,archive_hash=? WHERE run_id=?")) {
            update.setString(1, phase);
            update.setString(2, digest);
            update.setString(3, id.toString());
            if (update.executeUpdate() != 1) throw corrupt();
        }
    }

    private int deleteEvents(Connection connection, Row row, int maximum) throws SQLException {
        UUID id = row.run().runId();
        var ids = new ArrayList<String>();
        long bytes = 0;
        try (var query =
                statement(
                        connection,
                        "SELECT event_id,sequence_no,revision,event_type,payload,payload_hash FROM merak_outbox WHERE run_id=? ORDER BY sequence_no FETCH FIRST ? ROWS ONLY")) {
            query.setString(1, id.toString());
            query.setInt(2, maximum);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    byte[] payload = payload(rows, "payload", limits.maxEventBytes());
                    if (bytes + payload.length > limits.maxTransactionBytes()) break;
                    bytes += payload.length;
                    checksum(payload, rows.getString("payload_hash"));
                    try {
                        var event =
                                new StoredEvent(
                                        UUID.fromString(rows.getString("event_id")),
                                        id,
                                        rows.getLong("sequence_no"),
                                        rows.getLong("revision"),
                                        rows.getString("event_type"),
                                        StoreEncoding.decode(payload, limits.maxEventBytes()));
                        if (event.revision() > row.run().revision()
                                || event.sequence() > row.lastSequence()) throw corrupt();
                        ids.add(event.eventId().toString());
                    } catch (IllegalArgumentException failure) {
                        throw corrupt();
                    }
                }
            }
        }
        for (var event : ids)
            try (var delete =
                    statement(
                            connection,
                            "DELETE FROM merak_outbox WHERE run_id=? AND event_id=? AND acknowledged=TRUE")) {
                delete.setString(1, id.toString());
                delete.setString(2, event);
                if (delete.executeUpdate() != 1) throw corrupt();
            }
        return ids.size();
    }

    private int deleteReceipts(Connection connection, Row row, int maximum) throws SQLException {
        if (maximum == 0) return 0;
        UUID id = row.run().runId();
        var ids = new LinkedHashMap<String, List<Integer>>();
        int count = 0;
        try (var query =
                statement(
                        connection,
                        "SELECT event_id,direction,revision FROM merak_received WHERE run_id=? ORDER BY event_id,direction FETCH FIRST ? ROWS ONLY")) {
            query.setString(1, id.toString());
            query.setInt(2, maximum);
            try (var rows = query.executeQuery()) {
                while (rows.next()) {
                    try {
                        String event = UUID.fromString(rows.getString(1)).toString();
                        int direction = rows.getInt(2);
                        long revision = rows.getLong(3);
                        if (direction < 0
                                || direction > 1
                                || revision < 0
                                || revision > row.run().revision()) throw corrupt();
                        ids.computeIfAbsent(event, ignored -> new ArrayList<>()).add(direction);
                        count++;
                    } catch (IllegalArgumentException failure) {
                        throw corrupt();
                    }
                }
            }
        }
        for (var event : ids.entrySet())
            for (int direction : event.getValue())
                try (var delete =
                        statement(
                                connection,
                                "DELETE FROM merak_received WHERE run_id=? AND event_id=? AND direction=?")) {
                    delete.setString(1, id.toString());
                    delete.setString(2, event.getKey());
                    delete.setInt(3, direction);
                    if (delete.executeUpdate() != 1) throw corrupt();
                }
        return count;
    }

    private boolean hasChildren(Connection connection, UUID id) throws SQLException {
        for (String table : List.of("merak_outbox", "merak_received"))
            try (var query =
                    statement(
                            connection,
                            "SELECT event_id FROM "
                                    + table
                                    + " WHERE run_id=? FETCH FIRST 1 ROW ONLY")) {
                query.setString(1, id.toString());
                try (var rows = query.executeQuery()) {
                    if (rows.next()) return true;
                }
            }
        return false;
    }

    private record Lifecycle(
            long touched,
            String phase,
            boolean terminal,
            long revision,
            long epoch,
            String payload,
            String archive,
            long sequence) {}

    private record Row(
            StoredRun run,
            int events,
            int receipts,
            long lastSequence,
            byte[] payload,
            String digest,
            Lifecycle lifecycle) {}

    private static boolean active(Row row) {
        return row.lifecycle().phase().equals("ACTIVE");
    }

    private Optional<Row> row(Connection connection, UUID id, boolean lock) throws SQLException {
        // H2联表FOR UPDATE等待后可能混合更新前后的投影。先取得所有写方共用的运行锁，再联表读取。
        if (lock)
            try (var query =
                    statement(
                            connection, "SELECT run_id FROM merak_run WHERE run_id=? FOR UPDATE")) {
                query.setString(1, id.toString());
                try (var rows = query.executeQuery()) {
                    if (!rows.next()) return Optional.empty();
                }
            }
        try (var query =
                statement(connection, "SELECT " + JOIN_COLUMNS + JOIN + " WHERE r.run_id=?")) {
            query.setString(1, id.toString());
            try (var rows = query.executeQuery()) {
                return rows.next() ? Optional.of(readRow(rows)) : Optional.empty();
            }
        }
    }

    private Row readRow(ResultSet rows) throws SQLException {
        try {
            UUID id = UUID.fromString(rows.getString("run_id"));
            byte[] payload = payload(rows, "payload", limits.maxCheckpointBytes());
            String digest = rows.getString("payload_hash");
            checksum(payload, digest);
            long revision = rows.getLong("revision"),
                    epoch = rows.getLong("owner_epoch"),
                    last = rows.getLong("last_sequence");
            int events = rows.getInt("event_count"), receipts = rows.getInt("receipt_count");
            if (events < 0 || receipts < 0 || last < 0) throw corrupt();
            if (events > limits.maxRetainedEventsPerRun()
                    || receipts > limits.maxDeduplicationIdsPerRun()) throw limit();
            var run = decode(id, revision, epoch, payload);
            var life = readLifecycle(rows);
            if (life == null
                    || !id.toString().equals(rows.getString("life_id"))
                    || life.phase().equals("PURGED")
                    || life.revision() != revision
                    || life.epoch() != epoch
                    || !life.payload().equals(digest)
                    || life.sequence() != last
                    || life.terminal() != run.state().terminal()) throw corrupt();
            return new Row(run, events, receipts, last, payload, digest, life);
        } catch (IllegalArgumentException failure) {
            throw corrupt();
        }
    }

    private static Lifecycle readLifecycle(ResultSet rows) throws SQLException {
        if (rows.getString("life_id") == null) return null;
        var life =
                new Lifecycle(
                        rows.getLong("life_touched"),
                        rows.getString("life_phase"),
                        rows.getBoolean("life_terminal"),
                        rows.getLong("life_revision"),
                        rows.getLong("life_epoch"),
                        rows.getString("life_payload"),
                        rows.getString("life_archive"),
                        rows.getLong("life_sequence"));
        if (!Set.of("ACTIVE", "RETIRING", "PURGED").contains(life.phase())
                || life.revision() < 0
                || life.epoch() < 1
                || life.sequence() < 0
                || !life.payload().matches("[a-f0-9]{64}")
                || (life.phase().equals("ACTIVE")
                        ? !life.archive().isEmpty()
                        : !life.terminal() || !life.archive().matches("[a-f0-9]{64}")))
            throw corrupt();
        return life;
    }

    private Optional<Lifecycle> lifecycle(Connection connection, UUID id) throws SQLException {
        try (var query =
                statement(
                        connection,
                        "SELECT " + LIFE_COLUMNS + " FROM merak_lifecycle c WHERE c.run_id=?")) {
            query.setString(1, id.toString());
            try (var rows = query.executeQuery()) {
                return rows.next() ? Optional.of(readLifecycle(rows)) : Optional.empty();
            }
        }
    }

    /** 生命周期与初始运行头在同一事务创建，读取路径不补写缺失元数据。 */
    private void insertLifecycle(Connection connection, StoredRun run, String digest)
            throws SQLException {
        try (var insert =
                statement(
                        connection,
                        "INSERT INTO merak_lifecycle (run_id,touched_millis,phase,terminal,revision,owner_epoch,payload_hash,archive_hash,last_sequence) VALUES (?,?,?,?,?,?,?,?,?)")) {
            insert.setString(1, run.runId().toString());
            insert.setLong(2, clock.millis());
            insert.setString(3, "ACTIVE");
            insert.setBoolean(4, run.state().terminal());
            insert.setLong(5, run.revision());
            insert.setLong(6, run.ownerEpoch());
            insert.setString(7, digest);
            insert.setString(8, "");
            insert.setLong(9, 0);
            insert.executeUpdate();
        }
    }

    private void touch(Connection connection, Row current, StoredRun next, String digest, long last)
            throws SQLException {
        long touched = Math.max(current.lifecycle().touched(), clock.millis());
        try (var update =
                statement(
                        connection,
                        "UPDATE merak_lifecycle SET touched_millis=?,phase=?,terminal=?,revision=?,owner_epoch=?,payload_hash=?,archive_hash=?,last_sequence=? WHERE run_id=?")) {
            update.setLong(1, touched);
            update.setString(2, "ACTIVE");
            update.setBoolean(3, next.state().terminal());
            update.setLong(4, next.revision());
            update.setLong(5, next.ownerEpoch());
            update.setString(6, digest);
            update.setString(7, "");
            update.setLong(8, last);
            update.setString(9, next.runId().toString());
            if (update.executeUpdate() != 1) throw corrupt();
        }
    }

    private byte[] encode(StoredRun run) {
        return StoreEncoding.encode(RunDocuments.document(run), limits.maxCheckpointBytes());
    }

    private StoredRun decode(UUID id, long revision, long epoch, byte[] payload) {
        return RunDocuments.parse(
                id, revision, epoch, StoreEncoding.decode(payload, limits.maxCheckpointBytes()));
    }

    private static void stable(StoredRun previous, StoredRun next) {
        if (!previous.graph().equals(next.graph())
                || !previous.codec().equals(next.codec())
                || !previous.createdAt().equals(next.createdAt())
                || !previous.deadline().equals(next.deadline()))
            throw new IllegalArgumentException("Stored run immutable metadata changed");
    }

    private static byte[] payload(ResultSet rows, String column, int maximum) throws SQLException {
        try (var input = rows.getBinaryStream(column)) {
            if (input == null) throw corrupt();
            byte[] bytes = input.readNBytes(maximum + 1);
            if (bytes.length > maximum) throw corrupt();
            return bytes;
        } catch (IOException failure) {
            throw corrupt();
        }
    }

    private static String hash(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    private static void checksum(byte[] payload, String checksum) {
        if (!hash(payload).equals(checksum)) throw corrupt();
    }

    private void page(int limit) {
        if (limit < 1 || limit > limits.maxPageSize())
            throw new IllegalArgumentException("Invalid store page size");
    }

    private static void expected(long revision, long epoch) {
        if (revision < 0 || epoch < 1)
            throw new IllegalArgumentException("Invalid expected store identity");
    }

    private PreparedStatement statement(Connection connection, String sql) throws SQLException {
        var result = connection.prepareStatement(sql);
        try {
            result.setQueryTimeout(limits.queryTimeoutSeconds());
            return result;
        } catch (SQLException failure) {
            result.close();
            throw failure;
        }
    }

    private void execute(Connection connection, String sql) throws SQLException {
        try (var query = statement(connection, sql)) {
            query.execute();
        }
    }

    @FunctionalInterface
    private interface Transaction<T> {
        T execute(Connection connection) throws SQLException;
    }

    private <T> T transaction(Transaction<T> action) {
        checkOpen();
        if (!initialized) throw new IllegalStateException("Run store is not initialized");
        try (var connection = source.getConnection()) {
            connection.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            connection.setAutoCommit(false);
            try {
                if (!Integer.valueOf(2).equals(version(connection)))
                    throw new RunStoreException(RunStoreException.Code.INCOMPATIBLE_SCHEMA);
                T result = action.execute(connection);
                connection.commit();
                return result;
            } catch (SQLException | RuntimeException | Error failure) {
                try {
                    connection.rollback();
                } catch (SQLException ignored) {
                }
                throw failure;
            }
        } catch (SQLException failure) {
            throw unavailable(failure);
        }
    }

    private void checkOpen() {
        if (closed.get()) throw new IllegalStateException("Run store is closed");
    }

    private static boolean duplicate(SQLException failure) {
        return "23505".equals(failure.getSQLState());
    }

    private static RunStoreException unavailable(SQLException failure) {
        return new RunStoreException(RunStoreException.Code.UNAVAILABLE, failure.getSQLState());
    }

    private static RunStoreException corrupt() {
        return new RunStoreException(RunStoreException.Code.CORRUPT_DATA);
    }

    private static RunStoreException limit() {
        return new RunStoreException(RunStoreException.Code.LIMIT_EXCEEDED);
    }

    @Override
    public void close() {
        closed.set(true);
    }
}
