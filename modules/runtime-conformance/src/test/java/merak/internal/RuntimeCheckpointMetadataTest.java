package merak.internal;

import merak.api.*;
import merak.graph.*;
import merak.store.*;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.time.*;
import java.util.*;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class RuntimeCheckpointMetadataTest {
    private static final Instant WALL = Instant.parse("2026-01-02T03:04:05Z");

    private static ActorAgentGraph graph() {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        new TaskReference("wait", "1"),
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                config -> {
                                    throw new AssertionError("No factory during restoration");
                                });
        return ActorAgentGraph.builder()
                .node("node", List.of(), tasks.bind(new TaskReference("wait", "1"), Values.empty()))
                .build();
    }

    private static Values roundTrip(UUID runId, Values checkpoint) {
        var database = new JdbcDataSource();
        database.setURL("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        try (var store = new JdbcRunStore(database)) {
            store.initialize();
            assertTrue(
                    store.create(
                            new StoredRun(
                                    runId,
                                    0,
                                    1,
                                    PublishedGraph.prepare("metadata", "1", "handlers.1", graph())
                                            .reference(),
                                    new TaskReference("runtime", "1"),
                                    WALL,
                                    Optional.empty(),
                                    RunState.WAITING,
                                    true,
                                    checkpoint)));
            return store.load(runId).orElseThrow().checkpoint();
        }
    }

    @Test
    void deadlineUsesAbsoluteExpiryAndMonotonicTimeAfterRealJdbcRestartWithoutResettingBudget() {
        var sourceClock = new AtomicLong(-100);
        var source = new DeadlineBudget(-100, Duration.ofSeconds(10), sourceClock::get);
        sourceClock.addAndGet(TimeUnit.SECONDS.toNanos(3));
        var data = source.checkpoint(WALL.plusSeconds(3), sourceClock.get());
        var restartClock = new AtomicLong(Long.MIN_VALUE + 5);
        var restored =
                DeadlineBudget.restore(
                        roundTrip(UUID.randomUUID(), data),
                        WALL.plusSeconds(6),
                        restartClock.get(),
                        restartClock::get);
        assertTrue(restored.limited());
        assertEquals(TimeUnit.SECONDS.toNanos(4), restored.remainingNanos());
        restartClock.addAndGet(TimeUnit.SECONDS.toNanos(2));
        assertEquals(TimeUnit.SECONDS.toNanos(2), restored.remainingNanos());
        var next = restored.checkpoint(WALL.plusSeconds(8), restartClock.get());
        assertEquals(
                List.of(WALL.plusSeconds(10).toString()), next.require("expiresAt", List.class));
        var again = DeadlineBudget.restore(next, WALL.plusSeconds(9), 90, () -> 90);
        assertEquals(TimeUnit.SECONDS.toNanos(1), again.remainingNanos());
        restartClock.addAndGet(TimeUnit.SECONDS.toNanos(2));
        assertTrue(restored.expired());
    }

    @ParameterizedTest
    @ValueSource(longs = {-1000000, -1, 0, 3, 10, 1000000})
    void downtimeForwardJumpsAndClockRollbackNeverExtendFiniteDeadlines(long restartSeconds) {
        var source = new DeadlineBudget(0, Duration.ofSeconds(5), () -> 0);
        var data = source.checkpoint(WALL, 0);
        var restored = DeadlineBudget.restore(data, WALL.plusSeconds(restartSeconds), 13, () -> 13);
        long expected = restartSeconds < 0 ? 0 : Math.max(0, 5 - restartSeconds);
        assertEquals(TimeUnit.SECONDS.toNanos(expected), restored.remainingNanos());
        assertEquals(expected == 0, restored.expired());
    }

    @Test
    void repeatedCheckpointKeepsAnEarlierAbsoluteCeilingAcrossLiveClockRollback() {
        var clock = new AtomicLong();
        var source = new DeadlineBudget(0, Duration.ofSeconds(5), clock::get);
        source.checkpoint(WALL, 0);
        clock.set(TimeUnit.SECONDS.toNanos(1));
        var forward = source.checkpoint(WALL.plusSeconds(3), clock.get());
        assertEquals(TimeUnit.SECONDS.toNanos(2), forward.require("remainingNanos", Long.class));
        var rollback = source.checkpoint(WALL.plusSeconds(2), clock.get());
        assertEquals(TimeUnit.SECONDS.toNanos(2), rollback.require("remainingNanos", Long.class));
        assertEquals(
                List.of(WALL.plusSeconds(4).toString()), rollback.require("expiresAt", List.class));
        assertEquals(
                TimeUnit.SECONDS.toNanos(2),
                DeadlineBudget.restore(rollback, WALL.plusSeconds(2), 0, () -> 0).remainingNanos());
        assertTrue(
                DeadlineBudget.restore(rollback, WALL.plusSeconds(2).minusNanos(1), 0, () -> 0)
                        .expired());
    }

    @ParameterizedTest
    @ValueSource(longs = {1, 90_497_613L, 3_000_000_000L})
    void liveNtpCorrectionCannotResetMonotonicBudgetOrExtendThePersistedAbsoluteCeiling(
            long rollbackNanos) {
        var clock = new AtomicLong();
        var source = new DeadlineBudget(0, Duration.ofSeconds(120), clock::get);
        source.checkpoint(WALL, 0);
        clock.set(TimeUnit.SECONDS.toNanos(1));
        var before = source.checkpoint(WALL.plusSeconds(1), clock.get());
        clock.set(TimeUnit.SECONDS.toNanos(2));
        var correctedWall = WALL.plusSeconds(2).minusNanos(rollbackNanos);
        var after = source.checkpoint(correctedWall, clock.get());
        assertEquals(TimeUnit.SECONDS.toNanos(118), after.require("remainingNanos", Long.class));
        var priorExpiry = Instant.parse((String) before.require("expiresAt", List.class).get(0));
        var expiry = Instant.parse((String) after.require("expiresAt", List.class).get(0));
        assertFalse(expiry.isAfter(priorExpiry));
        assertEquals(WALL.plusSeconds(120).minusNanos(rollbackNanos), expiry);
        var restored =
                DeadlineBudget.restore(
                        roundTrip(UUID.randomUUID(), after),
                        correctedWall.plusSeconds(1),
                        17,
                        () -> 17);
        assertEquals(TimeUnit.SECONDS.toNanos(117), restored.remainingNanos());
        clock.set(TimeUnit.SECONDS.toNanos(120));
        assertTrue(source.expired());
    }

    @Test
    void unlimitedAndAlreadyExpiredDeadlineRemainDistinct() {
        var unlimited = new DeadlineBudget(Long.MIN_VALUE, Duration.ZERO, () -> Long.MAX_VALUE);
        var data = unlimited.checkpoint(WALL, Long.MAX_VALUE);
        var restored =
                DeadlineBudget.restore(data, WALL.minusSeconds(999), 1, () -> Long.MIN_VALUE);
        assertFalse(restored.limited());
        assertEquals(Long.MAX_VALUE, restored.remainingNanos());
        var expired = new DeadlineBudget(1, Duration.ofNanos(1), () -> 2);
        var image = expired.checkpoint(WALL, 2);
        var done = DeadlineBudget.restore(image, WALL, Long.MAX_VALUE, () -> Long.MAX_VALUE);
        assertTrue(done.limited());
        assertTrue(done.expired());
        var maximum = new DeadlineBudget(0, Duration.ofNanos(Long.MAX_VALUE), () -> 0);
        assertEquals(
                Long.MAX_VALUE,
                DeadlineBudget.restore(maximum.checkpoint(WALL, 0), WALL, 0, () -> 0)
                        .remainingNanos());
    }

    @ParameterizedTest
    @ValueSource(strings = {"version", "remaining", "type", "expiry", "extra", "unlimited"})
    void malformedDeadlinesAreRejectedWithoutRetainingPayload(String mutation) {
        var image = new DeadlineBudget(0, Duration.ofSeconds(5), () -> 0).checkpoint(WALL, 0);
        var invalid =
                switch (mutation) {
                    case "version" -> with(image, "formatVersion", 2);
                    case "remaining" -> with(image, "remainingNanos", Long.MAX_VALUE);
                    case "type" -> with(image, "remainingNanos", 1.0);
                    case "expiry" -> with(image, "expiresAt", List.of("private_payload"));
                    case "extra" -> with(image, "private_payload", new Object());
                    case "unlimited" -> with(image, "limited", false);
                    default -> throw new AssertionError();
                };
        var error =
                assertThrows(
                        InvalidCheckpointException.class,
                        () -> DeadlineBudget.restore(invalid, WALL, 1, () -> 1));
        assertNull(error.getCause());
        assertFalse(error.toString().contains("private_payload"));
    }

    private static AttemptIdentity attempt() {
        return new AttemptIdentity(
                NodeIdentity.root(UUID.randomUUID(), "node"), 1, UUID.randomUUID(), 1, 1);
    }

    private static NodeExecutionPolicy timedPolicy() {
        return new NodeExecutionPolicy(
                Duration.ofSeconds(5), Duration.ofSeconds(3), RetryPolicy.none(), null);
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "queued",
                "running",
                "finished_queued",
                "finished_running",
                "failed_queue",
                "failed_running",
                "continuation"
            })
    void attemptPhaseDeadlineElapsedAndTypedTimeoutSurviveRealJdbcRestart(String mode) {
        var attempt = attempt();
        var policy = timedPolicy();
        var retry = new DeadlineBudget(0, Duration.ZERO);
        var source = new AttemptDeadline(attempt, policy, 0, retry);
        boolean started =
                mode.equals("running")
                        || mode.equals("finished_running")
                        || mode.equals("failed_running")
                        || mode.equals("continuation");
        if (started) source.start(0);
        long captured =
                TimeUnit.SECONDS.toNanos(
                        mode.equals("failed_queue") ? 3 : mode.equals("failed_running") ? 5 : 1);
        if (mode.startsWith("finished")) source.finish(captured);
        else if (mode.startsWith("failed")) source.expire(captured);
        else if (mode.equals("continuation")) source.continuationExpired(captured);
        var data = roundTrip(attempt.node().runId(), source.checkpoint(WALL, captured));
        var owned = CheckpointValues.owned(attempt, 2);
        var restored =
                AttemptDeadline.restore(owned, policy, retry, data, WALL.plusSeconds(1), 100);
        if (mode.startsWith("finished")) {
            assertNull(restored.expire(TimeUnit.DAYS.toNanos(1)));
            assertEquals(Long.MAX_VALUE, restored.remaining(100));
            assertEquals(captured, restored.elapsedNanos(100));
            assertThrows(IllegalStateException.class, () -> restored.start(100));
        } else if (mode.startsWith("failed") || mode.equals("continuation")) {
            var failure = restored.expire(100);
            assertNotNull(failure);
            assertEquals(owned, failure.attempt());
            var expected =
                    mode.equals("failed_queue")
                            ? AttemptTimeoutException.Phase.QUEUE
                            : mode.equals("failed_running")
                                    ? AttemptTimeoutException.Phase.EXECUTION
                                    : AttemptTimeoutException.Phase.CONTINUATION_QUEUE;
            assertEquals(expected, failure.phase());
            assertSame(failure, restored.finish(100));
        } else {
            long remaining = TimeUnit.SECONDS.toNanos(started ? 3 : 1);
            assertEquals(remaining, restored.remaining(100));
            assertEquals(captured + TimeUnit.SECONDS.toNanos(1), restored.elapsedNanos(100));
            if (!started) {
                assertNull(restored.start(101));
                assertEquals(TimeUnit.SECONDS.toNanos(5), restored.remaining(101));
            } else
                assertEquals(
                        AttemptTimeoutException.Phase.EXECUTION,
                        restored.expire(100 + remaining).phase());
        }
    }

    @Test
    void attemptRestoreKeepsOriginalRetryBudgetAcrossAnotherQueuePhaseAndClockRollbackExpires() {
        var attempt = attempt();
        var retry = new DeadlineBudget(0, Duration.ofSeconds(4));
        var source = new AttemptDeadline(attempt, timedPolicy(), 0, retry);
        source.start(0);
        long captured = TimeUnit.SECONDS.toNanos(1);
        var data = source.checkpoint(WALL, captured);
        var retryData = retry.checkpoint(WALL, captured);
        var owned = CheckpointValues.owned(attempt, 2);
        var restoredRetry = DeadlineBudget.restore(retryData, WALL.plusSeconds(2), 100, () -> 100);
        var restored =
                AttemptDeadline.restore(
                        owned, timedPolicy(), restoredRetry, data, WALL.plusSeconds(2), 100);
        assertEquals(TimeUnit.SECONDS.toNanos(1), restored.remaining(100));
        assertEquals(
                AttemptTimeoutException.Phase.RETRY_BUDGET,
                restored.expire(100 + TimeUnit.SECONDS.toNanos(1)).phase());
        var rollback =
                AttemptDeadline.restore(
                        owned,
                        timedPolicy(),
                        new DeadlineBudget(100, Duration.ZERO),
                        data,
                        WALL.minusNanos(1),
                        100);
        assertEquals(AttemptTimeoutException.Phase.EXECUTION, rollback.expire(100).phase());
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "epoch",
                "policy",
                "elapsed",
                "savedAt",
                "failure",
                "phase",
                "limit",
                "identity"
            })
    void invalidAttemptClockCannotChangePolicyIdentityOrPhase(String mutation) {
        var attempt = attempt();
        var policy = timedPolicy();
        var source = new AttemptDeadline(attempt, policy, 0);
        var data = source.checkpoint(WALL, 0);
        var invalid =
                switch (mutation) {
                    case "epoch", "policy" -> data;
                    case "elapsed" -> with(data, "elapsedNanos", -1);
                    case "savedAt" -> with(data, "savedAt", WALL.plusSeconds(1).toString());
                    case "failure" -> with(data, "failure", List.of("private_payload"));
                    case "phase" -> with(data, "failure", List.of("EXECUTION"));
                    case "limit" ->
                            with(
                                    data,
                                    "phaseDeadline",
                                    new DeadlineBudget(0, Duration.ZERO)
                                            .checkpoint(WALL, 0)
                                            .asMap());
                    case "identity" ->
                            with(
                                    data,
                                    "attempt",
                                    CheckpointValues.attempt(
                                            new AttemptIdentity(
                                                    attempt.node(), 2, attempt.id(), 1, 1)));
                    default -> throw new AssertionError();
                };
        var owned = mutation.equals("epoch") ? attempt : CheckpointValues.owned(attempt, 2);
        var actualPolicy = mutation.equals("policy") ? NodeExecutionPolicy.defaults() : policy;
        var error =
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                AttemptDeadline.restore(
                                        owned,
                                        actualPolicy,
                                        new DeadlineBudget(100, Duration.ZERO),
                                        invalid,
                                        WALL,
                                        100));
        assertNull(error.getCause());
        assertFalse(error.toString().contains("private_payload"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"queued", "started", "cancelled", "expired"})
    void continuationCheckpointKeepsIdentityStateAndOriginalQueueExpiry(String mode) {
        var source = new ContinuationDeadline(0, Duration.ofSeconds(5));
        long captured = TimeUnit.SECONDS.toNanos(1);
        if (mode.equals("started")) source.start(captured);
        else if (mode.equals("cancelled")) source.cancel();
        else if (mode.equals("expired")) {
            captured = TimeUnit.SECONDS.toNanos(5);
            source.expire(captured);
        }
        var image = roundTrip(UUID.randomUUID(), source.checkpoint(WALL, captured));
        var restored = ContinuationDeadline.restore(image, WALL.plusSeconds(2), 100);
        assertEquals(source.id(), restored.id());
        assertEquals(source.queued(), restored.queued());
        assertEquals(source.expired(), restored.expired());
        if (mode.equals("queued")) {
            assertEquals(TimeUnit.SECONDS.toNanos(2), restored.remaining(100));
            assertTrue(restored.expire(100 + TimeUnit.SECONDS.toNanos(2)));
            var rollback = ContinuationDeadline.restore(image, WALL.minusNanos(1), 100);
            assertTrue(rollback.expire(100));
        } else if (mode.equals("expired")) assertEquals(0, restored.remaining(100));
        else {
            assertEquals(Long.MAX_VALUE, restored.remaining(Long.MAX_VALUE));
            assertFalse(restored.expire(Long.MAX_VALUE));
        }
    }

    @Test
    void journalRestoresExactBoundedHistorySequenceCountersTaskMetadataAndLateGraphBinding()
            throws Exception {
        UUID id = UUID.randomUUID();
        var reference = PublishedGraph.prepare("metadata", "1", "handlers.1", graph()).reference();
        var hub = new EventHub(1, 2, 32, "checkpoint-observer");
        try {
            var journal = new EventJournal(id, hub, 6);
            journal.runState(RunSnapshot.accepted(id), 0);
            journal.bindReference(Optional.of(reference));
            var node =
                    new NodeSnapshot(
                            NodeIdentity.root(id, "node"), NodeState.READY, 0, Optional.empty());
            journal.nodeState(node, 1);
            journal.taskEvent(
                    new TaskEvent("agent", "PLANNED", Values.of("tokens", 23L)),
                    Optional.empty(),
                    1);
            journal.publicationDropped();
            var image = roundTrip(id, journal.checkpoint());
            var restored = new EventJournal(id, hub, 6, Optional.of(reference));
            restored.restore(image);
            assertEquals(journal.snapshot(), restored.snapshot());
            assertEquals(0, hub.snapshot().activeObservers());
            assertThrows(IllegalStateException.class, () -> restored.restore(image));
            for (int i = 0; i < 8; i++) restored.rejected(CompletionRejection.WRONG_OWNER_EPOCH, 2);
            var bounded = new EventJournal(id, hub, 6, Optional.of(reference));
            bounded.restore(roundTrip(id, restored.checkpoint()));
            assertEquals(restored.snapshot(), bounded.snapshot());
            var received = new CopyOnWriteArrayList<RunEvent>();
            var subscription = bounded.observe(received::add);
            bounded.runState(new RunSnapshot(id, RunState.SUCCEEDED, 5), 3);
            assertTimeoutPreemptively(
                    Duration.ofSeconds(5),
                    () -> {
                        while (!subscription.isClosed()) Thread.sleep(1);
                    });
            assertEquals(7, received.size());
            assertEquals(12, received.get(6).sequence());
            assertEquals(1, bounded.snapshot().droppedDeliveries());
            assertEquals(6, bounded.snapshot().droppedHistory());
            var terminal = new EventJournal(id, hub, 6, Optional.of(reference));
            terminal.restore(bounded.checkpoint());
            terminal.nodeState(node, 4);
            assertEquals(bounded.snapshot(), terminal.snapshot());
        } finally {
            hub.close();
            assertTrue(hub.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "id",
                "sequence",
                "drops",
                "capacity",
                "graph",
                "event",
                "node",
                "kind",
                "terminal"
            })
    void invalidJournalsFailAtomicallyBeforePublishingOrOpeningSubscriptions(String mutation)
            throws Exception {
        UUID id = UUID.randomUUID();
        var hub = new EventHub(1, 1, 8, "invalid-checkpoint");
        try {
            var source = new EventJournal(id, hub, 4);
            source.runState(RunSnapshot.accepted(id), 0);
            source.runState(new RunSnapshot(id, RunState.SUCCEEDED, 3), 1);
            var image = source.checkpoint();
            var rows = new ArrayList<Object>(CheckpointValues.list(image, "events"));
            var row = CheckpointValues.object(rows.get(0));
            Values invalid =
                    switch (mutation) {
                        case "id" -> with(image, "runId", UUID.randomUUID().toString());
                        case "sequence" -> with(image, "sequence", 4);
                        case "drops" -> with(image, "historyDrops", 2);
                        case "capacity", "graph" -> image;
                        case "terminal" -> with(image, "terminal", false);
                        case "event", "node", "kind" -> {
                            var changed =
                                    switch (mutation) {
                                        case "event" -> with(row, "sequence", 2);
                                        case "node" ->
                                                with(
                                                        row,
                                                        "node",
                                                        List.of(
                                                                CheckpointValues.node(
                                                                        NodeIdentity.root(
                                                                                UUID.randomUUID(),
                                                                                "private_payload"))));
                                        default -> with(row, "kind", "PRIVATE");
                                    };
                            rows.set(0, changed.asMap());
                            yield with(image, "events", rows);
                        }
                        default -> throw new AssertionError();
                    };
            var reference =
                    mutation.equals("graph")
                            ? Optional.of(
                                    PublishedGraph.prepare("other", "1", "handlers.1", graph())
                                            .reference())
                            : Optional.<GraphReference>empty();
            var candidate =
                    new EventJournal(id, hub, mutation.equals("capacity") ? 1 : 4, reference);
            var before = candidate.snapshot();
            var error =
                    assertThrows(
                            InvalidCheckpointException.class, () -> candidate.restore(invalid));
            assertEquals(before, candidate.snapshot());
            assertNull(error.getCause());
            assertFalse(error.toString().contains("private_payload"));
            assertEquals(0, hub.snapshot().activeObservers());
        } finally {
            hub.close();
            assertTrue(hub.awaitTermination(TimeUnit.SECONDS.toNanos(5)));
        }
    }

    @Test
    void waitHistoryKeepsAcceptedIdentitySchemaAbsoluteExpiryAndRebindsOnlyPendingAttempts() {
        UUID id = UUID.randomUUID();
        var graph = graph();
        var index = new NodeSnapshotIndex();
        var coordinator =
                new ExecutionCoordinator(
                        id, graph, new AtomicReference<>(), index, Values.empty(), 1);
        var attempt = coordinator.takeReady(1).get(0).attempt();
        coordinator.started(attempt);
        coordinator.waiting(attempt, NodeState.WAITING_EVENT);
        var request =
                new WaitRequest(
                        "approval",
                        Values.of("amount", 7),
                        ConfigurationSchema.of(
                                "{\"type\":\"object\",\"required\":[\"allow\"],\"properties\":{\"allow\":{\"type\":\"boolean\"}},\"additionalProperties\":false}"),
                        Duration.ofSeconds(20),
                        1024);
        var pending =
                new WaitSnapshot(
                        UUID.randomUUID(),
                        attempt,
                        request,
                        Instant.now().plusSeconds(30),
                        WaitSnapshot.Phase.WAITING,
                        Optional.empty());
        index.publishWait(pending);
        var accepted =
                new WaitSnapshot(
                        UUID.randomUUID(),
                        attempt,
                        request,
                        WALL.plusSeconds(10),
                        WaitSnapshot.Phase.RESUMED,
                        Optional.of(UUID.randomUUID()));
        index.publishWait(accepted);
        var stored =
                roundTrip(
                        id,
                        Values.copyOf(
                                Map.of(
                                        "coordinator",
                                        coordinator.checkpoint().asMap(),
                                        "waits",
                                        index.waitCheckpoint().asMap())));
        var restoredIndex = new NodeSnapshotIndex();
        ExecutionCoordinator.restore(
                id,
                graph,
                new AtomicReference<>(),
                restoredIndex,
                CheckpointValues.object(CheckpointValues.get(stored, "coordinator")),
                2);
        restoredIndex.restoreWaits(
                id, 2, 1, 1024, CheckpointValues.object(CheckpointValues.get(stored, "waits")));
        var restored = restoredIndex.waitSnapshot(pending.waitId()).orElseThrow();
        assertEquals(2, restored.attempt().ownerEpoch());
        assertEquals(pending.attempt().id(), restored.attempt().id());
        assertEquals(pending.expiresAt(), restored.expiresAt());
        assertEquals(accepted, restoredIndex.waitSnapshot(accepted.waitId()).orElseThrow());
        assertEquals(request.eventSchema(), restored.request().eventSchema());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        restored.request()
                                .eventSchema()
                                .validateAndFreeze(Values.of("allow", "yes")));
        assertEquals(
                Values.of("allow", true),
                restored.request().eventSchema().validateAndFreeze(Values.of("allow", true)));
        assertEquals(
                EventReceipt.Status.WRONG_IDENTITY,
                EventWaitValidation.identity(
                        id, restored, pending.event(UUID.randomUUID(), Values.of("allow", true))));
        assertNull(
                EventWaitValidation.identity(
                        id, restored, restored.event(UUID.randomUUID(), Values.of("allow", true))));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "missing",
                "duplicate",
                "epoch",
                "quota",
                "bytes",
                "schema",
                "foreign",
                "active_duplicate"
            })
    void invalidWaitTablesNeverPartiallyPopulateDiagnosticIndex(String mutation) {
        UUID id = UUID.randomUUID();
        var graph = graph();
        var index = new NodeSnapshotIndex();
        var source =
                new ExecutionCoordinator(
                        id, graph, new AtomicReference<>(), index, Values.empty(), 1);
        var attempt = source.takeReady(1).get(0).attempt();
        source.started(attempt);
        source.waiting(attempt, NodeState.WAITING_EVENT);
        var request =
                new WaitRequest(
                        "approval",
                        Values.empty(),
                        ConfigurationSchema.anyObject(),
                        Duration.ofSeconds(20),
                        1024);
        var waiting =
                new WaitSnapshot(
                        UUID.randomUUID(),
                        attempt,
                        request,
                        WALL,
                        WaitSnapshot.Phase.WAITING,
                        Optional.empty());
        index.publishWait(waiting);
        var rows = new ArrayList<Object>(CheckpointValues.list(index.waitCheckpoint(), "waits"));
        var row = CheckpointValues.object(rows.get(0));
        switch (mutation) {
            case "missing" -> rows.clear();
            case "duplicate" -> rows.add(row.asMap());
            case "active_duplicate" ->
                    rows.add(with(row, "waitId", UUID.randomUUID().toString()).asMap());
            case "foreign" ->
                    rows.set(
                            0,
                            with(
                                            row,
                                            "attempt",
                                            CheckpointValues.attempt(
                                                    new AttemptIdentity(
                                                            NodeIdentity.root(
                                                                    UUID.randomUUID(), "node"),
                                                            1,
                                                            attempt.id(),
                                                            1,
                                                            attempt.createdRevision())))
                                    .asMap());
            case "schema" ->
                    rows.set(
                            0,
                            with(
                                            row,
                                            "request",
                                            with(
                                                            CheckpointValues.object(
                                                                    CheckpointValues.get(
                                                                            row, "request")),
                                                            "schema",
                                                            "private_payload")
                                                    .asMap())
                                    .asMap());
            default -> {}
        }
        var candidate = new NodeSnapshotIndex();
        ExecutionCoordinator.restore(
                id, graph, new AtomicReference<>(), candidate, source.checkpoint(), 2);
        var invalid = with(index.waitCheckpoint(), "waits", rows);
        var error =
                assertThrows(
                        InvalidCheckpointException.class,
                        () ->
                                candidate.restoreWaits(
                                        id,
                                        mutation.equals("epoch") ? 1 : 2,
                                        mutation.equals("quota") ? 0 : 1,
                                        mutation.equals("bytes") ? 100 : 1024,
                                        invalid));
        assertTrue(candidate.waitSnapshots().isEmpty());
        assertNull(error.getCause());
        assertFalse(error.toString().contains("private_payload"));
    }

    private static Values with(Values source, String key, Object value) {
        var result = new LinkedHashMap<>(source.asMap());
        result.put(key, value);
        return Values.copyOf(result);
    }
}
