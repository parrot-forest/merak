package merak.graph;

import merak.api.Task;
import merak.api.Values;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class NodeExecutionPolicyTest {
    private static RetryPolicy retry(int attempts) {
        return new RetryPolicy(
                attempts,
                Duration.ofMillis(10),
                Duration.ofMillis(100),
                2,
                0.5,
                Duration.ofSeconds(1),
                Set.of(RetryPolicy.FailureKind.TRANSIENT));
    }

    @Test
    void retryBackoffIsBoundedDeterministicAndFailuresAreDefensivelyFrozen() {
        var retry = retry(8);
        assertEquals(5_000_000, retry.delayNanos(1, 0));
        assertEquals(10_000_000, retry.delayNanos(1, 0.5));
        assertEquals(20_000_000, retry.delayNanos(2, 0.5));
        assertEquals(100_000_000, retry.delayNanos(7, 0.99));
        var zero =
                new RetryPolicy(
                        1000,
                        Duration.ZERO,
                        Duration.ofSeconds(1),
                        Double.MAX_VALUE,
                        1,
                        Duration.ZERO,
                        Set.of(RetryPolicy.FailureKind.FAILURE));
        assertEquals(0, zero.delayNanos(999, 0.9));
        var kinds = new HashSet<>(Set.of(RetryPolicy.FailureKind.TIMEOUT));
        var copy = new RetryPolicy(2, Duration.ZERO, Duration.ZERO, 1, 0, Duration.ZERO, kinds);
        kinds.clear();
        assertEquals(Set.of(RetryPolicy.FailureKind.TIMEOUT), copy.retryOn());
        assertThrows(UnsupportedOperationException.class, () -> copy.retryOn().clear());
        assertFalse(RetryPolicy.none().enabled());
    }

    @Test
    void invalidLimitsJitterDurationsAndAttemptNumbersAreRejected() {
        for (int attempts : new int[] {0, -1, 1001})
            assertThrows(IllegalArgumentException.class, () -> retry(attempts));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new RetryPolicy(
                                2, Duration.ZERO, Duration.ZERO, 1, 0, Duration.ZERO, Set.of()));
        for (double value : new double[] {Double.NaN, Double.POSITIVE_INFINITY, 0.9})
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            new RetryPolicy(
                                    2,
                                    Duration.ZERO,
                                    Duration.ZERO,
                                    value,
                                    0,
                                    Duration.ZERO,
                                    Set.of(RetryPolicy.FailureKind.FAILURE)));
        for (double value : new double[] {Double.NaN, Double.POSITIVE_INFINITY, -0.1, 1.1})
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            new RetryPolicy(
                                    2,
                                    Duration.ZERO,
                                    Duration.ZERO,
                                    1,
                                    value,
                                    Duration.ZERO,
                                    Set.of(RetryPolicy.FailureKind.FAILURE)));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new RetryPolicy(
                                2,
                                Duration.ofMillis(2),
                                Duration.ofMillis(1),
                                1,
                                0,
                                Duration.ZERO,
                                Set.of(RetryPolicy.FailureKind.FAILURE)));
        for (Duration value : List.of(Duration.ofNanos(-1), Duration.ofSeconds(Long.MAX_VALUE)))
            assertThrows(
                    IllegalArgumentException.class,
                    () -> new NodeExecutionPolicy(value, Duration.ZERO, RetryPolicy.none(), null));
        assertThrows(
                NullPointerException.class,
                () -> new NodeExecutionPolicy(Duration.ZERO, Duration.ZERO, null, null));
        for (long attempt : new long[] {0, 8, Long.MAX_VALUE})
            assertThrows(IllegalArgumentException.class, () -> retry(8).delayNanos(attempt, 0));
        for (double value : new double[] {Double.NaN, -0.1, 1, Double.POSITIVE_INFINITY})
            assertThrows(IllegalArgumentException.class, () -> retry(8).delayNanos(1, value));
    }

    @Test
    void unsafeOrAnonymousPipelinesCannotEnableRetriesAndCompilationDoesNotConstructTasks() {
        var calls = new AtomicInteger();
        for (var effect : TaskDescriptor.Effect.values())
            for (var recovery : TaskDescriptor.Recovery.values()) {
                TaskDescriptor descriptor;
                try {
                    descriptor =
                            new TaskDescriptor(
                                    new TaskReference("task", "1"),
                                    ConfigurationSchema.anyObject(),
                                    effect,
                                    recovery,
                                    merak.graph.TaskDescriptor.StopContract.NONE);
                } catch (IllegalArgumentException expected) {
                    continue;
                }
                var registry =
                        new TaskRegistry()
                                .registerVersion(
                                        descriptor,
                                        config -> {
                                            calls.incrementAndGet();
                                            return context -> {};
                                        });
                var builder =
                        ActorAgentGraph.builder()
                                .policyNode(
                                        "n",
                                        List.of(),
                                        new NodeExecutionPolicy(
                                                Duration.ZERO, Duration.ZERO, retry(2), null),
                                        registry.bind(
                                                new merak.graph.TaskReference("task", "1"),
                                                Values.empty()));
                boolean safe =
                        effect != TaskDescriptor.Effect.UNKNOWN
                                && (effect != TaskDescriptor.Effect.WRITE
                                        || recovery == TaskDescriptor.Recovery.IDEMPOTENT);
                if (safe)
                    assertEquals(
                            2,
                            builder.build()
                                    .plan()
                                    .nodes()
                                    .get("n")
                                    .executionPolicy()
                                    .retry()
                                    .maxAttempts());
                else assertThrows(IllegalArgumentException.class, builder::build);
            }
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder()
                                .policyNode(
                                        "n",
                                        List.of(),
                                        new NodeExecutionPolicy(
                                                Duration.ZERO, Duration.ZERO, retry(2), null),
                                        () -> context -> {})
                                .build());
        assertEquals(0, calls.get());
        var original =
                new ActorAgentGraph.Node(
                        "n",
                        Set.of(),
                        List.of((java.util.function.Supplier<Task>) () -> context -> {}),
                        merak.graph.NodeBindings.none(),
                        merak.graph.NodeExecutionPolicy.defaults(),
                        merak.graph.NodeControls.defaults(),
                        java.util.Map.of(),
                        java.util.Map.of(),
                        java.util.Optional.empty());
        assertEquals(NodeExecutionPolicy.defaults(), original.executionPolicy());
    }

    @Test
    void codeAndJsonHaveTheSamePolicyPlanAndEveryControlParticipatesInHash() {
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("task", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.PURE,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                config -> {
                                    throw new AssertionError("Pure compile invoked factory");
                                });
        var policy =
                new NodeExecutionPolicy(
                        Duration.ofMillis(100), Duration.ofMillis(50), retry(3), null);
        var code =
                ActorAgentGraph.builder()
                        .policyNode(
                                "n",
                                List.of(),
                                policy,
                                registry.bind(
                                        new merak.graph.TaskReference("task", "1"), Values.empty()))
                        .build();
        var json =
                new JsonGraphParser(registry)
                        .parse(
                                """
                {"schemaVersion":1,"nodes":[{"id":"n","executionPolicy":{"attemptTimeoutMillis":100,"queueTimeoutMillis":50,
                "retry":{"maxAttempts":3,"initialBackoffMillis":10,"maxBackoffMillis":100,"multiplier":2,"jitter":0.5,
                "maxElapsedMillis":1000,"retryOn":["TRANSIENT"]}},"tasks":[{"type":"task","version":"1"}]}]}
                """);
        assertEquals(code.plan(), json.plan());
        assertEquals(code.plan().definitionHash("h"), json.plan().definitionHash("h"));
        var hashes = new HashSet<String>();
        for (var candidate :
                List.of(
                        policy,
                        new NodeExecutionPolicy(
                                Duration.ofMillis(101),
                                policy.queueTimeout(),
                                policy.retry(),
                                null),
                        new NodeExecutionPolicy(
                                policy.attemptTimeout(),
                                Duration.ofMillis(51),
                                policy.retry(),
                                null),
                        new NodeExecutionPolicy(
                                policy.attemptTimeout(), policy.queueTimeout(), retry(4), null),
                        NodeExecutionPolicy.defaults()))
            assertTrue(
                    hashes.add(
                            ActorAgentGraph.builder()
                                    .policyNode(
                                            "n",
                                            List.of(),
                                            candidate,
                                            registry.bind(
                                                    new merak.graph.TaskReference("task", "1"),
                                                    Values.empty()))
                                    .build()
                                    .plan()
                                    .definitionHash("h")));
        assertTrue(code.plan().toJson().contains("\"formatVersion\":17"));
    }

    @Test
    void jsonRejectsUnknownClassesFractionalNegativeOverflowAndDuplicateKinds() {
        var registry =
                new TaskRegistry()
                        .registerVersion(
                                merak.graph.TaskDescriptor.inMemory("noop", "1"),
                                config -> context -> {});
        for (String policy :
                List.of(
                        "null",
                        "[]",
                        "{\"class\":\"java.lang.Runtime\"}",
                        "{\"attemptTimeoutMillis\":1.5}",
                        "{\"queueTimeoutMillis\":-1}",
                        "{\"attemptTimeoutMillis\":9223372036854775807}",
                        "{\"retry\":{\"maxAttempts\":2,\"retryOn\":[\"ANYTHING\"]}}",
                        "{\"retry\":{\"maxAttempts\":2,\"retryOn\":[\"TIMEOUT\",\"TIMEOUT\"]}}",
                        "{\"retry\":{\"maxAttempts\":2.5,\"retryOn\":[\"TIMEOUT\"]}}",
                        "{\"retry\":{\"maxAttempts\":2,\"retryOn\":[]}}")) {
            var failure =
                    assertThrows(
                            IllegalArgumentException.class,
                            () ->
                                    new JsonGraphParser(registry)
                                            .parse(
                                                    "{\"schemaVersion\":1,\"nodes\":[{\"id\":\"n\",\"tasks\":[{\"type\":\"noop\",\"version\":\"1\"}],\"executionPolicy\":"
                                                            + policy
                                                            + "}]}"));
            assertTrue(
                    failure.getMessage().contains("/nodes/0/executionPolicy"),
                    failure.getMessage());
        }
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new JsonGraphParser(registry)
                                .parse(
                                        "{\"nodes\":[{\"id\":\"n\",\"tasks\":[{\"type\":\"noop\",\"version\":\"1\"}],\"executionPolicy\":{}}]}"));
    }
}
