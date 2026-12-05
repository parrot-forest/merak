package merak;

import merak.api.MerakJob;
import merak.api.MerakJobResult;
import merak.api.Values;
import merak.core.base.ValueMap;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeoutException;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class ResultContractTest {
    @Test
    void failureCauseNeverOverwritesPartialDefaultData() {
        ValueMap data = new ValueMap();
        data.setObject("partial");
        data.setInteger("kept", 7);
        var failure = new IllegalArgumentException("failed");
        var result =
                MerakJobResult.completed(
                        UUID.randomUUID(),
                        "partial",
                        MerakJobResult.Status.FAILED,
                        Map.of("done", Values.from(data)),
                        Values.from(data),
                        failure,
                        Duration.ofMillis(17));
        assertEquals("partial", result.getResultString().get());
        assertSame(failure, result.cause());
        assertSame(failure, ((MerakJobResult.JobFailed<?>) result).getException().get());
        assertEquals(7, result.result().require("kept", Integer.class));
        assertEquals(Duration.ofMillis(17), result.elapsed());
    }

    @Test
    void replacingCompatibilityDataDoesNotChangeFailureMetadata() {
        var failure = new IllegalStateException("cause");
        var result = MerakJobResult.failed(failure);
        result.setObject("caller data");
        assertSame(failure, result.getException().get());
        assertEquals("caller data", result.getResultString().get());
        assertSame(failure, result.exception().orElseThrow());
    }

    @Test
    void timeoutThresholdAndElapsedHaveSeparateStorage() {
        var cause = new TimeoutException("deadline");
        var value = MerakJobResult.timeout(cause, 123);
        assertEquals(Duration.ofMillis(123), value.configuredTimeout().orElseThrow());
        assertEquals(Duration.ZERO, value.elapsed());
        assertSame(cause, value.getResultData().get());
        value.setLong(999);
        assertSame(cause, value.getException().get());
        assertThrows(IllegalArgumentException.class, () -> MerakJobResult.timeout(cause, -1));
        assertEquals(MerakJobResult.Status.TIMED_OUT, new MerakJobResult.JobTimeout().status());
        assertTrue(new MerakJobResult.JobTimeout().getException().isEmpty());
    }

    @Test
    void aThrowableCanBeSuccessfulBusinessDataWithoutBecomingTheCause() {
        var payload = new IllegalStateException("business value");
        var value = MerakJobResult.succeed(payload);
        assertTrue(value.isSucceed());
        assertSame(payload, value.getResultData().get());
        assertTrue(value.exception().isEmpty());
        assertNull(value.cause());
    }

    @Test
    void everyTerminalStatusFreezesEveryMutationEntry() {
        for (var status : MerakJobResult.Status.values()) {
            var value =
                    MerakJobResult.completed(
                            UUID.randomUUID(),
                            "all",
                            status,
                            Map.of(),
                            Values.of("n", 7),
                            status == MerakJobResult.Status.TIMED_OUT
                                    ? new TimeoutException()
                                    : null,
                            Duration.ZERO,
                            Duration.ofSeconds(2));
            assertEquals(status, value.status());
            assertEquals(status == MerakJobResult.Status.SUCCEEDED, value.isSucceed());
            assertEquals(Duration.ofSeconds(2), value.configuredTimeout().orElseThrow());
            for (Runnable mutation :
                    List.<Runnable>of(
                            () -> value.setBoolean(true),
                            () -> value.setBoolean("b", true),
                            () -> value.setInteger(1),
                            () -> value.setInteger("i", 1),
                            () -> value.setLong(1),
                            () -> value.setLong("l", 1),
                            () -> value.setDouble(1),
                            () -> value.setDouble("d", 1),
                            () -> value.setString("s"),
                            () -> value.setString("s", "s"),
                            () -> value.setObject(this),
                            () -> value.setObject("o", this),
                            () -> value.replace(new ValueMap()),
                            () -> value.from(new ValueMap()))) {
                assertThrows(UnsupportedOperationException.class, mutation::run);
            }
        }
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        MerakJobResult.completed(
                                UUID.randomUUID(),
                                "invalid",
                                MerakJobResult.Status.SUCCEEDED,
                                Map.of(),
                                Values.empty(),
                                null,
                                Duration.ofNanos(-1)));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        MerakJobResult.completed(
                                UUID.randomUUID(),
                                "invalid",
                                MerakJobResult.Status.SUCCEEDED,
                                Map.of(),
                                Values.empty(),
                                null,
                                Duration.ZERO,
                                Duration.ofNanos(-1)));
    }

    @Test
    void completionObserversCannotMutateTerminalData() throws Exception {
        var graph =
                ActorAgentGraph.builder()
                        .node("value", List.of(), () -> ctx -> ctx.setResult("n", 7))
                        .build();
        try (var engine = MerakEngine.createAndStart()) {
            var handle = engine.submit(MerakJob.of("observers", graph));
            var first = handle.await();
            var second = handle.completion().toCompletableFuture().join();
            assertThrows(UnsupportedOperationException.class, () -> first.setInteger("n", 99));
            assertThrows(
                    UnsupportedOperationException.class, () -> first.setObject("wrong default"));
            assertThrows(UnsupportedOperationException.class, () -> first.from(new ValueMap()));
            assertThrows(UnsupportedOperationException.class, () -> first.replace(new ValueMap()));
            assertEquals(7, second.getInteger("n").get());
            assertEquals(7, handle.await().getInteger("n").get());
            ValueMap independent = first.result().toValueMap();
            independent.setInteger("n", 88);
            assertEquals(7, first.result().require("n", Integer.class));
        }
    }

    @Test
    void successfulAncestorDefaultSurvivesRealFailure() throws Exception {
        var failure = new IllegalArgumentException("next failed");
        var graph =
                ActorAgentGraph.builder()
                        .node("first", List.of(), () -> ctx -> ctx.setResultObject("partial"))
                        .node(
                                "next",
                                List.of("first"),
                                () ->
                                        ctx -> {
                                            ctx.setResultObject("uncommitted");
                                            throw failure;
                                        })
                        .build();
        try (var engine = MerakEngine.createAndStart()) {
            var result = engine.runJob(MerakJob.of("partial", graph));
            assertEquals("partial", result.getResultString().get());
            assertSame(failure, result.cause());
            assertEquals(List.of("first"), List.copyOf(result.outputs().keySet()));
        }
    }

    @Test
    void realTimeoutKeepsTypedCauseAndCompletedData() throws Exception {
        var graph =
                ActorAgentGraph.builder()
                        .node("first", List.of(), () -> ctx -> ctx.setResultObject("partial"))
                        .node("wait", List.of("first"), () -> ctx -> new CountDownLatch(1).await())
                        .build();
        try (var engine = MerakEngine.createAndStart()) {
            var result =
                    engine.runJob(
                            MerakJob.of("timeout", graph).withTimeout(Duration.ofMillis(100)));
            assertEquals(MerakJobResult.Status.TIMED_OUT, result.status());
            assertEquals(Duration.ofMillis(100), result.configuredTimeout().orElseThrow());
            assertInstanceOf(
                    TimeoutException.class,
                    ((MerakJobResult.JobTimeout) result).getException().get());
            assertEquals("partial", result.getResultString().get());
            assertTrue(result.elapsed().compareTo(Duration.ZERO) > 0);
        }
    }
}
