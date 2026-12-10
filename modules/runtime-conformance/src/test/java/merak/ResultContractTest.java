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
                        Duration.ofMillis(17),
                        null);
        assertEquals(
                "partial", java.util.Optional.ofNullable(result.result().defaultValue()).get());
        assertSame(failure, result.cause());
        assertEquals(MerakJobResult.Status.FAILED, result.status());
        assertEquals(7, result.result().require("kept", Integer.class));
        assertEquals(Duration.ofMillis(17), result.elapsed());
    }

    @Test
    void callerDataChangesDoNotChangeTerminalFailureMetadata() {
        var failure = new IllegalStateException("cause");
        var source = new ValueMap();
        source.setObject("caller data");
        var result =
                MerakJobResult.completed(
                        UUID.randomUUID(),
                        "failure",
                        MerakJobResult.Status.FAILED,
                        Map.of(),
                        Values.from(source),
                        failure,
                        Duration.ZERO,
                        null);
        source.setObject("changed caller data");
        assertSame(failure, result.cause());
        assertEquals("caller data", result.result().defaultValue());
        assertSame(failure, result.cause());
    }

    @Test
    void timeoutThresholdAndElapsedHaveSeparateStorage() {
        var cause = new TimeoutException("deadline");
        var value =
                MerakJobResult.completed(
                        UUID.randomUUID(),
                        "timeout",
                        MerakJobResult.Status.TIMED_OUT,
                        Map.of(),
                        Values.empty(),
                        cause,
                        Duration.ZERO,
                        Duration.ofMillis(123));
        assertEquals(Duration.ofMillis(123), value.configuredTimeout().orElseThrow());
        assertEquals(Duration.ZERO, value.elapsed());
        assertNull(value.result().defaultValue());
        var independent = value.result().toValueMap();
        independent.setLong(999);
        assertSame(cause, value.cause());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        MerakJobResult.completed(
                                UUID.randomUUID(),
                                "negative",
                                MerakJobResult.Status.TIMED_OUT,
                                Map.of(),
                                Values.empty(),
                                cause,
                                Duration.ZERO,
                                Duration.ofMillis(-1)));
        var withoutCause =
                MerakJobResult.completed(
                        UUID.randomUUID(),
                        "without-cause",
                        MerakJobResult.Status.TIMED_OUT,
                        Map.of(),
                        Values.empty(),
                        null,
                        Duration.ZERO,
                        null);
        assertEquals(MerakJobResult.Status.TIMED_OUT, withoutCause.status());
        assertNull(withoutCause.cause());
    }

    @Test
    void aThrowableCanBeSuccessfulBusinessDataWithoutBecomingTheCause() {
        var payload = new IllegalStateException("business value");
        var source = new ValueMap();
        source.setObject(payload);
        var value =
                MerakJobResult.completed(
                        UUID.randomUUID(),
                        "payload",
                        MerakJobResult.Status.SUCCEEDED,
                        Map.of(),
                        Values.from(source),
                        null,
                        Duration.ZERO,
                        null);
        assertTrue(value.isSucceed());
        assertSame(payload, value.result().defaultValue());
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
            assertTrue(
                    java.util.Arrays.stream(MerakJobResult.class.getMethods())
                            .noneMatch(
                                    method ->
                                            method.getName().startsWith("set")
                                                    || method.getName().equals("replace")
                                                    || method.getName().equals("from")));
            assertThrows(UnsupportedOperationException.class, () -> value.outputs().clear());
            assertThrows(UnsupportedOperationException.class, () -> value.result().asMap().clear());
            var mutable = value.result().toValueMap();
            mutable.setInteger("n", 99);
            assertEquals(7, value.result().require("n", Integer.class));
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
                                Duration.ofNanos(-1),
                                null));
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
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var handle = engine.submit(MerakJob.of("observers", graph));
            var first = handle.await();
            var second = handle.completion().toCompletableFuture().join();
            assertThrows(UnsupportedOperationException.class, () -> first.outputs().clear());
            assertThrows(UnsupportedOperationException.class, () -> first.result().asMap().clear());
            assertEquals(7, second.result().get("n", Integer.class).get());
            assertEquals(7, handle.await().result().get("n", Integer.class).get());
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
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result = engine.submit(MerakJob.of("partial", graph)).await();
            assertEquals(
                    "partial", java.util.Optional.ofNullable(result.result().defaultValue()).get());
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
        try (var engine =
                MerakEngine.createAndStart(merak.RuntimeTestConfiguration.builder().build())) {
            var result =
                    engine.submit(MerakJob.of("timeout", graph).withTimeout(Duration.ofMillis(100)))
                            .await();
            assertEquals(MerakJobResult.Status.TIMED_OUT, result.status());
            assertEquals(Duration.ofMillis(100), result.configuredTimeout().orElseThrow());
            assertInstanceOf(TimeoutException.class, result.cause());
            assertEquals(
                    "partial", java.util.Optional.ofNullable(result.result().defaultValue()).get());
            assertTrue(result.elapsed().compareTo(Duration.ZERO) > 0);
        }
    }

    @Test
    void onlyCompleteImmutableTerminalContractIsPublic() {
        assertTrue(java.lang.reflect.Modifier.isFinal(MerakJobResult.class.getModifiers()));
        assertEquals(Object.class, MerakJobResult.class.getSuperclass());
        assertTrue(
                java.util.Arrays.stream(MerakJobResult.class.getDeclaredFields())
                        .allMatch(
                                field ->
                                        java.lang.reflect.Modifier.isStatic(field.getModifiers())
                                                || java.lang.reflect.Modifier.isFinal(
                                                        field.getModifiers())));
        assertEquals(
                List.of(MerakJobResult.Status.class),
                List.of(MerakJobResult.class.getDeclaredClasses()));
        assertTrue(
                java.util.Arrays.stream(MerakJobResult.class.getDeclaredMethods())
                        .filter(method -> method.getName().equals("completed"))
                        .allMatch(method -> method.getParameterCount() == 8));
        for (String removed :
                List.of(
                        "merak.api.MerakValue",
                        "merak.core.job.JobResult",
                        "merak.api.MerakJobResult$JobSucceed",
                        "merak.api.MerakJobResult$JobFailed",
                        "merak.api.MerakJobResult$JobTimeout")) {
            assertThrows(ClassNotFoundException.class, () -> Class.forName(removed));
        }
    }
}
