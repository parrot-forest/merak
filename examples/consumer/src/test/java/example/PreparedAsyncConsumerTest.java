package example;

import merak.*;
import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class PreparedAsyncConsumerTest {
    @Test
    void installedJarPreparesOwnerIntentAndInvokesSdkOnWorkerUsingOneLease() throws Exception {
        assertTrue(
                PreparedAsyncTask.class
                        .getResource("PreparedAsyncTask.class")
                        .toString()
                        .startsWith("jar:"));
        var calls = new AtomicInteger();
        var identity = new AtomicReference<AttemptIdentity>();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "model",
                                List.of(),
                                () ->
                                        new PreparedAsyncTask() {
                                            @Override
                                            public String operationCategory() {
                                                return "model";
                                            }

                                            @Override
                                            public CompletionStage<Values> prepareAsync(
                                                    AsyncTaskContext context) {
                                                identity.set(context.attemptIdentity());
                                                return context.state()
                                                        .compareAndSet(
                                                                "intent.v1",
                                                                0,
                                                                Values.of("key", "stable"))
                                                        .thenApply(saved -> saved.current().data());
                                            }

                                            @Override
                                            public CompletionStage<TaskOutcome> executePrepared(
                                                    AsyncTaskContext context, Values values) {
                                                assertTrue(
                                                        Thread.currentThread()
                                                                .getName()
                                                                .startsWith("merak-worker-"));
                                                assertEquals(
                                                        identity.get(), context.attemptIdentity());
                                                assertEquals(
                                                        "stable",
                                                        values.require("key", String.class));
                                                calls.incrementAndGet();
                                                return CompletableFuture.completedStage(
                                                        TaskOutcome.result(
                                                                Values.of("answer", 42)));
                                            }
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxInFlightAsyncOperations(1)
                                .asyncCategoryLimits(Map.of("model", 1))
                                .build())) {
            var handle = engine.submit(MerakJob.of("prepared", graph));
            assertEquals(42, handle.await().result().get("answer", Integer.class).get());
            assertEquals(1, calls.get());
            assertEquals(1, engine.asyncOperationStatistics().accepted());
            assertEquals(0, engine.asyncOperationStatistics().inFlight());
            assertEquals(1, handle.nodeSnapshots().get("model").attemptsStarted());
        }
    }
}
