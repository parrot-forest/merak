package merak;

import merak.api.*;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.slf4j.MDC;
import org.slf4j.helpers.BasicMDCAdapter;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
@ResourceLock("slf4j-mdc-adapter")
class RuntimeMdcIsolationTest {
    private static final class MarkerFailure extends RuntimeException {
        private static final long serialVersionUID = 1L;
    }

    private static ThreadPoolExecutor pool(String name) {
        return new ThreadPoolExecutor(
                1,
                1,
                0,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(8),
                action -> new Thread(action, name));
    }

    @Test
    void actualCompilerAsyncWorkerSdkAndFailingCallbacksRestoreTheirOwnHostContext()
            throws Exception {
        // The simple test logger has no MDC; activate the public basic adapter for this isolated
        // test.
        var field = MDC.class.getDeclaredField("mdcAdapter");
        field.setAccessible(true);
        var previousAdapter = field.get(null);
        field.set(null, new BasicMDCAdapter());
        var workers = pool("mdc-host-worker");
        var compilers = pool("mdc-host-compiler");
        var sdk = Executors.newSingleThreadExecutor();
        var workerContext =
                Map.of(
                        "trace.id",
                        "worker-host",
                        "merak.runId",
                        "host-worker",
                        "merak.nodeId",
                        "host-node");
        var compilerContext = Map.of("trace.id", "compiler-host", "merak.runId", "host-compiler");
        var callerContext = Map.of("trace.id", "caller-host");
        var pending = new CompletableFuture<TaskOutcome>();
        var entered = new CountDownLatch(1);
        var compiledRun = new AtomicReference<String>();
        try {
            MDC.setContextMap(callerContext);
            workers.submit(() -> MDC.setContextMap(workerContext)).get(5, TimeUnit.SECONDS);
            compilers.submit(() -> MDC.setContextMap(compilerContext)).get(5, TimeUnit.SECONDS);
            var graph =
                    ActorAgentGraph.builder()
                            .node(
                                    "node",
                                    List.of(),
                                    () ->
                                            new AsyncTask() {
                                                @Override
                                                public CompletionStage<TaskOutcome> executeAsync(
                                                        AsyncTaskContext context) {
                                                    assertEquals(
                                                            context.attemptIdentity()
                                                                    .node()
                                                                    .runId()
                                                                    .toString(),
                                                            MDC.get("merak.runId"));
                                                    assertEquals("node", MDC.get("merak.nodeId"));
                                                    assertEquals(
                                                            "worker-host", MDC.get("trace.id"));
                                                    MDC.put("body-mutation", "private");
                                                    entered.countDown();
                                                    return pending;
                                                }

                                                @Override
                                                public void postExecute(MerakTaskContext context) {
                                                    assertEquals(
                                                            context.attemptIdentity()
                                                                    .orElseThrow()
                                                                    .node()
                                                                    .runId()
                                                                    .toString(),
                                                            MDC.get("merak.runId"));
                                                    assertEquals("node", MDC.get("merak.nodeId"));
                                                    assertEquals(
                                                            "worker-host", MDC.get("trace.id"));
                                                    assertNull(MDC.get("body-mutation"));
                                                }
                                            })
                            .build();
            try (var engine =
                    MerakEngine.createAndStart(
                            merak.RuntimeTestConfiguration.platformBuilder()
                                    .workerThreads(1)
                                    .queueCapacity(8)
                                    .compilerThreads(1)
                                    .compilerQueueCapacity(8)
                                    .workerExecutor(workers)
                                    .compilerExecutor(compilers)
                                    .build()
                                    .toBuilder()
                                    .extensions(new ExtensionRegistry())
                                    .build())) {
                var handle =
                        engine.submit(
                                MerakJob.generated(
                                        "trace",
                                        parameters -> {
                                            compiledRun.set(MDC.get("merak.runId"));
                                            assertEquals("compilation", MDC.get("merak.nodeId"));
                                            assertEquals("compiler-host", MDC.get("trace.id"));
                                            MDC.put("compiler-mutation", "private");
                                            return graph;
                                        }));
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertEquals(handle.id().toString(), compiledRun.get());
                assertEquals(
                        workerContext,
                        workers.submit(MDC::getCopyOfContextMap).get(5, TimeUnit.SECONDS));
                assertEquals(
                        compilerContext,
                        compilers.submit(MDC::getCopyOfContextMap).get(5, TimeUnit.SECONDS));
                sdk.submit(
                                () -> {
                                    var sdkContext =
                                            Map.of("trace.id", "sdk-host", "merak.runId", "sdk-id");
                                    MDC.setContextMap(sdkContext);
                                    assertTrue(
                                            pending.complete(
                                                    TaskOutcome.result(Values.of("answer", 42))));
                                    assertEquals(sdkContext, MDC.getCopyOfContextMap());
                                })
                        .get(5, TimeUnit.SECONDS);
                var callback =
                        handle.completion()
                                .thenApply(
                                        result -> {
                                            assertEquals(
                                                    handle.id().toString(), MDC.get("merak.runId"));
                                            assertEquals("callback", MDC.get("merak.nodeId"));
                                            MDC.put("callback-mutation", "private");
                                            throw new MarkerFailure();
                                        })
                                .handle(
                                        (result, failure) -> {
                                            assertEquals(
                                                    handle.id().toString(), MDC.get("merak.runId"));
                                            assertNull(MDC.get("callback-mutation"));
                                            Throwable cause = failure;
                                            while (cause instanceof CompletionException)
                                                cause = cause.getCause();
                                            assertInstanceOf(MarkerFailure.class, cause);
                                            return 42;
                                        });
                assertEquals(42, callback.toCompletableFuture().get(5, TimeUnit.SECONDS));
                assertEquals(42, handle.await().result().get("answer", Integer.class).get());
                var failed =
                        engine.submit(
                                        MerakJob.of(
                                                "failure",
                                                ActorAgentGraph.builder()
                                                        .node(
                                                                "failing",
                                                                List.of(),
                                                                () ->
                                                                        context -> {
                                                                            MDC.put(
                                                                                    "failure-mutation",
                                                                                    "private");
                                                                            throw new MarkerFailure();
                                                                        })
                                                        .build()))
                                .await();
                assertInstanceOf(MarkerFailure.class, failed.cause());
                assertEquals(
                        workerContext,
                        workers.submit(MDC::getCopyOfContextMap).get(5, TimeUnit.SECONDS));
                assertEquals(
                        compilerContext,
                        compilers.submit(MDC::getCopyOfContextMap).get(5, TimeUnit.SECONDS));
                assertEquals(callerContext, MDC.getCopyOfContextMap());
            }
            assertFalse(workers.isShutdown());
            assertFalse(compilers.isShutdown());
        } finally {
            pending.complete(TaskOutcome.empty());
            workers.shutdownNow();
            compilers.shutdownNow();
            sdk.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(compilers.awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(sdk.awaitTermination(5, TimeUnit.SECONDS));
            MDC.clear();
            field.set(null, previousAdapter);
        }
    }
}
