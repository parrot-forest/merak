package example;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.*;
import merak.graph.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;

/** 同一运行内等待一个确切外部事件；本示例不声明跨重启恢复。 */
public final class EventWaitExample {
    private EventWaitExample() {}

    public static int run() throws Exception {
        var schema =
                ConfigurationSchema.of(
                        "{\"type\":\"object\",\"required\":[\"answer\"],\"properties\":{\"answer\":{\"type\":\"integer\"}},\"additionalProperties\":false}");
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "wait",
                                List.of(),
                                () ->
                                        context ->
                                                context.requestEventWait(
                                                        new WaitRequest(
                                                                "answer",
                                                                Values.of(
                                                                        "reason",
                                                                        "await-external-answer"),
                                                                schema,
                                                                Duration.ofSeconds(5),
                                                                1000)))
                        .node(
                                "finish",
                                List.of("wait"),
                                () ->
                                        context ->
                                                context.setResult(
                                                        "answer",
                                                        WaitResult.from(context.input("wait"))
                                                                .payload()
                                                                .require("answer", Integer.class)))
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxMaterializedNodes(1)
                                .build())) {
            var handle = engine.submit(MerakJob.of("event_wait", graph));
            long started = System.nanoTime();
            WaitSnapshot wait;
            while (true) {
                var current =
                        handle.waitSnapshots().values().stream()
                                .filter(item -> item.phase() == WaitSnapshot.Phase.WAITING)
                                .findFirst();
                if (current.isPresent()) {
                    wait = current.orElseThrow();
                    break;
                }
                if (System.nanoTime() - started > Duration.ofSeconds(5).toNanos())
                    throw new IllegalStateException("Wait did not open");
                Thread.sleep(1);
            }
            var event = wait.event(UUID.randomUUID(), Values.of("answer", 42));
            var receipt = handle.signal(event).toCompletableFuture().get(5, TimeUnit.SECONDS);
            if (receipt.status() != EventReceipt.Status.ACCEPTED)
                throw new IllegalStateException("Event was not accepted");
            var result = handle.await();
            if (!result.isSucceed())
                throw new IllegalStateException("Event run failed", result.cause());
            if (handle.signal(event).toCompletableFuture().get(5, TimeUnit.SECONDS).status()
                    != EventReceipt.Status.DUPLICATE)
                throw new IllegalStateException("Repeated event was not deduplicated");
            return result.result().get("answer", Integer.class).get();
        }
    }
}
