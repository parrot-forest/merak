package example;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.MerakJob;
import merak.api.NodeState;
import merak.graph.ActorAgentGraph;
import java.util.List;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.atomic.AtomicInteger;

/** 累计尝试预算在下一个工厂之前拒绝，同时保留已成功节点的部分结果。 */
public final class AttemptAdmissionExample {
    private AttemptAdmissionExample() {}

    public static int run() throws Exception {
        var calls = new AtomicInteger();
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "one",
                                List.of(),
                                () ->
                                        context -> {
                                            calls.incrementAndGet();
                                            context.setResult("one", 40);
                                        })
                        .node(
                                "two",
                                List.of("one"),
                                () ->
                                        context -> {
                                            calls.incrementAndGet();
                                            context.setResult("two", 2);
                                        })
                        .node(
                                "three",
                                List.of("two"),
                                () -> {
                                    throw new IllegalStateException(
                                            "Factory exceeded the cumulative attempt limit");
                                })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxAttemptsPerRun(2)
                                .maxRetainedAttemptRecords(8)
                                .build())) {
            var handle = engine.submit(MerakJob.of("bounded_attempts", graph));
            var result = handle.await();
            var stats = engine.resourceStatistics();
            if (!(result.cause() instanceof RejectedExecutionException)
                    || calls.get() != 2
                    || handle.nodeSnapshots().get("three").state() != NodeState.CANCELLED
                    || handle.nodeSnapshots().get("three").attemptsStarted() != 0
                    || handle.identitySnapshot().orElseThrow().acceptedCompletions() != 2
                    || stats.retainedAttemptRecords() != 0
                    || stats.attemptAdmissionRejections() != 1)
                throw new IllegalStateException("Attempt budget or partial-result contract failed");
            return result.result().get("one", Integer.class).get()
                    + result.result().get("two", Integer.class).get();
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println(run());
    }
}
