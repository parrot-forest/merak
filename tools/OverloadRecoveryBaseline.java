import com.fasterxml.jackson.databind.ObjectMapper;
import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.AsyncTask;
import merak.api.JobHandle;
import merak.api.MerakJob;
import merak.api.MerakJobResult;
import merak.api.TaskOutcome;
import merak.api.Values;
import merak.graph.ActorAgentGraph;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;

/** 突发准入、同时完成、取消和排空后的正常服务恢复；不能把容量拒绝算作成功吞吐。 */
public final class OverloadRecoveryBaseline {
    private static void drained(MerakEngine engine) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (engine.activeJobCount() != 0
                || engine.runningTaskCount() != 0
                || engine.queuedTaskCount() != 0
                || engine.materializedNodeCount() != 0
                || engine.asyncStatistics().liveOperations() != 0) {
            if (System.nanoTime() >= deadline) {
                throw new IllegalStateException("Resources did not drain");
            }
            Thread.sleep(1);
        }
    }

    public static void main(String[] arguments) throws Exception {
        Path output = Path.of(arguments[0]);
        Files.createDirectory(output);
        var rows = new ArrayList<Map<String, Object>>();
        var report = new LinkedHashMap<String, Object>();
        report.put("success", false);
        report.put("pid", ProcessHandle.current().pid());
        report.put("started_at", java.time.Instant.now().toString());
        report.put("measurements", rows);
        report.put(
                "scope",
                "Burst with fixed 64 workflow admission and 64 worker queue; local futures only.");
        try {
            for (boolean cancelHalf : List.of(false, true)) {
                var gate = new CompletableFuture<TaskOutcome>();
                var entered = new CountDownLatch(64);
                var graph =
                        ActorAgentGraph.builder()
                                .node(
                                        "io",
                                        List.of(),
                                        () ->
                                                (AsyncTask)
                                                        context -> {
                                                            entered.countDown();
                                                            return gate;
                                                        })
                                .node(
                                        "finish",
                                        List.of("io"),
                                        () ->
                                                context ->
                                                        context.setResult(
                                                                "answer",
                                                                context.input("io")
                                                                        .require(
                                                                                "answer",
                                                                                Integer.class)))
                                .build();
                try (var engine =
                        MerakEngine.createAndStart(
                                QualificationRuntime.configure(
                                        MerakConfigurator.builder()
                                                .workerThreads(4)
                                                .queueCapacity(64)
                                                .maxActiveJobs(64)
                                                .maxMaterializedNodes(128)
                                                .build()))) {
                    QualificationRuntime.record(report, engine);
                    var accepted = new ArrayList<JobHandle>();
                    int admissionRejected = 0;
                    for (int index = 0; index < 2000; index++) {
                        try {
                            accepted.add(
                                    engine.submit(
                                            MerakJob.of("burst", graph)
                                                    .withTimeout(Duration.ofSeconds(20))));
                        } catch (RejectedExecutionException rejected) {
                            admissionRejected++;
                        }
                    }
                    if (accepted.size() != 64
                            || admissionRejected != 1936
                            || !entered.await(10, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("Burst admission mismatch");
                    }
                    if (cancelHalf) {
                        for (int index = 0; index < 32; index++) {
                            accepted.get(index).cancel();
                        }
                    }
                    gate.complete(
                            new TaskOutcome(
                                    Values.of("answer", 42),
                                    Values.empty(),
                                    java.util.Optional.empty(),
                                    java.util.Optional.empty(),
                                    java.util.Optional.empty(),
                                    java.util.Optional.empty(),
                                    java.util.Optional.empty()));
                    int succeeded = 0;
                    int cancelled = 0;
                    int workerRejected = 0;
                    for (var handle : accepted) {
                        var result =
                                handle.completion().toCompletableFuture().get(25, TimeUnit.SECONDS);
                        if (result.isSucceed()) {
                            if (result.result().require("answer", Integer.class) != 42) {
                                throw new IllegalStateException("Wrong burst result");
                            }
                            succeeded++;
                        } else if (result.status() == MerakJobResult.Status.CANCELLED) {
                            cancelled++;
                        } else if (result.cause() instanceof RejectedExecutionException) {
                            workerRejected++;
                        } else {
                            throw new IllegalStateException(
                                    "Unexpected burst failure: " + result.cause());
                        }
                    }
                    drained(engine);
                    var normal =
                            ActorAgentGraph.builder()
                                    .node(
                                            "normal",
                                            List.of(),
                                            () -> context -> context.setResult("answer", 42))
                                    .build();
                    var recoveryLatencies = new ArrayList<Long>();
                    for (int index = 0; index < 100; index++) {
                        long started = System.nanoTime();
                        var result =
                                engine.submit(
                                                MerakJob.of("normal-recovery", normal)
                                                        .withTimeout(Duration.ofSeconds(5)))
                                        .completion()
                                        .toCompletableFuture()
                                        .get(5, TimeUnit.SECONDS);
                        recoveryLatencies.add(System.nanoTime() - started);
                        if (!result.isSucceed()
                                || result.result().require("answer", Integer.class) != 42) {
                            throw new IllegalStateException("Normal service did not recover");
                        }
                    }
                    drained(engine);
                    if (workerRejected != 0
                            || cancelled != (cancelHalf ? 32 : 0)
                            || succeeded != (cancelHalf ? 32 : 64)) {
                        throw new IllegalStateException(
                                "Accepted burst outcomes differ from the full contract");
                    }
                    rows.add(
                            Map.of(
                                    "cancelHalf",
                                    cancelHalf,
                                    "accepted",
                                    accepted.size(),
                                    "admissionRejected",
                                    admissionRejected,
                                    "succeeded",
                                    succeeded,
                                    "cancelled",
                                    cancelled,
                                    "workerRejected",
                                    workerRejected,
                                    "recoveredNormalRequests",
                                    recoveryLatencies.size(),
                                    "recoveryLatencyNanos",
                                    recoveryLatencies,
                                    "resources",
                                    engine.resourceStatistics()));
                }
            }
            report.put("success", true);
        } catch (Throwable failure) {
            report.put("error", failure.toString());
            throw failure;
        } finally {
            long remaining =
                    Thread.getAllStackTraces().keySet().stream()
                            .filter(
                                    thread ->
                                            thread.isAlive()
                                                    && thread.getName().startsWith("merak-"))
                            .count();
            report.put("closed_merak_threads", remaining);
            if (remaining != 0) report.put("success", false);
            report.put("finished_at", java.time.Instant.now().toString());
            new ObjectMapper()
                    .writerWithDefaultPrettyPrinter()
                    .writeValue(output.resolve("report.json").toFile(), report);
        }
    }
}
