package example;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.MerakJob;
import merak.api.MerakJobResult;
import merak.api.MerakTaskContext;
import merak.api.RetryableTaskException;
import merak.api.Task;
import merak.graph.ConfigurationSchema;
import merak.graph.GraphRegistry;
import merak.graph.JsonGraphParser;
import merak.graph.PublishedGraph;
import merak.graph.TaskDescriptor;
import merak.graph.TaskReference;
import merak.graph.TaskRegistry;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

/** 从真实JAR消费JSON节点策略、声明式重试及固定发布引用。 */
public final class NodeExecutionPolicyExample {
    private NodeExecutionPolicyExample() {}

    public static int run() throws Exception {
        var calls = new AtomicInteger();
        var descriptor =
                new TaskDescriptor(
                        new TaskReference("read", "1"),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.READ_ONLY,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        merak.graph.TaskDescriptor.StopContract.NONE);
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                descriptor,
                                config ->
                                        new Task() {
                                            public void execute(MerakTaskContext context)
                                                    throws Exception {
                                                if (calls.incrementAndGet() < 3)
                                                    throw new RetryableTaskException(
                                                            "Temporary read failure");
                                                context.setResult("answer", 42);
                                            }
                                        });
        var definition =
                new JsonGraphParser(tasks)
                        .parse(
                                """
                {"schemaVersion":1,"nodes":[{"id":"read","tasks":[{"type":"read","version":"1"}],
                  "executionPolicy":{"attemptTimeoutMillis":500,"queueTimeoutMillis":500,
                    "retry":{"maxAttempts":3,"initialBackoffMillis":2,"maxBackoffMillis":20,
                      "multiplier":2,"jitter":0.1,"maxElapsedMillis":2000,"retryOn":["TRANSIENT"]}}}]}
                """);
        var published = PublishedGraph.prepare("read", "1", "handlers-1", definition);
        var graphs = new GraphRegistry().publish(published, "stable");
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(2)
                                .queueCapacity(16)
                                .maxActiveJobs(4)
                                .build())) {
            var handle =
                    engine.submit(
                            MerakJob.referenced("read_retry", graphs.selectAlias("read", "stable"))
                                    .withTimeout(Duration.ofSeconds(3)));
            var result = handle.await();
            if (result.status() != MerakJobResult.Status.SUCCEEDED
                    || calls.get() != 3
                    || handle.nodeSnapshots().get("read").attemptsStarted() != 3
                    || handle.plan()
                                    .orElseThrow()
                                    .nodes()
                                    .get("read")
                                    .executionPolicy()
                                    .retry()
                                    .maxAttempts()
                            != 3
                    || !handle.graphReference().orElseThrow().equals(published.reference()))
                throw new IllegalStateException("Node execution policy contract failed");
            return result.result().get("answer", Integer.class).get();
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println(run());
    }
}
