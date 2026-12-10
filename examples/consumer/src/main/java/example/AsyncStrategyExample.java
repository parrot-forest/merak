package example;

import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.*;
import merak.core.dag.*;
import merak.core.task.Task;
import merak.api.MerakTaskContext;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import merak.graph.*;
import java.util.List;
import java.util.Map;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;

/** 标准策略节点内部异步和JSON中的策略Task均进入原Pipeline，等待不占唯一worker。 */
public final class AsyncStrategyExample {
    private AsyncStrategyExample() {}

    public static class Begin extends MerakStrategyStartTask {
        public void execute(MerakTaskContext context) {
            context.setOutput("seed", 21);
        }
    }

    public static class Read extends AsyncStrategyTask {
        private final CompletableFuture<TaskOutcome> response;
        private final CountDownLatch entered;
        private final AtomicInteger posts;

        Read(CompletableFuture<TaskOutcome> response, CountDownLatch entered, AtomicInteger posts) {
            this.response = response;
            this.entered = entered;
            this.posts = posts;
        }

        public String operationCategory() {
            return "http";
        }

        public boolean preExecute(MerakTaskContext context) {
            context.setOutputInteger("pre", 1);
            return true;
        }

        public CompletionStage<TaskOutcome> executeAsync(AsyncTaskContext context) {
            if (context.input("node.0").require("seed", Integer.class) != 21
                    || context.output().require("pre", Integer.class) != 1)
                throw new IllegalStateException(
                        "Strategy inputs were not copied into the async snapshot");
            entered.countDown();
            return response;
        }

        public void postExecute(MerakTaskContext context) {
            if (!Thread.currentThread().getName().startsWith("merak-worker-")
                    || context.getResultInteger("answer").get() != 42)
                throw new IllegalStateException(
                        "Strategy post did not resume on the worker with the async result");
            posts.incrementAndGet();
            context.setResultInteger("post", 1);
        }
    }

    public static class Tail extends MerakStrategyTask {
        public boolean preExecute(MerakTaskContext context) {
            return true;
        }

        public void postExecute(MerakTaskContext context) {}

        public void execute(MerakTaskContext context) {
            if (context.result().require("post", Integer.class) != 1)
                throw new IllegalStateException("Tail ran before strategy post");
            context.setOutput("answer", context.result().require("answer", Integer.class));
        }
    }

    public static class End extends MerakStrategyEndTask {
        public void execute(MerakTaskContext context) {
            context.setResult("answer", context.inputIsInteger(7, "answer").get());
        }
    }

    private static SerialPipelineTaskNode<?> node(int index, List<Task> tasks) {
        tasks.forEach(task -> task.setJobName("strategy_consumer"));
        var node = SerialPipelineTaskNode.create("node" + index);
        node.setTaskNode(tasks);
        if (index == 0) node.setStart().getOutEdgeIndexes(new int[] {7});
        else if (index == -1) node.setEnd().setInEdgeIndexes(new int[] {7});
        else
            node.setTaskNodeIndex(7)
                    .setInEdgeIndexes(new int[] {0})
                    .getOutEdgeIndexes(new int[] {-1});
        return node;
    }

    private static StrategyTaskDeclaration declaration(Class<? extends Task> type, String name) {
        return new StrategyTaskDeclaration(
                type, TaskDescriptor.inMemory(name, "1"), Values.empty());
    }

    public static int run(boolean json) throws Exception {
        var response = new CompletableFuture<TaskOutcome>();
        var entered = new CountDownLatch(1);
        var posts = new AtomicInteger();
        var factories = new AtomicInteger();
        ActorAgentGraph graph;
        if (json) {
            var tasks =
                    new TaskRegistry()
                            .registerVersion(
                                    TaskDescriptor.inMemory("begin", "1"), config -> new Begin())
                            .registerVersion(
                                    TaskDescriptor.inMemory("read", "1"),
                                    config -> new Read(response, entered, posts))
                            .registerVersion(
                                    TaskDescriptor.inMemory("tail", "1"), config -> new Tail())
                            .registerVersion(
                                    TaskDescriptor.inMemory("end", "1"), config -> new End());
            graph =
                    new JsonGraphParser(tasks)
                            .parse(
                                    """
                    {"schemaVersion":1,"nodes":[
                      {"id":"node.0","tasks":[{"type":"begin","version":"1"}]},
                      {"id":"node.7","dependsOn":["node.0"],"tasks":[{"type":"read","version":"1"},{"type":"tail","version":"1"}]},
                      {"id":"node.-1","dependsOn":["node.7"],"tasks":[{"type":"end","version":"1"}]}]}
                    """);
        } else {
            var begin = node(0, List.of(new Begin()));
            var middle = node(7, List.of(new Read(response, entered, posts), new Tail()));
            var end = node(-1, List.of(new End()));
            var dag =
                    new Dag()
                            .addDeclaredTaskNode(
                                    begin,
                                    new StrategyNodeDeclaration(
                                            "nodes-1",
                                            List.of(declaration(Begin.class, "begin")),
                                            merak.graph.NodeControls.defaults()),
                                    frozen -> {
                                        factories.incrementAndGet();
                                        return node(0, List.of(new Begin()));
                                    })
                            .addDeclaredTaskNode(
                                    middle,
                                    new StrategyNodeDeclaration(
                                            "nodes-1",
                                            List.of(
                                                    declaration(Read.class, "read"),
                                                    declaration(Tail.class, "tail")),
                                            merak.graph.NodeControls.defaults()),
                                    frozen -> {
                                        factories.incrementAndGet();
                                        return node(
                                                7,
                                                List.of(
                                                        new Read(response, entered, posts),
                                                        new Tail()));
                                    })
                            .addDeclaredTaskNode(
                                    end,
                                    new StrategyNodeDeclaration(
                                            "nodes-1",
                                            List.of(declaration(End.class, "end")),
                                            merak.graph.NodeControls.defaults()),
                                    frozen -> {
                                        factories.incrementAndGet();
                                        return node(-1, List.of(new End()));
                                    });
            graph = StrategyGraphs.compile("strategy_consumer", dag);
        }
        var publication = PublishedGraph.prepare("async_strategy", "1", "handlers-1", graph);
        var registry = new GraphRegistry().publish(publication, "stable");
        if (factories.get() != 0 || graph.plan().taskCount() != 4)
            throw new IllegalStateException("Compilation executed a node factory");
        try (var engine =
                MerakEngine.createAndStart(
                        MerakConfigurator.builder()
                                .workerThreads(1)
                                .maxInFlightAsyncOperations(1)
                                .asyncCategoryLimits(Map.of("http", 1))
                                .build())) {
            var handle =
                    engine.submit(
                            MerakJob.referenced(
                                    "strategy", registry.selectAlias("async_strategy", "stable")));
            if (!entered.await(3, TimeUnit.SECONDS))
                throw new IllegalStateException("Strategy async body did not start");
            var quick =
                    ActorAgentGraph.builder()
                            .node("q", List.of(), () -> context -> context.setResult("quick", 7))
                            .build();
            if (engine.submit(MerakJob.of("quick", quick))
                            .await()
                            .result()
                            .get("quick", Integer.class)
                            .get()
                    != 7)
                throw new IllegalStateException("Async strategy occupied the only worker");
            if (!engine.asyncOperationStatistics().inFlightByCategory().equals(Map.of("http", 1)))
                throw new IllegalStateException("Strategy category was not admitted");
            response.complete(TaskOutcome.result(Values.of("answer", 42)));
            var result = handle.await();
            if (posts.get() != 1
                    || result.result().get("post", Integer.class).get() != 1
                    || (!json && factories.get() != 3)
                    || !handle.graphReference().orElseThrow().equals(publication.reference())
                    || handle.cleanupDiagnostics().recorded() != 0)
                throw new IllegalStateException(
                        "Strategy lifecycle or publication contract failed");
            return result.result().get("answer", Integer.class).get();
        }
    }

    public static void main(String[] args) throws Exception {
        System.out.println(run(false));
        System.out.println(run(true));
    }
}
