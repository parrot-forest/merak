package example;

import merak.ExtensionRegistry;
import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.MerakJobDSL;
import merak.core.dag.Dag;
import merak.core.dag.StaticDAGScheduler;
import merak.core.dsl.DSLParser;
import merak.core.task.tasknode.SerialPipelineTaskNode;
import java.util.concurrent.atomic.AtomicInteger;

/** 实例注册表与每次编译工厂，从公开JAR创建策略图。 */
public final class InstanceExtensionsExample {
    private InstanceExtensionsExample() {}

    public static int run() throws InterruptedException {
        var parserCount = new AtomicInteger();
        var schedulerCount = new AtomicInteger();
        var registry =
                new ExtensionRegistry()
                        .registerTask("begin", StrategyDagExample.Begin.class)
                        .registerTask("finish", StrategyDagExample.End.class)
                        .registerParserFactory(
                                "local",
                                () -> {
                                    parserCount.incrementAndGet();
                                    return new DSLParser() {
                                        public Dag parse(
                                                MerakJobDSL ignored, ExtensionRegistry extensions) {
                                            var start = SerialPipelineTaskNode.create("begin");
                                            start.addTask(
                                                            extensions
                                                                    .newTask("begin", "local")
                                                                    .get())
                                                    .get();
                                            start.setStart().getOutEdgeIndexes(new int[] {-1});
                                            var end = SerialPipelineTaskNode.create("finish");
                                            end.addTask(extensions.newTask("finish", "local").get())
                                                    .get();
                                            end.setEnd().setInEdgeIndexes(new int[] {0});
                                            return new Dag().addTaskNode(start).addTaskNode(end);
                                        }
                                    };
                                })
                        .registerSchedulerFactory(
                                "local",
                                () -> {
                                    schedulerCount.incrementAndGet();
                                    return new StaticDAGScheduler();
                                });
        var configuration =
                MerakConfigurator.builder()
                        .defaultDslParserType("local")
                        .defaultDagSchedulerType("local")
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        configuration.toBuilder().extensions(registry).build())) {
            if (parserCount.get() != 0 || schedulerCount.get() != 0)
                throw new IllegalStateException("Factories must be lazy");
            var job = engine.newJob();
            job.setJobName("instance_extensions");
            job.setJobDSL(new MerakJobDSL(new Dag()));
            var result = engine.submit(job).await();
            if (!result.isSucceed())
                throw new IllegalStateException("Instance graph failed", result.cause());
            if (parserCount.get() != 1
                    || schedulerCount.get() != 1
                    || !engine.extensions().taskTypes().containsKey("finish"))
                throw new IllegalStateException(
                        "Wrong extension snapshot or factory invocation count");
            return result.result().get("answer", Integer.class).get();
        }
    }
}
