package example;

import merak.MerakEngine;
import merak.api.MerakJob;
import merak.api.MerakStrategyTask;
import merak.api.MerakTaskContext;
import merak.graph.JsonGraphParser;
import merak.graph.TaskRegistry;

/** 普通任务与策略子类混合构图，只使用同一个 MerakEngine。 */
public final class Main {
    private Main() {}

    public static final class DoubleNumber extends MerakStrategyTask {
        @Override
        public boolean preMerakStrategyExecute(MerakTaskContext context) {
            return true;
        }

        @Override
        public void postMerakStrategyExecute(MerakTaskContext context) {}

        @Override
        public void merakStrategyExecute(MerakTaskContext context) {
            context.setResult(
                    "answer", context.input("source").require("number", Integer.class) * 2);
        }
    }

    public static void main(String[] args) throws InterruptedException {
        System.out.println(run());
    }

    public static int run() throws InterruptedException {
        var registry =
                new TaskRegistry()
                        .register("constant", config -> context -> context.setOutput("number", 21))
                        .register("double", config -> new DoubleNumber());
        var graph =
                new JsonGraphParser(registry)
                        .parse(
                                """
                {"nodes":[
                  {"id":"source","tasks":[{"type":"constant"}]},
                  {"id":"answer","dependsOn":["source"],"tasks":[{"type":"double"}]}
                ]}
                """);
        try (MerakEngine engine = MerakEngine.createAndStart()) {
            var result = engine.runJob(MerakJob.of("consumer", graph));
            if (result.isFailed()) throw new IllegalStateException("Graph failed", result.cause());
            return result.result().require("answer", Integer.class);
        }
    }
}
