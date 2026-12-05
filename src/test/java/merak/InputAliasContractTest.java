package merak;

import merak.api.*;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class InputAliasContractTest {
    @Test
    void namedPredecessorsCannotOverwriteExplicitIntegerAliases() throws Exception {
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "node.1",
                                List.of(),
                                () -> context -> context.setOutputInteger("n", 7))
                        .node(
                                "source",
                                List.of(),
                                () -> context -> context.setOutputInteger("n", 99))
                        .node(
                                "sink",
                                List.of("node.1", "source"),
                                () ->
                                        context -> {
                                            assertEquals(2, context.inputCount());
                                            assertEquals(7, context.inputIsInteger(1, "n").get());
                                            assertTrue(context.inputIsInteger(0, "n").isFailure());
                                            assertThrows(
                                                    UnsupportedOperationException.class,
                                                    context::getTaskIndex);
                                            assertEquals(
                                                    99,
                                                    context.input("source")
                                                            .require("n", Integer.class));
                                            context.setResult("ok", true);
                                        })
                        .build();
        try (var engine = MerakEngine.createAndStart()) {
            var result = engine.runJob(MerakJob.of("aliases", graph));
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertTrue(result.getBoolean("ok").get());
        }
    }

    @Test
    void namedStrategyInputsKeepTheirExplicitAliasAndTotalCount() throws Exception {
        var graph =
                ActorAgentGraph.builder()
                        .node(
                                "node.1",
                                List.of(),
                                () -> context -> context.setOutputInteger("n", 7))
                        .node(
                                "source",
                                List.of(),
                                () -> context -> context.setOutputInteger("n", 99))
                        .node(
                                "sink",
                                List.of("node.1", "source"),
                                () ->
                                        new MerakStrategyTask() {
                                            @Override
                                            public boolean preMerakStrategyExecute(
                                                    MerakTaskContext context) {
                                                return true;
                                            }

                                            @Override
                                            public void postMerakStrategyExecute(
                                                    MerakTaskContext context) {}

                                            @Override
                                            public void merakStrategyExecute(
                                                    MerakTaskContext context) {
                                                assertEquals(2, context.inputCount());
                                                assertEquals(
                                                        7, context.inputIsInteger(1, "n").get());
                                                assertTrue(
                                                        context.inputIsInteger(0, "n").isFailure());
                                                assertEquals(
                                                        99,
                                                        context.input("source")
                                                                .require("n", Integer.class));
                                                assertThrows(
                                                        UnsupportedOperationException.class,
                                                        context::getTaskIndex);
                                            }
                                        })
                        .build();
        try (var engine = MerakEngine.createAndStart()) {
            var result = engine.runJob(MerakJob.of("strategy_aliases", graph));
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
        }
    }

    @Test
    void ambiguousExplicitAliasesFailDuringGraphCompilationBeforeBusinessSideEffects() {
        AtomicInteger effects = new AtomicInteger();
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ActorAgentGraph.builder()
                                .node("1", List.of(), () -> context -> effects.incrementAndGet())
                                .node(
                                        "node.1",
                                        List.of(),
                                        () -> context -> effects.incrementAndGet())
                                .node(
                                        "sink",
                                        List.of("1", "node.1"),
                                        () -> context -> effects.incrementAndGet())
                                .build());
        assertEquals(0, effects.get());
    }
}
