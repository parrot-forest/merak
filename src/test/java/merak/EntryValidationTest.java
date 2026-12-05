package merak;

import merak.api.*;
import merak.core.engine.MerakBaseJob;
import merak.graph.ActorAgentGraph;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class EntryValidationTest {
    @Test
    void unstartedConfigurationQueryHasAnExplicitLifecycleError() {
        try (var engine = new MerakEngine()) {
            assertThrows(IllegalStateException.class, engine::configuration);
        }
    }

    @Test
    void invalidDefaultParserAndSchedulerNamesFailAtStart() {
        for (String value : new String[] {null, "", " ", "not_registered_default"}) {
            var parser = MerakConfigurator.defaultConf();
            parser.setDefaultDslParserType(value);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> {
                        try (var engine = MerakEngine.createAndStart(parser)) {}
                    });
            var scheduler = MerakConfigurator.defaultConf();
            scheduler.setDefaultDagSchedulerType(value);
            assertThrows(
                    IllegalArgumentException.class,
                    () -> {
                        try (var engine = MerakEngine.createAndStart(scheduler)) {}
                    });
        }
    }

    @Test
    void durationOverflowIsRejectedInsteadOfSaturating() throws Exception {
        var config = MerakConfigurator.defaultConf();
        config.setDefaultTaskTimeout(Long.MAX_VALUE);
        config.setDefaultTaskTimeoutUnit(TimeUnit.DAYS);
        assertThrows(
                IllegalArgumentException.class,
                () -> {
                    try (var engine = MerakEngine.createAndStart(config)) {}
                });
        var graph = ActorAgentGraph.builder().node("noop", List.of(), () -> context -> {}).build();
        var job = MerakJob.of("overflow", graph);
        assertThrows(
                IllegalArgumentException.class,
                () -> job.withTimeout(Duration.ofSeconds(Long.MAX_VALUE)));
        job.setTimeout(Long.MAX_VALUE);
        job.setTimeoutUnit(TimeUnit.DAYS);
        assertThrows(IllegalArgumentException.class, job::timeout);
        try (var engine = MerakEngine.createAndStart()) {
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            engine.runJob(
                                    MerakJob.of("override", graph), Long.MAX_VALUE, TimeUnit.DAYS));
            assertEquals(0, engine.activeJobCount());
        }
    }

    @Test
    void representableLargeTimeoutDoesNotOverflowActorScheduler() throws Exception {
        var graph =
                ActorAgentGraph.builder()
                        .node("value", List.of(), () -> context -> context.setResult("ok", true))
                        .build();
        try (var engine = MerakEngine.createAndStart()) {
            var result =
                    engine.runJob(
                            MerakJob.of("large_timeout", graph)
                                    .withTimeout(Duration.ofNanos(Long.MAX_VALUE)));
            assertTrue(result.isSucceed(), () -> String.valueOf(result.cause()));
            assertEquals(
                    Duration.ofNanos(Long.MAX_VALUE), result.configuredTimeout().orElseThrow());
        }
    }

    @Test
    void invalidCallbacksAreRejectedBeforeAJobStarts() {
        AtomicInteger effects = new AtomicInteger();
        var graph =
                ActorAgentGraph.builder()
                        .node("effect", List.of(), () -> context -> effects.incrementAndGet())
                        .build();
        try (var engine = MerakEngine.createAndStart()) {
            var job = MerakJob.of("callback", graph);
            assertThrows(NullPointerException.class, () -> engine.runJobWithCallBack(job, null));
            assertEquals(0, engine.activeJobCount());
            assertEquals(0, effects.get());
            assertThrows(
                    NullPointerException.class,
                    () -> engine.runJobWithCallBack(job, (result, failure) -> {}, null));
            assertEquals(0, engine.activeJobCount());
            assertEquals(0, effects.get());
        }
    }

    @Test
    void transientRunningMarkerDoesNotParticipateInDefinitionEquality() {
        var first = new MerakBaseJob();
        var second = new MerakBaseJob();
        assertEquals(first, second);
        int hash = first.hashCode();
        assertTrue(first.tryBeginRun());
        assertEquals(first, second);
        assertEquals(hash, first.hashCode());
        first.endRun();
        assertEquals(first, second);
    }
}
