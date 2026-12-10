package merak;

import merak.api.*;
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
    void factoryRejectsNullAndExposesOnlyReadyEngines() {
        assertEquals(0, MerakEngine.class.getConstructors().length);
        assertThrows(NullPointerException.class, () -> MerakEngine.createAndStart(null));
        var configuration = MerakConfigurator.defaultConf();
        try (var engine = MerakEngine.createAndStart(configuration)) {
            assertSame(configuration, engine.configuration());
            assertSame(configuration.extensions(), engine.extensions());
            assertFalse(engine.isClosed());
            assertEquals(0, engine.activeJobCount());
        }
    }

    @Test
    void invalidDefaultParserAndSchedulerNamesFailAtStart() {
        for (String value : new String[] {null, "", " ", "not_registered_default"}) {
            var parser =
                    MerakConfigurator.defaultConf().toBuilder().defaultDslParserType(value).build();
            assertThrows(
                    IllegalArgumentException.class,
                    () -> {
                        try (var engine = MerakEngine.createAndStart(parser)) {}
                    });
            var scheduler =
                    MerakConfigurator.defaultConf().toBuilder()
                            .defaultDagSchedulerType(value)
                            .build();
            assertThrows(
                    IllegalArgumentException.class,
                    () -> {
                        try (var engine = MerakEngine.createAndStart(scheduler)) {}
                    });
        }
    }

    @Test
    void durationOverflowIsRejectedInsteadOfSaturating() throws Exception {
        var config =
                MerakConfigurator.defaultConf().toBuilder()
                        .defaultTaskTimeout(Long.MAX_VALUE)
                        .defaultTaskTimeoutUnit(TimeUnit.DAYS)
                        .build();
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
                            engine.submit(
                                            MerakJob.of("override", graph)
                                                    .withTimeout(
                                                            java.time.Duration.ofNanos(
                                                                    merak.internal.Durations
                                                                            .checkedNanos(
                                                                                    Long.MAX_VALUE,
                                                                                    TimeUnit
                                                                                            .DAYS))))
                                    .await());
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
                    engine.submit(
                                    MerakJob.of("large_timeout", graph)
                                            .withTimeout(Duration.ofNanos(Long.MAX_VALUE)))
                            .await();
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
            assertThrows(
                    NullPointerException.class,
                    () ->
                            engine.submit(
                                    job, merak.api.RunOptions.builder().observer(null).build()));
            assertEquals(0, engine.activeJobCount());
            assertEquals(0, effects.get());
            assertThrows(NullPointerException.class, () -> engine.submit(job, null));
            assertEquals(0, engine.activeJobCount());
            assertEquals(0, effects.get());
        }
    }

    @Test
    void transientRunningMarkerDoesNotParticipateInDefinitionEquality() {
        var job = new MerakJob();
        var definitions = java.util.Set.of(job);
        int hash = job.hashCode();
        assertTrue(job.tryBeginRun());
        assertTrue(definitions.contains(job));
        assertEquals(hash, job.hashCode());
        job.endRun();
        assertTrue(definitions.contains(job));
        assertEquals(hash, job.hashCode());
    }
}
