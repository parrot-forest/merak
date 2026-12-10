package merak.graph;

import merak.api.Values;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.util.List;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class GraphRegistryTest {
    private static PublishedGraph prepare(String version) {
        var task =
                new TaskRegistry()
                        .registerVersion(
                                TaskDescriptor.inMemory("value", "1"),
                                config -> {
                                    throw new AssertionError("factory called");
                                });
        return PublishedGraph.prepare(
                "g",
                version,
                "handlers",
                ActorAgentGraph.builder()
                        .node(
                                "value",
                                List.of(),
                                task.bind(
                                        new merak.graph.TaskReference("value", "1"),
                                        Values.of("version", version)))
                        .build());
    }

    @Test
    void publicationAliasRollbackAndSnapshotsRetainAllHistoricalExactVersions() {
        var registry = new GraphRegistry();
        var first = prepare("1");
        var second = prepare("2");
        registry.publish(first, "stable");
        var snapshot = registry.snapshot();
        registry.publish(second, "stable");
        assertSame(second, registry.resolveAlias("g", "stable"));
        assertSame(first, snapshot.resolveAlias("g", "stable"));
        registry.activate("stable", first.reference());
        assertSame(first, registry.resolveAlias("g", "stable"));
        assertSame(second, registry.resolve(second.reference()));
        assertSame(first, registry.resolveVersion("g", "1"));
        assertEquals(2, registry.versions().size());
        assertEquals(1, snapshot.versions().size());
        assertThrows(UnsupportedOperationException.class, () -> registry.versions().clear());
        assertThrows(UnsupportedOperationException.class, () -> registry.aliases("g").clear());
        assertThrows(UnsupportedOperationException.class, () -> snapshot.publish(second));
        assertThrows(
                UnsupportedOperationException.class,
                () -> snapshot.activate("stable", first.reference()));
        assertThrows(
                UnsupportedOperationException.class,
                () -> snapshot.compareAndSetAlias("stable", first.reference(), first.reference()));
        assertSame(first, registry.select(first.reference()).resolve());
        assertSame(first, registry.selectVersion("g", "1").resolve());
        assertSame(first, registry.selectAlias("g", "stable").resolve());
    }

    @Test
    void completeReferenceIsCheckedAndUnknownTargetsNeverChangeAliases() {
        var registry = new GraphRegistry();
        var publication = prepare("1");
        var ref = publication.reference();
        registry.publish(publication, "stable");
        for (var fake :
                List.of(
                        new GraphReference(
                                "other",
                                ref.graphVersion(),
                                1,
                                ref.definitionHash(),
                                ref.handlerVersion()),
                        new GraphReference(
                                "g", "missing", 1, ref.definitionHash(), ref.handlerVersion()),
                        new GraphReference("g", "1", 2, ref.definitionHash(), ref.handlerVersion()),
                        new GraphReference("g", "1", 1, "0".repeat(64), ref.handlerVersion()),
                        new GraphReference("g", "1", 1, ref.definitionHash(), "different"))) {
            assertThrows(IllegalArgumentException.class, () -> registry.resolve(fake));
            assertThrows(IllegalArgumentException.class, () -> registry.activate("stable", fake));
        }
        assertSame(publication, registry.resolveAlias("g", "stable"));
        assertThrows(IllegalArgumentException.class, () -> registry.resolveAlias("g", "missing"));
        assertThrows(IllegalArgumentException.class, () -> registry.resolveVersion("g", "missing"));
        assertThrows(IllegalArgumentException.class, () -> registry.publish(publication, "stable"));
    }

    @Test
    void boundsAndFailedValidationLeaveVersionAndAliasPublicationAtomic() {
        var first = prepare("1");
        var second = prepare("2");
        var registry = new GraphRegistry(2, 1).publish(first, "stable");
        assertThrows(IllegalStateException.class, () -> registry.publish(second, "new_alias"));
        assertEquals(1, registry.versions().size());
        assertSame(first, registry.resolveAlias("g", "stable"));
        registry.publish(second, "stable");
        assertSame(second, registry.resolveAlias("g", "stable"));
        assertThrows(IllegalStateException.class, () -> registry.publish(prepare("3"), "stable"));
        var raw = ActorAgentGraph.builder().node("raw", List.of(), () -> context -> {}).build();
        assertThrows(
                IllegalArgumentException.class,
                () -> registry.publish("g", "3", "h", raw, "stable"));
        assertSame(second, registry.resolveAlias("g", "stable"));
        var noAlias = new GraphRegistry(1, 0).publish(first);
        assertSame(first, noAlias.resolve(first.reference()));
        assertThrows(
                IllegalStateException.class, () -> noAlias.activate("stable", first.reference()));
        assertThrows(IllegalArgumentException.class, () -> new GraphRegistry(0, 0));
        assertThrows(IllegalArgumentException.class, () -> new GraphRegistry(1, -1));
    }

    @Test
    void duplicateConcurrentPublishHasOneWinnerAndCompareAndSetAliasCannotLoseAnUpdate()
            throws Exception {
        var registry = new GraphRegistry();
        var first = prepare("1");
        var second = prepare("2");
        var third = prepare("3");
        var pool = Executors.newFixedThreadPool(8);
        var successes = new AtomicInteger();
        try {
            var work = new java.util.ArrayList<Callable<Void>>();
            for (int i = 0; i < 40; i++)
                work.add(
                        () -> {
                            try {
                                registry.publish(first, "stable");
                                successes.incrementAndGet();
                            } catch (IllegalArgumentException duplicate) {
                            }
                            return null;
                        });
            for (var done : pool.invokeAll(work)) done.get();
            assertEquals(1, successes.get());
            registry.publish(second).publish(third);
            var gate = new CountDownLatch(1);
            var changes = new AtomicInteger();
            var a =
                    pool.submit(
                            () -> {
                                gate.await();
                                if (registry.compareAndSetAlias(
                                        "stable", first.reference(), second.reference()))
                                    changes.incrementAndGet();
                                return null;
                            });
            var b =
                    pool.submit(
                            () -> {
                                gate.await();
                                if (registry.compareAndSetAlias(
                                        "stable", first.reference(), third.reference()))
                                    changes.incrementAndGet();
                                return null;
                            });
            gate.countDown();
            a.get();
            b.get();
            assertEquals(1, changes.get());
            assertNotEquals(first.reference(), registry.resolveAlias("g", "stable").reference());
            assertTrue(registry.compareAndSetAlias("new", null, first.reference()));
            assertFalse(registry.compareAndSetAlias("new", null, second.reference()));
        } finally {
            pool.shutdownNow();
            assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void maintenanceCopyKeepsExactRequiredVersionsAndAliasesWithoutMutatingOldSnapshots() {
        var first = prepare("1");
        var second = prepare("2");
        var third = prepare("3");
        var registry =
                new GraphRegistry(3, 1).publish(first).publish(second).publish(third, "stable");
        var snapshot = registry.snapshot();
        var retained = registry.copyRetaining(List.of(second.reference()));
        assertEquals(List.of(second.reference(), third.reference()), retained.versions());
        assertSame(third, retained.resolveAlias("g", "stable"));
        assertSame(second, retained.resolve(second.reference()));
        assertThrows(IllegalArgumentException.class, () -> retained.resolve(first.reference()));
        assertSame(first, snapshot.resolve(first.reference()));
        assertEquals(3, registry.versions().size());
        retained.publish(prepare("4"));
        assertEquals(3, retained.versions().size());
        assertEquals(3, snapshot.versions().size());
        assertEquals(List.of(third.reference()), snapshot.copyRetaining(List.of()).versions());
        var fake =
                new GraphReference(
                        "g", "2", 1, "0".repeat(64), second.reference().handlerVersion());
        assertThrows(IllegalArgumentException.class, () -> registry.copyRetaining(List.of(fake)));
        assertThrows(
                IllegalArgumentException.class,
                () -> registry.copyRetaining(List.of(prepare("5").reference())));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        registry.copyRetaining(
                                List.of(
                                        first.reference(),
                                        first.reference(),
                                        first.reference(),
                                        first.reference())));
    }
}
