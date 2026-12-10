package merak.internal;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class TopologyPublicationAtomicityTest {
    private static final int REVISIONS = 24, TARGETS = 8;

    private static java.util.function.Supplier<Task> factory() {
        return () -> {
            throw new AssertionError("Queries and coordinator must not invoke business factories");
        };
    }

    private static void validate(ScopeTopologySnapshot snapshot) {
        long revision = snapshot.revision();
        var active = snapshot.active();
        assertEquals(active.keySet(), snapshot.plan().nodes().keySet());
        assertEquals(REVISIONS + TARGETS, active.size());
        assertEquals(revision * TARGETS, snapshot.retired().size());
        var instances = new HashSet<UUID>();
        var declarations = new HashSet<Long>();
        for (var entry : active.entrySet()) {
            String id = entry.getKey();
            var node = entry.getValue();
            assertTrue(instances.add(node.instanceId()));
            assertTrue(declarations.add(node.declarationIndex()));
            if (id.startsWith("future")) {
                int ordinal = Integer.parseInt(id.substring("future".length()));
                assertEquals(revision, node.node().identity().generation());
                assertEquals(REVISIONS + ordinal + revision * TARGETS, node.declarationIndex());
                assertEquals(
                        revision == REVISIONS ? NodeState.READY : NodeState.PENDING,
                        node.node().state());
                assertEquals(
                        List.of("p" + (REVISIONS - 1)),
                        snapshot.plan().nodes().get(id).dependencies());
                assertEquals(0, node.node().attemptsStarted());
            } else assertEquals(0, node.node().identity().generation());
        }
        for (var node : snapshot.retired().values()) {
            assertTrue(instances.add(node.instanceId()));
            assertTrue(declarations.add(node.declarationIndex()));
            assertTrue(node.node().identity().generation() < revision);
            assertEquals(NodeState.PENDING, node.node().state());
            assertEquals(0, node.node().attemptsStarted());
        }
        assertEquals((long) active.size() + snapshot.retired().size(), instances.size());
        assertEquals(
                java.util.stream.LongStream.range(0, declarations.size())
                        .boxed()
                        .collect(java.util.stream.Collectors.toSet()),
                declarations);
        for (long previous = 0; previous < revision; previous++) {
            long generation = previous;
            assertEquals(
                    TARGETS,
                    snapshot.retired().values().stream()
                            .filter(node -> node.node().identity().generation() == generation)
                            .count());
            assertEquals(NodeState.SUCCEEDED, active.get("p" + previous).node().state());
        }
    }

    @Test
    void concurrentReadersSeeOneCompleteRevisionIncludingSourceStateReadyAndRetiredIdentities()
            throws Exception {
        var builder = ActorAgentGraph.builder();
        for (int n = 0; n < REVISIONS; n++)
            builder.node("p" + n, n == 0 ? List.of() : List.of("p" + (n - 1)), factory());
        for (int n = 0; n < TARGETS; n++)
            builder.node("future" + n, List.of("p" + (REVISIONS - 1)), factory());
        var graph = builder.build();
        var coordinator = new ExecutionCoordinator(graph);
        var index = coordinator.index();
        var original = index.topologySnapshot();
        var running = new AtomicBoolean(true);
        var seen = new AtomicLongArray(2);
        var readers = Executors.newFixedThreadPool(2);
        var tasks = new ArrayList<Future<?>>();
        try {
            for (int reader = 0; reader < 2; reader++) {
                int ordinal = reader;
                seen.set(reader, -1);
                tasks.add(
                        readers.submit(
                                () -> {
                                    while (running.get()) {
                                        var snapshot =
                                                ordinal == 0
                                                        ? index.topologySnapshot()
                                                        : index.topologySnapshots().get("/");
                                        validate(snapshot);
                                        seen.set(ordinal, snapshot.revision());
                                        Thread.yield();
                                    }
                                }));
            }
            for (int revision = 0; revision <= REVISIONS; revision++) {
                long expected = revision;
                assertTimeoutPreemptively(
                        Duration.ofSeconds(5),
                        () -> {
                            while (seen.get(0) != expected || seen.get(1) != expected) {
                                for (var task : tasks) if (task.isDone()) task.get();
                                Thread.sleep(1);
                            }
                        });
                if (revision == REVISIONS) break;
                var source = coordinator.takeReady(1, 1).get(0);
                assertEquals("p" + revision, source.node().id());
                assertTrue(coordinator.started(source.attempt()));
                var definitions = new ArrayList<>(coordinator.graph().nodes().values());
                var replacements = new LinkedHashSet<String>();
                for (int target = 0; target < TARGETS; target++) {
                    String id = "future" + target;
                    replacements.add(id);
                    definitions.removeIf(node -> node.id().equals(id));
                    definitions.add(
                            new ActorAgentGraph.Node(
                                    id,
                                    Set.of("p" + (REVISIONS - 1)),
                                    List.of(factory()),
                                    merak.graph.NodeBindings.none(),
                                    merak.graph.NodeExecutionPolicy.defaults(),
                                    merak.graph.NodeControls.defaults(),
                                    java.util.Map.of(),
                                    java.util.Map.of(),
                                    java.util.Optional.empty()));
                }
                var candidate = coordinator.graph().withNodes(definitions);
                var change =
                        coordinator.preparePatch(
                                candidate, revision, source.attempt(), replacements);
                assertTrue(
                        coordinator
                                .completePatch(
                                        UUID.randomUUID(),
                                        source.attempt(),
                                        change,
                                        Values.empty(),
                                        Values.empty())
                                .accepted());
            }
            validate(original);
            assertEquals(0, original.revision());
            assertEquals(graph.plan(), original.plan());
            assertEquals(REVISIONS + TARGETS, graph.nodes().size());
        } finally {
            running.set(false);
            readers.shutdown();
            assertTrue(readers.awaitTermination(5, TimeUnit.SECONDS));
        }
        for (var task : tasks) task.get();
        var ready = coordinator.takeReady(TARGETS, TARGETS);
        assertEquals(TARGETS, ready.size());
        for (var node : ready) {
            assertEquals(REVISIONS, node.attempt().node().generation());
            assertTrue(
                    coordinator
                            .complete(
                                    UUID.randomUUID(),
                                    node.attempt(),
                                    Values.empty(),
                                    Values.empty(),
                                    null)
                            .accepted());
        }
        assertTrue(coordinator.isFinished());
    }
}
