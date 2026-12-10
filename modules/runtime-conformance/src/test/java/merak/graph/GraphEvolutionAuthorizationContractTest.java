package merak.graph;

import merak.api.*;
import org.junit.jupiter.api.Test;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

class GraphEvolutionAuthorizationContractTest {
    @Test
    void authorizationIdentityAndLimitsAreFrozenWithoutCallingHostCodeDuringCompilation() {
        var calls = new AtomicInteger();
        var factories = new AtomicInteger();
        var reference = new TaskReference("unit", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> {
                                    factories.incrementAndGet();
                                    return context -> {};
                                });
        var base =
                GraphEvolutionPolicy.builder(tasks, "host.1")
                        .allowTask(reference)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .allowNestedEvolution(true)
                        .build();
        var doc =
                GraphDocument.of(
                        Values.copyOf(
                                Map.of(
                                        "schemaVersion",
                                        1,
                                        "nodes",
                                        List.of(
                                                Map.of(
                                                        "id",
                                                        "n",
                                                        "inheritEvolution",
                                                        true,
                                                        "tasks",
                                                        List.of(
                                                                Map.of(
                                                                        "type",
                                                                        reference.type(),
                                                                        "version",
                                                                        reference.version())))))));
        var auth =
                new GraphEvolutionAuthorization(
                        new TaskReference("host.auth", "1"),
                        Duration.ofSeconds(3),
                        Optional.of(
                                new GraphEvolutionAuthorization.Approval(
                                        Duration.ofSeconds(10), 65536)),
                        request -> {
                            calls.incrementAndGet();
                            return true;
                        });
        var guarded = base.withAuthorization(auth);
        var compiled = guarded.compile(doc, GraphEvolutionMode.EXECUTE_SUBGRAPH, false);
        assertEquals(
                guarded.contractHash(),
                compiled.graph().nodes().get("n").evolutionPolicy().orElseThrow().contractHash());
        assertNotEquals(base.contractHash(), guarded.contractHash());
        assertEquals(guarded.contractHash(), base.withAuthorization(auth).contractHash());
        assertEquals(base.limits(), guarded.limits());
        assertEquals(base.modes(), guarded.modes());
        assertEquals(0, calls.get());
        assertEquals(0, factories.get());
        assertEquals(
                auth.contract().asMap(), guarded.capabilities().get("authorization").orElseThrow());
        assertThrows(
                UnsupportedOperationException.class,
                () -> guarded.capabilities().require("authorization", Map.class).clear());
        for (var changed :
                List.of(
                        new GraphEvolutionAuthorization(
                                new TaskReference("host.auth", "2"),
                                auth.timeout(),
                                auth.approval(),
                                request -> true),
                        new GraphEvolutionAuthorization(
                                auth.reference(),
                                Duration.ofSeconds(4),
                                auth.approval(),
                                request -> true),
                        new GraphEvolutionAuthorization(
                                auth.reference(),
                                auth.timeout(),
                                Optional.empty(),
                                request -> true),
                        new GraphEvolutionAuthorization(
                                auth.reference(),
                                auth.timeout(),
                                Optional.of(
                                        new GraphEvolutionAuthorization.Approval(
                                                Duration.ofSeconds(11), 65536)),
                                request -> true)))
            assertNotEquals(guarded.contractHash(), base.withAuthorization(changed).contractHash());
        assertFalse(guarded.capabilities().toString().contains("authorizer"));
    }

    @Test
    void zeroOrUnboundedApprovalAndAuthorizationLimitsAreRejected() {
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new GraphEvolutionAuthorization(
                                new TaskReference("auth", "1"),
                                Duration.ZERO,
                                Optional.empty(),
                                request -> true));
        assertThrows(
                IllegalArgumentException.class,
                () -> new GraphEvolutionAuthorization.Approval(Duration.ZERO, 65536));
        assertThrows(
                IllegalArgumentException.class,
                () -> new GraphEvolutionAuthorization.Approval(Duration.ofSeconds(1), 1_048_577));
        assertThrows(
                IllegalArgumentException.class,
                () -> new GraphEvolutionAuthorization.Approval(Duration.ofSeconds(1), 1023));
    }
}
