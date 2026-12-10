package merak.graph;

import merak.MerakConfigurator;
import merak.api.GraphEvolutionException;
import merak.api.GraphEvolutionMode;
import merak.api.Values;
import merak.runtime.ExecutionMode;
import merak.runtime.ExecutionProfile;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.*;

class ExecutionProfileGraphPolicyTest {
    private static final TaskReference UNIT = new TaskReference("unit", "1");

    private static TaskRegistry tasks() {
        return new TaskRegistry()
                .registerVersion(
                        new TaskDescriptor(
                                UNIT,
                                ConfigurationSchema.anyObject(),
                                TaskDescriptor.Effect.PURE,
                                TaskDescriptor.Recovery.REPLAY_SAFE,
                                merak.graph.TaskDescriptor.StopContract.NONE),
                        configuration -> context -> {});
    }

    private static GraphEvolutionPolicy.Builder policy(TaskRegistry tasks) {
        return GraphEvolutionPolicy.builder(tasks, "handlers.1")
                .allowTask(UNIT)
                .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH));
    }

    private static GraphDocument document(String profile) {
        return GraphDocument.of(
                Values.copyOf(
                        Map.of(
                                "schemaVersion",
                                1,
                                "nodes",
                                List.of(
                                        Map.of(
                                                "id",
                                                "work",
                                                "executionPolicy",
                                                Map.of("executionProfile", profile),
                                                "tasks",
                                                List.of(
                                                        Map.of(
                                                                "type", "unit", "version",
                                                                "1")))))));
    }

    @Test
    void plannerCannotSelectAProfileOutsideTheHostPolicyAndWhitelistChangesIdentity() {
        var tasks = tasks();
        var denied = policy(tasks).build();
        var allowed = policy(tasks).allowExecutionProfile("sdk").build();
        var failure =
                assertThrows(
                        GraphEvolutionException.class,
                        () ->
                                denied.compile(
                                        document("sdk"),
                                        GraphEvolutionMode.EXECUTE_SUBGRAPH,
                                        false));
        assertEquals(GraphEvolutionException.Reason.FORBIDDEN_CAPABILITY, failure.reason());
        var compiled = allowed.compile(document("sdk"), GraphEvolutionMode.EXECUTE_SUBGRAPH, false);
        assertEquals(
                "sdk", compiled.graph().nodes().get("work").executionPolicy().executionProfile());
        assertNotEquals(denied.contractHash(), allowed.contractHash());
        assertEquals(
                List.of("sdk"), allowed.capabilities().require("executionProfiles", List.class));
        assertThrows(
                UnsupportedOperationException.class, () -> allowed.executionProfiles().clear());
    }

    @Test
    void registeringAProfileInGraphPolicyDoesNotCreateOrRegisterExecutionResources() {
        var policy = policy(tasks()).allowExecutionProfile("sdk").build();
        var graph =
                ActorAgentGraph.builder()
                        .evolvingNode("planner", List.of(), policy, () -> context -> {})
                        .build();
        var configuration = merak.RuntimeTestConfiguration.builder().build();
        assertThrows(
                IllegalArgumentException.class,
                () -> configuration.validateExecutionProfiles(graph));
        var configured =
                configuration.toBuilder()
                        .executionProfiles(
                                List.of(
                                        new ExecutionProfile(
                                                "sdk", 1, ExecutionMode.PLATFORM, 1, 1)))
                        .build();
        assertDoesNotThrow(() -> configured.validateExecutionProfiles(graph));
    }
}
