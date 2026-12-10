package merak.agent;

import merak.api.*;
import merak.graph.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
public class AgentContractDeterminismTest {
    private static AgentDefinition definition() {
        return definition("plain");
    }

    private static AgentDefinition definition(String mode) {
        var reference = new TaskReference("stable.leaf", "1");
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                new TaskDescriptor(
                                        reference,
                                        ConfigurationSchema.anyObject(),
                                        TaskDescriptor.Effect.PURE,
                                        TaskDescriptor.Recovery.REPLAY_SAFE,
                                        merak.graph.TaskDescriptor.StopContract.NONE),
                                ignored -> context -> {});
        var evolution =
                GraphEvolutionPolicy.builder(tasks, "handlers.1")
                        .allowTask(reference)
                        .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                        .build();
        ReconcilingModelClient model =
                new ReconcilingModelClient() {
                    @Override
                    public TaskReference recoveryReference() {
                        return new TaskReference("stable.query", "1");
                    }

                    @Override
                    public CompletionStage<ModelResponse> complete(
                            ModelRequest request, AgentCallContext context) {
                        throw new AssertionError("Contract created an SDK call");
                    }

                    @Override
                    public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                            ModelRequest request, AgentCallContext context) {
                        throw new AssertionError("Contract queried an SDK");
                    }
                };
        var tools = new ToolRegistry();
        var allowed = new HashSet<TaskReference>();
        var policy = AgentGraphPolicy.of(evolution);
        if (mode.equals("tools") || mode.equals("both")) {
            var tool = new TaskReference("stable.tool", "1");
            allowed.add(tool);
            tools.register(
                    new ToolDescriptor(
                            tool,
                            ConfigurationSchema.anyObject(),
                            ConfigurationSchema.anyObject(),
                            TaskDescriptor.Effect.WRITE,
                            TaskDescriptor.Recovery.RECONCILE,
                            java.time.Duration.ofSeconds(10),
                            "write",
                            1,
                            3,
                            Set.of("z.scope", "a.scope"),
                            true,
                            merak.agent.CancellationCapability.REQUEST_ONLY),
                    new ReconcilingToolClient() {
                        @Override
                        public TaskReference recoveryReference() {
                            return new TaskReference("stable.tool.query", "1");
                        }

                        @Override
                        public CompletionStage<Values> invoke(
                                ToolCall call, AgentCallContext context) {
                            throw new AssertionError("Contract invoked a tool");
                        }

                        @Override
                        public CompletionStage<AgentOperationResolution<Values>> reconcile(
                                ToolCall call, AgentCallContext context) {
                            throw new AssertionError("Contract queried a tool");
                        }
                    });
            var capable =
                    GraphEvolutionPolicy.builder(tasks, "handlers.1")
                            .allowTask(reference)
                            .modes(Set.of(GraphEvolutionMode.EXECUTE_SUBGRAPH))
                            .effects(
                                    Set.of(
                                            TaskDescriptor.Effect.PURE,
                                            TaskDescriptor.Effect.READ_ONLY,
                                            TaskDescriptor.Effect.WRITE))
                            .build();
            policy =
                    AgentGraphPolicy.of(
                            capable, Map.of(new TaskReference("stable.adapter", "1"), tool));
        }
        if (mode.equals("approval") || mode.equals("both"))
            policy =
                    policy.withAuthorization(
                            new AgentGraphAuthorizationPolicy(
                                    new TaskReference("stable.plan.permission", "1"),
                                    Set.of("z.scope", "a.scope"),
                                    true,
                                    request -> true));
        return new AgentDefinition(
                        new TaskReference("stable.model", "1"),
                        model,
                        Values.empty(),
                        "rules",
                        tools,
                        allowed,
                        Set.of("z.scope", "a.scope", "m.scope"),
                        ConfigurationSchema.anyObject(),
                        AgentLimits.defaults(),
                        merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                        java.util.Optional.empty())
                .withGraphPolicy(policy);
    }

    @Test
    void modelBindingUsesCanonicalGraphContractAndScopeOrder() throws Exception {
        var controller = new AgentController(definition());
        var method = AgentController.class.getDeclaredMethod("modelContract");
        method.setAccessible(true);
        var contract = (Values) method.invoke(controller);
        assertEquals(
                List.of("a.scope", "m.scope", "z.scope"),
                contract.require("grantedScopes", List.class));
        var graph = (Map<?, ?>) contract.get("graphPlans").orElseThrow();
        assertEquals(
                List.of("maxFeedbackBytes", "maxPlanRepairs", "policyHash"),
                List.copyOf(graph.keySet()));
    }

    @Test
    void sixIndependentJvmsPublishTheSameExactAgentGraphReference() throws Exception {
        independentJvms("plain");
    }

    @ParameterizedTest
    @ValueSource(strings = {"tools", "approval", "both"})
    void toolAndApprovalModelBindingFieldsHaveCanonicalOrderWithoutInvokingTheSdk(String mode)
            throws Exception {
        var controller = new AgentController(definition(mode));
        var method = AgentController.class.getDeclaredMethod("modelContract");
        method.setAccessible(true);
        var graph =
                (Map<?, ?>) ((Values) method.invoke(controller)).get("graphPlans").orElseThrow();
        if (graph.containsKey("authorization"))
            assertEquals(
                    List.of("requiredScopes", "requiresApproval", "type", "version"),
                    List.copyOf(((Map<?, ?>) graph.get("authorization")).keySet()));
        if (graph.containsKey("toolAdapters"))
            for (var row : (List<?>) graph.get("toolAdapters"))
                assertEquals(
                        List.of("adapterVersion", "toolType", "toolVersion", "type", "version"),
                        List.copyOf(((Map<?, ?>) row).keySet()));
    }

    @ParameterizedTest
    @ValueSource(strings = {"tools", "approval", "both"})
    void sixIndependentJvmsKeepToolAdaptersAndPlanApprovalInTheSameExactDefinition(String mode)
            throws Exception {
        independentJvms(mode);
    }

    @Test
    void evolutionApprovalContractKeepsItsExactFieldOrder() {
        var authorization =
                new GraphEvolutionAuthorization(
                        new TaskReference("stable.permission", "1"),
                        java.time.Duration.ofSeconds(1),
                        Optional.of(
                                new GraphEvolutionAuthorization.Approval(
                                        java.time.Duration.ofSeconds(2), 4096)),
                        request -> true);
        var approval = (Map<?, ?>) authorization.contract().get("approval").orElseThrow();
        assertEquals(List.of("timeoutNanos", "maxEventBytes"), List.copyOf(approval.keySet()));
    }

    private void independentJvms(String mode) throws Exception {
        var expected = AgentJobs.graph(definition(mode)).plan().definitionHash("handlers.1");
        for (int i = 0; i < 6; i++) {
            var process =
                    new ProcessBuilder(
                                    Path.of(System.getProperty("java.home"), "bin", "java")
                                            .toString(),
                                    "-cp",
                                    System.getProperty("java.class.path"),
                                    getClass().getName(),
                                    mode)
                            .redirectError(ProcessBuilder.Redirect.INHERIT)
                            .start();
            try {
                assertTrue(process.waitFor(5, TimeUnit.SECONDS));
                assertEquals(0, process.exitValue());
                var actual =
                        new String(
                                        process.getInputStream().readAllBytes(),
                                        java.nio.charset.StandardCharsets.UTF_8)
                                .strip();
                assertEquals(
                        expected,
                        actual.lines().findFirst().orElseThrow(),
                        () -> "Parent:\n" + diagnostic(mode) + "\nChild:\n" + actual);
            } finally {
                if (process.isAlive()) {
                    process.destroyForcibly();
                    assertTrue(process.waitFor(5, TimeUnit.SECONDS));
                }
            }
        }
    }

    private static String diagnostic(String mode) {
        try {
            var controller = new AgentController(definition(mode));
            var method = AgentController.class.getDeclaredMethod("modelContract");
            method.setAccessible(true);
            var json = new com.fasterxml.jackson.databind.ObjectMapper();
            return json.writeValueAsString(((Values) method.invoke(controller)).asMap())
                    + "\n"
                    + json.writeValueAsString(AgentJobs.graph(definition(mode)).plan().nodes());
        } catch (Exception failure) {
            throw new AssertionError(failure);
        }
    }

    public static void main(String[] args) {
        var mode = args.length == 0 ? "plain" : args[0];
        System.out.println(AgentJobs.graph(definition(mode)).plan().definitionHash("handlers.1"));
        System.out.println(diagnostic(mode));
    }
}
