package merak.agent;

import merak.api.Values;
import merak.graph.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;

/** 独立JVM探针：Set/Map.of遍历随机性不能改变框架生成的合同身份。 */
public final class AgentPlanProbe {
    private AgentPlanProbe() {}

    public static void main(String[] args) throws Exception {
        var first = new TaskReference("a.lookup", "1");
        var second = new TaskReference("z.lookup", "1");
        var registry = new ToolRegistry();
        for (var reference : List.of(first, second))
            registry.register(
                    new ToolDescriptor(
                            reference,
                            ConfigurationSchema.anyObject(),
                            ConfigurationSchema.anyObject(),
                            TaskDescriptor.Effect.READ_ONLY,
                            TaskDescriptor.Recovery.REPLAY_SAFE,
                            Duration.ofSeconds(1),
                            "read",
                            2,
                            0,
                            Set.of("read"),
                            false,
                            merak.agent.CancellationCapability.REQUEST_ONLY),
                    (call, context) -> CompletableFuture.completedFuture(Values.empty()));
        var allowed =
                new LinkedHashSet<>(
                        args[0].equals("reverse")
                                ? List.of(second, first)
                                : List.of(first, second));
        var definition =
                new AgentDefinition(
                        new TaskReference("model", "1"),
                        (request, context) ->
                                CompletableFuture.completedFuture(
                                        new ModelResponse(
                                                new AgentAction.Finish(Values.empty()),
                                                new ModelResponse.Usage(0, 0, 0))),
                        Values.empty(),
                        "host rules",
                        registry,
                        allowed,
                        Set.of("read", "other"),
                        ConfigurationSchema.anyObject(),
                        AgentLimits.defaults(),
                        merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                        java.util.Optional.empty());
        String json = new AgentController(definition).graph().plan().toJson();
        System.out.println(
                HexFormat.of()
                        .formatHex(
                                MessageDigest.getInstance("SHA-256")
                                        .digest(json.getBytes(StandardCharsets.UTF_8))));
    }
}
