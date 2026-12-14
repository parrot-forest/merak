package merak.agent;

import merak.api.MerakJob;
import java.util.Objects;

/** 普通MerakJob工厂；所有Agent控制仍由宿主的唯一MerakEngine及JobHandle执行。 */
public final class AgentJobs {
    private AgentJobs() {}

    public static MerakJob job(String name, AgentDefinition definition, AgentInput input) {
        Objects.requireNonNull(definition, "definition");
        Objects.requireNonNull(input, "input");
        AgentWindow.initial(definition, input);
        return MerakJob.of(name, graph(definition))
                .withParameters(parameters(input))
                .withTimeout(definition.limits().deadline());
    }

    /** 可复用的确切绑定图；可发布及普通提交，持久准入仍核对模型/工具的真实效果合同。 */
    public static merak.graph.ActorAgentGraph graph(AgentDefinition definition) {
        return new AgentController(Objects.requireNonNull(definition, "definition")).graph();
    }

    /** Isolated in-memory Agent invocation inside a shared run. Use a unique name for each invocation. */
    public static merak.graph.ActorAgentGraph graph(
            AgentDefinition definition, String sessionName) {
        AgentSessionAccess.namedKey(sessionName);
        return new AgentController(Objects.requireNonNull(definition, "definition"), sessionName)
                .graph();
    }

    /**
     * Durable named Agent subgraph supporting JDBC persistence and idempotent crash recovery
     * ({@code Recovery.REPLAY_SAFE}) via {@code ownerNodePath + contractHash} ownership binding.
     */
    public static merak.graph.ActorAgentGraph durableGraph(
            AgentDefinition definition, String sessionName) {
        return graph(definition, AgentSessionOptions.durable(sessionName));
    }

    /**
     * Resumable durable named Agent subgraph that can reopen a previously {@code FINISHED} named
     * session in the same run, advancing its {@code epoch} and preserving prior conversation
     * history while enforcing strict ownership and contract compatibility.
     */
    public static merak.graph.ActorAgentGraph resumableGraph(
            AgentDefinition definition, String sessionName) {
        return graph(definition, AgentSessionOptions.resume(sessionName));
    }

    /** Named Agent subgraph configured via explicit {@link AgentSessionOptions}. */
    public static merak.graph.ActorAgentGraph graph(
            AgentDefinition definition, AgentSessionOptions options) {
        Objects.requireNonNull(definition, "definition");
        Objects.requireNonNull(options, "options");
        return new AgentController(
                        definition,
                        options.sessionName(),
                        options.durable(),
                        options.allowResume())
                .graph();
    }

    public static MerakJob job(String name, merak.graph.PublishedGraph graph, AgentInput input) {
        return MerakJob.published(name, graph)
                .withParameters(parameters(input))
                .withTimeout(java.time.Duration.ZERO);
    }

    private static merak.api.Values parameters(AgentInput input) {
        return merak.api.Values.of(
                "agentInput", Objects.requireNonNull(input, "input").toValues().asMap());
    }
}
