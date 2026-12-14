package merak.agent;

import java.util.Objects;

/**
 * Configuration options for named Agent subgraphs embedded inside a shared parent run.
 *
 * <ul>
 *   <li>{@link Mode#EPHEMERAL_NAMED}: In-memory named session ({@code Recovery.NONE}, default for
 *       {@link AgentJobs#graph(AgentDefinition, String)}).</li>
 *   <li>{@link Mode#DURABLE_NAMED}: Persistent named session ({@code Recovery.REPLAY_SAFE}) using
 *       idempotent {@code ownerNodePath + contractHash} ownership binding for JDBC crash recovery.</li>
 *   <li>{@link Mode#RESUME_NAMED}: Reopens a previously {@code FINISHED} durable named session in
 *       the same run, incrementing its {@code epoch} and continuing with its prior conversation
 *       window while rejecting concurrent/active reuse.</li>
 * </ul>
 */
public record AgentSessionOptions(String sessionName, Mode mode) {
    public enum Mode {
        EPHEMERAL_NAMED,
        DURABLE_NAMED,
        RESUME_NAMED
    }

    public AgentSessionOptions {
        AgentSessionAccess.namedKey(sessionName);
        Objects.requireNonNull(mode, "mode");
    }

    public static AgentSessionOptions ephemeral(String sessionName) {
        return new AgentSessionOptions(sessionName, Mode.EPHEMERAL_NAMED);
    }

    public static AgentSessionOptions durable(String sessionName) {
        return new AgentSessionOptions(sessionName, Mode.DURABLE_NAMED);
    }

    public static AgentSessionOptions resume(String sessionName) {
        return new AgentSessionOptions(sessionName, Mode.RESUME_NAMED);
    }

    public boolean durable() {
        return mode == Mode.DURABLE_NAMED || mode == Mode.RESUME_NAMED;
    }

    public boolean allowResume() {
        return mode == Mode.RESUME_NAMED;
    }
}
