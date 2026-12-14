package merak.agent.team;

import java.util.Objects;
import merak.agent.AgentDefinition;

/**
 * Host-approved role template for dynamic multi-agent team spawning.
 *
 * <p>A coordinator model may only recruit roles registered in {@link AgentTeamPolicy}; it cannot
 * invent arbitrary tool bindings, credentials, or permission scopes at runtime.
 */
public record AgentRoleTemplate(
        String roleId, String description, AgentDefinition definition, int maxInstancesPerRun) {

    public AgentRoleTemplate {
        if (roleId == null || !roleId.matches("[A-Za-z0-9][A-Za-z0-9_.-]{0,47}")) {
            throw new IllegalArgumentException(
                    "Role id must be 1-48 identifier characters: " + roleId);
        }
        description = description == null ? "" : description;
        Objects.requireNonNull(definition, "definition");
        if (maxInstancesPerRun < 1 || maxInstancesPerRun > 1024) {
            throw new IllegalArgumentException(
                    "maxInstancesPerRun must be in 1..1024: " + maxInstancesPerRun);
        }
    }

    public static AgentRoleTemplate of(
            String roleId, String description, AgentDefinition definition) {
        return new AgentRoleTemplate(roleId, description, definition, 8);
    }
}
