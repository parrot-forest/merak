package merak.agent.kit.hooks;

import java.util.Objects;
import merak.agent.*;
import merak.api.Values;

/**
 * Deterministic lifecycle hooks (Claude Agent SDK style: {@code PreToolUse} / {@code PostToolUse} /
 * {@code PreTurn} / {@code PostTurn}) that run strictly inside Merak's authorization &amp; budget
 * boundaries. Hooks may audit or DENY calls, but can NEVER bypass Merak's host authorization or
 * budget checks.
 */
public interface AgentHook {
    enum Decision {
        ALLOW,
        DENY
    }

    record HookOutcome(Decision decision, String reason) {
        public HookOutcome {
            Objects.requireNonNull(decision, "decision");
            reason = reason == null ? "" : reason;
        }

        public static HookOutcome allow() {
            return new HookOutcome(Decision.ALLOW, "");
        }

        public static HookOutcome deny(String reason) {
            return new HookOutcome(Decision.DENY, reason == null ? "denied by hook" : reason);
        }
    }

    default HookOutcome beforeTurn(ModelRequest request, AgentCallContext context) {
        return HookOutcome.allow();
    }

    default void afterModel(ModelRequest request, ModelResponse response, AgentCallContext context) {}

    default void onModelError(ModelRequest request, Throwable error, AgentCallContext context) {}

    default HookOutcome beforeTool(ToolCall call, AgentCallContext context) {
        return HookOutcome.allow();
    }

    default void afterTool(ToolCall call, Values result, AgentCallContext context) {}

    default void onToolError(ToolCall call, Throwable error, AgentCallContext context) {}
}
