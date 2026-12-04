package merak.agent;

import merak.api.*;
import java.util.*;

/** 原RunEvent中的Agent元数据；不包含prompt、参数、正文、凭证或隐藏推理。 */
public record AgentEvent(Type type, Values metadata) {
    public enum Type { MODEL_REQUESTED, MODEL_COMPLETED, TOOL_REQUESTED, TOOL_COMPLETED, BUDGET_CHANGED, WAIT_REQUESTED, WAIT_RESUMED, TERMINATED, RECONCILIATION_REQUESTED, RECONCILIATION_COMPLETED }
    public AgentEvent { Objects.requireNonNull(type); metadata = new TaskEvent("agent", type.name(), metadata).metadata(); }
    public TaskEvent toTaskEvent() { return new TaskEvent("agent", type.name(), metadata); }
    public static Optional<AgentEvent> from(RunEvent event) {
        return event.taskEvent().filter(value -> value.namespace().equals("agent")).map(value -> new AgentEvent(Type.valueOf(value.type()), value.metadata()));
    }
    public static Optional<AgentUsage> latestUsage(JobHandle handle) {
        var diagnostic = Optional.ofNullable(handle.taskDiagnostics().get("agent")).map(value -> AgentDocuments.usage(value.get("usage").orElseThrow()));
        var saved = Optional.ofNullable(handle.taskStateSnapshots().get(AgentSessionAccess.KEY)).map(value -> AgentDocuments.object(value.data().get("budget").orElseThrow()))
                .map(value -> AgentDocuments.usage(value.get("usage").orElseThrow()));
        return diagnostic.isEmpty() || !diagnostic.get().sealed() && saved.map(AgentUsage::sealed).orElse(false) ? saved : diagnostic;
    }
}
