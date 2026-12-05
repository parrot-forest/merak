package merak.agent;

import merak.api.Values;
import merak.internal.JsonConfiguration;
import java.time.Duration;
import java.util.*;

/** 模型只提交动作或图计划数据，宿主在原运行时校验权限；数据中不接收工厂或执行器。 */
public sealed interface AgentAction
        permits AgentAction.Finish,
                AgentAction.Continue,
                AgentAction.CallTools,
                AgentAction.AwaitEvent,
                AgentAction.Fail,
                AgentAction.EvolveGraph {
    record Finish(Values output) implements AgentAction {
        public Finish {
            output = JsonConfiguration.freeze(output);
        }
    }

    record Continue(Values context) implements AgentAction {
        public Continue {
            context = JsonConfiguration.freeze(context);
        }
    }

    record CallTools(List<ToolCall> calls) implements AgentAction {
        public CallTools {
            calls = checkedCalls(calls);
            if (calls.isEmpty()) throw new IllegalArgumentException("Tool batch must not be empty");
        }
    }

    record AwaitEvent(String key, List<ToolCall> calls, Duration timeout) implements AgentAction {
        public AwaitEvent {
            AgentData.identifier(key, "event key");
            calls = checkedCalls(calls);
            if (merak.internal.Durations.checkedNanos(timeout) == 0)
                throw new IllegalArgumentException("Event wait requires a finite timeout");
        }
    }

    record Fail(String code) implements AgentAction {
        public Fail {
            AgentData.identifier(code, "failure code");
        }
    }

    record EvolveGraph(merak.api.GraphEvolutionRequest plan) implements AgentAction {
        public EvolveGraph {
            Objects.requireNonNull(plan, "plan");
            if (plan.holdId() != null)
                throw new IllegalArgumentException(
                        "A model cannot supply an owner-issued hold token");
            if (plan.failurePolicy() != merak.api.GraphEvolutionRequest.FailurePolicy.FAIL_NODE)
                throw new IllegalArgumentException("Graph failure handling belongs to the host");
            if (plan.admissionDeadline() != null)
                throw new IllegalArgumentException("Graph admission deadlines belong to the host");
            if (plan.parameters().defaultValue() != null)
                throw new IllegalArgumentException(
                        "Agent plan parameters must be a named JSON object");
            JsonConfiguration.freeze(plan.parameters());
        }

        @Override
        public String toString() {
            return "EvolveGraph{operationId="
                    + plan.operationId()
                    + ", mode="
                    + plan.mode()
                    + ", hash="
                    + plan.contentHash()
                    + '}';
        }
    }

    private static List<ToolCall> checkedCalls(List<ToolCall> calls) {
        var copy = List.copyOf(calls);
        if (copy.size() > 10000)
            throw new IllegalArgumentException("Tool batch exceeds data limit");
        var ids = new HashSet<String>();
        for (var call : copy)
            if (!ids.add(call.id())) throw new IllegalArgumentException("Duplicate tool call id");
        return copy;
    }
}
