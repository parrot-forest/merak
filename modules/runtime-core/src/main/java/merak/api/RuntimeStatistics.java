package merak.api;

import merak.runtime.BackendId;

import java.util.Collections;
import java.util.EnumMap;
import java.util.Map;
import java.util.Objects;

/** 引擎全局控制额度与各后端真实承载成本，和逻辑节点准入统计分别表达。 */
public record RuntimeStatistics(
        int maxControlCells,
        int reservedControlCells,
        boolean controlAdmissionClosed,
        Map<BackendId, BackendStatistics> backends,
        Map<String, ExecutionStatistics> executions) {
    public RuntimeStatistics {
        var copy = new EnumMap<BackendId, BackendStatistics>(BackendId.class);
        Objects.requireNonNull(backends, "backends")
                .forEach(
                        (id, statistics) -> {
                            if (id != Objects.requireNonNull(statistics, "statistics").backend()) {
                                throw new IllegalArgumentException(
                                        "Backend statistics identity mismatch");
                            }
                            copy.put(id, statistics);
                        });
        backends = Collections.unmodifiableMap(copy);
        var executionCopy = new java.util.TreeMap<String, ExecutionStatistics>();
        Objects.requireNonNull(executions, "executions")
                .forEach(
                        (id, observed) -> {
                            if (!id.equals(
                                    Objects.requireNonNull(observed, "executionStatistics")
                                            .profile()
                                            .id())) {
                                throw new IllegalArgumentException(
                                        "Execution statistics identity mismatch");
                            }
                            executionCopy.put(id, observed);
                        });
        executions = Collections.unmodifiableMap(executionCopy);
    }
}
