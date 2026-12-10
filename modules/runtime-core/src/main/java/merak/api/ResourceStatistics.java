package merak.api;

/** 本引擎的逻辑运行与节点资源；预留包含尚未完成初始化的控制单元，不表示原生Actor数量。 */
public record ResourceStatistics(
        int admittedNodes,
        int reservedNodeCells,
        int materializedNodeCells,
        int reservedRunCells,
        int waitingRuns,
        int maxNodesPerRun,
        int maxAdmittedNodes,
        int maxNodeCells,
        int maxRunCells,
        int maxWaitingRuns,
        long nodeAdmissionRejections,
        long waitingRejections,
        long materializationWaits,
        long materializationGrants,
        long materializationReleases,
        boolean closed,
        int retainedAttemptRecords,
        int maxAttemptsPerRun,
        int maxRetainedAttemptRecords,
        long attemptAdmissionRejections,
        int activeEventWaits,
        int maxEventWaitsPerRun,
        int maxEventWaits,
        long eventWaitAdmissionRejections) {}
