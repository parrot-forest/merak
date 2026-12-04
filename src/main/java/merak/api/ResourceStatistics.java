package merak.api;

/** 本引擎资源准入与物化负载；reserved包含已预留但setup尚未完成的Actor。 */
public record ResourceStatistics(int admittedNodes, int reservedNodeActors, int materializedNodeActors, int reservedJobActors, int waitingRuns,
                                 int maxNodesPerRun, int maxAdmittedNodes, int maxNodeActors, int maxJobActors, int maxWaitingRuns,
                                 long nodeAdmissionRejections, long waitingRejections, long materializationWaits,
                                 long materializationGrants, long materializationReleases, boolean closed,
                                 int retainedAttemptRecords, int maxAttemptsPerRun, int maxRetainedAttemptRecords, long attemptAdmissionRejections,
                                 int activeEventWaits, int maxEventWaitsPerRun, int maxEventWaits, long eventWaitAdmissionRejections) {
    public ResourceStatistics(int admittedNodes, int reservedNodeActors, int materializedNodeActors, int reservedJobActors, int waitingRuns,
                              int maxNodesPerRun, int maxAdmittedNodes, int maxNodeActors, int maxJobActors, int maxWaitingRuns,
                              long nodeAdmissionRejections, long waitingRejections, long materializationWaits,
                              long materializationGrants, long materializationReleases, boolean closed,
                              int retainedAttemptRecords, int maxAttemptsPerRun, int maxRetainedAttemptRecords, long attemptAdmissionRejections) {
        this(admittedNodes, reservedNodeActors, materializedNodeActors, reservedJobActors, waitingRuns, maxNodesPerRun, maxAdmittedNodes, maxNodeActors, maxJobActors,
                maxWaitingRuns, nodeAdmissionRejections, waitingRejections, materializationWaits, materializationGrants, materializationReleases, closed,
                retainedAttemptRecords, maxAttemptsPerRun, maxRetainedAttemptRecords, attemptAdmissionRejections, 0, 0, 0, 0);
    }
    public ResourceStatistics(int admittedNodes, int reservedNodeActors, int materializedNodeActors, int reservedJobActors, int waitingRuns,
                              int maxNodesPerRun, int maxAdmittedNodes, int maxNodeActors, int maxJobActors, int maxWaitingRuns,
                              long nodeAdmissionRejections, long waitingRejections, long materializationWaits,
                              long materializationGrants, long materializationReleases, boolean closed) {
        this(admittedNodes, reservedNodeActors, materializedNodeActors, reservedJobActors, waitingRuns, maxNodesPerRun,
                maxAdmittedNodes, maxNodeActors, maxJobActors, maxWaitingRuns, nodeAdmissionRejections, waitingRejections,
                materializationWaits, materializationGrants, materializationReleases, closed, 0, 0, 0, 0);
    }
    public static ResourceStatistics empty() { return new ResourceStatistics(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, false, 0, 0, 0, 0); }
}
