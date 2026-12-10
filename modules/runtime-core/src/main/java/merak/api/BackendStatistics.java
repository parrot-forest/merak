package merak.api;

import merak.runtime.BackendId;

/** 后端承载观测。applicationActors只计本后端登记的应用Actor，不包含Akka内部系统Actor。 */
public record BackendStatistics(
        BackendId backend,
        int configuredCoordinationThreads,
        int liveCoordinationThreads,
        int liveTimerThreads,
        int liveOtherBackendThreads,
        int materializedControlCells,
        ControlTrafficStatistics controlTraffic,
        int inFlightControlTurns,
        int registeredApplicationActors,
        boolean terminated) {}
