package merak.api;

/** 原执行的采样事实，不因接管而改写，不代表当前进程中的存活状态。 */
public record StopExecutionSnapshot(
        boolean pipelineEnded,
        boolean actorStopped,
        int workers,
        int unprovenWrites,
        boolean completedWrite) {
    public StopExecutionSnapshot {
        if (workers < 0 || unprovenWrites < 0)
            throw new IllegalArgumentException("Invalid execution stop snapshot");
    }

    public boolean hasExited() {
        return pipelineEnded && actorStopped && workers == 0;
    }
}
