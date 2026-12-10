package merak.graph;

import merak.api.*;
import java.util.Map;
import java.util.function.Function;

/** 持久终态提交前的纯业务收尾；只替换已有状态键，不执行任务、SDK或外部副作用。 */
public interface FinalizingTaskFactory extends Function<Values, Task> {
    /** 在原有界存储执行面计算，语义须由确切任务配置/版本及handler版本固定。 */
    Map<String, Values> finalizeCheckpoint(
            Values configuration, TaskCheckpointView checkpoint, RunState terminalState);
}
