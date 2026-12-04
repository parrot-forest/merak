package merak.graph;

import merak.api.*;
import java.util.function.Function;

/** 版本化工厂的纯checkpoint校验合同；校验不得创建任务、执行SDK或产生其它副作用。 */
public interface CheckpointTaskFactory extends Function<Values, Task> {
    /** 在持久提交/接管前的有界存储执行面调用；语义版本须由任务配置/版本及handlerVersion固定。 */
    void validateCheckpoint(Values configuration, TaskCheckpointView checkpoint);
}
