package merak.internal;

import merak.api.MerakTaskContext;
import merak.api.Task;
import java.util.List;

/** 只在原Pipeline展开兼容生命周期，不创建执行器或独立异步驱动。 */
interface RuntimeTaskSequence extends Task {
    List<Task> open(MerakTaskContext context) throws Exception;

    void close(MerakTaskContext context, boolean succeeded) throws Exception;

    @Override
    default void execute(MerakTaskContext context) {
        throw new UnsupportedOperationException("Sequence requires the unified pipeline");
    }
}
