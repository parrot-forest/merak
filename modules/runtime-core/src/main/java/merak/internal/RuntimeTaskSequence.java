package merak.internal;

import merak.api.MerakTaskContext;
import merak.api.Task;
import java.util.List;

/** 在统一Pipeline展开策略节点，不拥有第二套生命周期或执行器。 */
interface RuntimeTaskSequence extends Task {
    List<Task> open(MerakTaskContext context) throws Exception;

    void close(MerakTaskContext context, boolean succeeded) throws Exception;

    @Override
    default void execute(MerakTaskContext context) {
        throw new UnsupportedOperationException("Sequence requires the unified pipeline");
    }
}
