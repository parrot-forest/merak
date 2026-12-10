package merak.runtime.virtual;

import merak.runtime.ExecutionProfile;
import merak.runtime.dispatch.BoundedThreadTaskDispatcher;
import merak.runtime.spi.TaskDispatcher;

/** Java21实现；所有准入、取消和真实退出计数复用共享派发合同。 */
public final class VirtualThreadImplementation {
    private VirtualThreadImplementation() {}

    public static TaskDispatcher create(ExecutionProfile profile, String threadName) {
        return new BoundedThreadTaskDispatcher(
                Thread.ofVirtual().name(threadName + "-", 0).factory(),
                profile.concurrency(),
                profile.queueCapacity());
    }
}
