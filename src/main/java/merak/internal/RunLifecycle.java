package merak.internal;

import merak.api.RunSnapshot;
import merak.api.RunState;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;

/** 正常转换由JobActor唯一执行；系统终止后的兜底只能提交一次终态。 */
final class RunLifecycle {
    private RunLifecycle() {}

    static boolean move(AtomicReference<RunSnapshot> reference, RunState next) {
        Objects.requireNonNull(next, "next");
        while (true) {
            var current = reference.get();
            var state = current.state();
            if (state.terminal()) return false;
            boolean allowed =
                    switch (state) {
                        case ACCEPTED ->
                                next == RunState.COMPILING
                                        || (next.terminal() && next != RunState.SUCCEEDED);
                        case COMPILING ->
                                next == RunState.RUNNING
                                        || (next.terminal() && next != RunState.SUCCEEDED);
                        case RUNNING -> next == RunState.WAITING || next.terminal();
                        case WAITING -> next == RunState.RUNNING || next.terminal();
                        default -> false;
                    };
            if (!allowed)
                throw new IllegalStateException("Invalid run transition: " + state + " -> " + next);
            if (reference.compareAndSet(
                    current,
                    new RunSnapshot(
                            current.runId(), next, Math.incrementExact(current.transitionCount()))))
                return true;
        }
    }
}
