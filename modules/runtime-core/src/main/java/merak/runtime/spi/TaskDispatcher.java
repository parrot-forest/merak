package merak.runtime.spi;

import java.util.concurrent.Future;
import java.util.function.BooleanSupplier;
import java.util.function.Consumer;

/** 正式任务执行资源SPI；登记先于执行，取消Future视图不能提前归还真实运行额度。 */
public interface TaskDispatcher extends AutoCloseable {
    record Statistics(int queued, int running, int retainedSlots) {}

    Future<?> submit(
            Runnable action,
            BooleanSupplier allowedToStart,
            Consumer<Future<?>> registered,
            Consumer<Future<?>> detached,
            Runnable exited);

    Statistics statistics();

    boolean isShutdown();

    /** 封闭新派发并取消本实现拥有的执行资源；借入资源不得关闭。 */
    @Override
    void close();

    boolean awaitTermination(long nanos) throws InterruptedException;
}
