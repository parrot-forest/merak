package merak.api;

/** 显式关闭停止后续交付；已经执行中的一次回调可以完成。终态后自动排空并释放登记。 */
public interface EventSubscription extends AutoCloseable {
    boolean isClosed();

    long droppedEvents();

    @Override
    void close();
}
