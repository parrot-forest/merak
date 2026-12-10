package merak.runtime.spi;

/** owner持有的延迟消息信用；处理/收口后close，框架续接可复用该信用重排一次。 */
public interface CellDeferred<T> extends AutoCloseable {
    T message();

    boolean requeue(T continuation);

    @Override
    void close();
}
