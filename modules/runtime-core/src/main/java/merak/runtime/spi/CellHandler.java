package merak.runtime.spi;

/** 单owner消息处理与停止清理；每个实例只能属于一个控制单元。 */
public interface CellHandler<T> {
    void onMessage(T message) throws Exception;

    void onStop() throws Exception;
}
