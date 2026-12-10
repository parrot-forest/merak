package merak.runtime.spi;

/** 有界预创建地址；先取得下游通知再启动factory，未启动的close完整回滚。 */
public interface CellPlacement<T> extends AutoCloseable {
    CellRef<T> reference();

    /** 只能由父owner启动一次；初始化与已接受消息均在载体上执行。 */
    CellRef<T> start(CellFactory<T> factory, String name);

    /** 启动后的close不代表取消或真实退出，停止仍由父单元管理。 */
    @Override
    void close();
}
