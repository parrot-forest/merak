package merak.runtime.spi;

/** 在控制单元的owner上下文构建处理器，禁止在工厂内运行用户任务。 */
@FunctionalInterface
public interface CellFactory<T> {
    CellHandler<T> create(CellContext<T> context);
}
