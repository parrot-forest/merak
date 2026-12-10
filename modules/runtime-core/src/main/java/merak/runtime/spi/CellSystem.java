package merak.runtime.spi;

import java.util.concurrent.CompletionStage;

/** 引擎私有的控制单元树；终止完成必须包含子单元停止及其清理。 */
public interface CellSystem<T> extends CellRef<T> {
    /** 宿主效果前预创建根的子地址；与根关闭使用同一准入屏障。 */
    <U> CellPlacement<U> prepareChild(T stoppedMessage);

    merak.api.BackendStatistics statistics();

    void terminate();

    CompletionStage<Void> termination();
}
