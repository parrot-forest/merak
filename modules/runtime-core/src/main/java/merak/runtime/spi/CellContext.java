package merak.runtime.spi;

import java.time.Duration;

/** 后端提供的承载能力；图、权限、预算和恢复规则不属于此接口。 */
public interface CellContext<T> {
    /** 验证当前调用来自本单元的owner轮次；self地址读取可在异步回调使用。 */
    void assertOwner();

    CellRef<T> self();

    /** 把当前处理帧移交为延迟消息；初始化时和同一帧重复移交均拒绝。 */
    CellDeferred<T> defer(T message);

    /** 预创建时取得父停止通知及子生命周期信用，不执行子工厂。 */
    <U> CellPlacement<U> prepareChild(T stoppedMessage);

    void stop(CellRef<?> child);

    ScheduledSignal scheduleOnce(Duration delay, T message);

    CellTimers<T> timers();
}
