package merak.runtime.spi;

import java.time.Duration;

/** owner独占的具名定时信号；同键重设使旧信号失效。 */
public interface CellTimers<T> {
    void startSingleTimer(Object key, T message, Duration delay);

    /** 使用同一cell在效果前取得的通知；登记失败由定时器归还，不能转借其它cell的信用。 */
    void startReserved(Object key, T message, Duration delay, CellNotification<T> notification);

    void cancel(Object key);

    void cancelAll();
}
