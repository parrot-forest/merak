package merak.runtime.spi;

/** 操作产生效果前取得的单次通知权；发布不再竞争邮箱或唤醒容量。 */
public interface CellNotification<T> extends AutoCloseable {
    boolean publish(T message);

    /** 类型映射只转交原通知权，不创建消息额度或额外队列。 */
    default <U> CellNotification<U> map(
            java.util.function.Function<? super U, ? extends T> mapper) {
        java.util.Objects.requireNonNull(mapper, "mapper");
        var original = this;
        return new CellNotification<>() {
            @Override
            public boolean publish(U message) {
                return original.publish(
                        mapper.apply(java.util.Objects.requireNonNull(message, "message")));
            }

            @Override
            public boolean cancel() {
                return original.cancel();
            }

            @Override
            public void close() {
                original.close();
            }
        };
    }

    /** 只撤回尚未处理的通知，不代表外部操作已停止。 */
    boolean cancel();

    /** 仅回滚未发布的预留；已接受的通知仍须交给owner结算。 */
    @Override
    void close();
}
