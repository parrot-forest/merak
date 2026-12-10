package merak.runtime.spi;

/** 逻辑控制单元的消息地址；不暴露后端对象或执行线程。 */
public interface CellRef<T> {
    CellNotification<T> reserve();

    /** 一个操作的有限通知集合同时准入；失败不留下部分预留。 */
    java.util.List<CellNotification<T>> reserve(int count);

    /** 子协议视图共享同一地址和容量，映射不运行owner业务。 */
    default <U> CellRef<U> map(java.util.function.Function<? super U, ? extends T> mapper) {
        java.util.Objects.requireNonNull(mapper, "mapper");
        var original = this;
        return new CellRef<>() {
            @Override
            public CellNotification<U> reserve() {
                return original.reserve().map(mapper);
            }

            @Override
            public java.util.List<CellNotification<U>> reserve(int count) {
                return original.reserve(count).stream()
                        .<CellNotification<U>>map(notification -> notification.map(mapper))
                        .toList();
            }
        };
    }

    /** 仅用于尚无外部效果的即时发送；异步生产者必须先reserve，再启动操作。 */
    default void tell(T message) {
        java.util.Objects.requireNonNull(message, "message");
        try (var notification = reserve()) {
            if (!notification.publish(message)) {
                throw new java.util.concurrent.RejectedExecutionException("Cell has stopped");
            }
        }
    }
}
