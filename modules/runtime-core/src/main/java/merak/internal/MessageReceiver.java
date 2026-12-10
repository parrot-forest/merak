package merak.internal;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/** 中立控制消息路由；不创建线程、不解释任务状态，也不负责后端监督。 */
interface MessageReceiver<T> {
    void receiveMessage(T message) throws Exception;

    void stopped() throws Exception;

    @FunctionalInterface
    interface Action<U> {
        void accept(U message) throws Exception;
    }

    @FunctionalInterface
    interface StopAction {
        void run() throws Exception;
    }

    final class Builder<T> {
        private final Map<Class<?>, Action<T>> handlers = new LinkedHashMap<>();
        private StopAction stop = () -> {};

        <U extends T> Builder<T> onMessage(Class<U> type, Action<U> action) {
            Objects.requireNonNull(action, "action");
            if (handlers.putIfAbsent(type, message -> action.accept(type.cast(message))) != null) {
                throw new IllegalArgumentException("Duplicate control message type");
            }
            return this;
        }

        Builder<T> onStop(StopAction action) {
            stop = Objects.requireNonNull(action, "stopAction");
            return this;
        }

        MessageReceiver<T> build() {
            Map<Class<?>, Action<T>> frozen = Map.copyOf(handlers);
            StopAction cleanup = stop;
            return new MessageReceiver<>() {
                @Override
                public void receiveMessage(T message) throws Exception {
                    Action<T> action =
                            frozen.get(Objects.requireNonNull(message, "message").getClass());
                    if (action == null) {
                        throw new IllegalArgumentException("Unknown control message");
                    }
                    action.accept(message);
                }

                @Override
                public void stopped() throws Exception {
                    cleanup.run();
                }
            };
        }
    }
}
