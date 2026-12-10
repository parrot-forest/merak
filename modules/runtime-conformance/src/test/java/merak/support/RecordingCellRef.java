package merak.support;

import merak.runtime.spi.CellNotification;
import merak.runtime.spi.CellRef;

import java.util.List;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.IntStream;

/**
 * 组件测试的即时断言接收器，不创建执行后端。每份通知只消费一次；容量反例使用MailboxCellRef。
 */
public final class RecordingCellRef<T> implements CellRef<T> {
    private final Consumer<T> receiver;

    private RecordingCellRef(Consumer<T> receiver) {
        this.receiver = Objects.requireNonNull(receiver, "receiver");
    }

    public static <T> CellRef<T> receiving(Consumer<T> receiver) {
        return new RecordingCellRef<>(receiver);
    }

    @Override
    public CellNotification<T> reserve() {
        AtomicInteger phase = new AtomicInteger();
        return new CellNotification<>() {
            @Override
            public boolean publish(T message) {
                Objects.requireNonNull(message, "message");
                if (!phase.compareAndSet(0, 1)) {
                    return false;
                }
                try {
                    receiver.accept(message);
                    return true;
                } finally {
                    phase.set(2);
                }
            }

            @Override
            public boolean cancel() {
                return phase.compareAndSet(0, 2);
            }

            @Override
            public void close() {
                phase.compareAndSet(0, 2);
            }
        };
    }

    @Override
    public List<CellNotification<T>> reserve(int count) {
        if (count < 1) {
            throw new IllegalArgumentException("Reservation count must be positive");
        }
        return IntStream.range(0, count).mapToObj(index -> reserve()).toList();
    }
}
