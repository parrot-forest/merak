package merak.support;

import merak.runtime.control.ControlMailbox;
import merak.runtime.spi.CellNotification;
import merak.runtime.spi.CellRef;

import java.util.List;

/** 组件测试使用真实容量账本；测试自行领取Delivery，不创建线程或模拟业务处理。 */
public final class MailboxCellRef<T> implements CellRef<T> {
    private final ControlMailbox<T> mailbox;

    public MailboxCellRef(int capacity) {
        mailbox = new ControlMailbox<>(capacity);
    }

    public ControlMailbox<T> mailbox() {
        return mailbox;
    }

    @Override
    public CellNotification<T> reserve() {
        return wrap(mailbox.reserve());
    }

    @Override
    public List<CellNotification<T>> reserve(int count) {
        return mailbox.reserve(count).stream().map(this::wrap).toList();
    }

    private CellNotification<T> wrap(ControlMailbox<T>.Reservation reservation) {
        return new CellNotification<>() {
            @Override
            public boolean publish(T message) {
                return reservation.publish(message);
            }

            @Override
            public boolean cancel() {
                return reservation.cancel();
            }

            @Override
            public void close() {
                reservation.close();
            }
        };
    }
}
