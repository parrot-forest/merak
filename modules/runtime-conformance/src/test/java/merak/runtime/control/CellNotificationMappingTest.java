package merak.runtime.control;

import merak.runtime.spi.CellRef;
import merak.support.MailboxCellRef;
import org.junit.jupiter.api.Test;

import java.util.concurrent.RejectedExecutionException;

import static org.junit.jupiter.api.Assertions.*;

class CellNotificationMappingTest {
    @Test
    void mappedProtocolsShareExactlyTheOriginalAddressCapacityAndPublication() {
        var address = new MailboxCellRef<String>(2);
        CellRef<Integer> mapped = address.map(value -> "value:" + value);
        var batch = mapped.reserve(2);
        assertThrows(RejectedExecutionException.class, address::reserve);
        assertTrue(batch.get(0).publish(7));
        batch.get(0).close();
        batch.get(1).close();
        assertFalse(batch.get(1).publish(8));
        assertEquals(1, address.mailbox().snapshot().occupied());
        try (var delivery = address.mailbox().poll()) {
            assertEquals("value:7", delivery.message());
        }
        assertEquals(0, address.mailbox().snapshot().occupied());
    }

    @Test
    void mappingFailureAndNullInputDoNotConsumeOrDuplicateTheNotificationCredit() {
        var address = new MailboxCellRef<String>(1);
        CellRef<Integer> mapped =
                address.map(
                        value -> {
                            if (value < 0)
                                throw new IllegalArgumentException("injected mapping rejection");
                            return String.valueOf(value);
                        });
        try (var notification = mapped.reserve()) {
            assertThrows(NullPointerException.class, () -> notification.publish(null));
            assertThrows(IllegalArgumentException.class, () -> notification.publish(-1));
            assertEquals(1, address.mailbox().snapshot().reserved());
            assertTrue(notification.publish(42));
        }
        try (var delivery = address.mailbox().poll()) {
            assertEquals("42", delivery.message());
        }
        assertEquals(0, address.mailbox().snapshot().occupied());
        assertThrows(NullPointerException.class, () -> address.map(null));
        assertEquals(0, address.mailbox().snapshot().occupied());
    }
}
