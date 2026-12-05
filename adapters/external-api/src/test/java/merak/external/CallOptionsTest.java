package merak.external;

import org.junit.jupiter.api.Test;
import java.time.Duration;
import static org.junit.jupiter.api.Assertions.*;

class CallOptionsTest {
    @Test
    void finiteBudgetIsMandatory() {
        assertThrows(IllegalArgumentException.class, () -> CallOptions.within(Duration.ZERO));
        assertThrows(
                IllegalArgumentException.class, () -> CallOptions.within(Duration.ofSeconds(-1)));
        assertThrows(
                ArithmeticException.class,
                () -> CallOptions.within(Duration.ofSeconds(Long.MAX_VALUE)));
        assertEquals(Duration.ofSeconds(1), CallOptions.within(Duration.ofSeconds(1)).timeout());
    }
}
