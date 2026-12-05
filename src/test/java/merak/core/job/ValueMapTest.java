package merak.core.job;

import merak.core.base.ValueMap;
import io.vavr.control.Option;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class ValueMapTest {

    @Test
    public void getInteger() {
        ValueMap valueMap = new ValueMap();
        assertThrows(
                NullPointerException.class,
                () -> {
                    throw valueMap.getIntegerOrElseThrow("abc").getCause();
                });
        assertEquals(valueMap.getInteger("abc"), Option.none());
        valueMap.setInteger("abc", 32);
        assertEquals(valueMap.getInteger("abc"), Option.some(32));
        valueMap.setString("abc", "abcd");
        assertThrows(
                ClassCastException.class,
                () -> {
                    throw valueMap.getIntegerOrElseThrow("abc").getCause();
                });
        assertEquals(valueMap.getInteger("abc"), Option.none());
    }
}
