package merak.store;

import merak.api.Values;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import java.math.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class StoreEncodingTest {
    @Test
    void numericTypesPrecisionNegativeZeroAndContainerOrderSurviveTheWire() {
        var original = new LinkedHashMap<String, Object>();
        original.put("byte", (byte) 1);
        original.put("short", (short) 2);
        original.put("int", 3);
        original.put("long", 4L);
        original.put("big", BigInteger.ONE.shiftLeft(400));
        original.put("decimal", new BigDecimal("123.4500"));
        original.put("float", -0.0F);
        original.put("double", -0.0D);
        original.put("boolean", true);
        original.put("text", "\u4e2d\u6587");
        original.put("array", List.of(Map.of("child", List.of(7, 8L)), "tail"));
        original.put("empty", Map.of());
        var source = merak.internal.JsonConfiguration.freeze(Values.copyOf(original));
        var result = StoreEncoding.decode(StoreEncoding.encode(source, 8192), 8192);
        assertEquals(source, result);
        assertEquals(new ArrayList<>(original.keySet()), new ArrayList<>(result.asMap().keySet()));
        original.forEach(
                (key, value) -> {
                    if (value instanceof Number)
                        assertEquals(
                                value.getClass(), result.get(key).orElseThrow().getClass(), key);
                });
        assertEquals(
                Float.floatToRawIntBits(-0.0F),
                Float.floatToRawIntBits(result.require("float", Float.class)));
        assertEquals(
                Double.doubleToRawLongBits(-0.0D),
                Double.doubleToRawLongBits(result.require("double", Double.class)));
    }

    @ParameterizedTest
    @ValueSource(
            strings = {
                "",
                "null",
                "{}",
                "[\"string\",\"root\"]",
                "[\"object\",[]] false",
                "[\"object\",[],\"extra\"]",
                "[\"object\",[[\"key\",[\"i32\",\"1\"]],[\"key\",[\"i32\",\"2\"]]]]",
                "[\"object\",[[\"x\",[\"java.lang.Runtime\",\"private_body\"]]]]",
                "[\"object\",[[\"x\",[\"i32\",\"2147483648\"]]]]",
                "[\"object\",[[\"x\",[\"f32\",\"NaN\"]]]]",
                "[\"object\",[[\"x\",[\"boolean\",\"true\"]]]]",
                "[\"object\",[[\"x\",[\"array\",false]]]]]"
            })
    void malformedOrUnapprovedTypesFailWithoutLeakingPayload(String json) {
        var failure =
                assertThrows(
                        RunStoreException.class,
                        () -> StoreEncoding.decode(json.getBytes(StandardCharsets.UTF_8), 8192));
        assertEquals(RunStoreException.Code.CORRUPT_DATA, failure.code());
        assertNull(failure.getCause());
        assertFalse(failure.toString().contains("private_body"));
    }

    @Test
    void encodedByteAndDecodedDepthLimitsAreEnforced() {
        var source = Values.of("body", "\u4e2d".repeat(100));
        assertEquals(
                RunStoreException.Code.LIMIT_EXCEEDED,
                assertThrows(RunStoreException.class, () -> StoreEncoding.encode(source, 128))
                        .code());
        byte[] valid = StoreEncoding.encode(source, 1024);
        assertEquals(
                RunStoreException.Code.CORRUPT_DATA,
                assertThrows(RunStoreException.class, () -> StoreEncoding.decode(valid, 128))
                        .code());
        String nested = "[\"string\",\"leaf\"]";
        for (int i = 0; i < 70; i++) nested = "[\"array\",[" + nested + "]]";
        byte[] bytes = ("[\"object\",[[\"x\"," + nested + "]]]").getBytes(StandardCharsets.UTF_8);
        assertEquals(
                RunStoreException.Code.CORRUPT_DATA,
                assertThrows(RunStoreException.class, () -> StoreEncoding.decode(bytes, 8192))
                        .code());
    }
}
