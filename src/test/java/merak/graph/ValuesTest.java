package merak.graph;

import merak.MerakEngine;
import merak.MerakConfigurator;

import merak.api.Values;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.NoSuchElementException;

import static org.junit.jupiter.api.Assertions.*;

class ValuesTest {
    @Test
    void supportsTypedValuesAndMissingKeys() {
        Values values =
                Values.copyOf(
                        Map.of(
                                "count", 7, "flag", true, "ratio", 2.5, "text", "hello", "long",
                                9L));
        assertEquals(5, values.size());
        assertEquals(7, values.require("count", Integer.class));
        assertTrue(values.require("flag", Boolean.class));
        assertEquals(2.5, values.require("ratio", Double.class));
        assertEquals("hello", values.require("text", String.class));
        assertEquals(9L, values.require("long", Long.class));
        assertTrue(values.get("missing").isEmpty());
        assertTrue(values.get("missing", Object.class).isEmpty());
        assertThrows(NoSuchElementException.class, () -> values.require("missing", String.class));
        assertThrows(ClassCastException.class, () -> values.require("count", String.class));
    }

    @Test
    void snapshotsAndMergesWithoutAliasingContainers() {
        Map<String, Object> source = new HashMap<>(Map.of("x", 1));
        Values first = Values.copyOf(source);
        source.put("x", 9);
        assertEquals(1, first.require("x", Integer.class));
        assertThrows(UnsupportedOperationException.class, () -> first.asMap().put("x", 3));
        Values merged = first.mergedWith(Values.copyOf(Map.of("x", 2, "y", 3)));
        assertEquals(Values.copyOf(Map.of("x", 2, "y", 3)), merged);
        assertEquals(Values.of("x", 1), first);
        assertEquals(Values.of("x", 1).hashCode(), first.hashCode());
        assertNotEquals(first, "x");
        assertNotEquals(first, Values.empty());
        assertEquals("Values{size=1, hasDefault=false}", first.toString());
    }

    @Test
    void rejectsNullKeysAndValues() {
        Map<String, Object> values = new HashMap<>();
        values.put("x", null);
        assertThrows(NullPointerException.class, () -> Values.copyOf(values));
        values.clear();
        values.put(null, "x");
        assertThrows(NullPointerException.class, () -> Values.copyOf(values));
        assertThrows(NullPointerException.class, () -> Values.copyOf(null));
        assertThrows(NullPointerException.class, () -> Values.empty().mergedWith(null));
        assertThrows(NullPointerException.class, () -> Values.empty().get("x", null));
    }
}
