package merak;

import merak.api.MerakTaskContext;
import merak.api.Values;
import merak.core.base.ValueMap;
import org.junit.jupiter.api.Test;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import static org.junit.jupiter.api.Assertions.*;

class DataOwnershipTest {
    @Test
    void bulkMergeMatchesOrderedPairwiseMergingIncludingDefaultSlots() {
        var sources = new ArrayList<Values>();
        Values expected = Values.empty();
        for (int i = 0; i < 100; i++) {
            ValueMap map = new ValueMap();
            map.setInteger("same", i);
            map.setInteger("k" + i, i);
            if (i % 3 == 0) map.setInteger(i);
            Values next = Values.from(map);
            sources.add(next);
            expected = expected.mergedWith(next);
        }
        Values actual = Values.mergeAll(sources);
        assertEquals(expected, actual);
        assertEquals(99, actual.defaultValue());
        assertEquals(99, actual.require("same", Integer.class));
        sources.clear();
        assertEquals(101, actual.size());
        assertEquals(Values.empty(), Values.mergeAll(List.of()));
        assertThrows(NullPointerException.class, () -> Values.mergeAll(null));
        assertThrows(
                NullPointerException.class,
                () -> Values.mergeAll(java.util.Arrays.asList(Values.empty(), null)));
        assertThrows(UnsupportedOperationException.class, () -> actual.asMap().clear());
    }

    @Test
    void repeatedReadsSeeCurrentLocalValuesAndNewInheritedValuesWithoutPublishingAncestors() {
        var context =
                new MerakTaskContext(
                        UUID.randomUUID(), "node.3", Values.empty(), Map.of(), () -> false);
        var inherited = new ValueMap();
        inherited.setInteger("key", 1);
        inherited.setInteger(7);
        context.initializeInheritedResult(Values.from(inherited));
        assertEquals(1, context.getResultInteger("key").get());
        assertEquals(7, context.getResultInteger().get());
        context.setResultInteger("local", 2);
        context.setResultInteger("key", 3);
        assertEquals(3, context.getResultInteger("key").get());
        assertEquals(2, context.getResultInteger("local").get());
        context.setResultInteger("key", 4);
        assertEquals(4, context.getResultInteger("key").get());
        assertNull(context.result().defaultValue());
        context.setResultInteger(9);
        assertEquals(9, context.getResultInteger().get());
        context.setResultObject((Object) null);
        assertEquals(7, context.getResultInteger().get());
        context.initializeInheritedResult(Values.of("replacement", 5));
        assertTrue(context.getResultInteger().isEmpty());
        assertEquals(5, context.getResultInteger("replacement").get());
        assertEquals(4, context.getResultInteger("key").get());
        assertFalse(context.result().asMap().containsKey("replacement"));
    }

    @Test
    void snapshotsCopiesAndEmptyMergeNeverShareMutableContainers() {
        Object payload = new ArrayList<>();
        var source = new ValueMap();
        source.setObject("payload", payload);
        source.setInteger(11);
        Values frozen = Values.from(source);
        var target = frozen.toValueMap();
        assertSame(payload, target.getObject("payload").get());
        assertEquals(11, target.defaultValue());
        source.setObject("extra", 1);
        target.setObject("extra", 2);
        assertFalse(frozen.asMap().containsKey("extra"));
        var merged = frozen.mergedWith(Values.empty());
        assertEquals(frozen, merged);
        assertEquals(frozen, Values.empty().mergedWith(frozen));
        ValueMap receiver = new ValueMap();
        receiver.setInteger("retained", 3);
        frozen.copyTo(receiver);
        assertEquals(3, receiver.getInteger("retained").get());
        assertEquals(11, receiver.defaultValue());
        receiver.setInteger("payload", 4);
        assertSame(payload, frozen.require("payload", Object.class));
        assertThrows(NullPointerException.class, () -> frozen.copyTo(null));
    }
}
