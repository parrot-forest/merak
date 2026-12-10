package merak.internal;

import static org.junit.jupiter.api.Assertions.*;

import merak.api.Values;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;

/** 重用冻结子树时仍需按本次完整文档累计所有资源与保持调用方隔离。 */
class JsonConfigurationSharingTest {
    @Test
    void repeatedSnapshotsPreserveTypedValuesOrderAndExternalIsolation() {
        var list = new ArrayList<Object>(List.of(7, new BigDecimal("1.2300")));
        var object = new LinkedHashMap<String, Object>();
        object.put("first", list);
        object.put("second", new BigInteger("12345678901234567890"));
        var frozen = JsonConfiguration.freeze(Values.of("payload", object));
        var repeated = JsonConfiguration.freeze(frozen);
        String hash = JsonConfiguration.fingerprint(repeated);
        list.clear();
        object.clear();
        assertEquals(frozen, repeated);
        assertEquals(hash, JsonConfiguration.fingerprint(frozen));
        var saved = repeated.require("payload", Map.class);
        assertEquals(List.of("first", "second"), List.copyOf(saved.keySet()));
        var numbers = (List<?>) saved.get("first");
        assertInstanceOf(Integer.class, numbers.get(0));
        assertEquals(new BigDecimal("1.2300"), numbers.get(1));
        assertInstanceOf(BigInteger.class, saved.get("second"));
    }

    @Test
    void repeatedReferencesConsumeTheFullElementBudgetOnEveryOccurrence() {
        var numbers = new ArrayList<Integer>();
        for (int index = 0; index < 30_000; index++) numbers.add(index);
        Object branch =
                JsonConfiguration.freeze(Values.of("items", numbers)).get("items").orElseThrow();
        assertDoesNotThrow(
                () ->
                        JsonConfiguration.freeze(
                                Values.of("items", List.of(branch, branch, branch))));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        JsonConfiguration.freeze(
                                Values.of("items", List.of(branch, branch, branch, branch))));
    }

    @Test
    void repeatedReferencesConsumeUtf8BytesOnEveryOccurrence() {
        Object branch =
                JsonConfiguration.freeze(Values.of("items", List.of("汉".repeat(65_536))))
                        .get("items")
                        .orElseThrow();
        assertDoesNotThrow(
                () ->
                        JsonConfiguration.freeze(
                                Values.of("items", List.of(branch, branch, branch, branch))));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        JsonConfiguration.freeze(
                                Values.of(
                                        "items",
                                        List.of(branch, branch, branch, branch, branch, branch))));
    }

    @Test
    void embeddingFrozenDataDoesNotBypassTheDocumentDepthLimit() {
        Object nested = "leaf";
        for (int depth = 0; depth < 63; depth++) nested = List.of(nested);
        var frozen = JsonConfiguration.freeze(Values.of("items", nested));
        assertEquals(frozen, JsonConfiguration.freeze(frozen));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        JsonConfiguration.freeze(
                                Values.of("items", List.of(frozen.get("items").orElseThrow()))));
    }

    @Test
    @SuppressWarnings("unchecked")
    void immutableViewsRejectEvenNoOpMutationsWithoutInvokingCallbacks() {
        var frozen = JsonConfiguration.freeze(Values.of("items", Map.of("present", List.of(1, 2))));
        Map<String, Object> object = (Map<String, Object>) frozen.get("items").orElseThrow();
        List<Object> list = (List<Object>) object.get("present");
        assertThrows(
                UnsupportedOperationException.class,
                () -> object.computeIfAbsent("present", ignored -> fail("Mutation callback ran")));
        assertThrows(UnsupportedOperationException.class, () -> object.putAll(Map.of()));
        assertThrows(UnsupportedOperationException.class, () -> list.addAll(List.of()));
        assertThrows(UnsupportedOperationException.class, () -> list.removeIf(ignored -> false));
        assertThrows(
                UnsupportedOperationException.class,
                () -> object.entrySet().iterator().next().setValue("changed"));
        assertThrows(UnsupportedOperationException.class, () -> list.subList(0, 1).clear());
        assertEquals(List.of(1, 2), object.get("present"));
    }

    @Test
    void cyclicCallerDataIsRejectedAndConcurrentReadsRemainIndependent() throws Exception {
        var cycle = new ArrayList<Object>();
        cycle.add(cycle);
        assertThrows(
                IllegalArgumentException.class,
                () -> JsonConfiguration.freeze(Values.of("items", cycle)));
        var frozen = JsonConfiguration.freeze(Values.of("items", List.of(Map.of("n", 7))));
        var pool = Executors.newFixedThreadPool(4);
        try {
            var pending = new ArrayList<java.util.concurrent.Future<Values>>();
            for (int index = 0; index < 40; index++)
                pending.add(pool.submit(() -> JsonConfiguration.freeze(frozen)));
            for (var result : pending) assertEquals(frozen, result.get());
        } finally {
            pool.shutdownNow();
        }
    }
}
