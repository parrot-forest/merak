package merak.graph;

import merak.api.Values;
import org.junit.jupiter.api.Test;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executors;
import static org.junit.jupiter.api.Assertions.*;

class GraphHashCacheContractTest {
    // 格式5来自04b98b01；格式6来自真实JAR ee43f4b0，ControlFormatProbe已复核。
    private static final String A =
            "b0b34247d7dda2da571be702cbbe912fba7f89eacb6f80d862d0dd0c65464c8a";
    private static final String B =
            "be1d23f85cf92456b881fe9c69e62085d38602003b36bde216c054c39007cb6b";
    private static final String A6 =
            "51643a7cb5c3e80e40894bbb686c7fe33a7a36c57649352838b174f429d5f1f0";
    private static final String B6 =
            "d2fa92c368c3b2a2be992260e96125a2ffc2ee9d85f358690da5a7b8b8e2918e";
    private static final String A7 =
            "5601423ac38d596fb67952b0bfb3e8e4efa4162d2ba49f4566c09a549d14f83f";
    private static final String B7 =
            "2627ad9edfe3f69a11bca0d71fb4fdf313b661c44ada0332dbb5f8a2d57ff378";
    private static final String A8 =
            "b0a648af694c589264ed0268615707c2a97aa224f8c9f6a78f6f7811a8abe7da";
    private static final String B8 =
            "d1077544ed813e7e9c001e1eff49959effbde46844e265f76c20926fd428b2dd";
    // 格式9由1e406be7实际JAR（257659cf...db28a8）通过ControlFormatProbe核对。
    private static final String A9 =
            "f2dbfe1534e2479c5afa9d1c1683fa3f199622062f3d8ada397160577adf716c";
    private static final String B9 =
            "38ce3ed7a9cc8dbb97f4a83e63992fabaef287c8ac25a15290d2fb07190ac234";

    private static ActorAgentGraph graph() {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                TaskDescriptor.inMemory("noop", "1"),
                                config -> {
                                    throw new AssertionError("Hashing invoked factory");
                                });
        var binding = tasks.bind(new merak.graph.TaskReference("noop", "1"), Values.of("n", 7));
        return ActorAgentGraph.builder()
                .node("sink", List.of("right", "left"), binding)
                .node("root", List.of(), binding)
                .node("right", List.of("root"), binding)
                .node("left", List.of("root"), binding)
                .build();
    }

    private static String expected(GraphPlan plan, String version, boolean historical) {
        return expected(plan, version, historical ? 5 : 17);
    }

    private static String expected(GraphPlan plan, String version, int format) {
        try {
            var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
            var document =
                    (com.fasterxml.jackson.databind.node.ObjectNode) mapper.readTree(plan.toJson());
            document.remove("graphReference");
            document.put("formatVersion", format);
            if (format < 17)
                document.get("nodes")
                        .forEach(
                                node ->
                                        node.get("taskBindings")
                                                .forEach(
                                                        binding -> {
                                                            if (binding.path("stopContract")
                                                                    .asText()
                                                                    .equals("NONE")) {
                                                                ((com.fasterxml.jackson.databind
                                                                                        .node
                                                                                        .ObjectNode)
                                                                                binding)
                                                                        .remove("stopContract");
                                                            }
                                                        }));
            if (format < 16)
                document.get("nodes")
                        .forEach(
                                node -> {
                                    var policy = node.get("executionPolicy");
                                    if (policy
                                            instanceof
                                            com.fasterxml.jackson.databind.node.ObjectNode object) {
                                        object.remove("executionProfile");
                                    }
                                });
            if (format < 10)
                document.get("nodes")
                        .forEach(
                                node ->
                                        ((com.fasterxml.jackson.databind.node.ObjectNode) node)
                                                .remove("loops"));
            if (format < 9)
                document.get("nodes")
                        .forEach(
                                node ->
                                        ((com.fasterxml.jackson.databind.node.ObjectNode) node)
                                                .remove("fanOuts"));
            if (format < 8)
                document.get("nodes")
                        .forEach(
                                node ->
                                        node.get("strategies")
                                                .forEach(
                                                        strategy ->
                                                                ((com.fasterxml.jackson.databind
                                                                                        .node
                                                                                        .ObjectNode)
                                                                                strategy)
                                                                        .remove("control")));
            if (format < 7) {
                document.put("formatVersion", format);
                document.get("nodes")
                        .forEach(
                                node ->
                                        ((com.fasterxml.jackson.databind.node.ObjectNode) node)
                                                .remove(
                                                        format == 5
                                                                ? List.of(
                                                                        "executionPolicy",
                                                                        "controls")
                                                                : List.of("controls")));
            }
            var identity =
                    mapper.createObjectNode()
                            .put("definitionFormat", 1)
                            .put("handlerVersion", version);
            identity.set("plan", document);
            return java.util.HexFormat.of()
                    .formatHex(
                            java.security.MessageDigest.getInstance("SHA-256")
                                    .digest(mapper.writeValueAsBytes(identity)));
        } catch (Exception failure) {
            throw new AssertionError(failure);
        }
    }

    @Test
    void repeatedAndEvictedKeysKeepHistoricalHashAndPublicPlanIdentity() {
        var plan = graph().plan();
        var equal = graph().plan();
        String json = plan.toJson();
        int hash = plan.hashCode();
        assertEquals(A, expected(plan, "handlers-a", true));
        assertEquals(B, expected(plan, "handlers-b", true));
        assertEquals(A6, expected(plan, "handlers-a", 6));
        assertEquals(B6, expected(plan, "handlers-b", 6));
        assertEquals(A7, expected(plan, "handlers-a", 7));
        assertEquals(B7, expected(plan, "handlers-b", 7));
        assertEquals(A8, expected(plan, "handlers-a", 8));
        assertEquals(B8, expected(plan, "handlers-b", 8));
        assertEquals(A9, expected(plan, "handlers-a", 9));
        assertEquals(B9, expected(plan, "handlers-b", 9));
        String currentA = expected(plan, "handlers-a", false),
                currentB = expected(plan, "handlers-b", false);
        assertNotEquals(A, currentA);
        assertNotEquals(B, currentB);
        assertNotEquals(A6, currentA);
        assertNotEquals(B6, currentB);
        assertNotEquals(A7, currentA);
        assertNotEquals(B7, currentB);
        assertNotEquals(A9, currentA);
        assertNotEquals(B9, currentB);
        for (int i = 0; i < 10; i++) {
            assertEquals(currentA, plan.definitionHash("handlers-a"));
            assertEquals(currentA, plan.definitionHash("handlers-a"));
            assertEquals(currentB, plan.definitionHash("handlers-b"));
            assertEquals(currentB, plan.definitionHash("handlers-b"));
        }
        assertEquals(json, plan.toJson());
        assertEquals(hash, plan.hashCode());
        assertEquals(equal, plan);
        for (String invalid : new String[] {null, "", " ", "x".repeat(257)})
            assertThrows(IllegalArgumentException.class, () -> plan.definitionHash(invalid));
    }

    @Test
    void concurrentHandlerVersionsCannotReturnAnotherKeysHash() throws Exception {
        var plan = graph().plan();
        var executor = Executors.newFixedThreadPool(4);
        String currentA = expected(plan, "handlers-a", false),
                currentB = expected(plan, "handlers-b", false);
        try {
            var futures = new ArrayList<java.util.concurrent.Future<?>>();
            for (int i = 0; i < 40; i++) {
                String version = i % 2 == 0 ? "handlers-a" : "handlers-b";
                String expected = i % 2 == 0 ? currentA : currentB;
                futures.add(
                        executor.submit(
                                () -> {
                                    for (int repeat = 0; repeat < 8; repeat++)
                                        assertEquals(expected, plan.definitionHash(version));
                                }));
            }
            for (var future : futures) future.get();
        } finally {
            executor.shutdownNow();
        }
    }

    @Test
    void publicationCopiesDerivedCacheWithoutHashingReferencesOrSharingMutableEntries() {
        var graph = graph();
        var first = PublishedGraph.prepare("graph", "1", "handlers-a", graph);
        String currentA = expected(graph.plan(), "handlers-a", false),
                currentB = expected(graph.plan(), "handlers-b", false);
        assertEquals(currentA, first.graph().plan().definitionHash("handlers-a"));
        assertEquals(currentB, graph.plan().definitionHash("handlers-b"));
        assertEquals(currentA, first.graph().plan().definitionHash("handlers-a"));
        var second = PublishedGraph.prepare("graph", "2", "handlers-b", first.graph());
        assertEquals(currentB, second.reference().definitionHash());
        assertEquals(currentA, first.reference().definitionHash());
        assertEquals(first.reference(), first.graph().graphReference().orElseThrow());
        assertEquals(currentA, second.graph().plan().definitionHash("handlers-a"));
    }
}
