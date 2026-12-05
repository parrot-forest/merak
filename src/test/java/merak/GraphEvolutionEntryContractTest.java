package merak;

import merak.api.MerakTaskContext;
import merak.api.TaskOutcome;
import merak.api.Values;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

/** Entry-contract gap evidence only; runtime execution requires separate integration tests. */
class GraphEvolutionEntryContractTest {
    @Test
    void generatedGraphIsAnExplicitSynchronousControlOutcome() throws Exception {
        var request = Class.forName("merak.api.GraphEvolutionRequest");
        assertEquals(
                void.class,
                MerakTaskContext.class.getMethod("requestGraphEvolution", request).getReturnType());
    }

    @Test
    void generatedGraphIsAnExplicitAsynchronousControlOutcome() throws Exception {
        var request = Class.forName("merak.api.GraphEvolutionRequest");
        assertEquals(
                TaskOutcome.class,
                TaskOutcome.class
                        .getMethod("evolving", Values.class, Values.class, request)
                        .getReturnType());
    }

    @Test
    void allFourEvolutionFormsHaveAnExplicitProtocolValue() throws Exception {
        var mode = Class.forName("merak.api.GraphEvolutionMode");
        assertTrue(mode.isEnum());
        assertEquals(
                java.util.Set.of(
                        "EXECUTE_SUBGRAPH", "PATCH_SCOPE", "CONTINUE_WITH_GRAPH", "REWRITE_SELF"),
                java.util.Arrays.stream(mode.getEnumConstants())
                        .map(Object::toString)
                        .collect(java.util.stream.Collectors.toSet()));
    }
}
