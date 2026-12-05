package example;

import merak.api.GraphEvolutionMode;
import merak.agent.AgentGraphPolicy;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import java.math.BigInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(25)
class AgentGraphToolConsumerTest {
    @ParameterizedTest
    @EnumSource(GraphEvolutionMode.class)
    void publishedJarBindsRealToolResultsAndKeepsApprovalsAndTheOriginalAgentBudget(
            GraphEvolutionMode mode) throws Exception {
        assertTrue(
                AgentGraphPolicy.class
                        .getResource("AgentGraphPolicy.class")
                        .toString()
                        .startsWith("jar:"));
        for (boolean approval : new boolean[] {false, true}) {
            var result = AgentGraphToolExample.run(mode, approval);
            assertEquals(42, result.output().require("answer", Integer.class));
            assertEquals(2, result.usage().modelCalls());
            assertEquals(2, result.usage().toolCalls());
            assertEquals(BigInteger.TEN, result.usage().spentTokens());
            assertEquals(BigInteger.valueOf(8), result.usage().spentEstimatedCostMicros());
            assertTrue(result.usage().sealed());
        }
    }
}
