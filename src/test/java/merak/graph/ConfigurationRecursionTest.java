package merak.graph;

import merak.api.Values;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.util.Map;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(10)
class ConfigurationRecursionTest {
    @Test
    void recursivePropertySchemaConsumesFiniteConfiguration() {
        var schema =
                ConfigurationSchema.of(
                        "{\"type\":\"object\",\"properties\":{\"next\":{\"$ref\":\"#\"}}}");
        schema.validateAndFreeze(Values.of("next", Map.of("next", Map.of())));
        ConfigurationSchema.of(
                        "{\"$dynamicAnchor\":\"node\",\"type\":\"object\",\"properties\":{\"next\":{\"$dynamicRef\":\"#node\"}}}")
                .validateAndFreeze(Values.of("next", Map.of("next", Map.of())));
    }

    @Test
    void nonProductiveReferenceDoesNotEscapeAsStackOverflow() {
        for (String definition :
                java.util.List.of(
                        "{\"$ref\":\"#\"}",
                        "{\"$defs\":{\"a\":{\"$ref\":\"#/$defs/b\"},\"b\":{\"$ref\":\"#/$defs/a\"}},\"$ref\":\"#/$defs/a\"}",
                        "{\"$dynamicAnchor\":\"root\",\"$dynamicRef\":\"#root\"}")) {
            var schema = ConfigurationSchema.of(definition);
            var failure =
                    assertThrows(
                            IllegalArgumentException.class,
                            () -> schema.validateAndFreeze(Values.empty()));
            assertEquals(
                    "Non-productive or excessively deep schema reference", failure.getMessage());
            assertNull(failure.getCause());
        }
    }

    @Test
    void repeatedReferencesOnSiblingBranchesDoNotRetainAnActiveFrame() {
        var definition = new com.fasterxml.jackson.databind.ObjectMapper().createObjectNode();
        definition.putObject("$defs").putObject("obj").put("type", "object");
        var branches = definition.putArray("allOf");
        for (int i = 0; i < 80; i++) branches.addObject().put("$ref", "#/$defs/obj");
        var schema = ConfigurationSchema.of(definition.toString());
        for (int i = 0; i < 5; i++) schema.validateAndFreeze(Values.empty());
    }

    @Test
    void veryLongReferenceChainsAreRejectedByTheGuard() {
        var definition = new com.fasterxml.jackson.databind.ObjectMapper().createObjectNode();
        var definitions = definition.putObject("$defs");
        for (int i = 0; i < 80; i++)
            definitions
                    .putObject("n" + i)
                    .put("$ref", i == 79 ? "#/$defs/end" : "#/$defs/n" + (i + 1));
        definitions.putObject("end").put("type", "object");
        definition.put("$ref", "#/$defs/n0");
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ConfigurationSchema.of(definition.toString())
                                .validateAndFreeze(Values.empty()));
    }
}
