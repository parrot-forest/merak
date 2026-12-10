package merak.graph;

import merak.api.Values;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(20)
class ConfigurationSchemaTest {
    @Test
    void validatesDraft202012ReferencesRequiredTypesRangesAndFormats() {
        var schema =
                ConfigurationSchema.of(
                        """
                {"$schema":"https://json-schema.org/draft/2020-12/schema","type":"object","additionalProperties":false,
                 "$defs":{"positive":{"type":"integer","minimum":1,"maximum":9}},
                 "required":["count","email"],"properties":{"count":{"$ref":"#/$defs/positive"},"email":{"type":"string","format":"email"}}}
                """);
        var valid = Values.copyOf(Map.of("count", 3, "email", "task@example.com"));
        assertEquals(valid, schema.validateAndFreeze(valid));
        for (var invalid :
                List.of(
                        Values.empty(),
                        Values.copyOf(Map.of("count", 0, "email", "task@example.com")),
                        Values.copyOf(Map.of("count", "3", "email", "task@example.com")),
                        Values.copyOf(Map.of("count", 3, "email", "bad")),
                        Values.copyOf(
                                Map.of("count", 3, "email", "task@example.com", "extra", true))))
            assertThrows(IllegalArgumentException.class, () -> schema.validateAndFreeze(invalid));
    }

    @Test
    void rejectsInvalidSchemaSyntaxAndSchemaDocumentsAtRegistration() {
        for (String invalid :
                List.of(
                        "",
                        "null",
                        "[]",
                        "{} {}",
                        "{\"type\":\"object\",\"type\":\"string\"}",
                        "{\"type\":\"missing\"}",
                        "{\"required\":\"field\"}",
                        "{\"minLength\":-1}",
                        "{\"properties\":[]}",
                        "{\"$schema\":7}",
                        "{\"$schema\":\"http://json-schema.org/draft-07/schema#\"}",
                        " ".repeat(65_537)))
            assertThrows(
                    IllegalArgumentException.class,
                    () -> ConfigurationSchema.of(invalid),
                    invalid.substring(0, Math.min(80, invalid.length())));
        assertThrows(NullPointerException.class, () -> ConfigurationSchema.of(null));
        assertThrows(
                IllegalArgumentException.class,
                () -> ConfigurationSchema.of("false").validateAndFreeze(Values.empty()));
    }

    @Test
    void canonicalSchemaIdentityIsStableAndDoesNotExposeMutableJsonOrRawLiterals() {
        var one =
                ConfigurationSchema.of(
                        "{\"type\":\"object\",\"properties\":{\"secret\":{\"const\":\"hidden-value\"}}}");
        var two =
                ConfigurationSchema.of(
                        "{\"properties\":{\"secret\":{\"const\":\"hidden-value\"}},\"type\":\"object\"}");
        assertEquals(one, two);
        assertEquals(one.hashCode(), two.hashCode());
        assertEquals(one.json(), two.json());
        assertEquals(one.sha256(), two.sha256());
        assertEquals(64, one.sha256().length());
        assertFalse(one.toString().contains("hidden-value"));
        assertNotEquals(one, ConfigurationSchema.anyObject());
        assertNotEquals(one, null);
        assertNotEquals(one, "schema");
        var literal =
                ConfigurationSchema.of(
                        "{\"properties\":{\"data\":{\"const\":{\"$schema\":\"literal data\"}}}}");
        literal.validateAndFreeze(Values.of("data", Map.of("$schema", "literal data")));
    }

    @Test
    void rejectsExternalReferencesWithoutAnyHttpRequest() throws Exception {
        var requests = new AtomicInteger();
        var server =
                com.sun.net.httpserver.HttpServer.create(
                        new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext(
                "/schema",
                exchange -> {
                    requests.incrementAndGet();
                    byte[] body = "{}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(200, body.length);
                    exchange.getResponseBody().write(body);
                    exchange.close();
                });
        server.start();
        try {
            String external = "http://127.0.0.1:" + server.getAddress().getPort() + "/schema";
            assertThrows(
                    IllegalArgumentException.class,
                    () -> ConfigurationSchema.of("{\"$ref\":\"" + external + "\"}"));
            assertThrows(
                    IllegalArgumentException.class,
                    () -> ConfigurationSchema.of("{\"$schema\":\"" + external + "\"}"));
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            ConfigurationSchema.of(
                                    "{\"$ref\":\"file:///tmp/external-schema.json\"}"));
            assertEquals(0, requests.get());
        } finally {
            server.stop(0);
        }
    }

    @Test
    void freezesNestedJsonBeforeFactoriesCanReadItAndRejectsUnsupportedValues() {
        var nested = new LinkedHashMap<String, Object>();
        nested.put("items", new ArrayList<>(List.of("original")));
        var frozen = ConfigurationSchema.anyObject().validateAndFreeze(Values.of("nested", nested));
        nested.clear();
        var saved = frozen.require("nested", Map.class);
        assertEquals(List.of("original"), saved.get("items"));
        assertThrows(UnsupportedOperationException.class, saved::clear);
        assertThrows(
                UnsupportedOperationException.class, () -> ((List<?>) saved.get("items")).clear());
        var getterCalls = new AtomicInteger();
        Object opaque =
                new Object() {
                    public String getSecret() {
                        getterCalls.incrementAndGet();
                        throw new AssertionError("getter called");
                    }
                };
        for (Object invalid :
                List.of(
                        opaque,
                        Double.NaN,
                        Double.POSITIVE_INFINITY,
                        Float.NaN,
                        new BigDecimal("1e9999"),
                        new BigDecimal("1e-9999"),
                        BigInteger.ONE.shiftLeft(500),
                        Map.of(1, "invalid key")))
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            ConfigurationSchema.anyObject()
                                    .validateAndFreeze(Values.of("value", invalid)));
        assertEquals(0, getterCalls.get());
        var nullMap = new LinkedHashMap<String, Object>();
        nullMap.put("value", null);
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ConfigurationSchema.anyObject()
                                .validateAndFreeze(Values.of("nested", nullMap)));
        var values = new merak.core.base.ValueMap();
        values.setObject("default");
        assertThrows(
                IllegalArgumentException.class,
                () -> ConfigurationSchema.anyObject().validateAndFreeze(Values.from(values)));
    }

    @Test
    void configurationLimitsRejectCyclesOversizedTextContainersAndNumericSubclasses() {
        var cyclic = new ArrayList<Object>();
        cyclic.add(cyclic);
        for (Object invalid :
                List.of(cyclic, "x".repeat(65_537), java.util.Collections.nCopies(100_001, 1)))
            assertThrows(
                    IllegalArgumentException.class,
                    () ->
                            ConfigurationSchema.anyObject()
                                    .validateAndFreeze(Values.of("value", invalid)));
        var large = new LinkedHashMap<String, Object>();
        for (int i = 0; i < 30; i++) large.put("field" + i, "x".repeat(40_000));
        assertThrows(
                IllegalArgumentException.class,
                () -> ConfigurationSchema.anyObject().validateAndFreeze(Values.copyOf(large)));
        var calls = new AtomicInteger();
        var subclass =
                new BigInteger("1") {
                    private static final long serialVersionUID = 1L;

                    @Override
                    public int bitLength() {
                        calls.incrementAndGet();
                        throw new AssertionError("custom number called");
                    }

                    @Override
                    public String toString() {
                        calls.incrementAndGet();
                        throw new AssertionError("custom number called");
                    }
                };
        assertThrows(
                IllegalArgumentException.class,
                () -> ConfigurationSchema.anyObject().validateAndFreeze(Values.of("n", subclass)));
        assertEquals(0, calls.get());
        ConfigurationSchema.anyObject()
                .validateAndFreeze(
                        Values.copyOf(
                                Map.of(
                                        "byte",
                                        (byte) 1,
                                        "short",
                                        (short) 2,
                                        "long",
                                        3L,
                                        "big",
                                        BigInteger.TEN,
                                        "decimal",
                                        new BigDecimal("1.25"),
                                        "float",
                                        2.5f,
                                        "double",
                                        -0.0)));
    }
}
