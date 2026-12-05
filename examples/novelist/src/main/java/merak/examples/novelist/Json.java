package merak.examples.novelist;

import com.fasterxml.jackson.core.*;
import com.fasterxml.jackson.databind.*;
import com.fasterxml.jackson.databind.node.*;
import com.fasterxml.jackson.databind.json.JsonMapper;
import merak.api.Values;
import java.util.Map;

final class Json {
    static final int MAX_BYTES = 1_048_576;
    static final ObjectMapper MAPPER =
            JsonMapper.builder(
                            JsonFactory.builder()
                                    .streamReadConstraints(
                                            StreamReadConstraints.builder()
                                                    .maxDocumentLength(MAX_BYTES)
                                                    .maxNestingDepth(48)
                                                    .maxStringLength(262144)
                                                    .maxNumberLength(32)
                                                    .build())
                                    .build())
                    .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
                    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
                    .build();

    private Json() {}

    static ObjectNode object() {
        return MAPPER.createObjectNode();
    }

    static ObjectNode object(Object data) {
        return MAPPER.valueToTree(data);
    }

    static ObjectNode parse(byte[] bytes) throws java.io.IOException {
        if (bytes.length > MAX_BYTES) throw new IllegalArgumentException("请求过大");
        var value = MAPPER.readTree(bytes);
        if (!(value instanceof ObjectNode node)) throw new IllegalArgumentException("需要JSON对象");
        return node;
    }

    static byte[] bytes(Object value) {
        try {
            return MAPPER.writeValueAsBytes(value);
        } catch (java.io.IOException e) {
            throw new IllegalArgumentException("JSON编码失败", e);
        }
    }

    static String text(JsonNode node, String key, int max) {
        var field = node.get(key);
        if (field == null
                || !field.isTextual()
                || field.textValue().isBlank()
                || field.textValue().length() > max)
            throw new IllegalArgumentException("无效字段: " + key);
        return field.textValue();
    }

    @SuppressWarnings("unchecked")
    static Values values(ObjectNode node) {
        return Values.copyOf(MAPPER.convertValue(node, Map.class));
    }
}
