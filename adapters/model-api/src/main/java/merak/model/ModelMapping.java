package merak.model;

import merak.agent.*;

/** Typed provider mapping. Host extensions can support native tool calls or multimodal content explicitly. */
public interface ModelMapping<Q, R> {
    Q encode(ModelRequest request) throws Exception;

    /** Optional transport metadata mapping, e.g. a provider-supported idempotency key. Never put credentials in model text. */
    default Q encode(ModelRequest request, merak.external.CallOptions options) throws Exception {
        return encode(request);
    }

    ModelResponse decode(ModelRequest request, R response) throws Exception;
}
