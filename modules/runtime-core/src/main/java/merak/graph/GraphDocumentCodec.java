package merak.graph;

import merak.api.Values;

/**
 * Format-neutral frontend SPI that decodes external textual representations (JSON, Scheme
 * S-Expressions, etc.) into canonical Merak {@link Values} trees for {@link GraphDocumentCompiler},
 * {@link GraphDocument}, and {@link GraphPatch}.
 */
public interface GraphDocumentCodec {

    /** Short canonical format name, e.g. {@code "json"} or {@code "scheme"}. */
    String formatName();

    /**
     * Decodes a raw graph definition (with top-level {@code schemaVersion} and {@code nodes} or
     * {@code graphRef}) into canonical Merak {@link Values}.
     */
    Values decodeGraphValues(String source, GraphCompilerLimits limits);

    /**
     * Decodes a versioned {@link GraphDocument} envelope ({@code documentVersion} + {@code graph})
     * or bare graph definition into a frozen {@link GraphDocument}.
     */
    default GraphDocument decodeDocument(String source, GraphCompilerLimits limits) {
        Values decoded = decodeEnvelopeValues(source, limits);
        if (decoded.asMap().containsKey("documentVersion")) {
            return GraphDocument.fromValues(decoded);
        }
        return GraphDocument.of(decoded);
    }

    /**
     * Decodes a structural {@link GraphPatch} ({@code patchVersion} + {@code operations}) into a
     * frozen {@link GraphPatch}.
     */
    default GraphPatch decodePatch(String source, GraphCompilerLimits limits) {
        return GraphPatch.of(decodePatchValues(source, limits));
    }

    /**
     * Decodes a raw document envelope (or bare graph) into canonical {@link Values}. Implementations
     * may override when envelope decoding differs from bare graph decoding.
     */
    default Values decodeEnvelopeValues(String source, GraphCompilerLimits limits) {
        return decodeGraphValues(source, limits);
    }

    /**
     * Decodes a raw patch representation into canonical {@link Values}. Implementations may
     * override when patch decoding requires patch-specific keyword normalization.
     */
    default Values decodePatchValues(String source, GraphCompilerLimits limits) {
        return decodeGraphValues(source, limits);
    }
}
