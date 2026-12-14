package merak.agent.kit.session;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.CompletionStage;
import merak.agent.*;
import merak.api.Values;

/**
 * Pluggable context compaction strategy preserving immutable host {@code SYSTEM} instructions and
 * lossless raw history in {@link SessionTreeStore}.
 */
@FunctionalInterface
public interface ContextCompactor {
    String summarize(List<AgentMessage> messagesToCompact);

    /** Zero-cost deterministic compactor summarizing older turns & tool results without an extra LLM call. */
    static ContextCompactor deterministic(int maxSnippetChars) {
        return messages -> {
            StringBuilder sb = new StringBuilder();
            sb.append("[Compacted ").append(messages.size()).append(" entries]");
            for (AgentMessage m : messages) {
                String body = m.content().asMap().toString();
                if (body.length() > maxSnippetChars) {
                    body = body.substring(0, maxSnippetChars) + "...";
                }
                sb.append("\n- ").append(m.source().name()).append(": ").append(body);
            }
            return sb.toString();
        };
    }

    /**
     * Wraps a {@link ModelClient} to archive every turn into {@link SessionTreeStore} and
     * automatically compact the active message list when {@code request.context().size() > threshold}
     * while preserving {@code SYSTEM} at index 0.
     */
    static ModelClient wrap(
            ModelClient delegate,
            SessionTreeStore tree,
            ContextCompactor compactor,
            int maxMessagesBeforeCompact,
            int keepRecentCount) {
        Objects.requireNonNull(delegate, "delegate");
        Objects.requireNonNull(tree, "tree");
        Objects.requireNonNull(compactor, "compactor");
        if (maxMessagesBeforeCompact < 3 || keepRecentCount < 1 || keepRecentCount >= maxMessagesBeforeCompact) {
            throw new IllegalArgumentException("Invalid compaction thresholds");
        }
        return new ModelClient() {
            @Override
            public CancellationCapability cancellationCapability() {
                return delegate.cancellationCapability();
            }

            @Override
            public CompletionStage<ModelResponse> complete(
                    ModelRequest request, AgentCallContext context) throws Exception {
                List<AgentMessage> ctx = request.context();
                // Archive latest unseen messages into lossless tree
                for (AgentMessage m : ctx) {
                    if (tree.totalEntries() == 0 || m.source() != AgentMessage.Source.SYSTEM) {
                        appendSafe(tree, m);
                    }
                }
                ModelRequest effective = request;
                if (ctx.size() > maxMessagesBeforeCompact) {
                    AgentMessage system = ctx.get(0);
                    int split = Math.max(1, ctx.size() - keepRecentCount);
                    List<AgentMessage> older = ctx.subList(1, split);
                    List<AgentMessage> recent = ctx.subList(split, ctx.size());
                    String summary = compactor.summarize(older);
                    if (tree.currentLeafId() != null) {
                        tree.appendCompaction(summary, tree.currentLeafId());
                    }
                    List<AgentMessage> compacted = new ArrayList<>();
                    compacted.add(system); // Immutable host SYSTEM instructions preserved!
                    compacted.add(
                            new AgentMessage(
                                    AgentMessage.Source.ASSISTANT,
                                    Values.of("compactionSummary", summary)));
                    compacted.addAll(recent);
                    effective =
                            new ModelRequest(
                                    request.model(),
                                    request.configuration(),
                                    request.goal(),
                                    compacted,
                                    request.tools(),
                                    request.reservedTokens(),
                                    request.reservedEstimatedCostMicros(),
                                    request.outputSchema(),
                                    request.usage(),
                                    request.remainingToolCalls(),
                                    request.remainingTurns(),
                                    request.graphCapabilities());
                }
                return delegate.complete(effective, context);
            }
        };
    }

    private static void appendSafe(SessionTreeStore tree, AgentMessage m) throws IOException {
        tree.appendMessage(m);
    }
}
