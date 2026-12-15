package merak.agent.kit.session;

import java.io.IOException;
import java.util.*;
import java.util.concurrent.CompletionStage;
import merak.agent.*;
import merak.api.Values;
import merak.graph.TaskReference;

/**
 * Pluggable context compaction strategy preserving immutable host {@code SYSTEM} instructions,
 * lossless incremental archiving in {@link SessionTreeStore} (zero duplicate writes), and
 * {@link ReconcilingModelClient} capability when the delegate supports reconciliation.
 */
@FunctionalInterface
public interface ContextCompactor {
    String summarize(List<AgentMessage> messagesToCompact);

    /**
     * Zero-cost deterministic compactor summarizing older turns &amp; tool results without an extra
     * LLM call.
     */
    static ContextCompactor deterministic(int maxSnippetChars) {
        if (maxSnippetChars < 1) {
            throw new IllegalArgumentException("maxSnippetChars must be >= 1");
        }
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
     * Wraps a {@link ModelClient} to archive unseen turns incrementally into
     * {@link SessionTreeStore} and automatically compact the active message list when
     * {@code request.context().size() > maxMessagesBeforeCompact} while preserving {@code SYSTEM}
     * at index 0 and preserving {@code recent} messages after the compaction marker in the tree.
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
        if (maxMessagesBeforeCompact < 3
                || keepRecentCount < 1
                || keepRecentCount >= maxMessagesBeforeCompact) {
            throw new IllegalArgumentException("Invalid compaction thresholds");
        }
        CompactingState state =
                new CompactingState(tree, compactor, maxMessagesBeforeCompact, keepRecentCount);
        if (delegate instanceof ReconcilingModelClient reconciling) {
            return new ReconcilingModelClient() {
                @Override
                public CancellationCapability cancellationCapability() {
                    return reconciling.cancellationCapability();
                }

                @Override
                public TaskReference recoveryReference() {
                    return reconciling.recoveryReference();
                }

                @Override
                public CompletionStage<ModelResponse> complete(
                        ModelRequest request, AgentCallContext context) throws Exception {
                    return reconciling.complete(state.archiveAndCompact(request), context);
                }

                @Override
                public CompletionStage<AgentOperationResolution<ModelResponse>> reconcile(
                        ModelRequest request, AgentCallContext context) throws Exception {
                    return reconciling.reconcile(request, context);
                }
            };
        }
        return new ModelClient() {
            @Override
            public CancellationCapability cancellationCapability() {
                return delegate.cancellationCapability();
            }

            @Override
            public CompletionStage<ModelResponse> complete(
                    ModelRequest request, AgentCallContext context) throws Exception {
                return delegate.complete(state.archiveAndCompact(request), context);
            }
        };
    }

    final class CompactingState {
        private final SessionTreeStore tree;
        private final ContextCompactor compactor;
        private final int maxMessagesBeforeCompact;
        private final int keepRecentCount;
        private final List<AgentMessage> archivedPrefix = new ArrayList<>();
        private String lastCompactedLeafId;

        CompactingState(
                SessionTreeStore tree,
                ContextCompactor compactor,
                int maxMessagesBeforeCompact,
                int keepRecentCount) {
            this.tree = tree;
            this.compactor = compactor;
            this.maxMessagesBeforeCompact = maxMessagesBeforeCompact;
            this.keepRecentCount = keepRecentCount;
        }

        synchronized ModelRequest archiveAndCompact(ModelRequest request) throws IOException {
            List<AgentMessage> ctx = request.context();
            if (ctx.isEmpty()) {
                return request;
            }
            // Compute longest matching prefix already archived so re-delivered history is never duplicated.
            int commonPrefix = 0;
            int maxCommon = Math.min(archivedPrefix.size(), ctx.size());
            while (commonPrefix < maxCommon && archivedPrefix.get(commonPrefix).equals(ctx.get(commonPrefix))) {
                commonPrefix++;
            }

            if (ctx.size() <= maxMessagesBeforeCompact) {
                for (int i = commonPrefix; i < ctx.size(); i++) {
                    AgentMessage m = ctx.get(i);
                    if (tree.totalEntries() == 0 || m.source() != AgentMessage.Source.SYSTEM) {
                        tree.appendMessage(m);
                    }
                }
                replaceArchivedPrefix(ctx);
                return request;
            }

            AgentMessage system = ctx.get(0);
            int split = Math.max(1, ctx.size() - keepRecentCount);
            List<AgentMessage> older = ctx.subList(1, split);
            List<AgentMessage> recent = ctx.subList(split, ctx.size());

            // 1. Archive any unseen messages belonging to the older segment first.
            for (int i = commonPrefix; i < split; i++) {
                AgentMessage m = ctx.get(i);
                if (tree.totalEntries() == 0 || m.source() != AgentMessage.Source.SYSTEM) {
                    tree.appendMessage(m);
                }
            }

            // 2. Summarize older segment and append COMPACTION marker pointing to the end of older.
            String summary = compactor.summarize(older);
            String compactTarget = tree.currentLeafId();
            if (compactTarget != null && !compactTarget.equals(lastCompactedLeafId)) {
                tree.appendCompaction(summary, compactTarget);
                lastCompactedLeafId = compactTarget;
            }

            // 3. Archive unseen recent messages AFTER the compaction entry so tree.activeContext()
            //    retains [SYSTEM, COMPACTION_SUMMARY, ...recent].
            int recentStart = Math.max(split, commonPrefix);
            for (int i = recentStart; i < ctx.size(); i++) {
                AgentMessage m = ctx.get(i);
                if (tree.totalEntries() == 0 || m.source() != AgentMessage.Source.SYSTEM) {
                    tree.appendMessage(m);
                }
            }
            replaceArchivedPrefix(ctx);

            List<AgentMessage> compacted = new ArrayList<>(2 + recent.size());
            compacted.add(system);
            compacted.add(
                    new AgentMessage(
                            AgentMessage.Source.ASSISTANT,
                            Values.of("compactionSummary", summary)));
            compacted.addAll(recent);
            return new ModelRequest(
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

        private void replaceArchivedPrefix(List<AgentMessage> ctx) {
            archivedPrefix.clear();
            archivedPrefix.addAll(ctx);
        }
    }
}
