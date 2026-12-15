package merak.agent.kit.session;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import merak.agent.AgentInput;
import merak.agent.AgentMessage;
import merak.api.Values;

/**
 * Pi-style append-only branching session tree backed by memory and optional crash-safe JSONL
 * persistence ({@code FileLock} + {@code fsync} + torn-tail recovery).
 *
 * <p>Compaction inserts a summary entry referencing {@code compactedUpToEntryId} without ever
 * deleting historical raw entries, enabling lossless auditability, durable branching
 * ({@link #fork}), and direct branch resumption into {@code AgentJobs} ({@link #resumeInput}).
 */
public final class SessionTreeStore {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public enum EntryKind {
        MESSAGE,
        COMPACTION,
        FORK
    }

    public record Entry(
            String entryId,
            String parentEntryId,
            EntryKind kind,
            String source,
            Map<String, Object> content,
            String compactedUpToEntryId,
            String timestamp) {}

    private final Map<String, Entry> entries = new LinkedHashMap<>();
    private final Path jsonlFile;
    private String currentLeafId;

    public SessionTreeStore() {
        this.jsonlFile = null;
    }

    public SessionTreeStore(Path jsonlFile) throws IOException {
        this.jsonlFile = Objects.requireNonNull(jsonlFile, "jsonlFile");
        if (Files.exists(jsonlFile)) {
            List<String> lines = Files.readAllLines(jsonlFile, StandardCharsets.UTF_8);
            int lastNonBlank = -1;
            for (int i = lines.size() - 1; i >= 0; i--) {
                if (!lines.get(i).isBlank()) {
                    lastNonBlank = i;
                    break;
                }
            }
            for (int i = 0; i < lines.size(); i++) {
                String line = lines.get(i);
                if (line.isBlank()) continue;
                Map<String, Object> raw;
                try {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> parsed = MAPPER.readValue(line, LinkedHashMap.class);
                    raw = parsed;
                } catch (Exception err) {
                    if (i == lastNonBlank) {
                        // Tolerate crash-truncated torn final JSONL line during recovery.
                        break;
                    }
                    throw new IOException("Corrupted session tree JSONL at line " + (i + 1), err);
                }
                EntryKind kind = EntryKind.valueOf(String.valueOf(raw.get("kind")));
                if (kind == EntryKind.FORK) {
                    String target = (String) raw.get("parentEntryId");
                    if (target != null && entries.containsKey(target)) {
                        currentLeafId = target;
                    }
                    continue;
                }
                @SuppressWarnings("unchecked")
                Map<String, Object> content =
                        raw.get("content") instanceof Map<?, ?> m
                                ? (Map<String, Object>) m
                                : Map.of();
                Entry e =
                        new Entry(
                                (String) raw.get("entryId"),
                                (String) raw.get("parentEntryId"),
                                kind,
                                (String) raw.get("source"),
                                Collections.unmodifiableMap(new LinkedHashMap<>(content)),
                                (String) raw.get("compactedUpToEntryId"),
                                (String) raw.get("timestamp"));
                if (e.entryId() == null || e.entryId().isBlank()) {
                    if (i == lastNonBlank) break;
                    throw new IOException("Missing entryId at line " + (i + 1));
                }
                entries.put(e.entryId(), e);
                currentLeafId = e.entryId();
            }
        }
    }

    public synchronized Entry appendMessage(AgentMessage message) throws IOException {
        Objects.requireNonNull(message, "message");
        return appendInternal(
                currentLeafId,
                EntryKind.MESSAGE,
                message.source().name(),
                message.content().asMap(),
                null);
    }

    public synchronized Entry appendCompaction(String summaryText, String compactedUpToEntryId)
            throws IOException {
        Objects.requireNonNull(summaryText, "summaryText");
        if (compactedUpToEntryId == null || !entries.containsKey(compactedUpToEntryId)) {
            throw new IllegalArgumentException(
                    "Unknown compactedUpToEntryId: " + compactedUpToEntryId);
        }
        return appendInternal(
                currentLeafId,
                EntryKind.COMPACTION,
                AgentMessage.Source.ASSISTANT.name(),
                Map.of("summary", summaryText, "compactedUpTo", compactedUpToEntryId),
                compactedUpToEntryId);
    }

    /**
     * Forks the active branch leaf back to any historical {@code ancestorEntryId} without losing
     * prior branches, persisting a {@link EntryKind#FORK} marker when backed by JSONL.
     */
    public synchronized void fork(String ancestorEntryId) {
        if (ancestorEntryId == null || !entries.containsKey(ancestorEntryId)) {
            throw new IllegalArgumentException("Unknown entryId to fork from: " + ancestorEntryId);
        }
        if (jsonlFile != null) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("entryId", "fork-" + UUID.randomUUID().toString().substring(0, 8));
            row.put("parentEntryId", ancestorEntryId);
            row.put("kind", EntryKind.FORK.name());
            row.put("source", "SYSTEM");
            row.put("content", Map.of("forkTarget", ancestorEntryId));
            row.put("compactedUpToEntryId", null);
            row.put("timestamp", Instant.now().toString());
            try {
                persistRow(row);
            } catch (IOException err) {
                throw new java.io.UncheckedIOException("Failed to persist fork marker", err);
            }
        }
        this.currentLeafId = ancestorEntryId;
    }

    public synchronized String currentLeafId() {
        return currentLeafId;
    }

    public synchronized int totalEntries() {
        return entries.size();
    }

    /**
     * Returns the full chronological lineage from root to {@code leafEntryId} (all raw entries
     * intact), guarding against corrupted parent cycles.
     */
    public synchronized List<Entry> lineage(String leafEntryId) {
        LinkedList<Entry> path = new LinkedList<>();
        Set<String> visited = new HashSet<>();
        String cursor = leafEntryId;
        while (cursor != null) {
            if (!visited.add(cursor)) {
                throw new IllegalStateException(
                        "Cycle detected in session tree lineage at entry: " + cursor);
            }
            Entry e = entries.get(cursor);
            if (e == null) break;
            path.addFirst(e);
            cursor = e.parentEntryId();
        }
        return List.copyOf(path);
    }

    /**
     * Reconstructs the active model context for {@code leafEntryId}: keeps the root {@code SYSTEM}
     * message immutable, includes the latest compaction summary (if any), and appends all messages
     * recorded after that compaction point.
     */
    public synchronized List<AgentMessage> activeContext(String leafEntryId) {
        List<Entry> path = lineage(leafEntryId);
        if (path.isEmpty()) return List.of();
        int lastCompactionIdx = -1;
        for (int i = path.size() - 1; i >= 0; i--) {
            if (path.get(i).kind() == EntryKind.COMPACTION) {
                lastCompactionIdx = i;
                break;
            }
        }
        List<AgentMessage> out = new ArrayList<>();
        if (AgentMessage.Source.SYSTEM.name().equals(path.get(0).source())) {
            out.add(
                    new AgentMessage(
                            AgentMessage.Source.SYSTEM, Values.copyOf(path.get(0).content())));
        }
        int start = lastCompactionIdx >= 0 ? lastCompactionIdx : (out.isEmpty() ? 0 : 1);
        for (int i = start; i < path.size(); i++) {
            Entry e = path.get(i);
            if (e.kind() == EntryKind.FORK) continue;
            if (i == 0 && !out.isEmpty()) continue;
            out.add(
                    new AgentMessage(
                            AgentMessage.Source.valueOf(e.source()), Values.copyOf(e.content())));
        }
        return List.copyOf(out);
    }

    /**
     * Builds an {@link AgentInput} pre-seeded with the reconstructed branch context from
     * {@code leafEntryId}, preserving {@link AgentInput}'s trusted-role invariant by excluding
     * {@code SYSTEM} (owned by {@code AgentDefinition}) and wrapping prior assistant/tool history
     * as {@link AgentMessage.Source#RETRIEVAL} records.
     */
    public synchronized AgentInput resumeInput(String leafEntryId, String goal) {
        Objects.requireNonNull(goal, "goal");
        List<AgentMessage> ctx = activeContext(leafEntryId);
        List<AgentMessage> resumable = new ArrayList<>(ctx.size());
        for (AgentMessage m : ctx) {
            if (m.source() == AgentMessage.Source.SYSTEM) {
                continue;
            }
            if (m.source() == AgentMessage.Source.USER
                    || m.source() == AgentMessage.Source.RETRIEVAL
                    || m.source() == AgentMessage.Source.ARTIFACT) {
                resumable.add(m);
            } else {
                Map<String, Object> wrapped = new LinkedHashMap<>();
                wrapped.put("resumedFromLeafId", leafEntryId == null ? "" : leafEntryId);
                wrapped.put("originalSource", m.source().name());
                wrapped.put("payload", m.content().asMap());
                resumable.add(
                        new AgentMessage(AgentMessage.Source.RETRIEVAL, Values.copyOf(wrapped)));
            }
        }
        return new AgentInput(goal, resumable);
    }

    private Entry appendInternal(
            String parentId,
            EntryKind kind,
            String source,
            Map<String, Object> content,
            String compactedUpTo)
            throws IOException {
        String id = "e-" + (entries.size() + 1) + "-" + UUID.randomUUID().toString().substring(0, 8);
        Entry e =
                new Entry(
                        id,
                        parentId,
                        kind,
                        source,
                        Collections.unmodifiableMap(new LinkedHashMap<>(content)),
                        compactedUpTo,
                        Instant.now().toString());
        if (jsonlFile != null) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("entryId", e.entryId());
            row.put("parentEntryId", e.parentEntryId());
            row.put("kind", e.kind().name());
            row.put("source", e.source());
            row.put("content", e.content());
            row.put("compactedUpToEntryId", e.compactedUpToEntryId());
            row.put("timestamp", e.timestamp());
            // Write and fsync to disk BEFORE mutating in-memory state.
            persistRow(row);
        }
        entries.put(id, e);
        currentLeafId = id;
        return e;
    }

    private void persistRow(Map<String, Object> row) throws IOException {
        if (jsonlFile.getParent() != null) {
            Files.createDirectories(jsonlFile.getParent());
        }
        byte[] bytes = (MAPPER.writeValueAsString(row) + "\n").getBytes(StandardCharsets.UTF_8);
        try (FileChannel channel =
                FileChannel.open(
                        jsonlFile,
                        StandardOpenOption.CREATE,
                        StandardOpenOption.WRITE,
                        StandardOpenOption.APPEND)) {
            try (FileLock ignored = channel.lock()) {
                ByteBuffer buf = ByteBuffer.wrap(bytes);
                while (buf.hasRemaining()) {
                    channel.write(buf);
                }
                channel.force(true);
            }
        }
    }
}
