package merak.agent.kit.session;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Instant;
import java.util.*;
import merak.agent.AgentMessage;
import merak.api.Values;

/**
 * Pi-style append-only branching session tree backed by memory and optional JSONL persistence.
 *
 * <p>Compaction inserts a summary entry referencing {@code compactedUpToEntryId} without ever
 * deleting historical raw entries, enabling lossless auditability and branching ({@link #fork})
 * from any prior leaf or ancestor entry.
 */
public final class SessionTreeStore {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public enum EntryKind {
        MESSAGE,
        COMPACTION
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
            for (String line : Files.readAllLines(jsonlFile, StandardCharsets.UTF_8)) {
                if (line.isBlank()) continue;
                @SuppressWarnings("unchecked")
                Map<String, Object> raw = MAPPER.readValue(line, LinkedHashMap.class);
                Entry e =
                        new Entry(
                                (String) raw.get("entryId"),
                                (String) raw.get("parentEntryId"),
                                EntryKind.valueOf((String) raw.get("kind")),
                                (String) raw.get("source"),
                                (Map<String, Object>) raw.get("content"),
                                (String) raw.get("compactedUpToEntryId"),
                                (String) raw.get("timestamp"));
                entries.put(e.entryId(), e);
                currentLeafId = e.entryId();
            }
        }
    }

    public synchronized Entry appendMessage(AgentMessage message) throws IOException {
        return appendInternal(
                currentLeafId, EntryKind.MESSAGE, message.source().name(), message.content().asMap(), null);
    }

    public synchronized Entry appendCompaction(String summaryText, String compactedUpToEntryId)
            throws IOException {
        if (!entries.containsKey(compactedUpToEntryId)) {
            throw new IllegalArgumentException("Unknown compactedUpToEntryId: " + compactedUpToEntryId);
        }
        return appendInternal(
                currentLeafId,
                EntryKind.COMPACTION,
                AgentMessage.Source.ASSISTANT.name(),
                Map.of("summary", summaryText, "compactedUpTo", compactedUpToEntryId),
                compactedUpToEntryId);
    }

    /** Forks the active branch leaf back to any historical {@code ancestorEntryId} without losing prior branches. */
    public synchronized void fork(String ancestorEntryId) {
        if (!entries.containsKey(ancestorEntryId)) {
            throw new IllegalArgumentException("Unknown entryId to fork from: " + ancestorEntryId);
        }
        this.currentLeafId = ancestorEntryId;
    }

    public synchronized String currentLeafId() {
        return currentLeafId;
    }

    public synchronized int totalEntries() {
        return entries.size();
    }

    /** Returns the full chronological lineage from root to {@code leafEntryId} (all raw entries intact). */
    public synchronized List<Entry> lineage(String leafEntryId) {
        LinkedList<Entry> path = new LinkedList<>();
        String cursor = leafEntryId;
        while (cursor != null) {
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
            out.add(new AgentMessage(AgentMessage.Source.SYSTEM, Values.copyOf(path.get(0).content())));
        }
        int start = lastCompactionIdx >= 0 ? lastCompactionIdx : (out.isEmpty() ? 0 : 1);
        for (int i = start; i < path.size(); i++) {
            Entry e = path.get(i);
            if (i == 0 && !out.isEmpty()) continue;
            out.add(new AgentMessage(AgentMessage.Source.valueOf(e.source()), Values.copyOf(e.content())));
        }
        return List.copyOf(out);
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
        entries.put(id, e);
        currentLeafId = id;
        if (jsonlFile != null) {
            if (jsonlFile.getParent() != null) {
                Files.createDirectories(jsonlFile.getParent());
            }
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("entryId", e.entryId());
            row.put("parentEntryId", e.parentEntryId());
            row.put("kind", e.kind().name());
            row.put("source", e.source());
            row.put("content", e.content());
            row.put("compactedUpToEntryId", e.compactedUpToEntryId());
            row.put("timestamp", e.timestamp());
            Files.writeString(
                    jsonlFile,
                    MAPPER.writeValueAsString(row) + "\n",
                    StandardCharsets.UTF_8,
                    StandardOpenOption.CREATE,
                    StandardOpenOption.APPEND);
        }
        return e;
    }
}
