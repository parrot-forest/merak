package merak.agent.team;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.*;
import merak.api.Values;
import merak.graph.ConfigurationSchema;
import merak.internal.JsonConfiguration;

/**
 * Bounded, schema-validated, ACL-enforced structured peer mailbox for multi-agent collaboration
 * inside a shared run. Avoids raw chat window sharing while enabling auditable, checkpointable
 * peer-to-peer messages.
 */
public final class PeerMailbox {
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public record PeerMessage(
            long sequence,
            String fromAgent,
            String toAgent,
            String topic,
            Values payload,
            String timestamp) {
        public PeerMessage {
            if (sequence < 1) throw new IllegalArgumentException("sequence must be >= 1");
            if (fromAgent == null || fromAgent.isBlank()) throw new IllegalArgumentException("fromAgent required");
            if (toAgent == null || toAgent.isBlank()) throw new IllegalArgumentException("toAgent required");
            if (topic == null || !topic.matches("[A-Za-z0-9_.-]{1,64}")) {
                throw new IllegalArgumentException("Invalid peer message topic: " + topic);
            }
            payload = JsonConfiguration.freeze(Objects.requireNonNull(payload, "payload"));
            timestamp = Objects.requireNonNull(timestamp, "timestamp");
        }
    }

    private final AgentTeamPolicy policy;
    private final Map<String, ConfigurationSchema> topicSchemas = new LinkedHashMap<>();
    private final List<PeerMessage> allMessages = new ArrayList<>();
    private final Map<String, Deque<PeerMessage>> unreadByRecipient = new LinkedHashMap<>();
    private long nextSequence = 1L;

    public PeerMailbox(AgentTeamPolicy policy) {
        this.policy = Objects.requireNonNull(policy, "policy");
    }

    public synchronized PeerMailbox registerTopicSchema(String topic, ConfigurationSchema schema) {
        topicSchemas.put(Objects.requireNonNull(topic), Objects.requireNonNull(schema));
        return this;
    }

    public synchronized PeerMessage send(
            String fromAgent, String toAgent, String topic, Values payload) {
        if (!policy.isPeerRouteAllowed(fromAgent, toAgent)) {
            throw new SecurityException(
                    "Peer route denied by AgentTeamPolicy: " + fromAgent + " -> " + toAgent);
        }
        if (allMessages.size() >= policy.maxPeerMessages()) {
            throw new IllegalStateException(
                    "PeerMailbox capacity exhausted: " + policy.maxPeerMessages());
        }
        Values frozen = JsonConfiguration.freeze(Objects.requireNonNull(payload, "payload"));
        ConfigurationSchema schema = topicSchemas.get(topic);
        if (schema != null) {
            frozen = schema.validateAndFreeze(frozen);
        }
        checkBytes(frozen);

        PeerMessage msg =
                new PeerMessage(
                        nextSequence++,
                        fromAgent,
                        toAgent,
                        topic,
                        frozen,
                        Instant.now().toString());
        allMessages.add(msg);
        unreadByRecipient.computeIfAbsent(toAgent, k -> new ArrayDeque<>()).addLast(msg);
        return msg;
    }

    /** Drains all unread messages addressed to {@code recipientAgent} in FIFO order. */
    public synchronized List<PeerMessage> poll(String recipientAgent) {
        Deque<PeerMessage> queue = unreadByRecipient.get(recipientAgent);
        if (queue == null || queue.isEmpty()) return List.of();
        List<PeerMessage> drained = new ArrayList<>(queue);
        queue.clear();
        return List.copyOf(drained);
    }

    public synchronized List<PeerMessage> peek(String recipientAgent) {
        Deque<PeerMessage> queue = unreadByRecipient.get(recipientAgent);
        return queue == null ? List.of() : List.copyOf(queue);
    }

    public synchronized List<PeerMessage> history() {
        return List.copyOf(allMessages);
    }

    public synchronized Values snapshot() {
        List<Map<String, Object>> rows = new ArrayList<>(allMessages.size());
        for (PeerMessage m : allMessages) {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("sequence", m.sequence());
            row.put("fromAgent", m.fromAgent());
            row.put("toAgent", m.toAgent());
            row.put("topic", m.topic());
            row.put("payload", m.payload().asMap());
            row.put("timestamp", m.timestamp());
            rows.add(row);
        }
        Map<String, List<Long>> unreadIds = new LinkedHashMap<>();
        unreadByRecipient.forEach(
                (k, q) -> unreadIds.put(k, q.stream().map(PeerMessage::sequence).toList()));
        return Values.copyOf(
                Map.of(
                        "formatVersion",
                        1,
                        "nextSequence",
                        nextSequence,
                        "messages",
                        rows,
                        "unread",
                        unreadIds));
    }

    @SuppressWarnings("unchecked")
    public static PeerMailbox restore(AgentTeamPolicy policy, Values snapshot) {
        PeerMailbox box = new PeerMailbox(policy);
        if (snapshot == null || snapshot.size() == 0) return box;
        box.nextSequence = ((Number) snapshot.get("nextSequence").orElse(1L)).longValue();
        Map<Long, PeerMessage> bySeq = new LinkedHashMap<>();
        List<Map<String, Object>> rows = (List<Map<String, Object>>) snapshot.require("messages", List.class);
        for (Map<String, Object> row : rows) {
            PeerMessage m =
                    new PeerMessage(
                            ((Number) row.get("sequence")).longValue(),
                            (String) row.get("fromAgent"),
                            (String) row.get("toAgent"),
                            (String) row.get("topic"),
                            Values.copyOf((Map<String, ?>) row.get("payload")),
                            (String) row.get("timestamp"));
            box.allMessages.add(m);
            bySeq.put(m.sequence(), m);
        }
        Map<String, List<?>> unread = (Map<String, List<?>>) snapshot.require("unread", Map.class);
        unread.forEach(
                (recipient, seqs) -> {
                    Deque<PeerMessage> q = new ArrayDeque<>();
                    for (Object rawSeq : seqs) {
                        PeerMessage m = bySeq.get(((Number) rawSeq).longValue());
                        if (m != null) q.addLast(m);
                    }
                    box.unreadByRecipient.put(recipient, q);
                });
        return box;
    }

    private void checkBytes(Values payload) {
        try {
            byte[] encoded = MAPPER.writeValueAsBytes(payload.asMap());
            if (encoded.length > policy.maxPeerMessageBytes()) {
                throw new IllegalArgumentException(
                        "PeerMessage exceeds maxPeerMessageBytes ("
                                + encoded.length
                                + " > "
                                + policy.maxPeerMessageBytes()
                                + ")");
            }
        } catch (IllegalArgumentException err) {
            throw err;
        } catch (Exception err) {
            throw new IllegalArgumentException("Failed to size PeerMessage payload", err);
        }
    }
}
