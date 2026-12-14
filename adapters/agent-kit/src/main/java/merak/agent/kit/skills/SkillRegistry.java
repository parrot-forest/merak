package merak.agent.kit.skills;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Stream;
import merak.agent.*;
import merak.api.Values;
import merak.graph.ConfigurationSchema;
import merak.graph.TaskDescriptor;
import merak.graph.TaskReference;

/**
 * Progressive-disclosure {@code SKILL.md} directory registry (Claude Agent SDK / Pi style).
 *
 * <p>Only compact skill metadata ({@code name + description}) is exposed in the initial system
 * instructions; full skill bodies are loaded on demand via the read-only {@code skill.load@1} tool.
 */
public final class SkillRegistry {
    public static final TaskReference SKILL_LOAD = new TaskReference("skill.load", "1");

    public record SkillEntry(String name, String description, String body, Path sourceFile) {}

    private final Map<String, SkillEntry> skills = new LinkedHashMap<>();

    public SkillRegistry scanDirectory(Path rootDir) throws IOException {
        if (!Files.exists(rootDir)) return this;
        try (Stream<Path> walk = Files.walk(rootDir)) {
            walk.filter(p -> p.getFileName().toString().equals("SKILL.md"))
                    .sorted()
                    .forEach(
                            p -> {
                                try {
                                    registerSkillFile(p);
                                } catch (IOException err) {
                                    throw new IllegalStateException("Failed to read skill " + p, err);
                                }
                            });
        }
        return this;
    }

    public SkillRegistry registerSkillFile(Path skillMd) throws IOException {
        String raw = Files.readString(skillMd, StandardCharsets.UTF_8);
        String name = skillMd.getParent() != null ? skillMd.getParent().getFileName().toString() : "skill";
        String description = "";
        String body = raw;
        if (raw.startsWith("---\n") || raw.startsWith("---\r\n")) {
            int end = raw.indexOf("\n---", 3);
            if (end > 0) {
                String fm = raw.substring(4, end);
                body = raw.substring(end + 4).trim();
                for (String line : fm.split("\\R")) {
                    int colon = line.indexOf(':');
                    if (colon <= 0) continue;
                    String k = line.substring(0, colon).trim().toLowerCase();
                    String v = line.substring(colon + 1).trim();
                    if ("name".equals(k) && !v.isBlank()) name = v;
                    if ("description".equals(k)) description = v;
                }
            }
        }
        skills.put(name, new SkillEntry(name, description, body, skillMd));
        return this;
    }

    public Optional<SkillEntry> find(String name) {
        return Optional.ofNullable(skills.get(name));
    }

    public Collection<SkillEntry> all() {
        return Collections.unmodifiableCollection(skills.values());
    }

    /** Compact catalog text safe to inject into {@code AgentDefinition.systemInstructions}. */
    public String catalogPrompt() {
        if (skills.isEmpty()) return "";
        StringBuilder sb = new StringBuilder("Available skills (call skill.load@1 to inspect):\n");
        for (SkillEntry s : skills.values()) {
            sb.append("- ").append(s.name()).append(": ").append(s.description()).append('\n');
        }
        return sb.toString();
    }

    /** Registers the read-only {@code skill.load@1} tool into a Merak {@link ToolRegistry}. */
    public void registerLoadTool(ToolRegistry registry) {
        registry.register(
                new ToolDescriptor(
                        SKILL_LOAD,
                        ConfigurationSchema.anyObject(),
                        ConfigurationSchema.anyObject(),
                        TaskDescriptor.Effect.READ_ONLY,
                        TaskDescriptor.Recovery.REPLAY_SAFE,
                        Duration.ofSeconds(5),
                        "skills",
                        8,
                        0L,
                        Set.of("skills.read"),
                        false,
                        CancellationCapability.REQUEST_ONLY),
                (call, ctx) -> {
                    String name = call.arguments().require("name", String.class);
                    SkillEntry entry = skills.get(name);
                    if (entry == null) {
                        throw new IllegalArgumentException("Unknown skill: " + name);
                    }
                    return CompletableFuture.completedStage(
                            Values.copyOf(
                                    Map.of(
                                            "name",
                                            entry.name(),
                                            "description",
                                            entry.description(),
                                            "body",
                                            entry.body())));
                });
    }
}
