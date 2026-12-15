package merak.agent.kit.skills;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.nio.file.attribute.BasicFileAttributes;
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
 * Enforces symlink rejection, file size caps, anchored YAML frontmatter parsing, duplicate-name
 * protection, thread-safe access, and bounded catalog prompts.
 */
public final class SkillRegistry {
    public static final TaskReference SKILL_LOAD = new TaskReference("skill.load", "1");
    public static final long MAX_SKILL_FILE_BYTES = 256L * 1024L;
    public static final int MAX_CATALOG_PROMPT_CHARS = 16_384;

    public record SkillEntry(String name, String description, String body, Path sourceFile) {}

    private final Map<String, SkillEntry> skills = Collections.synchronizedMap(new LinkedHashMap<>());

    public SkillRegistry scanDirectory(Path rootDir) throws IOException {
        Objects.requireNonNull(rootDir, "rootDir");
        if (!Files.exists(rootDir, LinkOption.NOFOLLOW_LINKS)) return this;
        if (Files.isSymbolicLink(rootDir)) {
            throw new SecurityException("Skill root directory must not be a symbolic link: " + rootDir);
        }
        Path canonicalRoot = rootDir.toRealPath();
        try (Stream<Path> walk = Files.walk(canonicalRoot)) {
            walk.filter(p -> p.getFileName().toString().equals("SKILL.md"))
                    .sorted()
                    .forEach(
                            p -> {
                                if (hasSymlinkSegment(canonicalRoot, p)) {
                                    throw new SecurityException("Skill file traverses a symbolic link: " + p);
                                }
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
        return registerSkillFile(skillMd, false);
    }

    public SkillRegistry registerSkillFile(Path skillMd, boolean allowOverwrite) throws IOException {
        Objects.requireNonNull(skillMd, "skillMd");
        if (Files.isSymbolicLink(skillMd)) {
            throw new SecurityException("Skill file must not be a symbolic link: " + skillMd);
        }
        BasicFileAttributes attrs =
                Files.readAttributes(skillMd, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
        if (!attrs.isRegularFile()) {
            throw new IllegalArgumentException("Skill path is not a regular file: " + skillMd);
        }
        if (attrs.size() > MAX_SKILL_FILE_BYTES) {
            throw new IllegalArgumentException(
                    "Skill file exceeds max size (" + attrs.size() + " > " + MAX_SKILL_FILE_BYTES + "): " + skillMd);
        }
        String raw = Files.readString(skillMd, StandardCharsets.UTF_8);
        String name = skillMd.getParent() != null ? skillMd.getParent().getFileName().toString() : "skill";
        String description = "";
        String body = raw;
        if (raw.startsWith("---\n") || raw.startsWith("---\r\n")) {
            int fmStart = raw.startsWith("---\r\n") ? 5 : 4;
            int end = findAnchoredFrontmatterEnd(raw, fmStart);
            if (end >= fmStart) {
                String fm = raw.substring(fmStart, end);
                int bodyStart = skipClosingDelimiter(raw, end);
                body = raw.substring(bodyStart).trim();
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
        String cleanName = sanitizeSingleLine(name);
        if (cleanName.isBlank()) {
            throw new IllegalArgumentException("Skill name must not be blank: " + skillMd);
        }
        String cleanDesc = sanitizeSingleLine(description);
        SkillEntry entry = new SkillEntry(cleanName, cleanDesc, body, skillMd);
        synchronized (skills) {
            if (!allowOverwrite && skills.containsKey(cleanName)) {
                throw new IllegalArgumentException("Duplicate skill name rejected: " + cleanName);
            }
            skills.put(cleanName, entry);
        }
        return this;
    }

    public Optional<SkillEntry> find(String name) {
        return Optional.ofNullable(skills.get(name));
    }

    public Collection<SkillEntry> all() {
        synchronized (skills) {
            return List.copyOf(skills.values());
        }
    }

    /** Compact, bounded catalog text safe to inject into {@code AgentDefinition.systemInstructions}. */
    public String catalogPrompt() {
        List<SkillEntry> snapshot;
        synchronized (skills) {
            if (skills.isEmpty()) return "";
            snapshot = List.copyOf(skills.values());
        }
        StringBuilder sb = new StringBuilder("Available skills (call skill.load@1 to inspect):\n");
        for (SkillEntry s : snapshot) {
            String line = "- " + s.name() + ": " + s.description() + "\n";
            if (sb.length() + line.length() > MAX_CATALOG_PROMPT_CHARS) {
                sb.append("... (truncated)\n");
                break;
            }
            sb.append(line);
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

    private static int findAnchoredFrontmatterEnd(String raw, int from) {
        int pos = from;
        int len = raw.length();
        while (pos < len) {
            int lineEnd = raw.indexOf('\n', pos);
            int endIdx = lineEnd < 0 ? len : lineEnd;
            String line = raw.substring(pos, endIdx);
            if (line.endsWith("\r")) line = line.substring(0, line.length() - 1);
            if ("---".equals(line)) {
                return pos;
            }
            if (lineEnd < 0) break;
            pos = lineEnd + 1;
        }
        return -1;
    }

    private static int skipClosingDelimiter(String raw, int delimiterStart) {
        int nextNl = raw.indexOf('\n', delimiterStart);
        return nextNl < 0 ? raw.length() : nextNl + 1;
    }

    private static String sanitizeSingleLine(String text) {
        if (text == null) return "";
        return text.replace('\r', ' ').replace('\n', ' ').replace('\0', ' ').trim();
    }

    private static boolean hasSymlinkSegment(Path root, Path target) {
        if (!target.startsWith(root)) return true;
        Path rel = root.relativize(target);
        Path cursor = root;
        for (Path segment : rel) {
            if (segment.toString().isEmpty()) continue;
            cursor = cursor.resolve(segment);
            if (Files.isSymbolicLink(cursor)) return true;
        }
        return false;
    }
}
