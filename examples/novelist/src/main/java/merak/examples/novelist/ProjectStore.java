package merak.examples.novelist;

import com.fasterxml.jackson.databind.node.*;
import merak.api.JobHandle;
import java.nio.file.*;
import java.nio.channels.FileChannel;
import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

final class ProjectStore {
    static final List<String> FIELDS = List.of("theme", "chapters", "characters", "personality");
    static final List<String> QUESTIONS =
            List.of(
                    "这次想写一个怎样的故事？",
                    "你想把故事分成几章？",
                    "故事围绕哪些角色展开？",
                    "主角最鲜明的性格，以及最不愿承认的弱点是什么？",
                    "设定已经齐备。想先写哪一章？");

    static final class Project {
        final ObjectNode data;
        JobHandle handle;
        long generation;
        volatile Runnable usageChanged = () -> {};

        Project(ObjectNode data) {
            this.data = data;
        }

        synchronized ObjectNode copy() {
            return data.deepCopy();
        }

        synchronized void event(String role, String type, String text) {
            var rows = (ArrayNode) data.withArray("activity");
            var row = rows.addObject();
            row.put("id", UUID.randomUUID().toString());
            row.put("at", Instant.now().toString());
            row.put("role", role);
            row.put("type", type);
            row.put("text", text);
            while (rows.size() > 160) rows.remove(0);
        }

        synchronized void message(String role, String text) {
            var rows = data.withArray("messages");
            rows.addObject()
                    .put("role", role)
                    .put("text", text)
                    .put("at", Instant.now().toString());
            while (rows.size() > 60) rows.remove(0);
        }
    }

    private final Path directory;
    private final Map<String, Project> projects = new ConcurrentHashMap<>();

    ProjectStore(Path directory) throws Exception {
        this.directory = directory.toAbsolutePath().normalize();
        Files.createDirectories(this.directory);
        try (var paths = Files.list(this.directory)) {
            for (var path :
                    paths.filter(p -> p.getFileName().toString().matches("[a-f0-9-]{36}\\.json"))
                            .limit(40)
                            .toList()) {
                if (Files.isSymbolicLink(path) || Files.size(path) > Json.MAX_BYTES) continue;
                var data = Json.parse(Files.readAllBytes(path));
                String id = Json.text(data, "id", 36);
                UUID.fromString(id);
                if (!path.getFileName().toString().equals(id + ".json"))
                    throw new IllegalArgumentException("项目文件身份不一致");
                var project = new Project(data);
                projects.put(id, project);
                if (!Set.of("idle", "failed", "cancelled", "interrupted")
                        .contains(data.path("status").asText())) {
                    data.put("status", "interrupted");
                    data.put("error", "上次协作已中断，未自动重放模型或工具调用");
                    if (data.path("workingDraft").isObject()) {
                        var draft = data.path("workingDraft");
                        installChapter(
                                project,
                                draft.path("chapter").asInt(),
                                Json.text(draft, "title", 160),
                                Json.text(draft, "manuscript", 20000),
                                "team.partial");
                        data.set("outline", draft.path("outline").deepCopy());
                        data.set("cast", draft.path("cast").deepCopy());
                        StoryDesign.remember(data, (ObjectNode) draft);
                        data.remove("workingDraft");
                    }
                    project.event("editor", "interrupted", "保留已有稿件；上次活动调用未自动恢复");
                    save(project);
                }
            }
        }
    }

    synchronized Project create(String title) throws Exception {
        if (projects.size() >= 40) throw new IllegalStateException("最多保存40个项目");
        var data = Json.object();
        data.put("id", UUID.randomUUID().toString());
        data.put(
                "title",
                title == null || title.isBlank()
                        ? "未命名的故事"
                        : title.strip().substring(0, Math.min(80, title.strip().length())));
        data.put("stage", 0);
        data.put("status", "idle");
        data.put("question", QUESTIONS.get(0));
        data.put("revision", 0);
        data.put("selectedChapter", 1);
        data.put("updatedAt", Instant.now().toString());
        data.set(
                "brief",
                Json.object(
                        Map.of(
                                "theme",
                                "",
                                "chapters",
                                3,
                                "characters",
                                "",
                                "personality",
                                "",
                                "style",
                                "克制、具体，有画面感")));
        data.putArray("suggestions")
                .add("悬疑：一封寄给未来的信")
                .add("科幻：城市最后一位记忆修补师")
                .add("奇幻：以秘密换取通行的旅馆")
                .add("现实：一家即将打烊的深夜书店");
        data.putArray("outline");
        data.putArray("cast");
        data.putArray("versions");
        data.putArray("messages");
        data.putArray("activity");
        data.putObject("chapters");
        data.putObject("tools").put("research", true).put("code", true);
        data.putObject("usage")
                .put("spentTokens", 0)
                .put("reservedTokens", 0)
                .put("uncertainRequests", 0)
                .put("modelCalls", 0)
                .put("maxTokens", 500000);
        var project = new Project(data);
        project.message("editor", QUESTIONS.get(0));
        save(project);
        projects.put(data.path("id").textValue(), project);
        return project;
    }

    Project get(String id) {
        try {
            UUID.fromString(id);
        } catch (Exception e) {
            throw new IllegalArgumentException("项目不存在");
        }
        var project = projects.get(id);
        if (project == null) throw new IllegalArgumentException("项目不存在");
        return project;
    }

    List<ObjectNode> list() {
        return projects.values().stream()
                .map(Project::copy)
                .sorted(
                        Comparator.comparing(
                                p -> p.path("updatedAt").asText(), Comparator.reverseOrder()))
                .toList();
    }

    void save(Project project) throws Exception {
        synchronized (project) {
            byte[] bytes;
            String id;
            synchronized (project) {
                project.data.put("updatedAt", Instant.now().toString());
                bytes = Json.bytes(project.data);
                id = project.data.path("id").textValue();
            }
            if (bytes.length > Json.MAX_BYTES)
                throw new IllegalStateException("项目超过1MiB保存上限，请导出并新建项目");
            var temporary = Files.createTempFile(directory, ".project-", ".tmp");
            try {
                try (var file = FileChannel.open(temporary, StandardOpenOption.WRITE)) {
                    var buffer = ByteBuffer.wrap(bytes);
                    while (buffer.hasRemaining()) file.write(buffer);
                    file.force(true);
                }
                Files.move(
                        temporary,
                        directory.resolve(id + ".json"),
                        StandardCopyOption.ATOMIC_MOVE,
                        StandardCopyOption.REPLACE_EXISTING);
            } finally {
                Files.deleteIfExists(temporary);
            }
        }
    }

    static void installChapter(
            Project project, int chapter, String title, String manuscript, String source) {
        if (chapter < 1
                || chapter > 12
                || title.length() > 160
                || manuscript.isBlank()
                || manuscript.length() > 40000) throw new IllegalArgumentException("章节内容无效");
        long revision = project.data.path("revision").asLong() + 1;
        project.data.put("revision", revision);
        var value =
                Json.object(
                        Map.of(
                                "number",
                                chapter,
                                "title",
                                title,
                                "manuscript",
                                manuscript,
                                "revision",
                                revision,
                                "source",
                                source,
                                "at",
                                Instant.now().toString()));
        ((ObjectNode) project.data.get("chapters")).set(Integer.toString(chapter), value);
        project.data.withArray("versions").add(value.deepCopy());
        while (project.data.withArray("versions").size() > 24)
            project.data.withArray("versions").remove(0);
    }
}
