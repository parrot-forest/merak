package merak.examples.novelist;

import com.fasterxml.jackson.databind.node.*;
import merak.*;
import merak.agent.*;
import merak.api.*;
import merak.model.ModelGateway;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Supplier;

final class NovelService implements AutoCloseable {
    final ProjectStore store;
    private final MerakEngine engine;
    private final TeamWorkflow workflow;
    private final Supplier<ModelSettings> settings;
    private final ExecutorService completion =
            new ThreadPoolExecutor(
                    2,
                    2,
                    0,
                    TimeUnit.MILLISECONDS,
                    new ArrayBlockingQueue<>(64),
                    r -> {
                        var thread = new Thread(r, "novelist-save");
                        thread.setDaemon(true);
                        return thread;
                    });

    NovelService(
            ProjectStore store,
            MerakEngine engine,
            ModelGateway gateway,
            NovelTools tools,
            Supplier<ModelSettings> settings) {
        this.store = store;
        this.engine = engine;
        this.workflow = new TeamWorkflow(engine, gateway, tools);
        this.settings = settings;
    }

    ObjectNode view(String id) {
        var project = store.get(id);
        var data = project.copy();
        var approvals = data.putArray("approvals");
        JobHandle handle;
        synchronized (project) {
            handle = project.handle;
        }
        if (handle != null)
            for (var wait : handle.waitSnapshots().values())
                if (wait.phase() == WaitSnapshot.Phase.WAITING
                        && wait.request().metadata().get("kind").equals(Optional.of("approval"))) {
                    var metadata = wait.request().metadata();
                    var row = approvals.addObject();
                    row.put("id", wait.waitId().toString());
                    row.put("contentHash", metadata.require("contentHash", String.class));
                    row.put("expiresAt", wait.expiresAt().toString());
                    row.set(
                            "action",
                            Json.MAPPER.valueToTree(metadata.get("action").orElseThrow()));
                }
        if (!approvals.isEmpty()) data.put("status", "waiting");
        data.put("model", settings.get().model());
        return data;
    }

    ObjectNode action(String id, ObjectNode action) throws Exception {
        var project = store.get(id);
        String requestedKind = Json.text(action, "kind", 20);
        String text = action.path("text").asText("").strip();
        if (text.length() > 6000) throw new IllegalArgumentException("消息超过6000字");
        synchronized (project) {
            if (project.handle != null) throw new IllegalStateException("当前协作尚未结束，请先取消或处理审批");
            project.usageChanged =
                    () -> {
                        try {
                            completion.execute(
                                    () -> {
                                        synchronized (project) {
                                            try {
                                                store.save(project);
                                            } catch (Exception e) {
                                                project.data.put("error", "用量保存失败，请保留本次页面记录");
                                            }
                                        }
                                    });
                        } catch (RejectedExecutionException ignored) {
                        }
                    };
            if (!settings.get().configured()) throw new IllegalStateException("请先配置模型连接");
            int stage = project.data.path("stage").asInt();
            String kind = resolveAction(requestedKind, text, stage);
            boolean write = kind.equals("write") || kind.equals("revise");
            if (!write && !Set.of("answer", "discuss").contains(kind))
                throw new IllegalArgumentException("未知操作");
            if (write && stage < 4) throw new IllegalArgumentException("请先完成主题、章节、角色和性格设定");
            if (!write && text.isBlank()) throw new IllegalArgumentException("请输入你的想法");
            int chapter =
                    action.path("chapter").asInt(project.data.path("selectedChapter").asInt(1));
            if (chapter < 1 || chapter > project.data.path("brief").path("chapters").asInt(3))
                throw new IllegalArgumentException("章节编号超出大纲");
            var story = story(project, chapter);
            story.put("request", text);
            story.put("mode", kind);
            if (action.has("refreshDesign") && !action.path("refreshDesign").isBoolean()) {
                throw new IllegalArgumentException("重新设计开关必须为布尔值");
            }
            story.put("refreshDesign", action.path("refreshDesign").asBoolean());
            story.put("currentField", stage < 4 ? ProjectStore.FIELDS.get(stage) : "ready");
            int next = kind.equals("answer") ? Math.min(4, stage + 1) : stage;
            story.put("nextField", next < 4 ? ProjectStore.FIELDS.get(next) : "ready");
            story.put("nextQuestion", ProjectStore.QUESTIONS.get(next));
            if (kind.equals("answer")
                    && stage < 4
                    && !ProjectStore.FIELDS.get(stage).equals("chapters"))
                ((ObjectNode) story.get("brief")).put(ProjectStore.FIELDS.get(stage), text);
            project.data.put("status", "running");
            project.data.remove("error");
            project.data.remove("workingDraft");
            project.data.put("selectedChapter", chapter);
            project.message(
                    "user",
                    text.isBlank()
                            ? (kind.equals("revise") ? "请根据审校意见修订本章" : "开始创作第" + chapter + "章")
                            : text);
            project.generation++;
            long generation = project.generation;
            try {
                var handle =
                        write ? workflow.write(project, story) : workflow.interview(project, story);
                project.handle = handle;
                project.data.put("runId", handle.id().toString());
                store.save(project);
                handle.completion()
                        .whenCompleteAsync(
                                (result, error) ->
                                        finish(
                                                project,
                                                generation,
                                                kind,
                                                stage,
                                                text,
                                                story,
                                                result,
                                                error),
                                completion);
            } catch (Exception error) {
                project.data.put("status", "failed");
                project.data.put("error", safe(error));
                project.handle = null;
                store.save(project);
                throw error;
            }
        }
        return view(id);
    }

    static String resolveAction(String kind, String text, int stage) {
        if (stage >= 4
                && kind.equals("discuss")
                && Set.of("开始写", "开始写吧", "开始创作", "开始创作吧").contains(text)) {
            return "write";
        }
        return kind;
    }

    private ObjectNode story(ProjectStore.Project project, int chapter) {
        var data = project.data;
        var story = Json.object();
        story.set("brief", data.path("brief").deepCopy());
        story.set("outline", data.path("outline").deepCopy());
        story.set("cast", data.path("cast").deepCopy());
        if (data.path("designBasis").isObject()) {
            story.set("designBasis", data.path("designBasis").deepCopy());
        }
        story.put("chapter", chapter);
        story.set("toolPermissions", data.path("tools").deepCopy());
        var manuscript = data.path("chapters").path(Integer.toString(chapter));
        story.put("manuscript", manuscript.path("manuscript").asText(""));
        story.put("title", manuscript.path("title").asText(""));
        var context = story.putArray("conversation");
        var messages = data.withArray("messages");
        for (int i = Math.max(0, messages.size() - 12); i < messages.size(); i++)
            context.add(messages.get(i).deepCopy());
        var previous = story.putArray("previousChapters");
        for (int i = Math.max(1, chapter - 2); i < chapter; i++)
            if (data.path("chapters").has(Integer.toString(i)))
                previous.add(data.path("chapters").path(Integer.toString(i)).deepCopy());
        if (data.has("review")) story.set("review", data.path("review").deepCopy());
        return story;
    }

    private void finish(
            ProjectStore.Project project,
            long generation,
            String kind,
            int stage,
            String text,
            ObjectNode story,
            MerakJobResult result,
            Throwable error) {
        synchronized (project) {
            if (project.generation != generation) return;
            try {
                project.handle = null;
                if (error != null || result == null || !result.isSucceed()) {
                    boolean cancelled =
                            result != null && result.status() == MerakJobResult.Status.CANCELLED;
                    project.data.put("status", cancelled ? "cancelled" : "failed");
                    project.data.put(
                            "error",
                            cancelled
                                    ? "协作已取消，保留上一个版本"
                                    : safe(error != null ? error : result.cause()));
                    project.event(
                            "editor",
                            cancelled ? "cancelled" : "failed",
                            project.data.path("error").asText());
                    if (project.data.path("workingDraft").isObject()) {
                        var draft = project.data.path("workingDraft");
                        ProjectStore.installChapter(
                                project,
                                draft.path("chapter").asInt(),
                                Json.text(draft, "title", 160),
                                Json.text(draft, "manuscript", 20000),
                                "team.partial");
                        project.data.set("outline", draft.path("outline").deepCopy());
                        project.data.set("cast", draft.path("cast").deepCopy());
                        StoryDesign.remember(project.data, (ObjectNode) draft);
                        project.message("editor", "本次审校未完成，已保留最后一份实际稿件。你可以继续编辑或重新发起修订。");
                    }
                } else if (kind.equals("write") || kind.equals("revise")) {
                    var generated = Json.object(result.result().require("story", Map.class));
                    var critique = generated.path("review");
                    ProjectStore.installChapter(
                            project,
                            generated.path("chapter").asInt(),
                            Json.text(generated, "title", 160),
                            Json.text(generated, "manuscript", 20000),
                            "team");
                    project.data.set("outline", generated.path("outline").deepCopy());
                    project.data.set("cast", generated.path("cast").deepCopy());
                    StoryDesign.remember(project.data, generated);
                    project.data.set("review", critique.deepCopy());
                    project.data.put("rounds", result.result().require("rounds", Integer.class));
                    project.data.put("status", "idle");
                    String reply =
                            critique.path("issues").isEmpty()
                                    ? "本章已完成审校。你想保留这版、调整细节，还是继续下一章？"
                                    : "已完成本次有界修订，审校仍保留"
                                            + critique.path("issues").size()
                                            + "条意见。你可以继续指定修改方向。";
                    project.message("editor", reply);
                    project.data.put("question", reply);
                    project.data
                            .putArray("suggestions")
                            .add("让人物的动机更鲜明")
                            .add("精简开场，增加冲突")
                            .add("保留这版，继续下一章");
                } else {
                    var output = Json.object(AgentResult.from(result.result()).output().asMap());
                    int next = stage;
                    if (kind.equals("answer") && stage < 4) {
                        if (stage == 1) {
                            if (output.has("chapterCount")) {
                                ((ObjectNode) project.data.get("brief"))
                                        .put("chapters", output.path("chapterCount").asInt());
                                next = 2;
                            }
                        } else {
                            String field = ProjectStore.FIELDS.get(stage);
                            ((ObjectNode) project.data.get("brief")).put(field, text);
                            next = stage + 1;
                            if (stage == 0 && project.data.path("title").asText().equals("未命名的故事"))
                                project.data.put(
                                        "title", text.substring(0, Math.min(24, text.length())));
                        }
                    }
                    project.data.put("stage", next);
                    project.data.put("status", "idle");
                    project.data.put("question", ProjectStore.QUESTIONS.get(next));
                    project.data.set("suggestions", output.path("suggestions").deepCopy());
                    project.message("editor", output.path("reply").asText());
                }
                project.data.remove("workingDraft");
                store.save(project);
            } catch (Exception failure) {
                project.data.put("status", "failed");
                project.data.put("error", safe(failure));
                try {
                    store.save(project);
                } catch (Exception ignored) {
                    project.data.put("error", "保存失败，请先导出稿件");
                }
            }
        }
    }

    void approve(String id, ObjectNode body) throws Exception {
        var project = store.get(id);
        JobHandle handle;
        synchronized (project) {
            handle = project.handle;
        }
        if (handle == null) throw new IllegalStateException("没有待处理的协作");
        var wait = handle.waitSnapshots().get(UUID.fromString(Json.text(body, "waitId", 36)));
        if (wait == null || wait.phase() != WaitSnapshot.Phase.WAITING)
            throw new IllegalStateException("审批已失效");
        String hash = Json.text(body, "contentHash", 128);
        if (!wait.request().metadata().get("contentHash").equals(Optional.of(hash)))
            throw new IllegalArgumentException("审批内容已变化");
        if (!body.path("approved").isBoolean()) throw new IllegalArgumentException("需要明确批准或拒绝");
        var receipt =
                handle.signal(
                                wait.event(
                                        UUID.randomUUID(),
                                        Values.copyOf(
                                                Map.of(
                                                        "approved",
                                                        body.path("approved").booleanValue(),
                                                        "contentHash",
                                                        hash))))
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
        if (receipt.status() != EventReceipt.Status.ACCEPTED)
            throw new IllegalStateException("审批未被接受");
        project.event(
                "user", "approval", body.path("approved").asBoolean() ? "已批准这次工具调用" : "已拒绝这次工具调用");
    }

    void cancel(String id) {
        var project = store.get(id);
        synchronized (project) {
            if (project.handle != null) project.handle.cancel();
        }
    }

    ObjectNode edit(String id, ObjectNode body) throws Exception {
        var project = store.get(id);
        synchronized (project) {
            if (project.handle != null) throw new IllegalStateException("请先结束当前协作再编辑");
            if (body.path("revision").asLong(-1) != project.data.path("revision").asLong())
                throw new IllegalStateException("稿件版本已变化，请刷新后重试");
            int chapter = body.path("chapter").asInt();
            ProjectStore.installChapter(
                    project,
                    chapter,
                    Json.text(body, "title", 160),
                    Json.text(body, "manuscript", 20000),
                    "user");
            store.save(project);
        }
        return view(id);
    }

    ObjectNode restore(String id, ObjectNode body) throws Exception {
        var project = store.get(id);
        synchronized (project) {
            if (project.handle != null) throw new IllegalStateException("请先结束当前协作");
            if (body.path("revision").asLong(-1) != project.data.path("revision").asLong())
                throw new IllegalStateException("版本冲突");
            long target = body.path("target").asLong(-1);
            for (var row : project.data.withArray("versions"))
                if (row.path("revision").asLong() == target) {
                    ProjectStore.installChapter(
                            project,
                            row.path("number").asInt(),
                            row.path("title").asText(),
                            row.path("manuscript").asText(),
                            "restore");
                    store.save(project);
                    return view(id);
                }
            throw new IllegalArgumentException("历史版本不存在");
        }
    }

    void preferences(String id, ObjectNode body) throws Exception {
        var project = store.get(id);
        synchronized (project) {
            if (project.handle != null
                    && body.fieldNames().hasNext()
                    && (body.has("theme")
                            || body.has("chapters")
                            || body.has("characters")
                            || body.has("personality")
                            || body.has("style"))) throw new IllegalStateException("请先结束协作再修改创作设定");
            var brief = (ObjectNode) project.data.get("brief");
            if (body.has("title")) project.data.put("title", Json.text(body, "title", 80));
            for (String field : List.of("theme", "characters", "personality", "style"))
                if (body.has(field))
                    brief.put(field, Json.text(body, field, field.equals("style") ? 500 : 6000));
            if (body.has("chapters")) {
                if (!body.path("chapters").isInt()
                        || body.path("chapters").asInt() < 1
                        || body.path("chapters").asInt() > 12)
                    throw new IllegalArgumentException("章节数为1至12");
                brief.put("chapters", body.path("chapters").asInt());
            }
            if (body.has("theme")
                    || body.has("chapters")
                    || body.has("characters")
                    || body.has("personality")) {
                int stage = 0;
                while (stage < 4
                        && (stage == 1
                                || !brief.path(ProjectStore.FIELDS.get(stage)).asText().isBlank()))
                    stage++;
                project.data.put("stage", stage);
                if (project.data.path("status").asText().equals("idle"))
                    project.data.put("question", ProjectStore.QUESTIONS.get(stage));
            }
            for (String flag : List.of("research", "code"))
                if (body.has(flag)) {
                    if (!body.get(flag).isBoolean()) throw new IllegalArgumentException("工具开关无效");
                    ((ObjectNode) project.data.get("tools")).put(flag, body.path(flag).asBoolean());
                }
            store.save(project);
        }
    }

    private String safe(Throwable error) {
        if (error == null) return "协作未完成";
        while (error.getCause() != null && error.getCause() != error) error = error.getCause();
        var message = String.valueOf(error.getMessage());
        if (message.equals("MODEL_REPEATED_PLAN")) {
            return "模型连续两次只返回计划，未产生实际进展，已停止以避免继续消耗用量。请调整要求后重试。";
        }
        String key = settings.get().apiKey();
        if (!key.isBlank()) message = message.replace(key, "[已隐藏]");
        return message.substring(0, Math.min(240, message.length()));
    }

    public void close() {
        for (var row : store.list()) {
            var project = store.get(row.path("id").asText());
            synchronized (project) {
                if (project.handle != null) {
                    project.data.put("status", "interrupted");
                    project.handle.cancel();
                }
                try {
                    store.save(project);
                } catch (Exception ignored) {
                }
            }
        }
        completion.shutdown();
        try {
            if (!completion.awaitTermination(5, TimeUnit.SECONDS)) completion.shutdownNow();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            completion.shutdownNow();
        }
    }
}
