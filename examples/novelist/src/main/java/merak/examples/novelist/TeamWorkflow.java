package merak.examples.novelist;

import com.fasterxml.jackson.databind.node.*;
import merak.*;
import merak.agent.*;
import merak.api.*;
import merak.graph.*;
import merak.model.*;
import merak.external.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

/** Child agents, tools and bounded repair branches remain inside one original Merak run. */
final class TeamWorkflow {
    private final MerakEngine engine;
    private final ModelGateway gateway;
    private final NovelTools tools;

    TeamWorkflow(MerakEngine engine, ModelGateway gateway, NovelTools tools) {
        this.engine = engine;
        this.gateway = gateway;
        this.tools = tools;
    }

    JobHandle interview(ProjectStore.Project project, ObjectNode input) {
        var role = new Invocation(project, Role.EDITOR);
        role.story.set(input);
        return engine.submit(AgentJobs.job("novel.interview", role.definition, input(role, input)));
    }

    JobHandle write(ProjectStore.Project project, ObjectNode input) {
        var graph = ActorAgentGraph.builder();
        boolean reuseDesign = StoryDesign.reusable(input);
        if (reuseDesign) {
            graph.node(
                    "brief",
                    List.of(),
                    () ->
                            context -> {
                                var state = input.deepCopy();
                                state.put("round", 1);
                                context.setOutput("story", Json.values(state).asMap());
                            });
        } else {
            var planner = new Invocation(project, Role.PLANNER);
            var characters = new Invocation(project, Role.CHARACTERS);
            var plan = planner.declaration("planning");
            var cast = characters.declaration("characters");
            graph.fanOutNode(
                            "planning",
                            List.of(),
                            plan,
                            () -> context -> planner.start(context, plan, input.deepCopy()))
                    .fanOutNode(
                            "characters",
                            List.of(),
                            cast,
                            () -> context -> characters.start(context, cast, input.deepCopy()))
                    .node(
                            "brief",
                            List.of("planning", "characters"),
                            () ->
                                    context -> {
                                        var planned = output(context.input("planning"));
                                        var designed = output(context.input("characters"));
                                        var outline = planned.path("outline");
                                        int expected =
                                                input.path("brief").path("chapters").asInt(3);
                                        if (!outline.isArray() || outline.size() != expected)
                                            throw new IllegalArgumentException("策划返回的章节数与已确认设定不一致");
                                        for (int i = 0; i < outline.size(); i++)
                                            if (outline.get(i).path("number").asInt() != i + 1)
                                                throw new IllegalArgumentException("策划返回的章节编号不连续");
                                        var state = input.deepCopy();
                                        state.set("outline", outline);
                                        state.set("cast", designed.path("cast"));
                                        state.set("designBasis", input.path("brief").deepCopy());
                                        state.put("round", 1);
                                        context.setOutput("story", Json.values(state).asMap());
                                    });
        }
        var finishes = new ArrayList<String>();
        for (int round = 1; round <= 3; round++) {
            int number = round;
            String draftId = "draft." + number,
                    reviewId = "review." + number,
                    decideId = "decide." + number,
                    finishId = "finish." + number,
                    previous = number == 1 ? "brief" : "decide." + (number - 1);
            var writer = new Invocation(project, Role.WRITER);
            var reviewer = new Invocation(project, Role.REVIEWER);
            var draft = writer.declaration(draftId);
            var review = reviewer.declaration(reviewId);
            finishes.add(finishId);
            graph.fanOutNode(
                            draftId,
                            List.of(previous),
                            draft,
                            () ->
                                    context -> {
                                        var state =
                                                Json.object(
                                                        context.input(previous)
                                                                .require("story", Map.class));
                                        state.put("round", number);
                                        writer.start(context, draft, state);
                                    })
                    .fanOutNode(
                            reviewId,
                            List.of(draftId),
                            review,
                            () ->
                                    context -> {
                                        var state =
                                                Json.object(
                                                        context.input(draftId)
                                                                .require("story", Map.class));
                                        var generated = output(context.input(draftId));
                                        state.put(
                                                "manuscript",
                                                generated.path("manuscript").asText());
                                        state.put("title", generated.path("title").asText());
                                        synchronized (project) {
                                            project.data.set("workingDraft", state.deepCopy());
                                        }
                                        project.usageChanged.run();
                                        reviewer.start(context, review, state);
                                    })
                    .controlledNode(
                            decideId,
                            List.of(draftId, reviewId),
                            NodeControls.branch(
                                    number < 3
                                            ? Map.of(
                                                    "finish",
                                                    finishId,
                                                    "again",
                                                    "draft." + (number + 1))
                                            : Map.of("finish", finishId)),
                            () ->
                                    context -> {
                                        var critique = output(context.input(reviewId));
                                        var state =
                                                Json.object(
                                                        context.input(reviewId)
                                                                .require("story", Map.class));
                                        state.set("review", critique);
                                        state.put(
                                                "feedback",
                                                critique.path("revisionBrief").asText());
                                        state.put("round", number);
                                        context.setOutput("story", Json.values(state).asMap());
                                        boolean enough =
                                                critique.path("score").asInt() >= 85
                                                        && critique.path("issues").isEmpty();
                                        project.event(
                                                "reviewer",
                                                "review.completed",
                                                "第"
                                                        + number
                                                        + "轮审校："
                                                        + critique.path("score").asInt()
                                                        + "分");
                                        context.selectBranches(
                                                Set.of(enough || number == 3 ? "finish" : "again"));
                                    })
                    .node(
                            finishId,
                            List.of(decideId),
                            () ->
                                    context -> {
                                        context.setResult(
                                                "story",
                                                context.input(decideId)
                                                        .require("story", Map.class));
                                        context.setResult("rounds", number);
                                    });
        }
        graph.controlledNode(
                "deliver",
                finishes,
                NodeControls.join(JoinPolicy.ANY_SUCCESS),
                () ->
                        context ->
                                context.input(context.joinWinner().orElseThrow())
                                        .asMap()
                                        .forEach(context::setResult));
        project.event(
                "editor",
                "plan",
                reuseDesign
                        ? "复用已确认的大纲与人物，由作者写作、审校检查；最多进行两次修订"
                        : "结构策划与人物设计并行，再由作者写作、审校检查；最多进行两次修订");
        return engine.submit(
                MerakJob.of("novel.team", graph.build()).withTimeout(Duration.ofMinutes(15)));
    }

    private static ObjectNode output(Values values) {
        return Json.object(AgentResult.from(values).output().asMap());
    }

    private static AgentInput input(Invocation role, ObjectNode story) {
        var context = story.deepCopy();
        context.remove(List.of("designBasis", "refreshDesign"));
        if (role.role == Role.EDITOR) {
            context.remove(List.of("manuscript", "previousChapters", "review", "feedback"));
        }
        return new AgentInput(
                "根据系统规定完成本角色任务，遵守story中的已确认设定和本次用户要求。",
                List.of(
                        new AgentMessage(
                                AgentMessage.Source.ARTIFACT,
                                Values.of("story", Json.values(context).asMap()))));
    }

    private final class Invocation {
        final ProjectStore.Project project;
        final Role role;
        final AtomicReference<ObjectNode> story = new AtomicReference<>(Json.object());
        final AgentDefinition definition;

        Invocation(ProjectStore.Project project, Role role) {
            this.project = project;
            this.role = role;
            var registry =
                    tools.registry(
                            project,
                            story::get,
                            text ->
                                    project.event(
                                            role.name().toLowerCase(Locale.ROOT), "tool", text));
            var allowed = new LinkedHashSet<TaskReference>();
            allowed.add(NovelTools.INSPECT);
            if (role == Role.PLANNER || role == Role.REVIEWER) allowed.add(NovelTools.SEARCH);
            if (role == Role.REVIEWER) allowed.add(NovelTools.VERIFY);
            var limits =
                    AgentLimits.defaults().toBuilder()
                            .maxTurns(8)
                            .maxToolCalls(6)
                            .maxCallsPerTurn(2)
                            .maxParallelTools(2)
                            .maxInFlightRequests(3)
                            .maxTokens(262144)
                            .modelTokenReservation(32768)
                            .modelTimeout(Duration.ofSeconds(100))
                            .deadline(Duration.ofMinutes(10))
                            .maxApprovalWait(Duration.ofMinutes(3))
                            .build();
            var model =
                    new GatewayModelClient(
                            meter(project, role), CallOptions.within(Duration.ofSeconds(95)));
            definition =
                    new AgentDefinition(
                            new TaskReference("novel." + role.name().toLowerCase(Locale.ROOT), "1"),
                            model,
                            Values.of("role", role.name().toLowerCase(Locale.ROOT)),
                            role.prompt(),
                            registry,
                            allowed,
                            Set.of("novel.tools"),
                            role.schema(),
                            limits,
                            merak.agent.ToolAuthorizationPolicy.declaredScopes(),
                            java.util.Optional.empty());
        }

        FanOutDefinition declaration(String name) {
            var child =
                    AgentJobs.graph(definition, "novel." + name)
                            .withOutputMapping(
                                    Map.of(
                                            "agent",
                                            ValueBinding.required(
                                                    ValueReference.result(
                                                            "agent.result", "agent"))));
            return new FanOutDefinition(
                    name,
                    child,
                    new FanOutLimits(1, 2, 16, 1, 524288, 524288),
                    FanOutDefinition.FailurePolicy.FAIL_FAST,
                    FanOutDefinition.ResultMode.SINGLE_CHILD);
        }

        void start(MerakTaskContext context, FanOutDefinition declaration, ObjectNode state) {
            story.set(state.deepCopy());
            context.setOutput("story", Json.values(state).asMap());
            project.event(
                    role.name().toLowerCase(Locale.ROOT), "role.started", role.label + "开始工作");
            context.requestFanOut(
                    new FanOutRequest(
                            declaration.name(),
                            List.of(
                                    new FanOutItem(
                                            "agent",
                                            Values.of(
                                                    "agentInput",
                                                    input(this, state).toValues().asMap())))));
        }
    }

    private ModelGateway meter(ProjectStore.Project project, Role role) {
        return (request, options) -> {
            long reserved = request.reservedTokens();
            synchronized (project) {
                var usage = (ObjectNode) project.data.get("usage");
                if (usage.path("spentTokens").asLong()
                                + usage.path("reservedTokens").asLong()
                                + reserved
                        > usage.path("maxTokens").asLong())
                    throw new RejectedExecutionException("项目token预算不足");
                usage.put("reservedTokens", usage.path("reservedTokens").asLong() + reserved);
                usage.put("modelCalls", usage.path("modelCalls").asInt() + 1);
            }
            var trace = new ModelCallTrace(project, role, request, options.operationKey());
            ExternalCall<ModelResponse> call;
            try {
                call = gateway.execute(request, options);
            } catch (RuntimeException error) {
                trace.finish(null, error, false);
                synchronized (project) {
                    var usage = (ObjectNode) project.data.get("usage");
                    usage.put("reservedTokens", usage.path("reservedTokens").asLong() - reserved);
                }
                throw error;
            }
            var actual =
                    call.completion()
                            .thenApply(response -> enforceProgress(request, response))
                            .whenComplete(
                                    (response, error) -> {
                                        trace.finish(response, error, true);
                                        synchronized (project) {
                                            var usage = (ObjectNode) project.data.get("usage");
                                            if (error == null) {
                                                usage.put(
                                                        "reservedTokens",
                                                        usage.path("reservedTokens").asLong()
                                                                - reserved);
                                                usage.put(
                                                        "spentTokens",
                                                        Math.addExact(
                                                                usage.path("spentTokens").asLong(),
                                                                Math.addExact(
                                                                        response.usage()
                                                                                .inputTokens(),
                                                                        response.usage()
                                                                                .outputTokens())));
                                            } else
                                                usage.put(
                                                        "uncertainRequests",
                                                        usage.path("uncertainRequests").asInt()
                                                                + 1);
                                        }
                                        project.usageChanged.run();
                                        if (response != null) {
                                            String plan =
                                                    response.action()
                                                                    instanceof
                                                                    AgentAction.Continue step
                                                            ? String.valueOf(
                                                                    step.context()
                                                                            .get("plan")
                                                                            .orElse(""))
                                                            : response.action()
                                                                            instanceof
                                                                            AgentAction.Finish
                                                                                            finish
                                                                    ? String.valueOf(
                                                                            finish.output()
                                                                                    .get("plan")
                                                                                    .orElse(""))
                                                                    : "";
                                            if (!plan.isBlank())
                                                project.event(
                                                        role.name().toLowerCase(Locale.ROOT),
                                                        "plan",
                                                        plan.substring(
                                                                0, Math.min(500, plan.length())));
                                        }
                                    });
            return new ExternalCall<>() {
                public CompletionStage<ModelResponse> result() {
                    return call.result().thenApply(response -> enforceProgress(request, response));
                }

                public CompletionStage<ModelResponse> completion() {
                    return actual;
                }

                public CompletionStage<Void> settled() {
                    return call.settled();
                }

                public boolean cancel() {
                    return call.cancel();
                }
            };
        };
    }

    private static ModelResponse enforceProgress(ModelRequest request, ModelResponse response) {
        if (!(response.action() instanceof AgentAction.Continue current)
                || current.context().get("plan").isEmpty()
                || request.context().isEmpty()) {
            return response;
        }
        var previous = request.context().get(request.context().size() - 1);
        if (previous.source() == AgentMessage.Source.ASSISTANT
                && previous.content().get("plan").isPresent()) {
            return new ModelResponse(new AgentAction.Fail("MODEL_REPEATED_PLAN"), response.usage());
        }
        return response;
    }
}
