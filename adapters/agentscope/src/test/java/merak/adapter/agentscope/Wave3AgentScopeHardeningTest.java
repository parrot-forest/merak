package merak.adapter.agentscope;

import static org.junit.jupiter.api.Assertions.*;

import io.agentscope.core.message.*;
import io.agentscope.core.model.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import merak.agent.*;
import merak.api.Values;
import merak.external.*;
import merak.external.executor.BoundedBlockingDispatcher;
import merak.graph.ConfigurationSchema;
import merak.graph.TaskReference;
import merak.model.JsonActionProtocol;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Flux;

/** Wave 3 verification for AgentScopeModelGateway: ThinkingBlock, snapshot linear bytes, usage, timeout. */
class Wave3AgentScopeHardeningTest {

    @Test
    void handlesThinkingBlocksLinearSnapshotBytesTrailingZeroUsageAndPropagatesTimeout()
            throws Exception {
        String action = AgentActionCodec.toJson(new AgentAction.Finish(Values.of("ok", true)));
        AtomicReference<Duration> observedTimeout = new AtomicReference<>();
        AtomicReference<Integer> observedMaxTokens = new AtomicReference<>();

        Model model =
                new Model() {
                    @Override
                    public String getModelName() {
                        return "reasoning-model";
                    }

                    @Override
                    public Flux<ChatResponse> stream(
                            List<Msg> messages, List<ToolSchema> tools, GenerateOptions options) {
                        observedTimeout.set(options.getExecutionConfig().getTimeout());
                        observedMaxTokens.set(options.getMaxTokens());
                        // Emit 30 cumulative snapshots (~50 KB each = 1.5 MB cumulative sum, but each snapshot < 1 MiB)
                        List<ChatResponse> chunks = new ArrayList<>();
                        chunks.add(
                                ChatResponse.builder()
                                        .content(List.of(ThinkingBlock.builder().thinking("reasoning...").build()))
                                        .build());
                        String pad = " ".repeat(40_000);
                        for (int i = 0; i < 30; i++) {
                            chunks.add(
                                    ChatResponse.builder()
                                            .content(List.of(TextBlock.builder().text(pad + action).build()))
                                            .usage(i == 29 ? new ChatUsage(12, 8, 0) : null)
                                            .build());
                        }
                        // Trailing flush chunk with zero usage MUST NOT overwrite real usage (12, 8)!
                        chunks.add(
                                ChatResponse.builder()
                                        .content(List.of())
                                        .usage(new ChatUsage(0, 0, 0))
                                        .build());
                        return Flux.fromIterable(chunks);
                    }
                };

        try (var dispatcher = BoundedBlockingDispatcher.platform(1, 0)) {
            var gateway =
                    AgentScopeModelGateway.jsonActions(
                            model,
                            dispatcher,
                            new JsonActionProtocol(100_000, (a, b) -> a + b),
                            AgentScopeModelGateway.TextMode.SNAPSHOTS);
            ModelRequest req =
                    new ModelRequest(
                            new TaskReference("agentscope.reasoning", "1"),
                            Values.of("maxOutputTokens", 4096),
                            "solve",
                            List.of(),
                            List.of(),
                            (long) Integer.MAX_VALUE + 5000L, // huge reservedTokens must not overflow int!
                            1000L,
                            ConfigurationSchema.anyObject(),
                            new AgentUsage(
                                    0, 0, 0, 0,
                                    java.math.BigInteger.ZERO,
                                    java.math.BigInteger.ZERO,
                                    java.math.BigInteger.ZERO,
                                    java.math.BigInteger.ZERO,
                                    false),
                            5,
                            5,
                            Values.empty());
            ModelResponse resp =
                    gateway.execute(req, CallOptions.within(Duration.ofSeconds(7)))
                            .completion()
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            assertEquals(Duration.ofSeconds(7), observedTimeout.get());
            assertEquals(4096, observedMaxTokens.get());
            assertEquals(12, resp.usage().inputTokens());
            assertEquals(8, resp.usage().outputTokens());
        }
    }
}
