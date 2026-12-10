package merak;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Modifier;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/** 正式API边界测试；历史签名不构成当前向后兼容要求。 */
class PublicApiContractTest {
    @Test
    void metricSnapshotsRequireTheCompleteCurrentContract() {
        assertEquals(1, merak.metrics.Metrics.Snapshot.class.getConstructors().length);
        assertEquals(1, merak.api.ObservationStatistics.class.getConstructors().length);
    }

    @Test
    void modelRequestsRequireExplicitBudgetAndGraphCapabilities() {
        assertEquals(1, merak.agent.ModelRequest.class.getConstructors().length);
        assertEquals(12, merak.agent.ModelRequest.class.getConstructors()[0].getParameterCount());
    }

    @Test
    void publicRuntimeDataHasOneCompleteConstructionContract() throws Exception {
        for (String name :
                List.of(
                        "merak.agent.AgentDefinition",
                        "merak.agent.AgentGraphPolicy",
                        "merak.agent.AgentLimits",
                        "merak.api.AsyncTaskContext",
                        "merak.api.GraphEvolutionRequest",
                        "merak.api.GraphEvolutionResult",
                        "merak.api.LoopRequest",
                        "merak.api.NodeIdentity",
                        "merak.api.PrepareEvolutionRequest",
                        "merak.api.PreparedEvolution",
                        "merak.api.RunEvent",
                        "merak.api.ScopeTopologySnapshot",
                        "merak.api.StopRecoveryRequest",
                        "merak.api.TaskCheckpointView",
                        "merak.api.TaskOutcome",
                        "merak.core.dag.StrategyNodeDeclaration",
                        "merak.graph.ActorAgentGraph$Node",
                        "merak.graph.FanOutDefinition",
                        "merak.graph.GraphBindingManifest$TaskContract",
                        "merak.graph.GraphEvolutionPolicy$Compiled",
                        "merak.graph.GraphEvolutionPolicy$CompiledPatch",
                        "merak.graph.GraphLimits",
                        "merak.graph.GraphPlan$FanOutPlan",
                        "merak.graph.GraphPlan$NodePlan",
                        "merak.graph.GraphPlan$TaskPlan",
                        "merak.graph.JsonGraphParser$Limits",
                        "merak.graph.TaskDescriptor")) {
            Class<?> type = Class.forName(name);
            var constructors = type.getConstructors();
            assertEquals(1, constructors.length, name);
            int fields = type.isRecord() ? type.getRecordComponents().length : 16;
            assertEquals(fields, constructors[0].getParameterCount(), name);
        }
    }

    @Test
    void runHandleHasNoPublicConstructionOrImplementationSelection() {
        assertTrue(merak.api.JobHandle.class.isInterface());
        assertEquals(0, merak.api.JobHandle.class.getConstructors().length);
    }

    @Test
    void configurationHasOneImmutableConstructionContract() {
        assertTrue(Modifier.isFinal(MerakConfigurator.class.getModifiers()));
        assertEquals(0, MerakConfigurator.class.getConstructors().length);
        assertTrue(
                Arrays.stream(MerakConfigurator.class.getDeclaredFields())
                        .filter(field -> !field.isSynthetic())
                        .allMatch(field -> Modifier.isFinal(field.getModifiers())));
        assertTrue(
                Arrays.stream(MerakConfigurator.class.getMethods())
                        .noneMatch(
                                method ->
                                        method.getName().startsWith("set")
                                                || method.getName().startsWith("get")
                                                        && method.getDeclaringClass()
                                                                != Object.class));
    }

    @Test
    void removedPlaceholdersCannotAppearInTheDeliveredClasspath() {
        for (String type :
                List.of(
                        "merak.ApplicationInfo",
                        "merak.core.engine.EngineApi",
                        "merak.core.store.StoreApi",
                        "merak.core.strategy.StrategyLoader",
                        "merak.core.strategy.StrategyManager",
                        "merak.extension.Extension",
                        "merak.api.MerakStatusInfo",
                        "merak.core.task.TaskFactory",
                        "merak.core.dsl.DSLParserCreate",
                        "merak.core.dag.DAGSchedulerCreate",
                        "merak.internal.ExtensionScope")) {
            assertThrows(
                    ClassNotFoundException.class,
                    () -> Class.forName(type, false, getClass().getClassLoader()),
                    type);
        }
    }

    @Test
    void taskMetadataHasNoUnusedApplicationPlaceholder() {
        var metadata = merak.core.job.JobContext.class;
        assertTrue(
                Arrays.stream(metadata.getDeclaredFields())
                        .noneMatch(field -> field.getName().equals("appInfo")));
        assertTrue(
                Arrays.stream(metadata.getMethods())
                        .noneMatch(
                                method ->
                                        method.getName().equals("getAppInfo")
                                                || method.getName().equals("setAppInfo")));
    }

    @Test
    void engineAndHandleSignaturesDoNotExposeActorTypes() {
        for (Class<?> type : List.of(MerakEngine.class, merak.api.JobHandle.class)) {
            for (var method : type.getDeclaredMethods()) {
                if (!Modifier.isPublic(method.getModifiers())) {
                    continue;
                }
                assertFalse(method.toGenericString().contains("akka."), method.toString());
            }
        }
    }
}
