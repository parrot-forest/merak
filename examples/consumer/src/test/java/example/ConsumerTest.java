package example;

import merak.api.MerakTaskContext;

import merak.MerakEngine;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(15)
class ConsumerTest {
    @Test
    void thePublishedJarWaitsForTheBoundGraphApprovalBeforeExecutingItsPlan() throws Exception {
        assertTrue(
                merak.agent.AgentGraphAuthorizationPolicy.class
                        .getResource("AgentGraphAuthorizationPolicy.class")
                        .toString()
                        .startsWith("jar:"));
        var result = AgentGraphApprovalExample.run();
        assertEquals(42, result.output().require("answer", Integer.class));
        assertEquals(2, result.usage().modelCalls());
        assertEquals(java.math.BigInteger.TEN, result.usage().spentTokens());
        var nested = AgentGraphApprovalExample.run(2);
        assertEquals(42, nested.output().require("answer", Integer.class));
        assertEquals(2, nested.usage().modelCalls());
        assertEquals(java.math.BigInteger.TEN, nested.usage().spentTokens());
    }

    @Test
    void thePublishedJarExecutesModelGeneratedTopologiesInAllFourModes() throws Exception {
        assertTrue(
                merak.agent.AgentGraphPolicy.class
                        .getResource("AgentGraphPolicy.class")
                        .toString()
                        .startsWith("jar:"));
        for (var mode : merak.api.GraphEvolutionMode.values())
            for (int count : java.util.List.of(1, 3, 9)) {
                var result = AgentRuntimeGraphExample.run(mode, count);
                assertEquals(
                        count * (count + 1) / 2, result.output().require("answer", Integer.class));
                assertEquals(2, result.usage().modelCalls());
                assertEquals(java.math.BigInteger.TEN, result.usage().spentTokens());
                assertTrue(result.usage().sealed());
            }
    }

    @org.junit.jupiter.api.Test
    void queuedPatchUsesOriginalOwnerConfirmationFromThePublishedJar() throws Exception {
        assertEquals(42, QueuedPatchExample.run());
    }

    @org.junit.jupiter.api.Test
    void heldControllerStopTransfersTheRegionUsingThePublishedJar() throws Exception {
        assertEquals(42, HeldControllerStopExample.run(false));
        assertEquals(42, HeldControllerStopExample.run(true));
    }

    @org.junit.jupiter.api.Test
    void explicitlyDeclaredWriteStopWorksFromThePublishedJar() throws Exception {
        for (int count : java.util.List.of(1, 3, 9))
            assertEquals(count * (count + 1) / 2, RuntimeStopExample.runWrite(count));
    }

    @Test
    void publishedJarStopsEventRetryAndChildWaitsBeforeReplacingTheirNodeGeneration()
            throws Exception {
        for (String mode : java.util.List.of("event", "retry", "child"))
            assertEquals(42, ControlStopExample.run(mode));
    }

    @Test
    void publishedJarConfirmsSdkStopBeforeReplacingTheOldGenerationWithARuntimePlan()
            throws Exception {
        for (int count : java.util.List.of(1, 3, 9))
            assertEquals(count * (count + 1) / 2, RuntimeStopExample.run(count));
    }

    @Test
    void publishedJarProtectsAnIndependentRegionWhileItsAsyncPlannerGeneratesNewStructure()
            throws Exception {
        for (int count : java.util.List.of(1, 3, 9))
            assertEquals(count * (count + 1) / 2, RuntimeRegionExample.run(count));
        assertTrue(
                merak.api.PreparedEvolution.class
                        .getProtectionDomain()
                        .getCodeSource()
                        .getLocation()
                        .getPath()
                        .endsWith(".jar"));
    }

    @Test
    void publishedJarRetrievesTwoSourcesAndSummarizesThroughTheOriginalAgentLoop()
            throws Exception {
        var result = AgentExamples.retrieveAndSummarize();
        assertEquals(2, result.output().require("sources", Integer.class));
        assertEquals(
                "Catalog material; Notes material",
                result.output().require("summary", String.class));
        assertEquals(2, result.usage().modelCalls());
    }

    @Test
    void publishedJarRunsParallelAgentToolsThenContinuesAnotherRound() throws Exception {
        var result = AgentExamples.parallelToolsThenContinue();
        assertEquals(42, result.output().require("answer", Integer.class));
        assertEquals(3, result.usage().modelCalls());
        assertEquals(2, result.usage().toolCalls());
    }

    @Test
    void publishedJarConsumesApprovalBeforeExecutingTheFrozenMockWrite() throws Exception {
        assertEquals(
                42,
                AgentExamples.approveAndExecuteMockTool()
                        .output()
                        .require("answer", Integer.class));
    }

    @Test
    void publishedJarWaitsForAnExactExternalEventWithoutHoldingActorOrWorker() throws Exception {
        assertEquals(42, EventWaitExample.run());
    }

    @Test
    void publishedJarExecutesExplicitBoundedLoopFromCodeWithOneActorPermit() throws Exception {
        for (int count : java.util.List.of(0, 1, 9))
            assertEquals(42, LoopExample.run(count, false));
    }

    @Test
    void publishedJarExecutesExactReferencedJsonLoopWithBoundedCarryHistory() throws Exception {
        for (int count : java.util.List.of(0, 1, 9)) assertEquals(42, LoopExample.run(count, true));
    }

    @Test
    void publishedJarExecutesBoundedDynamicChildrenFromCodeWithOneActorPermit() throws Exception {
        for (int count : java.util.List.of(0, 1, 7, 8, 9))
            assertEquals(count * (count + 1) / 2, FanOutExample.run(count, false));
    }

    @Test
    void publishedJarExecutesExactReferencedJsonChildTemplatesWithOneActorPermit()
            throws Exception {
        for (int count : java.util.List.of(0, 1, 7, 8, 9))
            assertEquals(count * (count + 1) / 2, FanOutExample.run(count, true));
    }

    @Test
    void publishedJarSupportsControlledJsonBranchesAndExplicitSkippedEdges() throws Exception {
        assertEquals(84, BranchJoinExample.run());
    }

    @Test
    void publishedJarSupportsExplicitFailureInputsWithoutPublishingFailedValues() throws Exception {
        assertEquals(42, BranchJoinExample.handleFailure());
    }

    @Test
    void publishedJarSupportsAsyncInsideDeclaredStrategyNodePipelines() throws Exception {
        assertEquals(42, AsyncStrategyExample.run(false));
    }

    @Test
    void publishedJarSupportsAsyncStrategyTasksFromVersionedJsonFactories() throws Exception {
        assertEquals(42, AsyncStrategyExample.run(true));
    }

    @Test
    void publishedJarExposesLateCleanupFailuresWithoutRewritingTheTerminalResult()
            throws Exception {
        assertEquals("late cleanup error", CleanupDiagnosticsExample.run());
    }

    @Test
    void publishedJarBoundsCumulativeAttemptRecordsBeforeInvokingTheNextFactory() throws Exception {
        assertEquals(42, AttemptAdmissionExample.run());
    }

    @Test
    void publishedJarBoundsExternalOperationsByCategoryUntilCancellationIsConfirmed()
            throws Exception {
        assertEquals(42, AsyncOperationAdmissionExample.run());
    }

    @Test
    void publishedJarEnforcesAsyncContinuationQueueTimeoutAndPreservesPendingCleanup()
            throws Exception {
        assertEquals(
                merak.api.AttemptTimeoutException.Phase.CONTINUATION_QUEUE,
                AsyncContinuationQueueExample.run());
    }

    @Test
    void publishedJarSupportsAsyncWaitWorkerReuseAndMixedPipelines() throws Exception {
        assertEquals(42, AsyncTaskExample.run());
    }

    @Test
    void publishedJarSupportsDeclaredNodeDeadlinesRetryAndPolicyAwarePublication()
            throws Exception {
        assertEquals(42, NodeExecutionPolicyExample.run());
    }

    @Test
    void publishedJarSupportsFullStrategyMetadataAndFrozenDeclaredNodeFactories() throws Exception {
        assertEquals(42, StrategyPublicationExample.run());
    }

    @Test
    void publishedJarSupportsGraphPublicationPinnedAliasesRollbackAndExactJsonReferences()
            throws Exception {
        assertEquals(42, GraphPublicationExample.run());
    }

    @Test
    void publishedJarSupportsInstanceExtensionSnapshotsAndLazyCompilationFactories()
            throws Exception {
        assertEquals(42, InstanceExtensionsExample.run());
    }

    @Test
    void publishedJarSupportsSchemaVersionOneBindingsAndExplicitOutputProjection()
            throws Exception {
        assertEquals(42, GraphBindingsExample.run());
    }

    @Test
    void publishedJarSupportsExactTaskVersionsAndConfigurationSchemas() throws Exception {
        assertEquals(42, VersionedTaskExample.run());
    }

    @Test
    void publishedJarSupportsGeneratedGraphsAndReadOnlyPlansWithBoundedResources()
            throws Exception {
        assertEquals(45, GeneratedGraphExample.run());
    }

    @Test
    void publishedJarContainsOnlyTheUnifiedEntryAndApi() throws Exception {
        var path =
                java.nio.file.Path.of(
                        MerakEngine.class
                                .getProtectionDomain()
                                .getCodeSource()
                                .getLocation()
                                .toURI());
        try (var jar = new java.util.jar.JarFile(path.toFile())) {
            assertEquals(
                    java.util.List.of("merak/MerakEngine.class"),
                    jar.stream()
                            .map(java.util.jar.JarEntry::getName)
                            .filter(name -> name.endsWith("Engine.class"))
                            .toList());
            for (String absent :
                    java.util.List.of(
                            "merak/graph/api/",
                            "merak/core/executor/",
                            "merak/core/job/Job.class",
                            "merak/core/job/JobStatus.class",
                            "merak/core/task/TaskContext.class")) {
                assertTrue(
                        jar.stream().noneMatch(entry -> entry.getName().startsWith(absent)),
                        absent);
            }
        }
    }

    @Test
    void strategyDagUsesTheSamePublishedEngine() throws Exception {
        assertEquals(42, StrategyDagExample.run());
        assertTrue(
                merak.MerakEngine.class
                        .getProtectionDomain()
                        .getCodeSource()
                        .getLocation()
                        .getPath()
                        .endsWith(".jar"));
    }

    @Test
    void legacyRoutingAndReadinessUseThePublishedUnifiedRuntime() throws Exception {
        assertEquals(168, StrategyControlsExample.run());
    }

    @Test
    void asyncWaitsDoNotOccupyTheWorkerSchedulingWindow() throws Exception {
        assertEquals(528, AsyncWindowExample.run());
    }

    @Test
    void usesPublishedJarWithOnlyPublicTransitiveDependencies() throws Exception {
        assertEquals(42, Main.run());
        assertTrue(
                MerakEngine.class
                        .getProtectionDomain()
                        .getCodeSource()
                        .getLocation()
                        .getPath()
                        .endsWith(".jar"));
        assertEquals(
                System.getProperty("merak.expectedJackson"),
                new com.fasterxml.jackson.databind.ObjectMapper().version().toString());
        assertTrue(
                org.slf4j.Logger.class
                        .getProtectionDomain()
                        .getCodeSource()
                        .getLocation()
                        .getPath()
                        .contains(
                                "slf4j-api-" + System.getProperty("merak.expectedSlf4j") + ".jar"));
        boolean host = Boolean.getBoolean("merak.hostVersions");
        for (String optional :
                java.util.List.of(
                        "com.google.common.collect.ImmutableList",
                        "org.apache.commons.lang3.StringUtils")) {
            if (host) assertNotNull(Class.forName(optional));
            else assertThrows(ClassNotFoundException.class, () -> Class.forName(optional));
        }
    }

    @Test
    void publishedJarProvidesBoundedRuntimeAndStorageMetricsWithoutIdentifierLabels()
            throws Exception {
        try (var engine = merak.MerakEngine.createAndStart()) {
            var graph =
                    merak.graph.ActorAgentGraph.builder()
                            .node(
                                    "node",
                                    java.util.List.of(),
                                    () -> context -> context.setResult("answer", 42))
                            .build();
            var handle = engine.submit(merak.api.MerakJob.of("metrics", graph));
            assertEquals(42, handle.await().result().get("answer", Integer.class).get());
            var metrics = engine.metrics();
            assertEquals(1, metrics.submissions());
            assertEquals(0, metrics.control().retries());
            assertEquals(0, metrics.storage().accepted());
            assertEquals(0, engine.storageStatistics().reserved());
            assertEquals(0, engine.resourceStatistics().admittedNodes());
            assertFalse(metrics.toString().contains(handle.id().toString()));
        }
    }

    @Test
    void publishedJarExecutesARuntimeGeneratedTopologyWithinTheOriginalEngine() throws Exception {
        assertTrue(
                merak.graph.GraphDocument.class
                        .getResource("GraphDocument.class")
                        .toString()
                        .startsWith("jar:"));
        assertTrue(
                merak.api.GraphEvolutionRequest.class
                        .getResource("GraphEvolutionRequest.class")
                        .toString()
                        .startsWith("jar:"));
        for (int count : java.util.List.of(1, 3, 9))
            assertEquals(count * (count + 1) / 2, RuntimeGraphExample.run(count));
    }

    @Test
    void publishedJarAtomicallyReplacesTheOriginalFutureRegionWithNewNodesAndBindings()
            throws Exception {
        assertTrue(
                merak.graph.GraphPatch.class
                        .getResource("GraphPatch.class")
                        .toString()
                        .startsWith("jar:"));
        assertTrue(
                merak.api.ScopeTopologySnapshot.class
                        .getResource("ScopeTopologySnapshot.class")
                        .toString()
                        .startsWith("jar:"));
        for (int count : java.util.List.of(1, 3, 9))
            assertEquals(count * (count + 1) / 2, RuntimePatchExample.run(count));
    }

    @Test
    void publishedJarExposesBoundedObservationAndCancellationWithoutInternalApis()
            throws Exception {
        var entered = new java.util.concurrent.CountDownLatch(1);
        var cancelled = new java.util.concurrent.CountDownLatch(1);
        var terminal = new java.util.concurrent.CountDownLatch(1);
        var graph =
                merak.graph.ActorAgentGraph.builder()
                        .node(
                                "external",
                                java.util.List.of(),
                                () ->
                                        context -> {
                                            context.onCancellation(cancelled::countDown);
                                            entered.countDown();
                                            new java.util.concurrent.CountDownLatch(1).await();
                                        })
                        .build();
        try (var engine =
                MerakEngine.createAndStart(
                        merak.MerakConfigurator.builder()
                                .workerThreads(2)
                                .queueCapacity(32)
                                .maxActiveJobs(8)
                                .build())) {
            var handle = engine.submit(merak.api.MerakJob.of("consumer_observation", graph));
            assertTrue(entered.await(5, java.util.concurrent.TimeUnit.SECONDS));
            try (var subscription =
                    handle.observe(
                            event -> {
                                assertEquals(handle.id(), event.runId());
                                if (event.kind() == merak.api.RunEvent.Kind.RUN_STATE
                                        && event.state().equals("CANCELLED")) terminal.countDown();
                            })) {
                assertTrue(handle.cancel());
                assertEquals(merak.api.MerakJobResult.Status.CANCELLED, handle.await().status());
                assertTrue(cancelled.await(5, java.util.concurrent.TimeUnit.SECONDS));
                assertTrue(terminal.await(5, java.util.concurrent.TimeUnit.SECONDS));
                assertTrue(handle.events().terminal());
                assertEquals(
                        handle.events().lastSequence(),
                        handle.identitySnapshot().orElseThrow().lastSequence());
                var observed =
                        handle.completion()
                                .thenApply(
                                        result ->
                                                result.status().name()
                                                        + "@"
                                                        + Thread.currentThread().getName())
                                .toCompletableFuture()
                                .get(2, java.util.concurrent.TimeUnit.SECONDS);
                assertTrue(observed.startsWith("CANCELLED@merak-callback-"));
            }
        }
    }
}
