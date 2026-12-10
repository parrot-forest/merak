import com.fasterxml.jackson.databind.ObjectMapper;
import merak.runtime.BackendId;
import merak.runtime.RuntimeConfiguration;
import merak.runtime.control.ControlCapacity;
import merak.runtime.spi.CellContext;
import merak.runtime.spi.CellHandler;
import merak.runtime.spi.CellRef;
import merak.runtime.spi.RuntimeBackendProvider;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;

/** 持续热点控制邮箱、低频邮箱、停止和迟到通知的真实后端公平性测量。 */
public final class ControlFairnessBaseline {
    private static final int COLD_CELLS = 8;
    private static final long PULSE_NANOS = TimeUnit.MILLISECONDS.toNanos(100);
    private static final Object HOT = new Object();
    private static final Object STOP_HOT = new Object();
    private static final Object CHILD_STOPPED = new Object();

    private record Probe(long scheduled, long published, CompletableFuture<Void> completed) {}

    private record TurnProbe(CompletableFuture<Long> processed) {}

    private static void check(boolean condition, String detail) {
        if (!condition) {
            throw new IllegalStateException(detail);
        }
    }

    private static CellRef<Object> startChild(
            CellContext<Object> parent,
            String name,
            merak.runtime.spi.CellFactory<Object> factory) {
        try (var placement = parent.prepareChild(CHILD_STOPPED)) {
            return placement.start(factory, name);
        }
    }

    public static void main(String[] arguments) throws Exception {
        Path output = Path.of(arguments[0]);
        Files.createDirectory(output);
        long seconds = Long.parseLong(arguments[1]);
        check(seconds > 0, "Duration must be positive");
        var backend = BackendId.valueOf(System.getProperty("merak.qualification.backend"));
        var provider =
                ServiceLoader.load(RuntimeBackendProvider.class).stream()
                        .map(ServiceLoader.Provider::get)
                        .filter(value -> value.descriptor().id() == backend)
                        .findFirst()
                        .orElseThrow();
        var report = new LinkedHashMap<String, Object>();
        report.put("success", false);
        report.put("pid", ProcessHandle.current().pid());
        report.put("started_at", Instant.now().toString());
        QualificationRuntime.recordControl(report, provider);
        var configuration = new RuntimeConfiguration(backend, Set.of(backend), 1, 1024, 64, 64);
        report.put("configuration", configuration);
        var initialized = new CountDownLatch(COLD_CELLS + 1);
        var hotStopped = new CompletableFuture<Void>();
        var hotRetired = new CompletableFuture<Void>();
        var continueHot = new AtomicBoolean(true);
        var ready = new CompletableFuture<List<CellRef<Object>>>();
        var hotMessages = new AtomicLong();
        var turnProbeTarget = new java.util.concurrent.atomic.AtomicReference<CellRef<Object>>();
        var turnObserved = new CompletableFuture<Long>();
        var ownerViolations = new AtomicInteger();
        var activeOwners = new AtomicInteger();
        var maxParallelOwners = new AtomicInteger();
        var latencies = new ConcurrentLinkedQueue<Long>();
        var generatorLags = new ConcurrentLinkedQueue<Long>();
        var samples = new ArrayList<Map<String, Object>>();
        var system =
                provider.<Object>start(
                        context -> {
                            var children = new ArrayList<CellRef<Object>>();
                            children.add(
                                    startChild(
                                            context,
                                            "hot",
                                            hotContext -> {
                                                initialized.countDown();
                                                var owner = new AtomicBoolean();
                                                return new CellHandler<>() {
                                                    @Override
                                                    public void onMessage(Object message) {
                                                        if (!owner.compareAndSet(false, true)) {
                                                            ownerViolations.incrementAndGet();
                                                        }
                                                        int active = activeOwners.incrementAndGet();
                                                        maxParallelOwners.accumulateAndGet(
                                                                active, Math::max);
                                                        try {
                                                            hotContext.assertOwner();
                                                            long processed =
                                                                    hotMessages.incrementAndGet();
                                                            if (processed == 1) {
                                                                turnProbeTarget
                                                                        .get()
                                                                        .tell(
                                                                                new TurnProbe(
                                                                                        turnObserved));
                                                            }
                                                            long until = System.nanoTime() + 10_000;
                                                            while (System.nanoTime() < until) {
                                                                Thread.onSpinWait();
                                                            }
                                                            if (continueHot.get()) {
                                                                hotContext.self().tell(HOT);
                                                            }
                                                        } finally {
                                                            activeOwners.decrementAndGet();
                                                            owner.set(false);
                                                        }
                                                    }

                                                    @Override
                                                    public void onStop() {
                                                        hotStopped.complete(null);
                                                    }
                                                };
                                            }));
                            for (int index = 0; index < COLD_CELLS; index++) {
                                children.add(
                                        startChild(
                                                context,
                                                "cold-" + index,
                                                coldContext -> {
                                                    initialized.countDown();
                                                    var owner = new AtomicBoolean();
                                                    return new CellHandler<>() {
                                                        @Override
                                                        public void onMessage(Object message) {
                                                            if (!owner.compareAndSet(false, true)) {
                                                                ownerViolations.incrementAndGet();
                                                            }
                                                            int active =
                                                                    activeOwners.incrementAndGet();
                                                            maxParallelOwners.accumulateAndGet(
                                                                    active, Math::max);
                                                            try {
                                                                coldContext.assertOwner();
                                                                if (message
                                                                        instanceof
                                                                        TurnProbe turnProbe) {
                                                                    turnProbe
                                                                            .processed()
                                                                            .complete(
                                                                                    hotMessages
                                                                                            .get());
                                                                    return;
                                                                }
                                                                var probe = (Probe) message;
                                                                latencies.add(
                                                                        System.nanoTime()
                                                                                - probe
                                                                                        .scheduled());
                                                                generatorLags.add(
                                                                        probe.published()
                                                                                - probe
                                                                                        .scheduled());
                                                                probe.completed().complete(null);
                                                            } finally {
                                                                activeOwners.decrementAndGet();
                                                                owner.set(false);
                                                            }
                                                        }

                                                        @Override
                                                        public void onStop() {}
                                                    };
                                                }));
                            }
                            ready.complete(List.copyOf(children));
                            return new CellHandler<>() {
                                @Override
                                public void onMessage(Object message) {
                                    if (message == STOP_HOT) {
                                        continueHot.set(false);
                                        context.stop(children.get(0));
                                    } else if (message == CHILD_STOPPED) {
                                        hotRetired.complete(null);
                                    }
                                }

                                @Override
                                public void onStop() {}
                            };
                        },
                        "fairness-" + backend.name().toLowerCase(),
                        configuration,
                        new ControlCapacity(64));
        try {
            var children = ready.get(5, TimeUnit.SECONDS);
            check(initialized.await(5, TimeUnit.SECONDS), "Control cells were not initialized");
            long initializationDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (system.statistics().controlTraffic().processingMessages() != 0
                    || system.statistics().controlTraffic().queuedWakeups() != 0
                    || system.statistics().inFlightControlTurns() != 0) {
                check(
                        System.nanoTime() < initializationDeadline,
                        "Control initialization did not drain");
                Thread.sleep(1);
            }
            var hot = children.get(0);
            turnProbeTarget.set(children.get(1));
            hot.tell(HOT);
            long firstTurn = turnObserved.get(5, TimeUnit.SECONDS);
            check(
                    firstTurn == configuration.eventsPerTurn(),
                    "Actual hot turn did not yield at its configured limit");
            report.put("actual_first_hot_turn_messages", firstTurn);
            var completions = new ArrayList<CompletableFuture<Void>>();
            long start = System.nanoTime();
            long pulses = seconds * 10;
            for (long pulse = 0; pulse < pulses; pulse++) {
                long scheduled = start + pulse * PULSE_NANOS;
                long remaining;
                while ((remaining = scheduled - System.nanoTime()) > 0) {
                    LockSupport.parkNanos(Math.min(remaining, 100_000));
                }
                for (int index = 1; index <= COLD_CELLS; index++) {
                    var completed = new CompletableFuture<Void>();
                    completions.add(completed);
                    children.get(index).tell(new Probe(scheduled, System.nanoTime(), completed));
                }
                var sample = new LinkedHashMap<String, Object>();
                sample.put("elapsed_nanos", System.nanoTime() - start);
                sample.put("hot_messages", hotMessages.get());
                sample.put("backend", system.statistics());
                samples.add(sample);
            }
            CompletableFuture.allOf(completions.toArray(CompletableFuture[]::new))
                    .get(15, TimeUnit.SECONDS);
            long windowEnd = start + TimeUnit.SECONDS.toNanos(seconds);
            long windowRemaining;
            while ((windowRemaining = windowEnd - System.nanoTime()) > 0) {
                LockSupport.parkNanos(Math.min(windowRemaining, 100_000));
            }
            long elapsed = System.nanoTime() - start;
            try (var late = hot.reserve()) {
                long stopStart = System.nanoTime();
                system.tell(STOP_HOT);
                hotStopped.get(15, TimeUnit.SECONDS);
                hotRetired.get(15, TimeUnit.SECONDS);
                report.put("hot_stop_nanos", System.nanoTime() - stopStart);
                check(!late.publish(HOT), "Late notification reached a stopped cell");
                report.put("late_publish_rejected", true);
            }
            report.put("requested_seconds", seconds);
            report.put("elapsed_seconds", elapsed / 1e9);
            report.put("expected_cold_messages", pulses * COLD_CELLS);
            report.put("cold_latency_ns", List.copyOf(latencies));
            report.put("generator_lag_ns", List.copyOf(generatorLags));
            report.put("hot_messages", hotMessages.get());
            report.put("owner_violations", ownerViolations.get());
            report.put("max_parallel_owners", maxParallelOwners.get());
            report.put("samples", samples);
            report.put("events_per_turn_limit", configuration.eventsPerTurn());
            check(
                    latencies.size() == pulses * COLD_CELLS
                            && hotMessages.get() > 0
                            && ownerViolations.get() == 0
                            && maxParallelOwners.get() == 1,
                    "Control fairness correctness failed");
            report.put("success", true);
        } catch (Throwable failure) {
            report.put("error", failure.toString());
            throw failure;
        } finally {
            system.terminate();
            system.termination().toCompletableFuture().get(15, TimeUnit.SECONDS);
            var closed = system.statistics();
            report.put("closed_backend", closed);
            long threads =
                    Thread.getAllStackTraces().keySet().stream()
                            .filter(
                                    thread ->
                                            thread.isAlive()
                                                    && (thread.getName().startsWith("merak-")
                                                            || thread.getName()
                                                                    .startsWith("fairness-")))
                            .count();
            report.put("closed_merak_threads", threads);
            if (closed.controlTraffic().occupiedMessages() != 0
                    || closed.controlTraffic().occupiedWakeups() != 0
                    || threads != 0) {
                report.put("success", false);
            }
            report.put("finished_at", Instant.now().toString());
            new ObjectMapper()
                    .writerWithDefaultPrettyPrinter()
                    .writeValue(output.resolve("report.json").toFile(), report);
        }
    }
}
