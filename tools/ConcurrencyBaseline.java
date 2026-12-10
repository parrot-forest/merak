import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.management.OperatingSystemMXBean;
import com.sun.management.ThreadMXBean;
import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.AsyncTask;
import merak.api.AsyncTaskContext;
import merak.api.MerakJob;
import merak.api.TaskOutcome;
import merak.api.Values;
import merak.graph.ActorAgentGraph;

import java.io.BufferedWriter;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

/**
 * 同输入 DAG 的端到端并发对照。线程基线只实现依赖与结果，不冒充完整可靠运行时。
 * 需要 JDK21；负载只使用本机受限模拟 I/O，不访问真实供应商。
 */
public final class ConcurrencyBaseline {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int WORKERS = 4;
    private static final int IO_LIMIT = 128;
    private static final int ADMISSION_LIMIT = 256;
    private static final long IO_MILLIS = 5;
    private static final OperatingSystemMXBean OPERATING_SYSTEM =
            (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
    private static final ThreadMXBean THREADS = (ThreadMXBean) ManagementFactory.getThreadMXBean();

    private enum Mode {
        MERAK_RUNTIME,
        FUTURE_ASYNC,
        FUTURE_PLATFORM,
        FUTURE_VIRTUAL
    }

    private record Fixture(String name, int[][] parents, boolean cpu, boolean io) {
        long value(int index, long incoming) {
            long result = incoming + index + 1L;
            if (cpu) {
                for (int step = 0; step < 24000; step++) {
                    result = (result ^ (result << 13)) + step * 31L;
                }
            }
            return result;
        }

        int[] leaves() {
            boolean[] parent = new boolean[parents.length];
            for (int[] dependencies : parents) {
                for (int dependency : dependencies) {
                    parent[dependency] = true;
                }
            }
            return java.util.stream.IntStream.range(0, parents.length)
                    .filter(index -> !parent[index])
                    .toArray();
        }

        long expected() {
            long[] values = new long[parents.length];
            for (int index = 0; index < parents.length; index++) {
                long sum = 0;
                for (int dependency : parents[index]) {
                    sum += values[dependency];
                }
                values[index] = value(index, sum);
            }
            return Arrays.stream(leaves()).mapToLong(index -> values[index]).sum();
        }
    }

    /** 所有实现共享相同的外部调用并发和排队合同。每个实现独立持有其驱动实例。 */
    private static final class IoDriver implements AutoCloseable {
        private final Mode mode;
        private final ScheduledThreadPoolExecutor timer = new ScheduledThreadPoolExecutor(2);
        private final ExecutorService blocking;
        private final ArrayDeque<Runnable> queue = new ArrayDeque<>();
        private int active;
        private int peak;

        IoDriver(Mode mode) {
            this.mode = mode;
            this.blocking =
                    mode == Mode.FUTURE_VIRTUAL
                            ? Executors.newVirtualThreadPerTaskExecutor()
                            : mode == Mode.FUTURE_PLATFORM
                                    ? Executors.newFixedThreadPool(IO_LIMIT)
                                    : null;
            timer.setRemoveOnCancelPolicy(true);
        }

        CompletionStage<Long> request(long value) {
            var result = new CompletableFuture<Long>();
            Runnable start =
                    () -> {
                        Runnable finish =
                                () -> {
                                    result.complete(value);
                                    release();
                                };
                        if (blocking == null) {
                            timer.schedule(finish, IO_MILLIS, TimeUnit.MILLISECONDS);
                        } else {
                            blocking.execute(
                                    () -> {
                                        try {
                                            Thread.sleep(IO_MILLIS);
                                        } catch (InterruptedException stopped) {
                                            Thread.currentThread().interrupt();
                                            result.completeExceptionally(stopped);
                                        } finally {
                                            if (!result.isDone()) {
                                                result.complete(value);
                                            }
                                            release();
                                        }
                                    });
                        }
                    };
            synchronized (this) {
                if (active == IO_LIMIT) {
                    if (queue.size() >= 65536) {
                        return CompletableFuture.failedFuture(
                                new RejectedExecutionException("I/O queue capacity"));
                    }
                    queue.add(start);
                    return result;
                }
                active++;
                peak = Math.max(peak, active);
            }
            start.run();
            return result;
        }

        private void release() {
            Runnable next;
            synchronized (this) {
                next = queue.poll();
                if (next == null) {
                    active--;
                }
            }
            if (next != null) {
                next.run();
            }
        }

        synchronized int peak() {
            return peak;
        }

        synchronized boolean empty() {
            return active == 0 && queue.isEmpty();
        }

        @Override
        public void close() throws Exception {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            while (!empty() && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            if (!empty()) {
                throw new IllegalStateException("I/O resources remain");
            }
            timer.shutdown();
            if (blocking != null) {
                blocking.shutdown();
                if (!blocking.awaitTermination(15, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Blocking workers remain");
                }
            }
            if (!timer.awaitTermination(15, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Timer workers remain");
            }
        }
    }

    private static final class Backend implements AutoCloseable {
        private final Mode mode;
        private final ExecutorService workers = Executors.newFixedThreadPool(WORKERS);
        private final IoDriver io;
        private final MerakEngine engine;
        private final Semaphore admission = new Semaphore(ADMISSION_LIMIT);
        private final Map<String, ActorAgentGraph> graphs = new LinkedHashMap<>();

        Backend(Mode mode, List<Fixture> fixtures) {
            this.mode = mode;
            io = new IoDriver(mode);
            engine =
                    mode == Mode.MERAK_RUNTIME
                            ? MerakEngine.createAndStart(
                                    QualificationRuntime.configure(
                                            MerakConfigurator.builder()
                                                    .workerThreads(WORKERS)
                                                    .maxActiveJobs(256)
                                                    .queueCapacity(256)
                                                    .maxMaterializedNodes(512)
                                                    .eventHistoryCapacity(32)
                                                    .build()))
                            : null;
            if (engine != null) {
                for (Fixture fixture : fixtures) {
                    graphs.put(fixture.name(), graph(fixture));
                }
            }
        }

        private ActorAgentGraph graph(Fixture fixture) {
            var builder = ActorAgentGraph.builder();
            for (int index = 0; index < fixture.parents().length; index++) {
                int node = index;
                List<String> dependencies =
                        Arrays.stream(fixture.parents()[index])
                                .mapToObj(parent -> "n" + parent)
                                .toList();
                if (fixture.io()) {
                    builder.node(
                            "n" + index,
                            dependencies,
                            () ->
                                    new AsyncTask() {
                                        @Override
                                        public CompletionStage<TaskOutcome> executeAsync(
                                                AsyncTaskContext context) {
                                            long sum = 0;
                                            for (String dependency : dependencies) {
                                                sum +=
                                                        context.input(dependency)
                                                                .require("v", Long.class);
                                            }
                                            return io.request(fixture.value(node, sum))
                                                    .thenApply(
                                                            value ->
                                                                    new TaskOutcome(
                                                                            Values.of("v", value),
                                                                            Values.empty(),
                                                                            java.util.Optional
                                                                                    .empty(),
                                                                            java.util.Optional
                                                                                    .empty(),
                                                                            java.util.Optional
                                                                                    .empty(),
                                                                            java.util.Optional
                                                                                    .empty(),
                                                                            java.util.Optional
                                                                                    .empty()));
                                        }
                                    });
                } else {
                    builder.node(
                            "n" + index,
                            dependencies,
                            () ->
                                    context -> {
                                        long sum = 0;
                                        for (String dependency : dependencies) {
                                            sum +=
                                                    context.input(dependency)
                                                            .require("v", Long.class);
                                        }
                                        context.setOutput("v", fixture.value(node, sum));
                                    });
                }
            }
            var leaves = Arrays.stream(fixture.leaves()).mapToObj(index -> "n" + index).toList();
            builder.node(
                    "finish",
                    leaves,
                    () ->
                            context -> {
                                long sum = 0;
                                for (String dependency : leaves) {
                                    sum += context.input(dependency).require("v", Long.class);
                                }
                                context.setResult("v", sum);
                            });
            return builder.build();
        }

        CompletionStage<Long> submit(Fixture fixture) {
            if (!admission.tryAcquire()) {
                return CompletableFuture.failedFuture(
                        new RejectedExecutionException("Workflow admission capacity"));
            }
            CompletionStage<Long> result;
            try {
                if (engine != null) {
                    result =
                            engine.submit(
                                            MerakJob.of(
                                                            "load." + fixture.name(),
                                                            graphs.get(fixture.name()))
                                                    .withTimeout(Duration.ofSeconds(45)))
                                    .completion()
                                    .thenApply(
                                            value -> {
                                                if (!value.isSucceed()) {
                                                    throw new IllegalStateException(
                                                            String.valueOf(value.cause()));
                                                }
                                                return value.result().require("v", Long.class);
                                            });
                } else {
                    result = futureGraph(fixture);
                }
            } catch (Throwable error) {
                admission.release();
                return CompletableFuture.failedFuture(error);
            }
            return result.whenComplete((value, error) -> admission.release());
        }

        private CompletionStage<Long> futureGraph(Fixture fixture) {
            var nodes = new ArrayList<CompletableFuture<Long>>();
            for (int index = 0; index < fixture.parents().length; index++) {
                int node = index;
                var dependencies =
                        Arrays.stream(fixture.parents()[index]).mapToObj(nodes::get).toList();
                var ready = CompletableFuture.allOf(dependencies.toArray(CompletableFuture[]::new));
                nodes.add(
                        ready.thenComposeAsync(
                                ignored -> {
                                    long incoming =
                                            dependencies.stream()
                                                    .mapToLong(CompletableFuture::join)
                                                    .sum();
                                    long value = fixture.value(node, incoming);
                                    return fixture.io()
                                            ? io.request(value)
                                            : CompletableFuture.completedFuture(value);
                                },
                                workers));
            }
            var leaves = Arrays.stream(fixture.leaves()).mapToObj(nodes::get).toList();
            return CompletableFuture.allOf(leaves.toArray(CompletableFuture[]::new))
                    .thenApplyAsync(
                            ignored -> leaves.stream().mapToLong(CompletableFuture::join).sum(),
                            workers);
        }

        Map<String, Object> resources() {
            var result = new LinkedHashMap<String, Object>();
            result.put("ioPeak", io.peak());
            result.put("ioEmpty", io.empty());
            result.put("admissionAvailable", admission.availablePermits());
            if (engine != null) {
                result.put("engine", engine.resourceStatistics());
                result.put("metrics", engine.metrics());
                result.put("runtime", engine.runtimeStatistics());
            }
            return result;
        }

        @Override
        public void close() throws Exception {
            if (engine != null) {
                engine.close();
            }
            workers.shutdown();
            if (!workers.awaitTermination(15, TimeUnit.SECONDS)) {
                throw new IllegalStateException("DAG workers remain");
            }
            io.close();
            if (admission.availablePermits() != ADMISSION_LIMIT) {
                throw new IllegalStateException("Workflow permits remain");
            }
        }
    }

    private record Completed(
            long scheduled, long started, long finished, boolean rejected, String error) {}

    private record Observation(long cpu, long allocated, long collections, long gcMillis) {
        static Observation capture() {
            long allocated = THREADS.getTotalThreadAllocatedBytes();
            if (allocated < 0) {
                throw new IllegalStateException("Total JVM allocation counter is disabled");
            }
            long collections =
                    ManagementFactory.getGarbageCollectorMXBeans().stream()
                            .mapToLong(bean -> Math.max(0, bean.getCollectionCount()))
                            .sum();
            long gcMillis =
                    ManagementFactory.getGarbageCollectorMXBeans().stream()
                            .mapToLong(bean -> Math.max(0, bean.getCollectionTime()))
                            .sum();
            return new Observation(
                    OPERATING_SYSTEM.getProcessCpuTime(), allocated, collections, gcMillis);
        }
    }

    private static final class Measurement {
        private final Backend backend;
        private final Fixture fixture;
        private final long expected;
        private final ArrayBlockingQueue<Completed> completed = new ArrayBlockingQueue<>(65536);
        private final ArrayList<Long> latencies = new ArrayList<>();
        private final ArrayList<Long> allLatencies = new ArrayList<>();
        private final ArrayList<Long> rejectionLatencies = new ArrayList<>();
        private final BufferedWriter raw;
        private int submitted;
        private int received;
        private int failed;
        private int rejected;
        private String firstError;
        private long maximumGeneratorLag;

        Measurement(Backend backend, Fixture fixture, Path rawPath) throws Exception {
            this.backend = backend;
            this.fixture = fixture;
            expected = fixture.expected();
            raw = Files.newBufferedWriter(rawPath);
            raw.write("scheduled_to_end_ns,submit_to_end_ns,generator_lag_ns,status\n");
        }

        void submit(long scheduled) {
            long started = System.nanoTime();
            submitted++;
            backend.submit(fixture)
                    .whenComplete(
                            (value, error) -> {
                                String failure =
                                        error == null && value != expected
                                                ? "Wrong result"
                                                : error == null ? null : error.toString();
                                boolean refused =
                                        failure != null
                                                && (failure.contains("RejectedExecution")
                                                        || failure.contains("capacity")
                                                        || failure.contains("Capacity"));
                                if (!completed.offer(
                                        new Completed(
                                                scheduled,
                                                started,
                                                System.nanoTime(),
                                                refused,
                                                failure))) {
                                    throw new IllegalStateException(
                                            "Harness completion queue overflow");
                                }
                            });
        }

        void receive(boolean wait) throws Exception {
            var next = wait ? completed.poll(50, TimeUnit.SECONDS) : completed.poll();
            if (next == null) {
                if (wait) {
                    throw new IllegalStateException("Harness drain deadline");
                }
                return;
            }
            received++;
            long latency = next.finished() - next.scheduled();
            allLatencies.add(latency);
            maximumGeneratorLag = Math.max(maximumGeneratorLag, next.started() - next.scheduled());
            if (next.error() == null) {
                latencies.add(latency);
            } else {
                if (next.rejected()) {
                    rejected++;
                    rejectionLatencies.add(latency);
                } else {
                    failed++;
                }
                if (firstError == null) {
                    firstError = next.error();
                }
            }
            raw.write(
                    latency
                            + ","
                            + (next.finished() - next.started())
                            + ","
                            + (next.started() - next.scheduled())
                            + ","
                            + (next.error() == null
                                    ? "ok"
                                    : next.rejected() ? "rejected" : "failed")
                            + "\n");
        }

        Map<String, Object> run(long durationMillis, int concurrency, int rate) throws Exception {
            var before = Observation.capture();
            int[] peakThreads = {THREADS.getThreadCount()};
            long[] peakHeap = {usedHeap()};
            long[] peakControlTraffic = new long[6];
            var sampler = new ScheduledThreadPoolExecutor(1);
            sampler.scheduleAtFixedRate(
                    () -> {
                        peakThreads[0] = Math.max(peakThreads[0], THREADS.getThreadCount());
                        peakHeap[0] = Math.max(peakHeap[0], usedHeap());
                        if (backend.engine != null
                                && Boolean.getBoolean("merak.load.sampleControlTraffic")) {
                            for (var statistics :
                                    backend.engine.runtimeStatistics().backends().values()) {
                                var traffic = statistics.controlTraffic();
                                long[] values = {
                                    traffic.reservedMessages(),
                                    traffic.queuedMessages(),
                                    traffic.processingMessages(),
                                    traffic.reservedWakeups(),
                                    traffic.queuedWakeups(),
                                    traffic.runningWakeups()
                                };
                                for (int index = 0; index < values.length; index++) {
                                    peakControlTraffic[index] =
                                            Math.max(peakControlTraffic[index], values[index]);
                                }
                            }
                        }
                    },
                    0,
                    20,
                    TimeUnit.MILLISECONDS);
            long start = System.nanoTime();
            long deadline = start + TimeUnit.MILLISECONDS.toNanos(durationMillis);
            try {
                if (rate == 0) {
                    while (System.nanoTime() < deadline) {
                        while (submitted - received < concurrency && System.nanoTime() < deadline) {
                            submit(System.nanoTime());
                        }
                        receive(true);
                    }
                } else {
                    long count = durationMillis * rate / 1000;
                    for (long index = 0; index < count; index++) {
                        long scheduled = start + index * 1_000_000_000L / rate;
                        long remaining;
                        while ((remaining = scheduled - System.nanoTime()) > 0) {
                            LockSupport.parkNanos(Math.min(remaining, 200_000));
                        }
                        while (!completed.isEmpty()) {
                            receive(false);
                        }
                        submit(scheduled);
                    }
                }
                while (received < submitted) {
                    receive(true);
                }
            } finally {
                raw.close();
                sampler.shutdownNow();
                sampler.awaitTermination(5, TimeUnit.SECONDS);
            }
            long elapsed = System.nanoTime() - start;
            var after = Observation.capture();
            Collections.sort(latencies);
            Collections.sort(allLatencies);
            Collections.sort(rejectionLatencies);
            var row = new LinkedHashMap<String, Object>();
            row.put("mode", backend.mode.name());
            row.put("fixture", fixture.name());
            row.put("nodes", fixture.parents().length + 1);
            row.put("load", rate == 0 ? "closed" : "open");
            row.put("concurrency", concurrency);
            row.put("offeredRatePerSecond", rate);
            row.put("measurementMillis", durationMillis);
            row.put("elapsedMillis", elapsed / 1e6);
            row.put("submitted", submitted);
            row.put("succeeded", latencies.size());
            row.put("rejected", rejected);
            row.put("failed", failed);
            row.put("firstError", firstError);
            row.put("throughputPerSecond", latencies.size() * 1e9 / elapsed);
            row.put("p50Millis", percentile(latencies, 0.50) / 1e6);
            row.put("p95Millis", percentile(latencies, 0.95) / 1e6);
            row.put("p99Millis", percentile(latencies, 0.99) / 1e6);
            row.put("latencyPopulation", "successful-requests");
            row.put("allRequestsP50Millis", percentile(allLatencies, 0.50) / 1e6);
            row.put("allRequestsP95Millis", percentile(allLatencies, 0.95) / 1e6);
            row.put("allRequestsP99Millis", percentile(allLatencies, 0.99) / 1e6);
            row.put("rejectedRequestsP95Millis", percentile(rejectionLatencies, 0.95) / 1e6);
            row.put("maximumGeneratorLagMillis", maximumGeneratorLag / 1e6);
            row.put("cpuNanos", after.cpu() - before.cpu());
            row.put(
                    "estimatedTotalAllocatedBytes",
                    Math.max(0, after.allocated() - before.allocated()));
            row.put("gcCollections", after.collections() - before.collections());
            row.put("gcMillis", after.gcMillis() - before.gcMillis());
            row.put("peakPlatformThreads", peakThreads[0]);
            row.put("peakHeapBytes", peakHeap[0]);
            row.put(
                    "controlTrafficSamplingEnabled",
                    Boolean.getBoolean("merak.load.sampleControlTraffic"));
            if (Boolean.getBoolean("merak.load.sampleControlTraffic"))
                row.put(
                        "sampledControlTrafficPeaks",
                        Map.of(
                                "reservedMessages",
                                peakControlTraffic[0],
                                "queuedMessages",
                                peakControlTraffic[1],
                                "processingMessages",
                                peakControlTraffic[2],
                                "reservedWakeups",
                                peakControlTraffic[3],
                                "queuedWakeups",
                                peakControlTraffic[4],
                                "runningWakeups",
                                peakControlTraffic[5]));
            row.put("resources", backend.resources());
            if (received != submitted) {
                throw new IllegalStateException("Measurement correctness failure: " + row);
            }
            return row;
        }
    }

    private static long usedHeap() {
        return Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory();
    }

    private static long percentile(List<Long> values, double quantile) {
        return values.isEmpty() ? 0 : values.get((int) Math.ceil(values.size() * quantile) - 1);
    }

    private static Fixture chain(String name, int nodes, boolean cpu, boolean io) {
        int[][] parents = new int[nodes][];
        for (int index = 0; index < nodes; index++) {
            parents[index] = index == 0 ? new int[0] : new int[] {index - 1};
        }
        return new Fixture(name, parents, cpu, io);
    }

    private static List<Fixture> fixtures() {
        int[][] wide = new int[64][];
        for (int index = 0; index < wide.length; index++) {
            wide[index] = new int[0];
        }
        return List.of(
                chain("tiny", 1, false, false),
                chain("chain8", 8, false, false),
                chain("deep128", 128, false, false),
                new Fixture("wide64", wide, false, false),
                chain("cpu8", 8, true, false),
                chain("io8", 8, false, true),
                new Fixture("io-wide64", wide, false, true));
    }

    private static void warmup(Backend backend, Fixture fixture) throws Exception {
        var pending = new ArrayList<CompletableFuture<Long>>();
        for (int index = 0; index < 128; index++) {
            pending.add(backend.submit(fixture).toCompletableFuture());
        }
        CompletableFuture.allOf(pending.toArray(CompletableFuture[]::new))
                .get(45, TimeUnit.SECONDS);
        for (var value : pending) {
            if (value.join() != fixture.expected()) {
                throw new IllegalStateException("Warmup result mismatch");
            }
        }
    }

    public static void main(String[] arguments) throws Exception {
        if (arguments.length < 3) {
            throw new IllegalArgumentException("output durationMillis order [quick]");
        }
        Path output = Path.of(arguments[0]);
        Files.createDirectory(output);
        long duration = Long.parseLong(arguments[1]);
        int order = Integer.parseInt(arguments[2]);
        boolean quick = arguments.length > 3 && arguments[3].equals("quick");
        var fixtures = fixtures();
        var modes = new ArrayList<>(List.of(Mode.values()));
        Collections.rotate(modes, -Math.floorMod(order, modes.size()));
        THREADS.setThreadAllocatedMemoryEnabled(true);
        var measurements = new ArrayList<Map<String, Object>>();
        var report = new LinkedHashMap<String, Object>();
        report.put("success", false);
        report.put("pid", ProcessHandle.current().pid());
        report.put("started_at", java.time.Instant.now().toString());
        report.put("allocation_counter", "JDK21_ALL_THREADS_APPROXIMATE_TOTAL");
        report.put("javaVersion", System.getProperty("java.version"));
        report.put("cpuCount", Runtime.getRuntime().availableProcessors());
        report.put("heapMaxBytes", Runtime.getRuntime().maxMemory());
        report.put("workerThreads", WORKERS);
        report.put("ioConcurrency", IO_LIMIT);
        report.put("workflowAdmission", ADMISSION_LIMIT);
        report.put("ioMillis", IO_MILLIS);
        report.put("order", modes);
        report.put("measurements", measurements);
        report.put(
                "limits",
                List.of(
                        "Future baselines implement DAG dependency and result only, not full Merak reliability semantics.",
                        "Closed-loop latency has coordinated omission; open-loop uses scheduled arrival time.",
                        "Allocation is the JDK21 approximate total for all threads, including virtual and terminated threads.",
                        "Peak heap is sampled used heap, not retained heap or a leak verdict.",
                        "Simulated bounded I/O is not production network capacity."));
        int sequence = 0;
        try {
            for (Mode mode : modes) {
                try (var backend = new Backend(mode, fixtures)) {
                    if (backend.engine != null) QualificationRuntime.record(report, backend.engine);
                    var selected = quick ? List.of(fixtures.get(0), fixtures.get(5)) : fixtures;
                    for (Fixture fixture : selected) {
                        warmup(backend, fixture);
                        for (int concurrency : quick ? new int[] {1, 32} : new int[] {1, 32, 256}) {
                            var row =
                                    new Measurement(
                                                    backend,
                                                    fixture,
                                                    output.resolve(
                                                            "latency-" + sequence++ + ".csv"))
                                            .run(duration, concurrency, 0);
                            measurements.add(row);
                            System.out.println(
                                    mode
                                            + " "
                                            + fixture.name()
                                            + " c="
                                            + concurrency
                                            + " throughput="
                                            + row.get("throughputPerSecond"));
                        }
                    }
                    Fixture asynchronous = fixtures.get(5);
                    for (int rate : quick ? new int[] {500, 20000} : new int[] {500, 5000, 20000}) {
                        measurements.add(
                                new Measurement(
                                                backend,
                                                asynchronous,
                                                output.resolve("latency-" + sequence++ + ".csv"))
                                        .run(duration, 0, rate));
                    }
                }
            }
            boolean correct =
                    measurements.stream()
                            .allMatch(
                                    row ->
                                            ((Number) row.get("failed")).intValue() == 0
                                                    && ((Number) row.get("succeeded")).intValue()
                                                            > 0);
            report.put("success", correct);
        } catch (Throwable failure) {
            report.put("error", failure.toString());
            throw failure;
        } finally {
            long remaining =
                    Thread.getAllStackTraces().keySet().stream()
                            .filter(
                                    thread ->
                                            thread.isAlive()
                                                    && thread.getName().startsWith("merak-"))
                            .count();
            report.put("closed_merak_threads", remaining);
            if (remaining != 0) report.put("success", false);
            JSON.writerWithDefaultPrettyPrinter()
                    .writeValue(output.resolve("report.json").toFile(), report);
        }
        if (!Boolean.TRUE.equals(report.get("success"))) {
            throw new IllegalStateException("Some measurements failed; raw results retained");
        }
    }
}
