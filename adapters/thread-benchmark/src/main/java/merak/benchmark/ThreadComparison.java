package merak.benchmark;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import merak.*;
import merak.api.*;
import merak.graph.ActorAgentGraph;
import merak.external.*;
import merak.external.executor.BoundedBlockingDispatcher;
import merak.external.virtual.VirtualBlockingDispatcher;
import java.lang.management.ManagementFactory;
import java.net.*;
import java.net.http.*;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;

/** 可重复的本机实验，不作为生产容量规划依据。 */
public final class ThreadComparison {
    private static final int COUNT = 192, WAIT_MS = 20;
    private static final MerakConfigurator CONFIGURATION =
            MerakConfigurator.builder()
                    .workerThreads(4)
                    .queueCapacity(2048)
                    .maxActiveJobs(512)
                    .maxMaterializedNodes(256)
                    .completionThreads(4)
                    .build();
    private static final AtomicLong SINK = new AtomicLong();
    private static final Semaphore COMPUTE_LIMIT = new Semaphore(4);
    private static volatile Object escapedMonitor;
    private static final com.sun.management.OperatingSystemMXBean CPU =
            (com.sun.management.OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();
    private static final List<String> MODES =
            List.of(
                    "worker-blocking",
                    "platform-8",
                    "virtual-8",
                    "native-8",
                    "platform-64",
                    "virtual-64",
                    "native-64",
                    "virtual-64-monitor");
    private static final CallOptions OPTIONS = CallOptions.within(Duration.ofSeconds(20));

    private static long percentile(List<Long> data, int p) {
        var values = new ArrayList<>(data);
        values.sort(Long::compare);
        return values.isEmpty() ? 0 : values.get((values.size() - 1) * p / 100);
    }

    private static TaskOutcome answer() {
        return TaskOutcome.result(Values.of("answer", 1));
    }

    private static void compute() {
        COMPUTE_LIMIT.acquireUninterruptibly();
        try {
            long n = 17;
            for (int i = 0; i < 1_000_000; i++) n = (n ^ (n << 13)) + i * 31L;
            SINK.addAndGet(n);
        } finally {
            COMPUTE_LIMIT.release();
        }
    }

    private static void eventually(java.util.function.BooleanSupplier condition) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > end)
                throw new IllegalStateException("Resources did not settle");
            Thread.sleep(2);
        }
    }

    private static final class LocalHttp implements AutoCloseable {
        final HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        final ExecutorService workers = Executors.newFixedThreadPool(64);
        final HttpClient client =
                HttpClient.newBuilder()
                        .version(HttpClient.Version.HTTP_1_1)
                        .connectTimeout(Duration.ofSeconds(5))
                        .build();
        final AtomicInteger active = new AtomicInteger(), peak = new AtomicInteger();

        LocalHttp() throws Exception {
            server.setExecutor(workers);
            server.createContext(
                    "/work",
                    exchange -> {
                        peak.accumulateAndGet(active.incrementAndGet(), Math::max);
                        try {
                            Thread.sleep(WAIT_MS);
                            byte[] body = {49};
                            exchange.sendResponseHeaders(200, body.length);
                            try (var out = exchange.getResponseBody()) {
                                out.write(body);
                            }
                        } catch (InterruptedException e) {
                            Thread.currentThread().interrupt();
                        } finally {
                            active.decrementAndGet();
                            exchange.close();
                        }
                    });
            server.start();
        }

        HttpRequest request() {
            return HttpRequest.newBuilder(
                            URI.create(
                                    "http://127.0.0.1:" + server.getAddress().getPort() + "/work"))
                    .timeout(Duration.ofSeconds(15))
                    .GET()
                    .build();
        }

        TaskOutcome send() throws Exception {
            var response = client.send(request(), HttpResponse.BodyHandlers.ofByteArray());
            if (response.statusCode() != 200) throw new IllegalStateException("HTTP failure");
            return answer();
        }

        public void close() {
            server.stop(0);
            workers.shutdownNow();
            client.close();
        }
    }

    /** Benchmark control only: bounded asynchronous FIFO, no blocking semaphore on business workers. */
    private static final class NativeControl {
        final LocalHttp http;
        final int limit;
        final ArrayDeque<CompletableFuture<TaskOutcome>> queue = new ArrayDeque<>();
        int active, peak;

        NativeControl(LocalHttp http, int limit) {
            this.http = http;
            this.limit = limit;
        }

        synchronized CompletionStage<TaskOutcome> call() {
            if (active + queue.size() >= COUNT) throw new RejectedExecutionException();
            var f = new CompletableFuture<TaskOutcome>();
            queue.add(f);
            drain();
            return f;
        }

        synchronized void drain() {
            while (active < limit && !queue.isEmpty()) {
                var result = queue.remove();
                active++;
                peak = Math.max(peak, active);
                http.client
                        .sendAsync(http.request(), HttpResponse.BodyHandlers.ofByteArray())
                        .whenComplete(
                                (response, failure) -> {
                                    synchronized (this) {
                                        active--;
                                        drain();
                                    }
                                    if (failure != null) result.completeExceptionally(failure);
                                    else if (response.statusCode() != 200)
                                        result.completeExceptionally(
                                                new IllegalStateException("HTTP failure"));
                                    else result.complete(answer());
                                });
            }
        }

        synchronized boolean idle() {
            return active == 0 && queue.isEmpty();
        }
    }

    private static Map<String, Object> measure(LocalHttp http, String mode, boolean cpu, int round)
            throws Exception {
        int limit = mode.contains("64") ? 64 : 8;
        BlockingDispatcher dispatcher =
                mode.startsWith("virtual")
                        ? VirtualBlockingDispatcher.create(limit, COUNT)
                        : BoundedBlockingDispatcher.platform(limit, COUNT);
        var nativeControl = new NativeControl(http, limit);
        var externalActive = new AtomicInteger();
        var externalPeak = new AtomicInteger();
        BlockingCall<TaskOutcome> operation =
                () -> {
                    externalPeak.accumulateAndGet(externalActive.incrementAndGet(), Math::max);
                    try {
                        if (cpu) {
                            compute();
                            return answer();
                        }
                        if (mode.endsWith("monitor")) {
                            var lock = new Object();
                            escapedMonitor = lock;
                            synchronized (lock) {
                                Thread.sleep(WAIT_MS);
                            }
                            return answer();
                        }
                        return http.send();
                    } finally {
                        externalActive.decrementAndGet();
                    }
                };
        java.util.function.Supplier<? extends Task> factory;
        if (mode.equals("worker-blocking"))
            factory =
                    () ->
                            context -> {
                                operation.call();
                                context.setResult("answer", 1);
                            };
        else if (mode.startsWith("native"))
            factory = () -> (AsyncTask) context -> nativeControl.call();
        else
            factory =
                    () -> (AsyncTask) context -> dispatcher.submit(operation, OPTIONS).completion();
        var load = ActorAgentGraph.builder().node("load", List.of(), factory).build();
        var light =
                ActorAgentGraph.builder()
                        .node("light", List.of(), () -> context -> context.setResult("answer", 1))
                        .build();
        var running = new AtomicBoolean(true);
        var heartbeat = Collections.synchronizedList(new ArrayList<Long>());
        var latencies = Collections.synchronizedList(new ArrayList<Long>());
        var failure = new AtomicReference<Throwable>();
        var peakThreads = new AtomicInteger();
        var beforeThreads = ManagementFactory.getThreadMXBean().getThreadCount();
        http.peak.set(0);
        try (var engine = MerakEngine.createAndStart(CONFIGURATION)) {
            var probe =
                    Thread.ofPlatform()
                            .name("benchmark-light")
                            .start(
                                    () -> {
                                        while (running.get())
                                            try {
                                                long start = System.nanoTime();
                                                var r =
                                                        engine.submit(MerakJob.of("light", light))
                                                                .completion()
                                                                .toCompletableFuture()
                                                                .get(20, TimeUnit.SECONDS);
                                                if (!r.isSucceed())
                                                    throw new IllegalStateException(
                                                            "Light job failed", r.cause());
                                                heartbeat.add(System.nanoTime() - start);
                                                Thread.sleep(2);
                                            } catch (Throwable e) {
                                                failure.compareAndSet(null, e);
                                                return;
                                            }
                                    });
            var sampler =
                    Thread.ofPlatform()
                            .name("benchmark-sampler")
                            .start(
                                    () -> {
                                        while (running.get()) {
                                            peakThreads.accumulateAndGet(
                                                    ManagementFactory.getThreadMXBean()
                                                            .getThreadCount(),
                                                    Math::max);
                                            try {
                                                Thread.sleep(2);
                                            } catch (InterruptedException e) {
                                                return;
                                            }
                                        }
                                    });
            long cpuStart = CPU.getProcessCpuTime(), start = System.nanoTime();
            var calls = new ArrayList<CompletableFuture<?>>();
            try {
                for (int i = 0; i < COUNT; i++) {
                    long submitted = System.nanoTime();
                    calls.add(
                            engine.submit(MerakJob.of("load", load))
                                    .completion()
                                    .toCompletableFuture()
                                    .thenAccept(
                                            result -> {
                                                latencies.add(System.nanoTime() - submitted);
                                                if (!result.isSucceed())
                                                    throw new CompletionException(result.cause());
                                            }));
                }
                CompletableFuture.allOf(calls.toArray(CompletableFuture[]::new))
                        .get(30, TimeUnit.SECONDS);
            } finally {
                running.set(false);
                probe.join(25000);
                sampler.join(5000);
            }
            long elapsed = System.nanoTime() - start,
                    processCpu = CPU.getProcessCpuTime() - cpuStart;
            if (probe.isAlive() || sampler.isAlive() || failure.get() != null)
                throw new IllegalStateException("Probe failed", failure.get());
            eventually(
                    () ->
                            engine.activeJobCount() == 0
                                    && engine.resourceStatistics().admittedNodes() == 0
                                    && engine.resourceStatistics().reservedRunCells() == 0
                                    && dispatcher.snapshot().active() == 0
                                    && nativeControl.idle()
                                    && http.active.get() == 0);
            int actualPeak = mode.startsWith("native") ? nativeControl.peak : externalPeak.get();
            if (actualPeak > (mode.equals("worker-blocking") ? 4 : limit))
                throw new IllegalStateException("Concurrency exceeded");
            var row = new LinkedHashMap<String, Object>();
            row.put("mode", mode);
            row.put(
                    "workload",
                    cpu
                            ? "cpu"
                            : mode.endsWith("monitor")
                                    ? "monitor-sleep-20ms"
                                    : "real-local-http-20ms");
            row.put("round", round);
            row.put("warmup", round < 0);
            row.put("tasks", COUNT);
            row.put("elapsed_ns", elapsed);
            row.put("process_cpu_ns", processCpu);
            row.put("tasks_per_second", COUNT * 1e9 / elapsed);
            row.put("task_latency_ns", latencies);
            row.put("task_p50_ns", percentile(latencies, 50));
            row.put("task_p95_ns", percentile(latencies, 95));
            row.put("task_p99_ns", percentile(latencies, 99));
            row.put("light_job_latency_ns", heartbeat);
            row.put("light_p95_ns", percentile(heartbeat, 95));
            row.put("light_p99_ns", percentile(heartbeat, 99));
            row.put("platform_threads_before", beforeThreads);
            row.put("peak_platform_threads", peakThreads.get());
            row.put("peak_external_concurrency", actualPeak);
            row.put("peak_server_concurrency", http.peak.get());
            row.put("resource_cleanup", true);
            return row;
        } finally {
            dispatcher.close();
            dispatcher.termination().toCompletableFuture().get(10, TimeUnit.SECONDS);
        }
    }

    private static Map<String, Object> cancelContract(boolean virtual) throws Exception {
        var dispatcher =
                virtual
                        ? VirtualBlockingDispatcher.create(1, 1)
                        : BoundedBlockingDispatcher.platform(1, 1);
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var queuedCalls = new AtomicInteger();
        long cancelStart;
        try {
            var call =
                    dispatcher.submit(
                            () -> {
                                entered.countDown();
                                while (release.getCount() != 0)
                                    try {
                                        release.await();
                                    } catch (InterruptedException ignored) {
                                    }
                                return 42;
                            },
                            OPTIONS);
            if (!entered.await(5, TimeUnit.SECONDS)) throw new IllegalStateException("Not entered");
            var queued = dispatcher.submit(queuedCalls::incrementAndGet, OPTIONS);
            cancelStart = System.nanoTime();
            call.cancel();
            queued.cancel();
            if (dispatcher.snapshot().active() != 1
                    || call.settled().toCompletableFuture().isDone())
                throw new IllegalStateException("Premature capacity release");
            dispatcher.close();
            if (dispatcher.termination().toCompletableFuture().isDone())
                throw new IllegalStateException("Premature termination");
            Thread.sleep(30);
            long releaseAt = System.nanoTime();
            release.countDown();
            if (call.completion().toCompletableFuture().get(5, TimeUnit.SECONDS) != 42)
                throw new IllegalStateException("Lost actual response");
            dispatcher.termination().toCompletableFuture().get(5, TimeUnit.SECONDS);
            if (queuedCalls.get() != 0 || dispatcher.snapshot().active() != 0)
                throw new IllegalStateException("Cancellation leak");
            return Map.of(
                    "virtual",
                    virtual,
                    "cancel_to_termination_ns",
                    System.nanoTime() - cancelStart,
                    "release_to_termination_ns",
                    System.nanoTime() - releaseAt,
                    "queued_calls",
                    queuedCalls.get(),
                    "success",
                    true);
        } finally {
            release.countDown();
            dispatcher.close();
            dispatcher.termination().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    public static void main(String[] args) throws Exception {
        var output = Path.of(args[0]);
        Files.createDirectories(output);
        var rows = new ArrayList<Map<String, Object>>();
        var report = new LinkedHashMap<String, Object>();
        report.put("success", false);
        report.put("started_at", Instant.now().toString());
        report.put("jdk", System.getProperty("java.runtime.version"));
        report.put("processors", Runtime.getRuntime().availableProcessors());
        report.put("pid", ProcessHandle.current().pid());
        report.put("business_workers", 4);
        report.put("cpu_business_concurrency", 4);
        var coordination = CONFIGURATION.runtime();
        report.put(
                "coordination",
                Map.of(
                        "backend", coordination.defaultBackend().name(),
                        "threads", coordination.coordinationThreads(),
                        "mailbox_capacity", coordination.mailboxCapacity(),
                        "control_cell_capacity", coordination.controlCellCapacity(),
                        "events_per_turn", coordination.eventsPerTurn()));
        report.put(
                "virtual_scheduler_parallelism",
                System.getProperty("jdk.virtualThreadScheduler.parallelism"));
        report.put("measurements", rows);
        report.put(
                "limits",
                List.of(
                        "Local HTTP and deterministic CPU only; not Redis/MySQL or paid provider certification",
                        "Light job is end-to-end latency, not raw actor mailbox latency",
                        "CPU is process-wide including local HTTP server; no isolated client CPU claim",
                        "Platform thread count excludes virtual threads; no memory advantage inferred",
                        "Monitor case is separate synthetic JDK21 pinning control with distinct locks",
                        "All raw samples and warmups retained; three JVMs run serially"));
        try (var recording = new Recording();
                var http = new LocalHttp()) {
            recording.enable("jdk.VirtualThreadPinned").withThreshold(Duration.ofMillis(1));
            recording.start();
            var modes = new ArrayList<>(MODES);
            Collections.rotate(modes, Integer.parseInt(args[1]));
            for (boolean cpu : new boolean[] {false, true})
                for (var mode : modes) {
                    if (cpu && (mode.startsWith("native") || mode.endsWith("monitor"))) continue;
                    for (int round = -1; round < 3; round++) {
                        rows.add(measure(http, mode, cpu, round));
                        System.out.println(mode + " cpu=" + cpu + " round=" + round + " passed");
                    }
                }
            report.put("cancellation", List.of(cancelContract(false), cancelContract(true)));
            recording.stop();
            var path = output.resolve("pinning.jfr");
            recording.dump(path);
            long pinned =
                    RecordingFile.readAllEvents(path).stream()
                            .filter(
                                    event ->
                                            event.getEventType()
                                                    .getName()
                                                    .equals("jdk.VirtualThreadPinned"))
                            .count();
            report.put("jdk21_pinned_events", pinned);
            if (pinned == 0)
                throw new IllegalStateException("Pinning control produced no JFR evidence");
            eventually(
                    () ->
                            Thread.getAllStackTraces().keySet().stream()
                                    .noneMatch(
                                            t -> t.isAlive() && t.getName().startsWith("merak-")));
            report.put("closed_merak_platform_threads", 0);
            report.put("success", true);
        } finally {
            report.put("finished_at", Instant.now().toString());
            new ObjectMapper()
                    .writerWithDefaultPrettyPrinter()
                    .writeValue(output.resolve("report.json").toFile(), report);
        }
    }
}
