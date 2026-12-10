import merak.MerakConfigurator;
import merak.MerakEngine;
import merak.api.JobHandle;
import merak.runtime.BackendId;
import merak.runtime.ExecutionMode;
import merak.runtime.ExecutionProfile;
import merak.runtime.RuntimeConfiguration;
import merak.runtime.spi.RuntimeBackendProvider;
import merak.runtime.spi.TaskDispatcherProvider;

import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.ServiceLoader;
import java.util.Set;
import java.lang.management.ManagementFactory;
import java.time.Instant;
import java.nio.file.StandardOpenOption;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/** 性能及长稳工具的显式宿主装配；不改变生产默认，不创建第二套业务图。 */
public final class QualificationRuntime {
    private QualificationRuntime() {}

    /** Java21公开计数包含全部线程及已退出线程；其TLAB计账仍是近似值。 */
    public static long totalAllocatedBytes() {
        try {
            var bean = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
            if (!bean.isThreadAllocatedMemorySupported()) {
                throw new UnsupportedOperationException("JVM allocation counters are unavailable");
            }
            bean.setThreadAllocatedMemoryEnabled(true);
            // 工具仍可用Java17编译，正式分配对照只在提供该公开接口的Java21运行。
            var method =
                    com.sun.management.ThreadMXBean.class.getMethod("getTotalThreadAllocatedBytes");
            long allocated = (long) method.invoke(bean);
            if (allocated < 0) {
                throw new UnsupportedOperationException("Total JVM allocation counter is disabled");
            }
            return allocated;
        } catch (ReflectiveOperationException failure) {
            throw new UnsupportedOperationException(
                    "Total allocation measurements require Java21", failure);
        }
    }

    /** 在计时窗口外读取本JVM的操作系统RSS；不是虚拟内存或Java存活堆。 */
    public static long residentBytes() throws Exception {
        var process =
                new ProcessBuilder(
                                "/bin/ps",
                                "-o",
                                "rss=",
                                "-p",
                                Long.toString(ProcessHandle.current().pid()))
                        .redirectErrorStream(true)
                        .start();
        if (!process.waitFor(5, TimeUnit.SECONDS)) {
            process.destroyForcibly();
            throw new IllegalStateException("Process RSS observation timed out");
        }
        if (process.exitValue() != 0) {
            throw new IllegalStateException("Process RSS observation failed");
        }
        var text =
                new String(
                                process.getInputStream().readAllBytes(),
                                java.nio.charset.StandardCharsets.UTF_8)
                        .strip();
        long bytes = Math.multiplyExact(Long.parseLong(text), 1024);
        if (bytes <= 0) throw new IllegalStateException("Process RSS observation is unavailable");
        return bytes;
    }

    private static final class Watchdog {
        private static final AtomicLong SEQUENCE = new AtomicLong();
        private static final ScheduledThreadPoolExecutor TIMER = create();

        private static ScheduledThreadPoolExecutor create() {
            var timer =
                    new ScheduledThreadPoolExecutor(
                            1,
                            action -> {
                                var thread = new Thread(action, "qualification-deadline-watchdog");
                                thread.setDaemon(true);
                                return thread;
                            });
            timer.setRemoveOnCancelPolicy(true);
            timer.setExecuteExistingDelayedTasksAfterShutdownPolicy(false);
            return timer;
        }
    }

    /** 保持原15秒期限；长稳及专门诊断在第12秒保留纯线程堆栈，不记录业务数据。 */
    public static <T> T await(CompletionStage<T> stage) throws Exception {
        var future = stage.toCompletableFuture();
        if (!Boolean.getBoolean("merak.qualification.watchdog")) {
            return awaitDeadline(future);
        }
        long identifier = Watchdog.SEQUENCE.incrementAndGet();
        var warning =
                Watchdog.TIMER.schedule(
                        () -> {
                            if (future.isDone()) return;
                            try {
                                var contents =
                                        new StringBuilder("Pending operation: ")
                                                .append(identifier)
                                                .append(" at ")
                                                .append(Instant.now())
                                                .append('\n');
                                for (var thread :
                                        ManagementFactory.getThreadMXBean()
                                                .dumpAllThreads(true, true)) {
                                    contents.append(thread.getThreadName())
                                            .append(' ')
                                            .append(thread.getThreadState())
                                            .append('\n');
                                    for (var frame : thread.getStackTrace())
                                        contents.append("    at ").append(frame).append('\n');
                                }
                                var directory =
                                        Path.of(System.getProperty("merak.qualification.artifacts"))
                                                .getParent();
                                Files.writeString(
                                        directory.resolve("before-timeout-" + identifier + ".txt"),
                                        contents,
                                        StandardOpenOption.CREATE_NEW);
                            } catch (Exception failure) {
                                System.err.println(
                                        "Could not preserve deadline diagnostics: "
                                                + failure.getClass().getName());
                            }
                        },
                        12,
                        TimeUnit.SECONDS);
        try {
            return awaitDeadline(future);
        } finally {
            warning.cancel(false);
        }
    }

    private static <T> T awaitDeadline(java.util.concurrent.CompletableFuture<T> future)
            throws Exception {
        try {
            return future.get(15, TimeUnit.SECONDS);
        } catch (java.util.concurrent.TimeoutException timeout) {
            // 正式计时无额外定时器或周期采样；只在原15秒失败后保存诊断，不掩盖原失败。
            try {
                var contents =
                        new StringBuilder("Original 15-second deadline expired at ")
                                .append(Instant.now())
                                .append('\n');
                for (var thread : ManagementFactory.getThreadMXBean().dumpAllThreads(true, true)) {
                    contents.append(thread.getThreadName())
                            .append(' ')
                            .append(thread.getThreadState())
                            .append('\n');
                    for (var frame : thread.getStackTrace()) {
                        contents.append("    at ").append(frame).append('\n');
                    }
                }
                var directory =
                        Path.of(System.getProperty("merak.qualification.artifacts")).getParent();
                Files.writeString(
                        directory.resolve(
                                "deadline-expired-" + java.util.UUID.randomUUID() + ".txt"),
                        contents,
                        StandardOpenOption.CREATE_NEW);
            } catch (Exception diagnosticFailure) {
                System.err.println(
                        "Could not preserve expired deadline diagnostics: "
                                + diagnosticFailure.getClass().getName());
            }
            throw timeout;
        }
    }

    /** 对失败运行补充只读身份、状态和资源计数；不保存输入、输出或模型内容。 */
    public static merak.api.MerakJobResult await(JobHandle handle, MerakEngine engine)
            throws Exception {
        try {
            return await(handle.completion());
        } catch (java.util.concurrent.TimeoutException timeout) {
            try {
                var state = new LinkedHashMap<String, Object>();
                state.put("at", Instant.now().toString());
                state.put("run_id", handle.id().toString());
                state.put(
                        "run_state",
                        handle.snapshot().map(value -> value.state().name()).orElse("UNPUBLISHED"));
                state.put(
                        "nodes",
                        handle.nodeSnapshots().values().stream()
                                .map(
                                        node ->
                                                Map.of(
                                                        "identity",
                                                        node.identity(),
                                                        "state",
                                                        node.state().name(),
                                                        "attempts_started",
                                                        node.attemptsStarted(),
                                                        "latest_attempt_state",
                                                        node.latestAttempt()
                                                                .map(value -> value.state().name())
                                                                .orElse("NONE")))
                                .toList());
                state.put("resources", engine.resourceStatistics());
                state.put("runtime", engine.runtimeStatistics());
                state.put("async", engine.asyncStatistics());
                state.put("external_operations", engine.asyncOperationStatistics());
                state.put("storage", engine.storageStatistics());
                state.put("graph_evolution_usage", handle.graphEvolutionUsage().orElse(null));
                var directory =
                        Path.of(System.getProperty("merak.qualification.artifacts")).getParent();
                var target =
                        directory.resolve(
                                "deadline-run-state-" + java.util.UUID.randomUUID() + ".json");
                new com.fasterxml.jackson.databind.ObjectMapper()
                        .writerWithDefaultPrettyPrinter()
                        .writeValue(target.toFile(), state);
            } catch (Exception diagnosticFailure) {
                System.err.println(
                        "Could not preserve deadline run state: "
                                + diagnosticFailure.getClass().getName());
            }
            throw timeout;
        }
    }

    public static void closeDiagnostics() throws InterruptedException {
        if (Boolean.getBoolean("merak.qualification.watchdog")) {
            Watchdog.TIMER.shutdownNow();
            if (!Watchdog.TIMER.awaitTermination(15, TimeUnit.SECONDS)) {
                throw new IllegalStateException("Deadline diagnostics did not stop");
            }
        }
    }

    private static BackendId backend() {
        return BackendId.valueOf(
                Objects.requireNonNull(System.getProperty("merak.qualification.backend")));
    }

    private static ExecutionMode execution() {
        return ExecutionMode.valueOf(
                Objects.requireNonNull(System.getProperty("merak.qualification.execution")));
    }

    public static MerakConfigurator configure(MerakConfigurator base) {
        var selected = backend();
        var original = base.runtime();
        var runtime =
                new RuntimeConfiguration(
                        selected,
                        Set.of(selected),
                        original.coordinationThreads(),
                        original.mailboxCapacity(),
                        original.controlCellCapacity(),
                        original.eventsPerTurn());
        var builder = base.toBuilder().runtime(runtime);
        if (execution() != ExecutionMode.PLATFORM) {
            var profiles = new ArrayList<>(base.executionProfiles());
            profiles.add(
                    new ExecutionProfile(
                            "qualification",
                            1,
                            execution(),
                            base.workerThreads(),
                            base.queueCapacity()));
            builder.executionProfiles(profiles).defaultExecutionProfile("qualification");
        }
        return builder.build();
    }

    public static void record(Map<String, Object> report, MerakEngine engine) throws Exception {
        var configuration = engine.configuration();
        if (configuration.runtime().defaultBackend() != backend()
                || configuration
                                .executionProfileCatalog()
                                .get(configuration.defaultExecutionProfile())
                                .mode()
                        != execution()) {
            throw new IllegalStateException(
                    "Measured runtime differs from the requested selection");
        }
        var jars = new LinkedHashMap<String, String>();
        bind(jars, MerakEngine.class);
        var provider =
                ServiceLoader.load(RuntimeBackendProvider.class).stream()
                        .map(ServiceLoader.Provider::get)
                        .filter(value -> value.descriptor().id() == backend())
                        .findFirst()
                        .orElseThrow();
        bind(jars, provider.getClass());
        if (execution() == ExecutionMode.VIRTUAL) {
            var dispatcher =
                    ServiceLoader.load(TaskDispatcherProvider.class).stream()
                            .map(ServiceLoader.Provider::get)
                            .filter(value -> value.descriptor().mode() == execution())
                            .findFirst()
                            .orElseThrow();
            bind(jars, dispatcher.getClass());
        }
        report.put("runtime_backend", backend().name());
        report.put("execution_mode", execution().name());
        report.put("runtime_configuration", configuration.runtime());
        report.put("execution_profiles", configuration.executionProfileCatalog());
        report.put("loaded_project_jars", jars);
        report.put("runtime_statistics_at_start", engine.runtimeStatistics());
    }

    /** 控制公平性只测后端，不额外创建一台业务引擎污染线程与堆统计。 */
    public static void recordControl(Map<String, Object> report, RuntimeBackendProvider provider)
            throws Exception {
        if (provider.descriptor().id() != backend()) {
            throw new IllegalStateException(
                    "Measured control backend differs from the requested selection");
        }
        var jars = new LinkedHashMap<String, String>();
        bind(jars, MerakEngine.class);
        bind(jars, provider.getClass());
        report.put("runtime_backend", backend().name());
        report.put("execution_mode", execution().name());
        report.put("loaded_project_jars", jars);
        report.put(
                "scope",
                "Control carrier fairness; no business task execution domain is measured.");
    }

    private static void bind(Map<String, String> jars, Class<?> type) throws Exception {
        var path =
                Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI())
                        .toRealPath();
        var expected =
                Path.of(Objects.requireNonNull(System.getProperty("merak.qualification.artifacts")))
                        .toRealPath();
        if (!path.getParent().equals(expected) || !path.getFileName().toString().endsWith(".jar")) {
            throw new IllegalStateException(
                    "Qualification loaded an unbound project class: " + type.getName());
        }
        jars.put(
                path.getFileName().toString(),
                HexFormat.of()
                        .formatHex(
                                MessageDigest.getInstance("SHA-256")
                                        .digest(Files.readAllBytes(path))));
    }

    public static void verify(JobHandle handle) {
        var descriptor = handle.executionDescriptor();
        if (descriptor.backend() != backend()) {
            throw new IllegalStateException("A benchmark run changed its coordination backend");
        }
    }
}
