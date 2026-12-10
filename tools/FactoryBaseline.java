import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.management.ThreadMXBean;
import merak.api.MerakJob;
import merak.core.task.Task;
import merak.ExtensionRegistry;
import merak.api.MerakStrategyTask;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.security.MessageDigest;
import java.util.HexFormat;

/** 测量正式实例注册表的元数据与任务构造成本，并固定实际候选。 */
public final class FactoryBaseline {
    public static final class Work extends MerakStrategyTask {
        public static final String TASK_TYPE = "factory_benchmark";

        public Work() {}

        public Work(MerakJob job) {
            super(job);
        }

        @Override
        public String taskType() {
            return TASK_TYPE;
        }
    }

    private static volatile long blackhole;

    private static long action(String mode, ExtensionRegistry registry) {
        if (mode.equals("type")) return Task.taskType(Work.class).length();
        Task task =
                mode.equals("with-job")
                        ? registry.newTask(Work.TASK_TYPE, "benchmark", (MerakJob) null).get()
                        : registry.newTask(Work.TASK_TYPE, "benchmark").get();
        if (!"benchmark".equals(task.getJobName()) || task.getTaskId() == null)
            throw new IllegalStateException("Invalid task initialization");
        return task.getTaskId().toString().length();
    }

    public static void main(String[] arguments) throws Exception {
        Path destination = Path.of(arguments[0]);
        Files.createDirectories(destination.getParent());
        if (Files.exists(destination)) throw new IllegalArgumentException("Report already exists");
        var allocation = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        allocation.setThreadAllocatedMemoryEnabled(true);
        var rows = new ArrayList<Map<String, Object>>();
        var report = new LinkedHashMap<String, Object>();
        report.put("success", false);
        report.put("jdk", System.getProperty("java.version"));
        report.put(
                "code_source",
                ExtensionRegistry.class
                        .getProtectionDomain()
                        .getCodeSource()
                        .getLocation()
                        .toString());
        Path code =
                Path.of(
                        ExtensionRegistry.class
                                .getProtectionDomain()
                                .getCodeSource()
                                .getLocation()
                                .toURI());
        var hashes = new LinkedHashMap<String, String>();
        if (Files.isRegularFile(code)) hashes.put(code.getFileName().toString(), hash(code));
        else
            try (var files = Files.walk(code)) {
                for (Path file :
                        files.filter(path -> path.toString().endsWith(".class")).sorted().toList())
                    hashes.put(code.relativize(file).toString(), hash(file));
            }
        report.put("code_sha256", hashes);
        report.put("tool_sha256", hash(Path.of("tools/FactoryBaseline.java")));
        report.put("runs_per_repeat", 20_000);
        report.put("repeats", 5);
        report.put("warmup", 2_000);
        report.put("measurements", rows);
        try {
            var registry = new ExtensionRegistry().registerTask(Work.class);
            for (String mode : List.of("type", "no-job", "with-job")) {
                for (int warmup = 0; warmup < 2_000; warmup++) blackhole += action(mode, registry);
                for (int repeat = 0; repeat < 5; repeat++) {
                    long thread = Thread.currentThread().getId();
                    long bytes = allocation.getThreadAllocatedBytes(thread);
                    long start = System.nanoTime(), sum = 0;
                    for (int run = 0; run < 20_000; run++) sum += action(mode, registry);
                    long elapsed = System.nanoTime() - start;
                    long allocated = allocation.getThreadAllocatedBytes(thread) - bytes;
                    blackhole = sum;
                    rows.add(
                            Map.of(
                                    "mode",
                                    mode,
                                    "repeat",
                                    repeat,
                                    "ns_per_call",
                                    elapsed / 20_000.0,
                                    "bytes_per_call",
                                    allocated / 20_000.0));
                }
            }
            report.put("success", true);
        } finally {
            new ObjectMapper()
                    .writerWithDefaultPrettyPrinter()
                    .writeValue(destination.toFile(), report);
        }
    }

    private static String hash(Path path) throws Exception {
        return HexFormat.of()
                .formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(path)));
    }
}
