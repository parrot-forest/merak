import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.management.ThreadMXBean;
import merak.api.MerakStrategyTask;
import merak.api.MerakTaskContext;
import merak.api.Values;
import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;

/** 固定上下文工作量的局部分配测量；不作为图吞吐或生产容量结论。 */
public class ContextBaseline {
    private static volatile Object sink;
    private static final int WARMUP = 2000, RUNS = 10000, REPEATS = 5;

    public static void main(String[] args) throws Exception {
        Path output = Path.of(args[0]);
        Files.createDirectory(output);
        var report = new LinkedHashMap<String, Object>();
        var measurements = new ArrayList<Map<String, Object>>();
        report.put("success", false);
        report.put("jdk", System.getProperty("java.version"));
        report.put("max_heap_bytes", Runtime.getRuntime().maxMemory());
        report.put("warmup", WARMUP);
        report.put("runs_per_repeat", RUNS);
        report.put("repeats", REPEATS);
        var location =
                Path.of(Values.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        report.put("code_source", location.toString());
        report.put("code_sha256", hash(location));
        report.put("tool_sha256", hash(Path.of("tools/ContextBaseline.java")));
        report.put("measurements", measurements);
        var bean = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        bean.setThreadAllocatedMemoryEnabled(true);
        var inherited = new LinkedHashMap<String, Object>();
        for (int i = 0; i < 128; i++) inherited.put("key" + i, i);
        MerakTaskContext context =
                new MerakTaskContext(
                        java.util.UUID.randomUUID(),
                        "context.baseline",
                        Values.empty(),
                        Map.of(),
                        () -> false);
        context.initializeInheritedResult(Values.copyOf(inherited));
        context.setResultInteger("local", 999);
        MerakStrategyTask task =
                new MerakStrategyTask() {
                    @Override
                    public boolean preExecute(MerakTaskContext ctx) {
                        sink = ctx;
                        return true;
                    }

                    @Override
                    public void execute(MerakTaskContext ctx) {
                        sink = ctx;
                    }

                    @Override
                    public void postExecute(MerakTaskContext ctx) {
                        sink = ctx;
                    }
                };
        try {
            for (String mode : new String[] {"hooks", "inherited-read", "local-read", "merge"}) {
                var left = Values.copyOf(inherited);
                var right = Values.of("extra", 1);
                Runnable operation =
                        switch (mode) {
                            case "hooks" ->
                                    () -> {
                                        task.preExecute(context);
                                        task.execute(context);
                                        task.postExecute(context);
                                    };
                            case "inherited-read" ->
                                    () -> {
                                        if (context.getResultInteger("key127").get() != 127)
                                            throw new AssertionError();
                                    };
                            case "local-read" ->
                                    () -> {
                                        if (context.getResultInteger("local").get() != 999)
                                            throw new AssertionError();
                                    };
                            default -> () -> sink = left.mergedWith(right);
                        };
                for (int i = 0; i < WARMUP; i++) operation.run();
                for (int repeat = 0; repeat < REPEATS; repeat++) {
                    long bytes = bean.getThreadAllocatedBytes(Thread.currentThread().getId()),
                            started = System.nanoTime();
                    for (int i = 0; i < RUNS; i++) operation.run();
                    long elapsed = System.nanoTime() - started,
                            allocated =
                                    bean.getThreadAllocatedBytes(Thread.currentThread().getId())
                                            - bytes;
                    measurements.add(
                            Map.of(
                                    "mode",
                                    mode,
                                    "repeat",
                                    repeat,
                                    "ns_per_call",
                                    elapsed / (double) RUNS,
                                    "bytes_per_call",
                                    allocated / (double) RUNS));
                }
            }
            report.put("success", true);
        } finally {
            new ObjectMapper()
                    .writerWithDefaultPrettyPrinter()
                    .writeValue(output.resolve("report.json").toFile(), report);
        }
    }

    private static String hash(Path path) throws Exception {
        if (Files.isDirectory(path))
            throw new IllegalArgumentException("Use an immutable JAR for the measured candidate");
        return HexFormat.of()
                .formatHex(MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(path)));
    }
}
