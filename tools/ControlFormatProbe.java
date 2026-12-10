import merak.api.Values;
import merak.graph.*;
import java.util.List;

/** 对指定classpath的真实JAR计算固定发布夹具，不调用业务工厂。 */
class ControlFormatProbe {
    public static void main(String[] args) throws Exception {
        var tasks =
                new TaskRegistry()
                        .registerVersion(
                                TaskDescriptor.inMemory("noop", "1"),
                                config -> {
                                    throw new AssertionError("factory");
                                });
        var binding = tasks.bind(new merak.graph.TaskReference("noop", "1"), Values.of("n", 7));
        var graph =
                ActorAgentGraph.builder()
                        .node("sink", List.of("right", "left"), binding)
                        .node("root", List.of(), binding)
                        .node("right", List.of("root"), binding)
                        .node("left", List.of("root"), binding)
                        .build();
        var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
        var report = new java.util.LinkedHashMap<String, Object>();
        var jar =
                java.nio.file.Path.of(
                        ActorAgentGraph.class
                                .getProtectionDomain()
                                .getCodeSource()
                                .getLocation()
                                .toURI());
        report.put(
                "artifactSha256",
                java.util.HexFormat.of()
                        .formatHex(
                                java.security.MessageDigest.getInstance("SHA-256")
                                        .digest(java.nio.file.Files.readAllBytes(jar))));
        report.put(
                "formatVersion",
                mapper.readTree(graph.plan().toJson()).get("formatVersion").intValue());
        report.put("handlers-a", graph.plan().definitionHash("handlers-a"));
        report.put("handlers-b", graph.plan().definitionHash("handlers-b"));
        System.out.println(mapper.writeValueAsString(report));
    }
}
