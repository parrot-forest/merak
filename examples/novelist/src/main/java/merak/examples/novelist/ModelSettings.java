package merak.examples.novelist;

import com.fasterxml.jackson.databind.node.ObjectNode;
import java.net.URI;
import java.util.Map;

/** Credentials remain in memory and are never part of projects, model prompts or status responses. */
public record ModelSettings(URI baseUrl, String model, String apiKey, boolean allowHttp) {
    public ModelSettings(URI baseUrl, String model, String apiKey) {
        this(baseUrl, model, apiKey, false);
    }

    public ModelSettings {
        if (baseUrl == null
                || baseUrl.getHost() == null
                || baseUrl.getUserInfo() != null
                || baseUrl.getRawQuery() != null
                || baseUrl.getFragment() != null
                || !("https".equals(baseUrl.getScheme())
                        || "http".equals(baseUrl.getScheme())
                                && (allowHttp || loopback(baseUrl.getHost()))))
            throw new IllegalArgumentException("模型地址需要HTTPS；内网HTTP需显式启用");
        if (model == null
                || model.length() > 160
                || apiKey == null
                || apiKey.length() > 8192
                || apiKey.contains("\r")
                || apiKey.contains("\n")) throw new IllegalArgumentException("模型配置无效");
        baseUrl = URI.create(baseUrl.toString().replaceAll("/+$", ""));
    }

    static boolean loopback(String host) {
        return host.equals("127.0.0.1")
                || host.equals("localhost")
                || host.equals("[::1]")
                || host.equals("::1");
    }

    public boolean configured() {
        return !baseUrl.getHost().equals("your-model-gateway.example")
                && !model.isBlank()
                && (!apiKey.isBlank() || loopback(baseUrl.getHost()));
    }

    public URI endpoint() {
        return URI.create(baseUrl + "/chat/completions");
    }

    ObjectNode status() {
        return Json.object(
                Map.of(
                        "baseUrl",
                        baseUrl.toString(),
                        "model",
                        model,
                        "configured",
                        configured(),
                        "hasKey",
                        !apiKey.isBlank(),
                        "allowHttp",
                        allowHttp));
    }

    static ModelSettings environment() {
        var env = System.getenv();
        var path =
                java.nio.file.Path.of(
                        env.getOrDefault(
                                "NOVEL_CONFIG_FILE",
                                java.nio.file.Path.of(
                                                System.getProperty("user.home"),
                                                ".merak",
                                                "novelist",
                                                "connection.json")
                                        .toString()));
        return load(env, path);
    }

    static ModelSettings load(Map<String, String> env, java.nio.file.Path path) {
        var saved = Json.object();
        if (java.nio.file.Files.exists(path))
            try {
                saved = Json.parse(java.nio.file.Files.readAllBytes(path));
            } catch (java.io.IOException e) {
                throw new IllegalStateException("无法读取本机模型配置");
            }
        String
                savedBase =
                        saved.path("baseUrl").asText("https://your-model-gateway.example/api/v1"),
                base = env.getOrDefault("NOVEL_BASE_URL", savedBase);
        String key =
                env.getOrDefault(
                        "NOVEL_API_KEY",
                        base.equals(savedBase) ? saved.path("apiKey").asText("") : "");
        return new ModelSettings(
                URI.create(base),
                env.getOrDefault("NOVEL_MODEL", saved.path("model").asText("deepseek-v4-flash-v2")),
                key,
                Boolean.parseBoolean(
                        env.getOrDefault(
                                "NOVEL_ALLOW_HTTP", saved.path("allowHttp").asText("false"))));
    }

    @Override
    public String toString() {
        return "ModelSettings{model=" + model + ", configured=" + configured() + "}";
    }
}
