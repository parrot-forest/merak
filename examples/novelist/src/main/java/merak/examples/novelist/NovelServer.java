package merak.examples.novelist;

import com.fasterxml.jackson.databind.node.*;
import com.sun.net.httpserver.*;
import merak.*;
import merak.agent.*;
import merak.api.Values;
import merak.graph.TaskReference;
import merak.external.*;
import merak.external.executor.BoundedBlockingDispatcher;
import java.net.*;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

public final class NovelServer implements AutoCloseable {
    private final HttpServer server;
    private final ExecutorService requests =
            new ThreadPoolExecutor(
                    8,
                    8,
                    0,
                    TimeUnit.MILLISECONDS,
                    new ArrayBlockingQueue<>(64),
                    r -> {
                        var t = new Thread(r, "novelist-http");
                        t.setDaemon(true);
                        return t;
                    });
    private final BoundedBlockingDispatcher tools = BoundedBlockingDispatcher.platform(2, 8);
    private final MerakEngine engine;
    private final AtomicReference<ModelSettings> settings;
    private final ChatGateway gateway;
    private final NovelService service;
    private final String token = UUID.randomUUID().toString();

    public NovelServer(int port, Path data, ModelSettings settings, MerakConfigurator configuration)
            throws Exception {
        this.engine = MerakEngine.createAndStart(configuration);
        HttpServer createdServer = null;
        NovelService createdService = null;
        try {
            this.settings = new AtomicReference<>(settings);
            var http =
                    HttpClient.newBuilder()
                            .connectTimeout(Duration.ofSeconds(10))
                            .followRedirects(HttpClient.Redirect.NEVER)
                            .build();
            gateway = new ChatGateway(http, this.settings::get, event -> {});
            var store = new ProjectStore(data);
            service =
                    new NovelService(
                            store,
                            engine,
                            gateway,
                            new NovelTools(http, tools, data.resolve("runtime")),
                            this.settings::get);
            createdService = service;
            createdServer = HttpServer.create(new InetSocketAddress("127.0.0.1", port), 64);
            createdServer.setExecutor(requests);
            createdServer.createContext("/", this::handle);
            server = createdServer;
        } catch (Exception | Error failure) {
            if (createdServer != null) {
                try {
                    createdServer.stop(0);
                } catch (RuntimeException | Error cleanup) {
                    failure.addSuppressed(cleanup);
                }
            }
            closeAfterConstructionFailure(createdService, failure);
            closeAfterConstructionFailure(engine, failure);
            closeAfterConstructionFailure(tools, failure);
            requests.shutdownNow();
            throw failure;
        }
    }

    private static void closeAfterConstructionFailure(AutoCloseable resource, Throwable failure) {
        if (resource == null) return;
        try {
            resource.close();
        } catch (Exception | Error cleanup) {
            if (cleanup != failure) failure.addSuppressed(cleanup);
        }
    }

    public void start() {
        server.start();
    }

    public int port() {
        return server.getAddress().getPort();
    }

    private void handle(HttpExchange exchange) {
        try {
            String host = exchange.getRequestHeaders().getFirst("Host");
            if (!Set.of("127.0.0.1:" + port(), "localhost:" + port()).contains(host)) {
                send(exchange, 403, Map.of("error", "Host不匹配"));
                return;
            }
            String method = exchange.getRequestMethod(), path = exchange.getRequestURI().getPath();
            if (!Set.of("GET", "POST").contains(method)) {
                send(exchange, 405, Map.of("error", "不支持的方法"));
                return;
            }
            if (method.equals("POST")) {
                if (!token.equals(exchange.getRequestHeaders().getFirst("X-Novelist-Token"))) {
                    send(exchange, 403, Map.of("error", "页面会话已失效，请刷新"));
                    return;
                }
                String origin = exchange.getRequestHeaders().getFirst("Origin");
                if (origin != null
                        && !Set.of("http://127.0.0.1:" + port(), "http://localhost:" + port())
                                .contains(origin)) {
                    send(exchange, 403, Map.of("error", "来源不匹配"));
                    return;
                }
                if (!Optional.ofNullable(exchange.getRequestHeaders().getFirst("Content-Type"))
                        .orElse("")
                        .startsWith("application/json"))
                    throw new IllegalArgumentException("需要JSON请求");
            }
            if (path.equals("/api/bootstrap") && method.equals("GET")) {
                send(
                        exchange,
                        200,
                        Map.of(
                                "token",
                                token,
                                "model",
                                settings.get().status(),
                                "roles",
                                Arrays.stream(Role.values())
                                        .map(
                                                role ->
                                                        Map.of(
                                                                "id",
                                                                role.name()
                                                                        .toLowerCase(Locale.ROOT),
                                                                "label",
                                                                role.label))
                                        .toList()));
                return;
            }
            if (path.equals("/api/config") && method.equals("POST")) {
                var body = body(exchange);
                var current = settings.get();
                var destination = URI.create(Json.text(body, "baseUrl", 512));
                String entered = body.path("apiKey").asText("");
                boolean sameOrigin =
                        Objects.equals(current.baseUrl().getScheme(), destination.getScheme())
                                && Objects.equals(
                                        current.baseUrl().getHost(), destination.getHost())
                                && current.baseUrl().getPort() == destination.getPort();
                String key = entered.isBlank() ? (sameOrigin ? current.apiKey() : "") : entered;
                var next =
                        new ModelSettings(
                                destination,
                                Json.text(body, "model", 160),
                                body.path("clearKey").asBoolean() ? "" : key,
                                body.path("allowHttp").asBoolean());
                settings.set(next);
                send(exchange, 200, next.status());
                return;
            }
            if (path.equals("/api/config/check") && method.equals("POST")) {
                body(exchange);
                var request =
                        new ModelRequest(
                                new TaskReference("novel.connection", "1"),
                                Values.empty(),
                                "Return a finish action with output {\"ok\":true}",
                                List.of(),
                                List.of(),
                                128,
                                0,
                                merak.graph.ConfigurationSchema.anyObject(),
                                new merak.agent.AgentUsage(
                                        0,
                                        0,
                                        0,
                                        0,
                                        java.math.BigInteger.ZERO,
                                        java.math.BigInteger.ZERO,
                                        java.math.BigInteger.ZERO,
                                        java.math.BigInteger.ZERO,
                                        false),
                                0,
                                0,
                                merak.api.Values.empty());
                var response =
                        gateway.execute(request, CallOptions.within(Duration.ofSeconds(95)))
                                .completion()
                                .toCompletableFuture()
                                .get(100, TimeUnit.SECONDS);
                send(
                        exchange,
                        200,
                        Map.of(
                                "ok",
                                response.action() instanceof AgentAction.Finish,
                                "inputTokens",
                                response.usage().inputTokens(),
                                "outputTokens",
                                response.usage().outputTokens()));
                return;
            }
            if (path.equals("/api/projects")) {
                if (method.equals("GET")) {
                    send(
                            exchange,
                            200,
                            Map.of(
                                    "projects",
                                    service.store.list().stream()
                                            .map(
                                                    p ->
                                                            Map.of(
                                                                    "id",
                                                                    p.path("id").asText(),
                                                                    "title",
                                                                    p.path("title").asText(),
                                                                    "updatedAt",
                                                                    p.path("updatedAt").asText()))
                                            .toList()));
                    return;
                }
                var project = service.store.create(body(exchange).path("title").asText(""));
                send(exchange, 201, service.view(project.data.path("id").asText()));
                return;
            }
            var pieces = path.split("/");
            if (pieces.length >= 4 && pieces[1].equals("api") && pieces[2].equals("projects")) {
                String id = pieces[3];
                if (pieces.length == 4 && method.equals("GET")) {
                    send(exchange, 200, service.view(id));
                    return;
                }
                if (pieces.length == 5) {
                    String action = pieces[4];
                    if (action.equals("export") && method.equals("GET")) {
                        var project = service.store.get(id).copy();
                        var markdown =
                                new StringBuilder("# " + project.path("title").asText() + "\n\n");
                        for (int chapter = 1; chapter <= 12; chapter++) {
                            var value = project.path("chapters").path(Integer.toString(chapter));
                            if (!value.isMissingNode())
                                markdown.append("## ")
                                        .append(value.path("title").asText())
                                        .append("\n\n")
                                        .append(value.path("manuscript").asText())
                                        .append("\n\n");
                        }
                        exchange.getResponseHeaders()
                                .set("Content-Disposition", "attachment; filename=novel.md");
                        sendBytes(
                                exchange,
                                200,
                                "text/markdown; charset=utf-8",
                                markdown.toString().getBytes(StandardCharsets.UTF_8));
                        return;
                    }
                    if (!method.equals("POST")) {
                        send(exchange, 405, Map.of("error", "需要POST"));
                        return;
                    }
                    var data = body(exchange);
                    switch (action) {
                        case "action" -> send(exchange, 202, service.action(id, data));
                        case "approve" -> {
                            service.approve(id, data);
                            send(exchange, 200, service.view(id));
                        }
                        case "cancel" -> {
                            service.cancel(id);
                            send(exchange, 200, Map.of("accepted", true));
                        }
                        case "edit" -> send(exchange, 200, service.edit(id, data));
                        case "restore" -> send(exchange, 200, service.restore(id, data));
                        case "preferences" -> {
                            service.preferences(id, data);
                            send(exchange, 200, service.view(id));
                        }
                        default -> send(exchange, 404, Map.of("error", "接口不存在"));
                    }
                    return;
                }
            }
            if (!method.equals("GET")) {
                send(exchange, 404, Map.of("error", "接口不存在"));
                return;
            }
            var resources =
                    Map.of(
                            "/",
                            "index.html",
                            "/app.js",
                            "app.js",
                            "/style.css",
                            "style.css",
                            "/lucide.min.js",
                            "lucide.min.js",
                            "/writing.jpg",
                            "writing.jpg");
            String resource = resources.get(path);
            if (resource == null) {
                send(exchange, 404, Map.of("error", "页面不存在"));
                return;
            }
            try (var input = NovelServer.class.getResourceAsStream("/web/" + resource)) {
                if (input == null) {
                    send(exchange, 404, Map.of("error", "页面资源缺失"));
                    return;
                }
                String type =
                        resource.endsWith(".html")
                                ? "text/html; charset=utf-8"
                                : resource.endsWith(".css")
                                        ? "text/css; charset=utf-8"
                                        : resource.endsWith(".jpg")
                                                ? "image/jpeg"
                                                : "text/javascript; charset=utf-8";
                sendBytes(exchange, 200, type, input.readAllBytes());
            }
        } catch (Exception error) {
            String message = error.getMessage() == null ? "请求失败" : error.getMessage();
            String key = settings.get().apiKey();
            if (!key.isBlank()) message = message.replace(key, "[已隐藏]");
            try {
                send(
                        exchange,
                        error instanceof IllegalArgumentException
                                ? 400
                                : error instanceof IllegalStateException ? 409 : 500,
                        Map.of("error", message.substring(0, Math.min(240, message.length()))));
            } catch (Exception ignored) {
                exchange.close();
            }
        }
    }

    private static ObjectNode body(HttpExchange exchange) throws Exception {
        byte[] bytes = exchange.getRequestBody().readNBytes(Json.MAX_BYTES + 1);
        return Json.parse(bytes);
    }

    private static void send(HttpExchange exchange, int code, Object value)
            throws java.io.IOException {
        sendBytes(exchange, code, "application/json; charset=utf-8", Json.bytes(value));
    }

    private static void sendBytes(HttpExchange exchange, int code, String type, byte[] bytes)
            throws java.io.IOException {
        var headers = exchange.getResponseHeaders();
        headers.set("Content-Type", type);
        headers.set("Cache-Control", "no-store");
        headers.set("X-Content-Type-Options", "nosniff");
        headers.set(
                "Content-Security-Policy",
                "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'");
        exchange.sendResponseHeaders(code, bytes.length);
        try (var output = exchange.getResponseBody()) {
            output.write(bytes);
        } finally {
            exchange.close();
        }
    }

    public void close() {
        server.stop(0);
        try {
            service.close();
        } finally {
            try {
                engine.close();
            } finally {
                try {
                    tools.close();
                } finally {
                    requests.shutdownNow();
                }
            }
        }
    }
}
