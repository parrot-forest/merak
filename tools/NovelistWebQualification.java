package merak.examples.novelist;

import com.sun.net.httpserver.HttpServer;

import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;

/** 独立临时工作台：审校延迟仅用于验证工作稿可见；所有模型流量限于本机夹具。 */
public final class NovelistWebQualification {
    public static void main(String[] arguments) throws Exception {
        var fixture = new WorkflowTest.Fixture(false, false);
        var proxy = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 16);
        var requests = Executors.newFixedThreadPool(4);
        proxy.setExecutor(requests);
        var client = HttpClient.newHttpClient();
        proxy.createContext(
                "/v1/chat/completions",
                exchange -> {
                    try {
                        byte[] body = exchange.getRequestBody().readAllBytes();
                        var transport = Json.parse(body).path("messages");
                        var request =
                                Json.parse(
                                        transport
                                                .get(transport.size() - 1)
                                                .path("content")
                                                .asText()
                                                .getBytes(java.nio.charset.StandardCharsets.UTF_8));
                        if (request.path("configuration")
                                .path("role")
                                .asText()
                                .equals("reviewer")) {
                            Thread.sleep(2500);
                        }
                        var response =
                                client.send(
                                        HttpRequest.newBuilder(fixture.settings().endpoint())
                                                .timeout(Duration.ofSeconds(10))
                                                .header("Content-Type", "application/json")
                                                .POST(HttpRequest.BodyPublishers.ofByteArray(body))
                                                .build(),
                                        HttpResponse.BodyHandlers.ofByteArray());
                        exchange.getResponseHeaders().set("Content-Type", "application/json");
                        exchange.sendResponseHeaders(response.statusCode(), response.body().length);
                        exchange.getResponseBody().write(response.body());
                    } catch (Exception failure) {
                        exchange.sendResponseHeaders(500, -1);
                    } finally {
                        exchange.close();
                    }
                });
        proxy.start();
        var settings =
                new ModelSettings(
                        URI.create("http://127.0.0.1:" + proxy.getAddress().getPort() + "/v1"),
                        "fixed-local-model",
                        "");
        var server =
                new NovelServer(
                        0,
                        Path.of(arguments[0]),
                        settings,
                        NovelRuntime.configuration(System.getenv()));
        Runtime.getRuntime()
                .addShutdownHook(
                        new Thread(
                                () -> {
                                    server.close();
                                    proxy.stop(0);
                                    requests.shutdownNow();
                                    fixture.close();
                                }));
        server.start();
        System.out.println("QUALIFICATION_PORT=" + server.port());
        new CountDownLatch(1).await();
    }
}
