package io.bankstream.demo;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.bankstream.contracts.Json;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

public final class DemoMain {
    private static final String RUN_PATH = "/api/demo/run";
    private static final Map<String, String> ASSETS = Map.of(
            "/", "text/html; charset=utf-8",
            "/demo.js", "text/javascript; charset=utf-8",
            "/demo.css", "text/css; charset=utf-8");

    private final boolean annEnabled;
    private final DemoRunner runner;
    private final AtomicReference<DemoEvidence.Snapshot> latest;

    private DemoMain() {
        annEnabled = Boolean.parseBoolean(env("DEMO_ENABLE_ANN", "true"));
        runner = new DemoRunner(env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
                env("SIGNAL_API_URL", "http://localhost:8086"),
                Duration.ofSeconds(boundedInt("DEMO_WAIT_SECONDS", 180, 10, 900)), annEnabled);
        latest = new AtomicReference<>(DemoEvidence.Snapshot.beforeRun(null, "READY",
                "Run the synthetic transaction scenario to collect evidence.", annEnabled));
    }

    public static void main(String[] args) throws IOException {
        if (args.length == 1 && args[0].equals("fixtures")) {
            Scenario.create(runId(), Instant.now()).transactions()
                    .forEach(event -> System.out.println(Json.write(event)));
            return;
        }
        DemoMain demo = new DemoMain();
        if (args.length == 0) {
            demo.serve();
            return;
        }
        if (args.length != 1 || !args[0].equals("run")) {
            System.err.println("Usage: java -jar signal-demo.jar [run|fixtures]");
            System.exit(2);
            return;
        }
        demo.runner.run(runId(), demo.latest::set);
        DemoEvidence.Snapshot result = demo.latest.get();
        System.out.println(result.state() + "  " + result.message());
        System.out.printf("Run %s  Published %d  Canonical %d%n", result.runId(), result.published(),
                result.canonical());
        result.checks().forEach(check -> {
            System.out.printf("%-8s %-8s %s%n", check.observed() ? "PASS" : "MISSING", check.stage(), check.label());
            if (result.signals().containsKey(check.id())) {
                System.out.println("         " + Json.write(result.signals().get(check.id())));
            }
        });
        if (!result.state().equals("COMPLETE")) {
            System.exit(1);
        }
    }

    private void serve() throws IOException {
        int port = boundedInt("DEMO_PORT", 8082, 1, 65535);
        String host = env("DEMO_HOST", "0.0.0.0");
        HttpServer server = HttpServer.create(new InetSocketAddress(host, port), 0);
        ExecutorService worker = Executors.newSingleThreadExecutor();
        server.createContext("/", exchange -> {
            try (exchange) {
                String path = exchange.getRequestURI().getPath();
                if (path.equals(RUN_PATH)) {
                    handleRun(exchange, worker);
                } else {
                    serveAsset(exchange, path);
                }
            }
        });
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.stop(0);
            worker.shutdownNow();
        }));
        server.start();
        System.out.println("Banking stream signals demo listening on port " + port);
    }

    private void handleRun(HttpExchange exchange, ExecutorService worker) throws IOException {
        switch (exchange.getRequestMethod()) {
            case "GET" -> json(exchange, 200, latest.get());
            case "POST" -> {
                if (!"application/json".equalsIgnoreCase(exchange.getRequestHeaders().getFirst("Content-Type"))) {
                    json(exchange, 415, Map.of("error", "Expected application/json"));
                    return;
                }
                String state = latest.get().state();
                if (state.equals("STARTING") || state.equals("PUBLISHING") || state.equals("OBSERVING")) {
                    json(exchange, 409, latest.get());
                    return;
                }
                String id = runId();
                DemoEvidence.Snapshot accepted = DemoEvidence.Snapshot.beforeRun(id, "STARTING",
                        "Checking the demo Kafka topics", annEnabled);
                latest.set(accepted);
                worker.submit(() -> runner.run(id, latest::set));
                json(exchange, 202, accepted);
            }
            default -> methodNotAllowed(exchange, "GET, POST");
        }
    }

    private static void serveAsset(HttpExchange exchange, String path) throws IOException {
        if (!exchange.getRequestMethod().equals("GET")) {
            methodNotAllowed(exchange, "GET");
            return;
        }
        String type = ASSETS.get(path);
        if (type == null) {
            json(exchange, 404, Map.of("error", "Page not found"));
            return;
        }
        String file = path.equals("/") ? "/index.html" : path;
        try (InputStream input = DemoMain.class.getResourceAsStream("/web" + file)) {
            if (input == null) {
                json(exchange, 404, Map.of("error", "Missing demo asset"));
                return;
            }
            send(exchange, 200, type, input.readAllBytes());
        }
    }

    private static void methodNotAllowed(HttpExchange exchange, String methods) throws IOException {
        exchange.getResponseHeaders().set("Allow", methods);
        json(exchange, 405, Map.of("error", "Method not allowed"));
    }

    private static void json(HttpExchange exchange, int code, Object value) throws IOException {
        send(exchange, code, "application/json; charset=utf-8", Json.write(value).getBytes(StandardCharsets.UTF_8));
    }

    private static void send(HttpExchange exchange, int code, String type, byte[] bytes) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", type);
        exchange.getResponseHeaders().set("Cache-Control", "no-store");
        exchange.getResponseHeaders().set("X-Content-Type-Options", "nosniff");
        exchange.sendResponseHeaders(code, bytes.length);
        exchange.getResponseBody().write(bytes);
    }

    private static String runId() {
        return "demo-" + UUID.randomUUID().toString().substring(0, 8);
    }

    private static String env(String key, String fallback) {
        return System.getenv().getOrDefault(key, fallback);
    }

    private static int boundedInt(String key, int fallback, int minimum, int maximum) {
        int result = Integer.parseInt(env(key, Integer.toString(fallback)));
        if (result < minimum || result > maximum) {
            throw new IllegalArgumentException(key + " must be between " + minimum + " and " + maximum);
        }
        return result;
    }
}
