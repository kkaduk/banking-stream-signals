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
import java.util.Locale;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

public final class DemoMain {
    private static final String RUN_PATH = "/api/demo/run";
    private static final String GRAPH_PATH = "/api/demo/graph";
    private static final String GENERATE_PATH = "/api/demo/generate";
    private static final String TRANSACTION_PATH = "/api/demo/transaction";
    private static final String JSONL_PATH = "/api/demo/jsonl";
    private static final String SYSTEM_PATH = "/api/demo/system";
    private static final String FLINK_PATH = "/api/demo/flink";
    private static final Map<String, String> ASSETS = Map.of(
            "/", "text/html; charset=utf-8",
            "/revisions.jsonl", "application/x-ndjson",
            "/demo.js", "text/javascript; charset=utf-8",
            "/demo.css", "text/css; charset=utf-8");

    private final boolean annEnabled;
    private final DemoRunner runner;
    private final AtomicReference<DemoEvidence.Snapshot> latest;
    private final AtomicReference<AtomicBoolean> active = new AtomicReference<>();
    private final String brokers = env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
    private final String signalApi = env("SIGNAL_API_URL", "http://localhost:8086");

    private DemoMain() {
        annEnabled = Boolean.parseBoolean(env("DEMO_ENABLE_ANN", "true"));
        runner = new DemoRunner(brokers, signalApi,
                Duration.ofSeconds(boundedInt("DEMO_WAIT_SECONDS", 360, 10, 900)), annEnabled);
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
        System.out.printf("Decisions %s  First posts %d  Coverage issues %s%n", result.coverage().outcomes(),
                result.coverage().firstPosts(), result.coverage().reasons());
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
        ScheduledExecutorService worker = Executors.newSingleThreadScheduledExecutor();
        ExecutorService web = Executors.newFixedThreadPool(4);
        DemoSystem system = new DemoSystem(brokers, env("FLINK_REST_URL", "http://localhost:8081"), signalApi);
        server.setExecutor(web);
        server.createContext("/", exchange -> {
            try (exchange) {
                String path = exchange.getRequestURI().getPath();
                switch (path) {
                    case RUN_PATH -> handleRun(exchange, worker);
                    case GRAPH_PATH, GENERATE_PATH, TRANSACTION_PATH, JSONL_PATH -> startRun(exchange, worker, path);
                    case SYSTEM_PATH -> {
                        if ("GET".equals(exchange.getRequestMethod())) {
                            json(exchange, 200, system.status());
                        } else {
                            methodNotAllowed(exchange, "GET");
                        }
                    }
                    case FLINK_PATH -> handleFlink(exchange, system);
                    default -> serveAsset(exchange, path);
                }
            }
        });
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            server.stop(0);
            worker.shutdownNow();
            web.shutdownNow();
            system.close();
        }));
        server.start();
        system.start();
        System.out.println("Banking stream signals demo listening on port " + port);
    }

    private void handleRun(HttpExchange exchange, ScheduledExecutorService worker) throws IOException {
        switch (exchange.getRequestMethod()) {
            case "GET" -> json(exchange, 200, latest.get());
            case "POST" -> startRun(exchange, worker, RUN_PATH);
            case "DELETE" -> {
                AtomicBoolean stop = active.get();
                if (stop != null) {
                    stop.set(true);
                }
                json(exchange, 202, latest.get());
            }
            default -> methodNotAllowed(exchange, "GET, POST, DELETE");
        }
    }

    private void startRun(HttpExchange exchange, ScheduledExecutorService worker, String path) throws IOException {
        if (!"POST".equals(exchange.getRequestMethod())) {
            methodNotAllowed(exchange, "POST");
            return;
        }
        String header = exchange.getRequestHeaders().getFirst("Content-Type");
        String contentType = header == null ? "" : header.split(";", 2)[0].strip().toLowerCase(Locale.ROOT);
        boolean lines = path.equals(JSONL_PATH);
        boolean valid = lines ? contentType.equals("application/x-ndjson") || contentType.equals("application/jsonl")
                : contentType.equals("application/json");
        if (!valid) {
            json(exchange, 415, Map.of("error", lines ? "Expected a JSON Lines file" : "Expected application/json"));
            return;
        }
        AtomicBoolean stop = new AtomicBoolean();
        if (!active.compareAndSet(null, stop)) {
            json(exchange, 409, Map.of("error", "A stream is already running. Stop it or wait for its results."));
            return;
        }
        boolean scheduled = false;
        DemoRunner.Request request = null;
        try {
            request = switch (path) {
                case RUN_PATH -> DemoRunner.Request.guided();
                case GRAPH_PATH -> DemoRunner.Request.graph();
                case GENERATE_PATH -> {
                    byte[] data = exchange.getRequestBody().readNBytes(8193);
                    if (data.length > 8192) {
                        throw new IllegalArgumentException("Generator settings exceed 8 KiB.");
                    }
                    var options = Json.read(new String(data, StandardCharsets.UTF_8), StreamInput.Generator.class);
                    yield new DemoRunner.Request("GENERATED", options, null, true);
                }
                default -> {
                    boolean replay = !"replay=false".equals(exchange.getRequestURI().getRawQuery());
                    yield new DemoRunner.Request(lines ? "JSONL" : "TRANSACTION", null,
                            StreamInput.spool(exchange.getRequestBody(), lines), replay);
                }
            };
            String id = runId();
            DemoEvidence.Snapshot accepted = DemoEvidence.Snapshot.beforeRun(id, "STARTING",
                    "Checking Kafka partitions and observation topics", annEnabled,
                    new DemoEvidence.RunMetrics(request.mode(), request.planned(), System.currentTimeMillis(),
                            0, 0, Map.of(), Map.of(), Map.of(), 0));
            latest.set(accepted);
            DemoRunner.Request submitted = request;
            worker.submit(() -> {
                try {
                    runner.run(id, submitted, stop, latest::set).ifPresent(evidence -> {
                        var capture = latest.get();
                        var waiting = evidence.snapshot("VERIFYING",
                                "Checking Oracle every 15 seconds for up to an hour. A new run replaces this check.",
                                capture.published(), capture.metrics());
                        latest.set(waiting);
                        verifyStorage(worker, evidence, waiting, System.nanoTime() + Duration.ofHours(1).toNanos());
                    });
                } finally {
                    active.compareAndSet(stop, null);
                }
            });
            scheduled = true;
            json(exchange, 202, accepted);
        } catch (IllegalArgumentException invalid) {
            json(exchange, 400, Map.of("error", invalid.getMessage()));
        } catch (IOException unableToStage) {
            if (scheduled) {
                throw unableToStage;
            }
            json(exchange, 500, Map.of("error", "Could not read or stage the transaction input."));
        } finally {
            if (!scheduled) {
                try {
                    if (request != null) {
                        request.close();
                    }
                } finally {
                    active.compareAndSet(stop, null);
                }
            }
        }
    }

    private void verifyStorage(ScheduledExecutorService worker, DemoEvidence evidence,
                               DemoEvidence.Snapshot waiting, long deadline) {
        worker.schedule(() -> {
            if (latest.get() != waiting) {
                return;
            }
            try {
                runner.probeStoredSignal(evidence);
            } catch (InterruptedException stopped) {
                Thread.currentThread().interrupt();
                return;
            }
            boolean confirmed = !evidence.needsOracleSignal();
            if (!confirmed && System.nanoTime() < deadline) {
                verifyStorage(worker, evidence, waiting, deadline);
                return;
            }
            // A new run can replace the snapshot while the HTTP request is in flight.
            latest.compareAndSet(waiting, evidence.snapshot(confirmed ? "COMPLETE" : "INCOMPLETE",
                    confirmed ? "Oracle confirmed the stored graph signal." : "Oracle signal lookup remained unconfirmed.",
                    waiting.published(), waiting.metrics()));
        }, 15, TimeUnit.SECONDS);
    }

    private static void handleFlink(HttpExchange exchange, DemoSystem system) throws IOException {
        if (!"GET".equals(exchange.getRequestMethod())) {
            methodNotAllowed(exchange, "GET");
            return;
        }
        String query = exchange.getRequestURI().getRawQuery();
        try {
            var detail = system.job(query != null && query.startsWith("job=") ? query.substring(4) : null);
            if (detail.isPresent()) {
                json(exchange, 200, detail.get());
            } else {
                json(exchange, 503, Map.of("error", "Flink operator details are unavailable."));
            }
        } catch (IllegalArgumentException invalid) {
            json(exchange, 400, Map.of("error", invalid.getMessage()));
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
