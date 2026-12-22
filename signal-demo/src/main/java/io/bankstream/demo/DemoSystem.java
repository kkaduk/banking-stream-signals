package io.bankstream.demo;

import com.fasterxml.jackson.databind.JsonNode;
import io.bankstream.contracts.Json;
import io.bankstream.contracts.Topics;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.common.TopicPartitionInfo;

final class DemoSystem implements AutoCloseable {
    private static final Set<String> SERVICE_METRICS = Set.of(
            "bank_signals_audit_scan_epoch", "bank_signals_audit_offsets_remaining", "bank_signals_repair_open",
            "bank_signals_graph_retries_total", "bank_signals_graph_barrier_waits_total", "bank_signals_graph_seeds_staged_total",
            "bank_signals_graph_outbox_published_total");
    private final String flinkUrl;
    private final String signalUrl;
    private final String brokers;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(900)).build();
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
    private volatile Status status = new Status(new Flink(false, List.of()), new Oracle(false, "UNKNOWN"), List.of(), Map.of());

    DemoSystem(String brokers, String flinkUrl, String signalUrl) {
        this.brokers = brokers;
        this.flinkUrl = flinkUrl.replaceFirst("/+$", "");
        this.signalUrl = signalUrl.replaceFirst("/+$", "");
    }

    void start() {
        executor.scheduleWithFixedDelay(this::refresh, 0, 8, TimeUnit.SECONDS);
    }

    Status status() {
        return status;
    }

    Optional<JobDetail> job(String id) {
        if (id == null || !id.matches("[0-9a-fA-F]{32}")) {
            throw new IllegalArgumentException("Expected a 32-character Flink job ID.");
        }
        return get(flinkUrl + "/jobs/" + id).map(detail -> {
            List<Operator> operators = new ArrayList<>();
            for (JsonNode vertex : detail.path("vertices")) {
                JsonNode values = vertex.path("metrics");
                operators.add(new Operator(vertex.path("name").asText(), vertex.path("status").asText(),
                        vertex.path("parallelism").asInt(), number(values, "read-records"),
                        number(values, "write-records"), number(values, "accumulated-backpressured-time")));
            }
            return new JobDetail(detail.path("name").asText(), detail.path("state").asText(), operators);
        });
    }

    private void refresh() {
        Optional<JsonNode> overview = get(flinkUrl + "/jobs/overview");
        List<Job> jobs = new ArrayList<>();
        overview.ifPresent(value -> {
            for (JsonNode node : value.path("jobs")) {
                String name = node.path("name").asText();
                if (name.startsWith("bankstream-")) {
                    jobs.add(new Job(name, node.path("state").asText(), node.path("jid").asText()));
                }
            }
        });
        // Let Hikari's two-second acquisition timeout return a useful HTTP 503.
        String readiness = request(signalUrl + "/actuator/health/readiness", Duration.ofSeconds(4))
                .map(reply -> switch (reply.statusCode()) {
                    case 200 -> decode(reply.body()).map(value -> value.path("status").asText("UNKNOWN")).orElse("UNKNOWN");
                    case 503 -> "DOWN";
                    default -> "UNKNOWN";
                }).orElse("UNREACHABLE");
        Map<String, Long> metrics = request(signalUrl + "/actuator/prometheus")
                .filter(reply -> reply.statusCode() == 200)
                .map(reply -> serviceMetrics(reply.body())).orElse(Map.of());
        status = new Status(new Flink(overview.isPresent(), jobs), new Oracle("UP".equals(readiness), readiness),
                kafkaPartitions(), metrics);
    }

    // Only expose deployment-wide counters and gauges used by the dashboard.
    static Map<String, Long> serviceMetrics(String scrape) {
        Map<String, Long> metrics = new HashMap<>();
        scrape.lines().filter(line -> line.startsWith("bank_signals_")).forEach(line -> {
            int labels = line.indexOf('{');
            int separator = labels < 0 ? line.indexOf(' ') : line.lastIndexOf('}') + 1;
            if (separator <= 0) {
                return;
            }
            String name = line.substring(0, labels < 0 ? separator : labels);
            if (name.equals("bank_signals_projection_retries_total") || name.equals("bank_signals_projection_records_total")
                    || name.equals("bank_signals_projection_lag")) {
                String tags = line.substring(name.length(), separator);
                String topic = tags.contains("topic=\"" + Topics.EDGES + "\"") ? "edges"
                        : tags.contains("topic=\"" + Topics.SIGNALS + "\"") ? "online"
                        : tags.contains("topic=\"" + Topics.GRAPH_SIGNALS + "\"") ? "graph" : null;
                if (topic == null || (name.endsWith("_records_total") && !tags.contains("outcome=\"written\""))) {
                    return;
                }
                name = topic + (name.endsWith("_records_total") ? "_written" : name.endsWith("_lag") ? "_lag" : "_retries");
            } else if (name.equals("bank_signals_graph_pending")) {
                String tags = line.substring(name.length(), separator);
                if (tags.contains("algorithm=\"FAN_IN\"")) {
                    name = "fan_in_pending";
                } else if (tags.contains("algorithm=\"RAPID_RELAY\"")) {
                    name = "rapid_relay_pending";
                } else {
                    return;
                }
            } else if (!SERVICE_METRICS.contains(name)) {
                return;
            }
            try {
                double value = Double.parseDouble(line.substring(separator).strip());
                if (Double.isFinite(value) && value >= 0) {
                    // Lag is a per-worker maximum. Show the most delayed worker per topic.
                    metrics.merge(name, (long) value, Math::max);
                }
            } catch (NumberFormatException unavailable) {
                // Ignore individual unavailable samples without interrupting status refresh.
            }
        });
        return Map.copyOf(metrics);
    }

    private List<Integer> kafkaPartitions() {
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", brokers,
                "request.timeout.ms", "1500", "default.api.timeout.ms", "1800"))) {
            return admin.describeTopics(List.of(Topics.RAW), new DescribeTopicsOptions().timeoutMs(1400))
                    .allTopicNames().get(1800, TimeUnit.MILLISECONDS).get(Topics.RAW)
                    .partitions().stream().map(TopicPartitionInfo::partition).sorted().toList();
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | TimeoutException | RuntimeException unavailable) {
            // An empty result means broker metadata is currently unavailable.
        }
        return List.of();
    }

    private Optional<JsonNode> get(String url) {
        return request(url).filter(reply -> reply.statusCode() == 200).flatMap(reply -> decode(reply.body()));
    }

    private static Optional<JsonNode> decode(String body) {
        try {
            return Optional.of(Json.read(body, JsonNode.class));
        } catch (IllegalArgumentException invalid) {
            return Optional.empty();
        }
    }

    private Optional<HttpResponse<String>> request(String url) {
        return request(url, Duration.ofMillis(1800));
    }

    private Optional<HttpResponse<String>> request(String url, Duration timeout) {
        try {
            return Optional.of(http.send(HttpRequest.newBuilder(URI.create(url))
                    .timeout(timeout).GET().build(), HttpResponse.BodyHandlers.ofString()));
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        } catch (IOException | IllegalArgumentException unavailable) {
            // Surface unavailable services without breaking the dashboard.
        }
        return Optional.empty();
    }

    private static Long number(JsonNode node, String name) {
        JsonNode value = node.path(name);
        return value.isNumber() && value.asLong() >= 0 ? value.asLong() : null;
    }

    @Override
    public void close() {
        executor.shutdownNow();
    }

    record Status(Flink flink, Oracle oracle, List<Integer> partitions, Map<String, Long> metrics) {}
    record Flink(boolean reachable, List<Job> jobs) {}
    record Job(String name, String state, String id) {}
    record Oracle(boolean reachable, String readiness) {}
    record JobDetail(String name, String state, List<Operator> operators) {}
    record Operator(String name, String state, int parallelism, Long readRecords, Long writeRecords,
                    Long backpressuredMillis) {}
}
