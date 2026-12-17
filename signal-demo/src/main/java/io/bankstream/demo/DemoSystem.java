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
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.DescribeTopicsOptions;
import org.apache.kafka.common.TopicPartitionInfo;

final class DemoSystem implements AutoCloseable {
    private final String flinkUrl;
    private final String signalUrl;
    private final String brokers;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofMillis(900)).build();
    private final ScheduledExecutorService executor = Executors.newSingleThreadScheduledExecutor();
    private volatile Status status = new Status(new Flink(false, List.of()), new Oracle(false), List.of());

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
        boolean oracleReady = get(signalUrl + "/actuator/health/readiness")
                .filter(value -> value.path("status").asText().equals("UP")).isPresent();
        status = new Status(new Flink(overview.isPresent(), jobs), new Oracle(oracleReady), kafkaPartitions());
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
        try {
            HttpResponse<String> reply = http.send(HttpRequest.newBuilder(URI.create(url))
                    .timeout(Duration.ofMillis(1800)).GET().build(), HttpResponse.BodyHandlers.ofString());
            if (reply.statusCode() == 200) {
                return Optional.of(Json.read(reply.body(), JsonNode.class));
            }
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

    record Status(Flink flink, Oracle oracle, List<Integer> partitions) {}
    record Flink(boolean reachable, List<Job> jobs) {}
    record Job(String name, String state, String id) {}
    record Oracle(boolean reachable) {}
    record JobDetail(String name, String state, List<Operator> operators) {}
    record Operator(String name, String state, int parallelism, Long readRecords, Long writeRecords,
                    Long backpressuredMillis) {}
}
