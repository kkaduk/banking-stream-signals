package io.bankstream.flink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.bankstream.contracts.CoverageIssue;
import io.bankstream.contracts.GraphEdge;
import io.bankstream.contracts.InputDecision;
import io.bankstream.contracts.Json;
import io.bankstream.contracts.Signal;
import io.bankstream.contracts.Topics;
import io.bankstream.contracts.TransactionEvent;
import io.bankstream.demo.Scenario;
import io.bankstream.flink.model.KafkaEvent;
import io.bankstream.flink.model.KafkaInput;
import io.bankstream.flink.model.ResolvedTransaction;
import io.bankstream.oracle.GraphFixture;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.ServiceLoader;
import java.util.Set;
import java.util.stream.Collectors;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;

class DemoFixtureIT {
    private record Results(List<Signal> online, Map<String, GraphEdge> currentEdges, int canonicalCount,
                           List<InputDecision> decisions, List<CoverageIssue> issues) {}

    private static Results run(List<TransactionEvent> transactions) throws Exception {
        List<KafkaInput> input = transactions.stream()
                .map(event -> new KafkaInput(new ResolvedTransaction(event), event.transactionId(), null))
                .toList();
        StreamExecutionEnvironment environment = StreamExecutionEnvironment.createLocalEnvironment(1);
        environment.setStateBackend(new EmbeddedRocksDBStateBackend(true));
        SingleOutputStreamOperator<ResolvedTransaction> canonical = environment.fromCollection(input)
                .assignTimestampsAndWatermarks(WatermarkStrategy.<KafkaInput>forBoundedOutOfOrderness(Duration.ofSeconds(2))
                        .withTimestampAssigner((event, ignored) -> event.transaction.eventTime))
                .keyBy(event -> event.transaction.transactionId)
                .process(new CanonicalLifecycle(Duration.ofHours(1)));
        DataStream<KafkaEvent> output = canonical.getSideOutput(CanonicalLifecycle.OUTPUT);
        FlinkOptions options = FlinkOptions.parse(new String[]{"--dsu-shards", "1"});
        for (SignalDetector detector : ServiceLoader.load(SignalDetector.class)) {
            output = output.union(detector.attach(canonical, options));
        }

        List<Signal> online = new ArrayList<>();
        Map<String, GraphEdge> currentEdges = new HashMap<>();
        List<InputDecision> decisions = new ArrayList<>();
        List<CoverageIssue> issues = new ArrayList<>();
        int canonicalCount = 0;
        try (CloseableIterator<KafkaEvent> records = output.executeAndCollect()) {
            while (records.hasNext()) {
                KafkaEvent record = records.next();
                switch (record.topic) {
                    case Topics.SIGNALS -> online.add(Json.read(record.value, Signal.class));
                    case Topics.EDGES -> {
                        GraphEdge edge = Json.read(record.value, GraphEdge.class);
                        currentEdges.merge(edge.edgeId(), edge, (earlier, incoming) ->
                                incoming.revision() > earlier.revision() ? incoming : earlier);
                    }
                    case Topics.TRANSACTIONS -> canonicalCount++;
                    case Topics.DECISIONS -> decisions.add(Json.read(record.value, InputDecision.class));
                    case Topics.REPAIRS -> issues.add(Json.read(record.value, CoverageIssue.class));
                    default -> throw new AssertionError("Unexpected demo output topic: " + record.topic);
                }
            }
        }
        return new Results(online, currentEdges, canonicalCount, decisions, issues);
    }

    @Test
    void verifiesDashboardCardWalkthrough() throws Exception {
        List<TransactionEvent> inputs;
        try (var stream = getClass().getResourceAsStream("/card-collection.jsonl")) {
            inputs = new String(stream.readAllBytes(), StandardCharsets.UTF_8).lines()
                    .map(line -> Json.read(line, TransactionEvent.class)).toList();
        }
        assertEquals(5, inputs.size());
        Results result = run(inputs);
        assertEquals(4, result.canonicalCount());
        assertEquals(7, result.currentEdges().size());
        assertEquals(Map.of("BOUNDED_ADJACENCY", 4L, "TIME_BUCKETED_UNION_FIND", 4L,
                        "VELOCITY", 2L, "NEIGHBORHOOD_SKETCH", 2L, "FAN_IN", 1L,
                        "SHARED_IDENTIFIER", 1L, "RAPID_RELAY", 1L),
                result.online().stream().collect(Collectors.groupingBy(Signal::algorithm, Collectors.counting())));
        for (Signal signal : result.online()) {
            switch (signal.algorithm()) {
                case "VELOCITY" -> assertEquals(11500.0, signal.features().get("amount_minor_5m_PLN"));
                case "SHARED_IDENTIFIER" -> assertEquals("CARD:K9", signal.subjectId());
                case "RAPID_RELAY" -> {
                    assertEquals(List.of("T1", "T4"), signal.evidence());
                    assertEquals(120000.0, signal.features().get("duration_ms"));
                    assertEquals(0.9, signal.features().get("amount_similarity"));
                }
            }
            if (Set.of("RAPID_RELAY", "FAN_IN").contains(signal.algorithm())) {
                assertEquals("ACCOUNT:B", signal.subjectId());
                assertEquals(Set.copyOf(Scenario.GRAPH_ALGORITHMS),
                        GraphFixture.algorithms(signal, result.currentEdges().values()));
            }
        }
    }

    @Test
    void tracesRevisionExampleFromTheDashboard() throws Exception {
        try (var stream = getClass().getResourceAsStream("/web/revisions.jsonl")) {
            var result = run(new String(stream.readAllBytes(), StandardCharsets.UTF_8).lines()
                    .map(line -> Json.read(line, TransactionEvent.class)).toList());
            assertEquals(List.of("ACCEPTED", "DUPLICATE", "CONFLICT", "ACCEPTED", "STALE"),
                    result.decisions().stream().map(InputDecision::outcome).toList());
            assertEquals(List.of("CONFLICT", "CORRECTION"),
                    result.issues().stream().map(CoverageIssue::reason).toList());
            assertEquals(2, result.canonicalCount());
            assertEquals(1, result.currentEdges().size());
            assertFalse(result.currentEdges().values().iterator().next().active());
        }
    }

    @Test
    void exercisesEverySignalFamilyWithTheDemoTransactions() throws Exception {
        Scenario demo = Scenario.create("demo-test", Instant.parse("2026-04-04T10:00:00Z"));
        Results result = run(demo.transactions());
        List<Signal> online = result.online();
        Map<String, GraphEdge> currentEdges = result.currentEdges();
        assertEquals(24, result.canonicalCount());
        assertEquals(Map.of("ACCEPTED", 24L, "DUPLICATE", 1L), result.decisions().stream()
                .collect(Collectors.groupingBy(InputDecision::outcome, Collectors.counting())));
        assertEquals(21, result.decisions().stream().filter(InputDecision::firstPosted).count());
        assertTrue(result.issues().stream().anyMatch(issue -> issue.reason().equals("CORRECTION")
                && issue.affectedKey().equals("demo-test~reversal") && issue.throughMs() - issue.fromMs() == 15000));
        assertEquals(Set.copyOf(Scenario.ONLINE_ALGORITHMS),
                online.stream().map(Signal::algorithm).collect(Collectors.toSet()));
        assertTrue(online.stream().anyMatch(signal -> "TWO_HOP_RELAY:PLN".equals(signal.scope())));
        assertTrue(online.stream().allMatch(signal -> demo.matches(signal.subjectId())));
        List<GraphEdge> reversed = currentEdges.values().stream()
                .filter(edge -> "demo-test~reversal".equals(edge.transactionId())).toList();
        assertEquals(2, reversed.size());
        assertTrue(reversed.stream().allMatch(edge -> edge.revision() == 2));
        assertFalse(reversed.stream().anyMatch(GraphEdge::active));

        for (String hub : List.of("hub-a", "hub-b")) {
            Signal seed = online.stream().filter(signal ->
                    "FAN_IN".equals(signal.algorithm()) && demo.subjects().get(hub).equals(signal.subjectId()))
                    .findFirst().orElseThrow();
            assertEquals(Set.copyOf(Scenario.GRAPH_ALGORITHMS), GraphFixture.algorithms(seed, currentEdges.values()));
        }
    }
}
