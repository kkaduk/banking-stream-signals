package io.bankstream.flink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.bankstream.contracts.GraphEdge;
import io.bankstream.contracts.Json;
import io.bankstream.contracts.Signal;
import io.bankstream.contracts.Topics;
import io.bankstream.demo.Scenario;
import io.bankstream.flink.model.KafkaEvent;
import io.bankstream.flink.model.KafkaInput;
import io.bankstream.flink.model.ResolvedTransaction;
import io.bankstream.oracle.GraphFixture;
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
    @Test
    void exercisesEverySignalFamilyWithTheDemoTransactions() throws Exception {
        Scenario demo = Scenario.create("demo-test", Instant.parse("2026-04-04T10:00:00Z"));
        List<KafkaInput> input = demo.transactions().stream()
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
                    default -> throw new AssertionError("Unexpected demo output topic: " + record.topic);
                }
            }
        }
        assertEquals(24, canonicalCount);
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
