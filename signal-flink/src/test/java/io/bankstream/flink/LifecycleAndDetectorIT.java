package io.bankstream.flink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.bankstream.contracts.GraphEdge;
import io.bankstream.contracts.Json;
import io.bankstream.contracts.Signal;
import io.bankstream.contracts.Topics;
import io.bankstream.contracts.TransactionEvent;
import io.bankstream.flink.model.KafkaEvent;
import io.bankstream.flink.model.KafkaInput;
import io.bankstream.flink.model.ResolvedTransaction;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.ServiceLoader;
import java.util.stream.Collectors;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;

class LifecycleAndDetectorIT {
    @Test
    void postsOneReversalAndRunsAllProvidersOnBoundedState() throws Exception {
        long start = 1_767_225_600_000L;
        StreamExecutionEnvironment environment = StreamExecutionEnvironment.createLocalEnvironment(1);
        environment.setStateBackend(new EmbeddedRocksDBStateBackend(true));
        List<KafkaInput> input = List.of(
                observation("d", 1, start + 1_000, "a", "sink", "DECLINED", null),
                observation("first", 1, start + 3_000, "a", "sink", "POSTED", "device"),
                observation("first", 1, start + 3_000, "a", "sink", "POSTED", "device"),
                observation("second", 1, start + 2_000, "b", "sink", "POSTED", null),
                observation("third", 1, start + 5_000, "c", "sink", "POSTED", null),
                observation("first", 2, start + 6_000, "a", "sink", "REVERSED", null));

        SingleOutputStreamOperator<ResolvedTransaction> canonical = environment.fromCollection(input)
                .assignTimestampsAndWatermarks(WatermarkStrategy
                        .<KafkaInput>forBoundedOutOfOrderness(Duration.ofSeconds(2))
                        .withTimestampAssigner((event, ignored) -> event.transaction.eventTime))
                .keyBy(event -> event.transaction.transactionId)
                .process(new CanonicalLifecycle(Duration.ofHours(1)));
        DataStream<KafkaEvent> output = canonical.getSideOutput(CanonicalLifecycle.OUTPUT);
        FlinkOptions options = FlinkOptions.parse(new String[]{"--dsu-shards", "1"});
        for (SignalDetector detector : ServiceLoader.load(SignalDetector.class)) {
            output = output.union(detector.attach(canonical, options));
        }

        List<KafkaEvent> received = new ArrayList<>();
        try (CloseableIterator<KafkaEvent> records = output.executeAndCollect()) {
            while (records.hasNext()) {
                received.add(records.next());
            }
        }
        assertEquals(5, received.stream().filter(event -> Topics.TRANSACTIONS.equals(event.topic)).count());
        List<GraphEdge> firstEdges = received.stream()
                .filter(event -> Topics.EDGES.equals(event.topic))
                .map(event -> Json.read(event.value, GraphEdge.class))
                .filter(edge -> "first".equals(edge.transactionId()))
                .sorted(Comparator.comparingLong(GraphEdge::revision).thenComparing(GraphEdge::relationship))
                .toList();
        assertEquals(4, firstEdges.size());
        assertTrue(firstEdges.subList(0, 2).stream().allMatch(GraphEdge::active));
        assertTrue(firstEdges.subList(2, 4).stream().noneMatch(GraphEdge::active));
        assertEquals(firstEdges.get(0).edgeId(), firstEdges.get(2).edgeId());
        assertEquals(firstEdges.get(1).edgeId(), firstEdges.get(3).edgeId());

        List<Signal> online = received.stream().filter(event -> Topics.SIGNALS.equals(event.topic))
                .map(event -> Json.read(event.value, Signal.class)).toList();
        var algorithms = online.stream().map(Signal::algorithm).collect(Collectors.toSet());
        assertTrue(algorithms.containsAll(List.of("TEMPORAL_CEP", "BOUNDED_ADJACENCY", "VELOCITY", "FAN_IN",
                "NEIGHBORHOOD_SKETCH", "TIME_BUCKETED_UNION_FIND")), algorithms::toString);
        Signal fanIn = online.stream().filter(signal -> "FAN_IN".equals(signal.algorithm())).findFirst().orElseThrow();
        assertEquals("INCOMING:PLN", fanIn.scope());
        assertEquals(3.0, fanIn.features().get("distinct_counterparties_5m"));
    }

    private static KafkaInput observation(String txn, long revision, long time, String source, String target,
                                          String status, String device) {
        TransactionEvent event = new TransactionEvent(txn, revision, time, source, target,
                100, "PLN", status, device, null, null, null);
        return new KafkaInput(new ResolvedTransaction(event), txn, null);
    }
}
