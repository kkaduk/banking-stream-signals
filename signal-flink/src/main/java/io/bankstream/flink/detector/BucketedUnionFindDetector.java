package io.bankstream.flink.detector;

import io.bankstream.flink.Coverage;
import io.bankstream.flink.FlinkOptions;
import io.bankstream.flink.SignalDetector;
import io.bankstream.flink.SignalOutput;
import io.bankstream.flink.model.KafkaEvent;
import io.bankstream.flink.model.ResolvedTransaction;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public final class BucketedUnionFindDetector implements SignalDetector {
    private static final long HOUR = Duration.ofHours(1).toMillis();
    private static final long DAY = Duration.ofDays(1).toMillis();

    @Override public String name() { return "bucketed-union-find"; }

    @Override
    public DataStream<KafkaEvent> attach(DataStream<ResolvedTransaction> canonical, FlinkOptions options) {
        int shards = options.dsuShards();
        return canonical.filter(transaction -> transaction.firstPosted && !transaction.senderId.equals(transaction.receiverId))
                .name("Posted non-self connectivity observations").uid("dsu-posted-v1")
                .flatMap((ResolvedTransaction transaction, Collector<EpochEdge> out) -> {
                    int shard = Math.floorMod(transaction.receiver().hashCode(), shards);
                    out.collect(new EpochEdge(transaction, HOUR, shard));
                    out.collect(new EpochEdge(transaction, DAY, shard));
                }).returns(EpochEdge.class).name("Connectivity epochs").uid("dsu-epochs-v1")
                .keyBy(EpochEdge::partition)
                .process(new LocalForest(options.dsuVertexLimit(), shards))
                .name("Shard-local time-bucketed Union-Find").uid("local-union-find-v1");
    }

    public static class EpochEdge {
        public String transactionId;
        public String source;
        public String target;
        public long timestamp;
        public long end;
        public long window;
        public int shard;

        public EpochEdge() {}

        EpochEdge(ResolvedTransaction transaction, long window, int shard) {
            transactionId = transaction.transactionId;
            source = transaction.sender();
            target = transaction.receiver();
            timestamp = transaction.eventTime;
            end = Math.floorDiv(timestamp, window) * window + window;
            this.window = window;
            this.shard = shard;
        }

        String partition() {
            return window + ":" + end + ":" + shard;
        }
    }

    private static final class LocalForest extends KeyedProcessFunction<String, EpochEdge, KafkaEvent> {
        private final int vertexLimit;
        private final int shardCount;
        private transient MapState<String, String> parent;
        private transient MapState<String, Integer> size;
        private transient ValueState<Integer> count;
        private transient ValueState<Boolean> capped;
        private transient Counter overflow;
        private transient Counter emitted;

        LocalForest(int vertexLimit, int shardCount) {
            this.vertexLimit = vertexLimit;
            this.shardCount = shardCount;
        }

        @Override
        public void open(OpenContext context) {
            parent = getRuntimeContext().getMapState(new MapStateDescriptor<>("parent", String.class, String.class));
            size = getRuntimeContext().getMapState(new MapStateDescriptor<>("component-size", String.class, Integer.class));
            count = getRuntimeContext().getState(new ValueStateDescriptor<>("vertices", Integer.class));
            capped = getRuntimeContext().getState(new ValueStateDescriptor<>("vertex-cap-reached", Boolean.class));
            overflow = getRuntimeContext().getMetricGroup().counter("vertex_limit_drops");
            emitted = getRuntimeContext().getMetricGroup().counter("signals_emitted");
        }

        @Override
        public void processElement(EpochEdge edge, Context context, Collector<KafkaEvent> out) throws Exception {
            Integer vertices = count.value();
            if (vertices == null) {
                vertices = 0;
                context.timerService().registerEventTimeTimer(edge.end);
            }
            boolean addSource = !parent.contains(edge.source);
            boolean addTarget = !parent.contains(edge.target);
            int nextCount = vertices + (addSource ? 1 : 0) + (addTarget ? 1 : 0);
            if (nextCount > vertexLimit) {
                count.update(vertices);
                capped.update(true);
                overflow.inc();
                out.collect(Coverage.issue("DSU_OVERFLOW", edge.partition(), edge.transactionId,
                        edge.end - edge.window, edge.end));
                return;
            }
            if (addSource) {
                add(edge.source);
            }
            if (addTarget) {
                add(edge.target);
            }
            count.update(nextCount);

            String first = find(edge.source);
            String second = find(edge.target);
            if (first.equals(second)) {
                return;
            }
            int firstSize = size.get(first);
            int secondSize = size.get(second);
            String root = firstSize > secondSize || firstSize == secondSize && first.compareTo(second) < 0
                    ? first : second;
            String attached = root.equals(first) ? second : first;
            int merged = firstSize + secondSize;
            parent.put(attached, root);
            size.remove(attached);
            size.put(root, merged);
            if (merged >= 3 && (Math.max(firstSize, secondSize) < 3
                    || Integer.highestOneBit(merged) > Integer.highestOneBit(Math.max(firstSize, secondSize)))) {
                out.collect(SignalOutput.observation("TIME_BUCKETED_UNION_FIND", root, edge.transactionId,
                        edge.timestamp, List.of(edge.partition(), edge.transactionId),
                        Map.of("fragment_size", (double) merged, "epoch_end_ms", (double) edge.end,
                                "epoch_duration_ms", (double) edge.window, "shard_count", (double) shardCount),
                        List.of(edge.transactionId), shardCount > 1 || Boolean.TRUE.equals(capped.value()),
                        "TRANSFER:" + edge.window + ":SHARD:" + edge.shard));
                emitted.inc();
            }
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext context, Collector<KafkaEvent> out) throws Exception {
            parent.clear();
            size.clear();
            count.clear();
            capped.clear();
        }

        private void add(String vertex) throws Exception {
            parent.put(vertex, vertex);
            size.put(vertex, 1);
        }

        private String find(String vertex) throws Exception {
            String link = parent.get(vertex);
            while (!vertex.equals(link)) {
                String grandparent = parent.get(link);
                parent.put(vertex, grandparent);
                vertex = link;
                link = grandparent;
            }
            return vertex;
        }
    }
}
