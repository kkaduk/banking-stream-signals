package io.bankstream.flink.detector;

import io.bankstream.flink.Coverage;
import io.bankstream.flink.FlinkOptions;
import io.bankstream.flink.SignalDetector;
import io.bankstream.flink.SignalOutput;
import io.bankstream.flink.model.KafkaEvent;
import io.bankstream.flink.model.ResolvedTransaction;
import java.time.Duration;
import java.util.ArrayList;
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

public final class AdjacencyDetector implements SignalDetector {
    private static final long AGE = Duration.ofHours(24).toMillis();
    private static final long MINUTE = Duration.ofMinutes(1).toMillis();

    @Override public String name() { return "adjacency"; }

    @Override
    public DataStream<KafkaEvent> attach(DataStream<ResolvedTransaction> canonical, FlinkOptions options) {
        return canonical.filter(transaction -> transaction.firstPosted).name("Posted adjacency observations")
                .uid("adjacency-posted-v1").keyBy(ResolvedTransaction::sender)
                .process(new Neighbors(options.adjacencyLimit()))
                .name("Bounded temporal adjacency").uid("bounded-adjacency-v1");
    }

    private static final class Neighbors extends KeyedProcessFunction<String, ResolvedTransaction, KafkaEvent> {
        private final int limit;
        private transient MapState<String, Long> links;
        private transient ValueState<Long> highTime;
        private transient ValueState<Long> lostUntil;
        private transient ValueState<Long> nextTimer;
        private transient Counter evicted;
        private transient Counter emitted;

        Neighbors(int limit) {
            this.limit = limit;
        }

        @Override
        public void open(OpenContext context) {
            links = getRuntimeContext().getMapState(new MapStateDescriptor<>("neighbors", String.class, Long.class));
            highTime = getRuntimeContext().getState(new ValueStateDescriptor<>("high-time", Long.class));
            lostUntil = getRuntimeContext().getState(new ValueStateDescriptor<>("truncation-until", Long.class));
            nextTimer = getRuntimeContext().getState(new ValueStateDescriptor<>("next-cleanup", Long.class));
            evicted = getRuntimeContext().getMetricGroup().counter("degree_evictions");
            emitted = getRuntimeContext().getMetricGroup().counter("signals_emitted");
        }

        @Override
        public void processElement(ResolvedTransaction transaction, Context context, Collector<KafkaEvent> out) throws Exception {
            Long previousHigh = highTime.value();
            long asOf = previousHigh == null ? transaction.eventTime : Math.max(transaction.eventTime, previousHigh);
            if (transaction.eventTime <= asOf - AGE) {
                return;
            }

            highTime.update(asOf);
            String neighbor = transaction.receiver();
            Long seen = links.get(neighbor);
            links.put(neighbor, seen == null ? transaction.eventTime : Math.max(seen, transaction.eventTime));
            Neighborhood view = prune(asOf);
            if (view.removed != null) {
                out.collect(Coverage.issue("ADJACENCY_OVERFLOW", context.getCurrentKey(), view.removed,
                        Math.max(0, asOf - AGE), asOf + AGE));
            }
            schedule(view.oldestTime(), context);
            if ((seen == null || seen <= asOf - AGE) && links.contains(neighbor)) {
                Long capped = lostUntil.value();
                out.collect(SignalOutput.observation("BOUNDED_ADJACENCY", context.getCurrentKey(),
                        transaction.transactionId, asOf, List.of(transaction.transactionId),
                        Map.of("outgoing_degree_24h", (double) view.degree(), "observed_new_counterparty", 1.0),
                        List.of(transaction.transactionId), capped != null && capped > asOf));
                emitted.inc();
            }
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext context, Collector<KafkaEvent> out) throws Exception {
            nextTimer.clear();
            Neighborhood view = prune(timestamp);
            if (view.degree() == 0) {
                highTime.clear();
                lostUntil.clear();
            } else {
                schedule(view.oldestTime(), context);
            }
        }

        private Neighborhood prune(long asOf) throws Exception {
            List<String> expired = new ArrayList<>();
            String oldest = null;
            long oldestTime = Long.MAX_VALUE;
            long secondOldest = Long.MAX_VALUE;
            int degree = 0;
            for (Map.Entry<String, Long> link : links.entries()) {
                long time = link.getValue();
                String key = link.getKey();
                if (time <= asOf - AGE) {
                    expired.add(key);
                    continue;
                }
                degree++;
                if (time < oldestTime || time == oldestTime && (oldest == null || key.compareTo(oldest) < 0)) {
                    secondOldest = oldestTime;
                    oldestTime = time;
                    oldest = key;
                } else {
                    secondOldest = Math.min(secondOldest, time);
                }
            }
            for (String key : expired) {
                links.remove(key);
            }
            String removed = null;
            if (degree > limit) {
                removed = oldest;
                links.remove(oldest);
                Long previous = lostUntil.value();
                long cutoff = oldestTime + AGE;
                lostUntil.update(previous == null ? cutoff : Math.max(cutoff, previous));
                evicted.inc();
                degree--;
                oldestTime = secondOldest;
            }
            return new Neighborhood(degree, oldestTime, removed);
        }

        private void schedule(long oldestTime, Context context) throws Exception {
            if (oldestTime == Long.MAX_VALUE) {
                return;
            }
            long cleanup = ((oldestTime + AGE + MINUTE - 1) / MINUTE) * MINUTE;
            Long previous = nextTimer.value();
            if (previous != null && cleanup == previous) {
                return;
            }
            if (previous != null) {
                context.timerService().deleteEventTimeTimer(previous);
            }
            context.timerService().registerEventTimeTimer(cleanup);
            nextTimer.update(cleanup);
        }
    }

    private record Neighborhood(int degree, long oldestTime, String removed) {}
}
