package io.bankstream.flink.detector;

import io.bankstream.flink.Coverage;
import io.bankstream.flink.FlinkOptions;
import io.bankstream.flink.SignalDetector;
import io.bankstream.flink.SignalOutput;
import io.bankstream.flink.StableIds;
import io.bankstream.flink.model.KafkaEvent;
import io.bankstream.flink.model.ResolvedTransaction;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;

public final class MotifDetector implements SignalDetector {
    private static final org.apache.flink.util.OutputTag<KafkaEvent> REPAIRS =
            new org.apache.flink.util.OutputTag<>("motif-repairs") {};
    private static final long RELAY = Duration.ofMinutes(10).toMillis();
    private static final long WINDOW = Duration.ofHours(1).toMillis();
    private static final long PANE = Duration.ofMinutes(1).toMillis();
    private static final double MIN_AMOUNT_SIMILARITY = 0.65;

    @Override public String name() { return "transfer-motifs"; }

    @Override
    public DataStream<KafkaEvent> attach(DataStream<ResolvedTransaction> canonical, FlinkOptions options) {
        DataStream<Leg> transfers = canonical.filter(transaction -> transaction.firstPosted
                        && !transaction.senderId.equals(transaction.receiverId))
                .name("Posted motif observations").uid("motifs-posted-v1")
                .map(transaction -> new Leg(transaction, false))
                .name("Transfer motif legs").uid("motif-legs-v1");
        var paths = transfers.flatMap((Leg leg, Collector<Leg> out) -> {
                    out.collect(leg);
                    out.collect(leg.incoming());
                }).returns(Leg.class).name("Route legs by middle account").uid("motif-middle-route-v1")
                .keyBy(Leg::middle)
                .process(new RelayPaths(options.motifLimit()))
                .name("Bounded two-leg paths").uid("motif-paths-v1");

        DataStream<KafkaEvent> relays = paths.filter(path -> path.second.at - path.first.at <= RELAY)
                .name("Rapid relays").uid("rapid-relay-filter-v1").map(path -> {
                    List<String> evidence = path.evidence();
                    return SignalOutput.observation("RAPID_RELAY", path.first.to, path.second.id,
                            path.second.at, evidence, Map.of(
                                    "duration_ms", (double) (path.second.at - path.first.at),
                                    "amount_similarity", similarity(path.first, path.second)), evidence, path.truncated);
                }).name("Emit rapid relays").uid("rapid-relay-output-v1");

        DataStream<KafkaEvent> cycles = paths.connect(transfers)
                .keyBy(Path::endpoints, leg -> StableIds.of(leg.to, leg.from, leg.currency))
                .process(new CycleJoin(options.motifLimit()))
                .name("Close three-transfer cycles").uid("motif-cycle-join-v1");
        DataStream<KafkaEvent> twoHopSketches = paths
                .keyBy(path -> StableIds.of(path.first.from, path.first.currency))
                .process(new TwoHopSketch(options.fanThreshold()))
                .name("Two-hop relay neighborhood sketches").uid("two-hop-neighborhood-v1");
        return relays.union(cycles, twoHopSketches, paths.getSideOutput(REPAIRS));
    }

    private static double similarity(Leg first, Leg second) {
        return first.amount == 0 || second.amount == 0 ? 0
                : (double) Math.min(first.amount, second.amount) / Math.max(first.amount, second.amount);
    }

    private static long cleanup(long timestamp) {
        return ((timestamp + WINDOW + PANE) / PANE) * PANE;
    }

    public static class Leg implements Timed {
        public String id;
        public String from;
        public String to;
        public String currency;
        public long amount;
        public long at;
        public boolean arrivesAtMiddle;

        public Leg() {}

        Leg(ResolvedTransaction transaction, boolean arrivesAtMiddle) {
            id = transaction.transactionId;
            from = transaction.sender();
            to = transaction.receiver();
            currency = transaction.currency;
            amount = transaction.amountMinor;
            at = transaction.eventTime;
            this.arrivesAtMiddle = arrivesAtMiddle;
        }

        Leg incoming() {
            Leg copy = new Leg();
            copy.id = id;
            copy.from = from;
            copy.to = to;
            copy.currency = currency;
            copy.amount = amount;
            copy.at = at;
            copy.arrivesAtMiddle = true;
            return copy;
        }

        String middle() { return arrivesAtMiddle ? to : from; }
        @Override public long time() { return at; }
    }

    public static class Path implements Timed {
        public Leg first;
        public Leg second;
        public boolean truncated;

        public Path() {}

        Path(Leg first, Leg second, boolean truncated) {
            this.first = first;
            this.second = second;
            this.truncated = truncated;
        }

        String endpoints() { return StableIds.of(first.from, second.to, first.currency); }
        List<String> evidence() { return List.of(first.id, second.id); }
        @Override public long time() { return first.at; }
    }

    private interface Timed {
        long time();
    }

    public static class PathSketch {
        public String subject;
        public String currency;
        public byte[] registers = new byte[DistinctSketch.REGISTER_COUNT];
        public String[] proof = new String[0];
        public boolean truncated;

        public PathSketch() {}
    }

    private static final class TwoHopSketch extends KeyedProcessFunction<String, Path, KafkaEvent> {
        private final int threshold;
        private transient MapState<Long, PathSketch> panes;
        private transient Counter emitted;

        TwoHopSketch(int threshold) {
            this.threshold = threshold;
        }

        @Override
        public void open(OpenContext context) {
            panes = getRuntimeContext().getMapState(new MapStateDescriptor<>("path-sketch-panes", Long.class, PathSketch.class));
            emitted = getRuntimeContext().getMetricGroup().counter("signals_emitted");
        }

        @Override
        public void processElement(Path path, Context context, Collector<KafkaEvent> out) throws Exception {
            long end = Math.floorDiv(path.second.at, StarCounterDetector.PANE) * StarCounterDetector.PANE
                    + StarCounterDetector.PANE;
            PathSketch pane = panes.get(end);
            if (pane == null) {
                pane = new PathSketch();
                pane.subject = path.first.from;
                pane.currency = path.first.currency;
                context.timerService().registerEventTimeTimer(end);
            }
            DistinctSketch.offer(pane.registers, path.second.to);
            if (pane.proof.length == 0) {
                pane.proof = new String[]{path.first.id, path.second.id};
            }
            pane.truncated |= path.truncated;
            panes.put(end, pane);
        }

        @Override
        public void onTimer(long end, OnTimerContext context, Collector<KafkaEvent> out) throws Exception {
            PathSketch pane = panes.get(end);
            if (pane == null) {
                return;
            }
            panes.remove(end);
            long distinct = Math.round(DistinctSketch.estimate(pane.registers));
            if (distinct >= threshold) {
                String scope = "TWO_HOP_RELAY:" + pane.currency;
                out.collect(SignalOutput.observation("NEIGHBORHOOD_SKETCH", pane.subject, null, end,
                        List.of(scope, Long.toString(end)),
                        Map.of("estimated_unique_relay_neighbors_5m", (double) distinct,
                                "relative_standard_error", 1.04 / Math.sqrt(DistinctSketch.REGISTER_COUNT)),
                        List.of(pane.proof), pane.truncated, scope));
                emitted.inc();
            }
        }
    }

    private static final class Buffer<T extends Timed> {
        private final int limit;
        private final MapState<String, T> state;
        private final ValueState<Long> incompleteUntil;
        private final Counter evictions;

        Buffer(RuntimeContext context, String name, Class<T> type, int limit) {
            this.limit = limit;
            state = context.getMapState(new MapStateDescriptor<>(name, String.class, type));
            incompleteUntil = context.getState(new ValueStateDescriptor<>(name + "-overflow-until", Long.class));
            evictions = context.getMetricGroup().counter(name + "_evictions");
        }

        KafkaEvent put(String id, T newValue, long watermark, String key) throws Exception {
            prune(watermark);
            int size = 0;
            long oldestTime = newValue.time();
            String oldest = id;
            for (Map.Entry<String, T> entry : state.entries()) {
                size++;
                long time = entry.getValue().time();
                if (time < oldestTime || time == oldestTime && entry.getKey().compareTo(oldest) < 0) {
                    oldestTime = time;
                    oldest = entry.getKey();
                }
            }
            if (size >= limit) {
                evictions.inc();
                Long previous = incompleteUntil.value();
                long cutoff = oldestTime + WINDOW;
                incompleteUntil.update(previous == null ? cutoff : Math.max(previous, cutoff));
                if (!id.equals(oldest)) {
                    state.remove(oldest);
                    state.put(id, newValue);
                }
                return Coverage.issue("MOTIF_OVERFLOW", key, oldest, Math.max(0, oldestTime - WINDOW), cutoff);
            }
            state.put(id, newValue);
            return null;
        }

        void prune(long timestamp) throws Exception {
            List<String> expired = new ArrayList<>();
            for (Map.Entry<String, T> entry : state.entries()) {
                if (entry.getValue().time() + WINDOW < timestamp) {
                    expired.add(entry.getKey());
                }
            }
            for (String id : expired) {
                state.remove(id);
            }
            Long incomplete = incompleteUntil.value();
            if (incomplete != null && incomplete < timestamp) {
                incompleteUntil.clear();
            }
        }

        Iterable<T> values() throws Exception {
            return state.values();
        }

        boolean truncated() throws Exception {
            return incompleteUntil.value() != null;
        }
    }

    private static final class RelayPaths extends KeyedProcessFunction<String, Leg, Path> {
        private final int limit;
        private transient Buffer<Leg> incoming;
        private transient Buffer<Leg> outgoing;
        private transient Counter matched;

        RelayPaths(int limit) {
            this.limit = limit;
        }

        @Override
        public void open(OpenContext context) {
            incoming = new Buffer<>(getRuntimeContext(), "incoming_legs", Leg.class, limit);
            outgoing = new Buffer<>(getRuntimeContext(), "outgoing_legs", Leg.class, limit);
            matched = getRuntimeContext().getMetricGroup().counter("paths_emitted");
        }

        @Override
        public void processElement(Leg leg, Context context, Collector<Path> out) throws Exception {
            Buffer<Leg> otherLegs = leg.arrivesAtMiddle ? outgoing : incoming;
            Buffer<Leg> sameRole = leg.arrivesAtMiddle ? incoming : outgoing;
            boolean truncated = otherLegs.truncated() || sameRole.truncated();
            for (Leg other : otherLegs.values()) {
                Leg first = leg.arrivesAtMiddle ? leg : other;
                Leg second = leg.arrivesAtMiddle ? other : leg;
                if (second.at > first.at && second.at - first.at <= WINDOW && !first.from.equals(second.to)
                        && first.currency.equals(second.currency) && similarity(first, second) >= MIN_AMOUNT_SIMILARITY) {
                    out.collect(new Path(first, second, truncated));
                    matched.inc();
                }
            }
            KafkaEvent issue = sameRole.put(leg.id, leg, context.timerService().currentWatermark(), leg.middle());
            if (issue != null) {
                context.output(REPAIRS, issue);
            }
            context.timerService().registerEventTimeTimer(cleanup(leg.at));
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext context, Collector<Path> out) throws Exception {
            incoming.prune(timestamp);
            outgoing.prune(timestamp);
        }
    }

    private static final class CycleJoin extends KeyedCoProcessFunction<String, Path, Leg, KafkaEvent> {
        private final int limit;
        private transient Buffer<Path> paths;
        private transient Buffer<Leg> closers;
        private transient Counter emitted;

        CycleJoin(int limit) {
            this.limit = limit;
        }

        @Override
        public void open(OpenContext context) {
            paths = new Buffer<>(getRuntimeContext(), "paths", Path.class, limit);
            closers = new Buffer<>(getRuntimeContext(), "closing_legs", Leg.class, limit);
            emitted = getRuntimeContext().getMetricGroup().counter("signals_emitted");
        }

        @Override
        public void processElement1(Path path, Context context, Collector<KafkaEvent> out) throws Exception {
            boolean truncated = paths.truncated() || closers.truncated();
            for (Leg close : closers.values()) {
                match(path, close, truncated, out);
            }
            long cleanup = cleanup(path.time());
            if (cleanup > context.timerService().currentWatermark()) {
                KafkaEvent issue = paths.put(StableIds.of(path.first.id, path.second.id), path,
                        context.timerService().currentWatermark(), context.getCurrentKey());
                if (issue != null) {
                    out.collect(issue);
                }
                context.timerService().registerEventTimeTimer(cleanup);
            }
        }

        @Override
        public void processElement2(Leg close, Context context, Collector<KafkaEvent> out) throws Exception {
            boolean truncated = paths.truncated() || closers.truncated();
            for (Path path : paths.values()) {
                match(path, close, truncated, out);
            }
            KafkaEvent issue = closers.put(close.id, close,
                    context.timerService().currentWatermark(), context.getCurrentKey());
            if (issue != null) {
                out.collect(issue);
            }
            context.timerService().registerEventTimeTimer(cleanup(close.at));
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext context, Collector<KafkaEvent> out) throws Exception {
            paths.prune(timestamp);
            closers.prune(timestamp);
        }

        private void match(Path path, Leg close, boolean truncated, Collector<KafkaEvent> out) {
            if (close.at <= path.second.at || close.at - path.first.at > WINDOW
                    || similarity(path.first, close) < MIN_AMOUNT_SIMILARITY) {
                return;
            }
            List<String> evidence = List.of(path.first.id, path.second.id, close.id);
            out.collect(SignalOutput.observation("CIRCULAR_TRANSFER_3", path.first.from, close.id, close.at,
                    evidence, Map.of("duration_ms", (double) (close.at - path.first.at),
                            "closing_amount_similarity", similarity(path.first, close)), evidence,
                    truncated || path.truncated));
            emitted.inc();
        }
    }
}
