package io.bankstream.flink.view;

import io.bankstream.contracts.FeatureVector;
import io.bankstream.flink.Coverage;
import io.bankstream.contracts.Json;
import io.bankstream.contracts.Signal;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

final class FeatureView extends KeyedProcessFunction<String, FeatureView.Update, FeatureView.Update> {
    private static final int MAX_FAMILIES = 64;
    private static final int MAX_SIGNAL_BYTES = 16 * 1024;
    private static final int VECTOR_SIGNAL_BYTES = 512 * 1024;

    private final long retention;
    private final long flushMillis;
    private transient MapState<String, Update> latest;
    private transient ValueState<Long> pendingFlush;
    private transient ValueState<Long> lastAsOf;
    private transient ValueState<Long> sequence;
    private transient ValueState<Boolean> truncated;
    private transient Counter ignored;
    private transient Counter capped;
    private transient Counter published;

    FeatureView(long retention, long flushMillis) {
        this.retention = retention;
        this.flushMillis = flushMillis;
    }

    @Override
    public void open(OpenContext context) throws Exception {
        StateTtlConfig ttl = StateTtlConfig.newBuilder(Duration.ofMillis(retention))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build();
        MapStateDescriptor<String, Update> byFamily =
                new MapStateDescriptor<>("latest-signal-by-family", String.class, Update.class);
        byFamily.enableTimeToLive(ttl);
        latest = getRuntimeContext().getMapState(byFamily);
        lastAsOf = getRuntimeContext().getState(new ValueStateDescriptor<>("feature-as-of", Long.class));
        pendingFlush = getRuntimeContext().getState(new ValueStateDescriptor<>("feature-flush", Long.class));
        ValueStateDescriptor<Long> revision = new ValueStateDescriptor<>("feature-sequence", Long.class);
        revision.enableTimeToLive(ttl);
        sequence = getRuntimeContext().getState(revision);
        ValueStateDescriptor<Boolean> budget = new ValueStateDescriptor<>("feature-cap-hit", Boolean.class);
        budget.enableTimeToLive(ttl);
        truncated = getRuntimeContext().getState(budget);
        ignored = getRuntimeContext().getMetricGroup().counter("feature_observations_ignored");
        capped = getRuntimeContext().getMetricGroup().counter("feature_family_budget_exhausted");
        published = getRuntimeContext().getMetricGroup().counter("feature_vectors_emitted");
    }

    @Override
    public void processElement(Update incoming, Context context, Collector<Update> out) throws Exception {
        Update current = latest.get(incoming.family);
        if (!replaces(current, incoming)) {
            ignored.inc();
            return;
        }
        if (current == null && familyCount() >= MAX_FAMILIES) {
            truncated.update(true);
            capped.inc();
            out.collect(Update.repair("FEATURE_FAMILY_LIMIT", incoming));
        } else {
            incoming.expiresAt = context.timerService().currentProcessingTime() + retention;
            latest.put(incoming.family, incoming);
            lastAsOf.update(incoming.eventTime);
        }
        long at = context.timerService().currentProcessingTime() + flushMillis;
        Long scheduled = pendingFlush.value();
        if (scheduled == null || at < scheduled) {
            if (scheduled != null) {
                context.timerService().deleteProcessingTimeTimer(scheduled);
            }
            pendingFlush.update(at);
            context.timerService().registerProcessingTimeTimer(at);
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext context, Collector<Update> out) throws Exception {
        pendingFlush.clear();
        List<Update> candidates = new ArrayList<>();
        long now = context.timerService().currentProcessingTime();
        long nextExpiry = Long.MAX_VALUE;
        long asOf = 0;
        List<String> expired = new ArrayList<>();
        for (Update entry : latest.values()) {
            if (entry.expiresAt != 0 && entry.expiresAt <= now) {
                expired.add(entry.family);
                continue;
            }
            nextExpiry = Math.min(nextExpiry, entry.expiresAt == 0 ? now + retention : entry.expiresAt);
            asOf = Math.max(asOf, entry.eventTime);
            if (entry.active) {
                candidates.add(entry);
            }
        }
        for (String family : expired) {
            latest.remove(family);
        }
        if (asOf == 0) {
            Long prior = lastAsOf.value();
            if (prior == null) {
                return;
            }
            asOf = prior;
            lastAsOf.clear();
            truncated.clear();
        } else {
            lastAsOf.update(asOf);
            pendingFlush.update(nextExpiry);
            context.timerService().registerProcessingTimeTimer(nextExpiry);
        }
        Long previous = sequence.value();
        long revision = previous == null ? now : Math.max(now, previous + 1);
        candidates.sort(Comparator.comparingLong((Update entry) -> entry.eventTime).reversed()
                .thenComparing(entry -> entry.family));
        Map<String, Signal> active = new HashMap<>();
        int remaining = VECTOR_SIGNAL_BYTES;
        for (Update entry : candidates) {
            if (entry.payloadBytes > remaining) {
                out.collect(Update.repair("FEATURE_SIZE_LIMIT", entry));
                break;
            }
            active.put(entry.family, Json.read(entry.payload, Signal.class));
            remaining -= entry.payloadBytes;
        }
        FeatureVector vector = new FeatureVector(context.getCurrentKey(), revision, asOf, now, retention,
                active, active.size() < candidates.size() || Boolean.TRUE.equals(truncated.value()));
        sequence.update(revision);
        out.collect(new Update(vector.subjectId(), Json.write(vector)));
        published.inc();
    }

    private int familyCount() throws Exception {
        int count = 0;
        for (String ignoredFamily : latest.keys()) {
            count++;
        }
        return count;
    }

    static boolean replaces(Update current, Update incoming) {
        if (current == null) {
            return true;
        }
        if (current.signalId.equals(incoming.signalId)) {
            return incoming.revision > current.revision;
        }
        // A retraction affects its own occurrence, even if its effective timestamp is newer.
        if (!incoming.active) {
            return false;
        }
        int byTime = Long.compare(incoming.eventTime, current.eventTime);
        if (byTime != 0) {
            return byTime > 0;
        }
        return incoming.revision > current.revision || (incoming.revision == current.revision
                && incoming.signalId.compareTo(current.signalId) < 0);
    }

    static final class Decode extends RichFlatMapFunction<String, Update> {
        private transient Counter malformed;
        private transient Counter oversized;

        @Override
        public void open(OpenContext context) {
            malformed = getRuntimeContext().getMetricGroup().counter("feature_signals_malformed");
            oversized = getRuntimeContext().getMetricGroup().counter("feature_signals_oversized");
        }

        @Override
        public void flatMap(String payload, Collector<Update> out) {
            int payloadBytes = payload == null ? 0 : payload.getBytes(StandardCharsets.UTF_8).length;
            if (payloadBytes > MAX_SIGNAL_BYTES) {
                oversized.inc();
                return;
            }
            Signal signal;
            try {
                signal = Json.read(payload, Signal.class);
            } catch (IllegalArgumentException ex) {
                malformed.inc();
                return;
            }
            out.collect(new Update(signal, payload, payloadBytes));
        }
    }

    public static class Update {
        public String subjectId;
        public String payload;
        public String family;
        public String signalId;
        public long eventTime;
        public long revision;
        public boolean active;
        public int payloadBytes;
        public long expiresAt;
        public boolean repair;

        static Update repair(String reason, Update source) {
            var issue = Coverage.issue(reason, source.subjectId, source.signalId, source.eventTime, source.eventTime);
            var result = new Update(issue.key, issue.value);
            result.repair = true;
            return result;
        }

        public Update() {}

        Update(String subjectId, String payload) {
            this.subjectId = subjectId;
            this.payload = payload;
        }

        Update(Signal signal, String payload, int payloadBytes) {
            this(signal.subjectId(), payload);
            family = signal.scope() == null ? signal.algorithm() : signal.algorithm() + "/" + signal.scope();
            signalId = signal.signalId();
            eventTime = signal.eventTime();
            revision = signal.revision();
            active = signal.active();
            this.payloadBytes = payloadBytes;
        }
    }
}
