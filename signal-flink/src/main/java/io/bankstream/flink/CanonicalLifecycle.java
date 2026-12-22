package io.bankstream.flink;

import io.bankstream.contracts.GraphEdge;
import io.bankstream.contracts.InputDecision;
import io.bankstream.contracts.Json;
import io.bankstream.contracts.Topics;
import io.bankstream.flink.model.KafkaEvent;
import io.bankstream.flink.model.KafkaInput;
import io.bankstream.flink.model.ResolvedTransaction;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

final class CanonicalLifecycle extends KeyedProcessFunction<String, KafkaInput, ResolvedTransaction> {
    static final OutputTag<KafkaEvent> OUTPUT = new OutputTag<>("canonical-kafka-output") {};
    private final Duration retention;
    private transient ValueState<LifecycleState> latest;
    private transient Counter invalid;
    private transient Counter stale;
    private transient Counter late;
    private transient Counter accepted;

    CanonicalLifecycle(Duration retention) {
        this.retention = retention;
    }

    @Override
    public void open(OpenContext context) {
        ValueStateDescriptor<LifecycleState> descriptor = new ValueStateDescriptor<>("current-revision", LifecycleState.class);
        if (!retention.isZero()) {
            descriptor.enableTimeToLive(StateTtlConfig.newBuilder(retention)
                    .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                    .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                    .cleanupInRocksdbCompactFilter(1000)
                    .build());
        }
        latest = getRuntimeContext().getState(descriptor);
        invalid = getRuntimeContext().getMetricGroup().counter("invalid_transactions");
        stale = getRuntimeContext().getMetricGroup().counter("duplicate_or_stale_revisions");
        late = getRuntimeContext().getMetricGroup().counter("late_transactions");
        accepted = getRuntimeContext().getMetricGroup().counter("accepted_revisions");
    }

    @Override
    public void processElement(KafkaInput input, Context context, Collector<ResolvedTransaction> out) throws Exception {
        ResolvedTransaction current = input.transaction;
        if (current == null) {
            invalid.inc();
            decision(context, input, "INVALID", input.error);
            reject(context, input.position, input.error);
            return;
        }

        LifecycleState previous = latest.value();
        if (previous != null && current.revision <= previous.transaction.revision) {
            stale.inc();
            boolean conflict = current.revision == previous.transaction.revision
                    && !current.original().equals(previous.transaction.original());
            String result = current.revision < previous.transaction.revision ? "STALE"
                    : conflict ? "CONFLICT" : "DUPLICATE";
            decision(context, input, result, null);
            if (conflict) {
                context.output(OUTPUT, Coverage.issue(result, current.transactionId, input.position,
                        current.eventTime, current.eventTime));
            }
            return;
        }
        boolean historyEligible = current.eventTime > context.timerService().currentWatermark();
        boolean wasPosted = previous != null && previous.observedPosted;
        current.firstPosted = historyEligible && current.posted() && !wasPosted;
        latest.update(new LifecycleState(current, current.firstPosted || wasPosted));
        accepted.inc();
        decision(context, input, historyEligible ? "ACCEPTED" : "LATE", null);
        if (!historyEligible || wasPosted || (previous == null &&
                ("REVERSED".equals(current.status) || "CANCELLED".equals(current.status)))) {
            long first = previous == null ? current.eventTime : previous.transaction.eventTime;
            context.output(OUTPUT, Coverage.issue(!historyEligible ? "LATE" :
                    wasPosted ? "CORRECTION" : "MISSING_PREDECESSOR", current.transactionId, input.position,
                    Math.min(first, current.eventTime), Math.max(first, current.eventTime)));
        }

        write(context, Topics.TRANSACTIONS, current.transactionId, current.original());
        publishEdges(context, previous == null ? null : previous.transaction, current);
        if (!historyEligible) {
            late.inc();
            reject(context, input.position, "PAST_ONLINE_WATERMARK");
            return;
        }
        out.collect(current);
    }

    private static void decision(Context context, KafkaInput input, String outcome, String reason) {
        ResolvedTransaction tx = input.transaction;
        write(context, Topics.DECISIONS, tx == null ? input.position : tx.transactionId,
                new InputDecision(input.position, context.timerService().currentProcessingTime(),
                        outcome, reason, tx == null ? null : tx.original(), tx != null && tx.firstPosted));
    }

    private static void publishEdges(Context context, ResolvedTransaction previous, ResolvedTransaction current) {
        Map<String, String> before = targets(previous);
        Map<String, String> after = targets(current);
        for (Map.Entry<String, String> old : before.entrySet()) {
            if (!after.containsKey(old.getKey())) {
                emitEdge(context, current, previous, old.getKey(), old.getValue(), false);
            }
        }
        after.forEach((type, target) -> emitEdge(context, current, current, type, target, true));
    }

    private static Map<String, String> targets(ResolvedTransaction transaction) {
        if (transaction == null || !transaction.posted()) {
            return Map.of();
        }
        Map<String, String> targets = new LinkedHashMap<>();
        targets.put("TRANSFER", transaction.receiver());
        addAssociation(targets, "DEVICE", transaction.deviceId);
        addAssociation(targets, "CARD", transaction.cardId);
        addAssociation(targets, "IP", transaction.ipId);
        addAssociation(targets, "MERCHANT", transaction.merchantId);
        return targets;
    }

    private static void addAssociation(Map<String, String> targets, String type, String token) {
        if (token != null) {
            targets.put("SHARED_" + type, type + ":" + token);
        }
    }

    private static void emitEdge(Context context, ResolvedTransaction current, ResolvedTransaction endpoints,
                                 String type, String target, boolean active) {
        String id = StableIds.of(current.transactionId, type);
        write(context, Topics.EDGES, id, new GraphEdge(id, current.transactionId, current.revision,
                current.eventTime, endpoints.sender(), target, type, active));
    }

    private static void reject(Context context, String position, String reason) {
        write(context, Topics.REJECTED, position, Map.of("position", position, "reason", reason));
    }

    private static void write(Context context, String topic, String key, Object value) {
        context.output(OUTPUT, new KafkaEvent(topic, key, Json.write(value)));
    }

    public static class LifecycleState {
        public ResolvedTransaction transaction;
        public boolean observedPosted;

        public LifecycleState() {}

        public LifecycleState(ResolvedTransaction transaction, boolean observedPosted) {
            this.transaction = transaction;
            this.observedPosted = observedPosted;
        }
    }
}
