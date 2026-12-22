package io.bankstream.flink.detector;

import io.bankstream.flink.Coverage;
import io.bankstream.flink.FlinkOptions;
import io.bankstream.flink.SignalDetector;
import io.bankstream.flink.SignalOutput;
import io.bankstream.flink.StableIds;
import io.bankstream.flink.model.KafkaEvent;
import io.bankstream.flink.model.ResolvedTransaction;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public final class StarCounterDetector implements SignalDetector {
    static final long PANE = Duration.ofMinutes(5).toMillis();
    private static final int EVIDENCE_LIMIT = 8;

    @Override public String name() { return "star-counters"; }

    @Override
    public DataStream<KafkaEvent> attach(DataStream<ResolvedTransaction> canonical, FlinkOptions options) {
        return canonical
                .filter(transaction -> transaction.firstPosted).name("Posted counter observations").uid("star-posted-v1")
                .flatMap(StarCounterDetector::project).returns(EntityFact.class)
                .name("Typed entity roles").uid("star-entity-roles-v1")
                .keyBy(fact -> StableIds.of(fact.subject, fact.role, fact.currency))
                .process(new Count(options.fanThreshold(), options.adjacencyLimit()))
                .name("Entity counters and neighborhood sketches").uid("star-counter-panes-v1");
    }

    private static void project(ResolvedTransaction transaction, Collector<EntityFact> out) {
        out.collect(new EntityFact(transaction, transaction.sender(), "OUTGOING", transaction.receiver()));
        out.collect(new EntityFact(transaction, transaction.receiver(), "INCOMING", transaction.sender()));
        association(transaction, out, "DEVICE", transaction.deviceId);
        association(transaction, out, "CARD", transaction.cardId);
        association(transaction, out, "IP", transaction.ipId);
        association(transaction, out, "MERCHANT", transaction.merchantId);
    }

    private static void association(ResolvedTransaction transaction, Collector<EntityFact> out, String type, String id) {
        if (id != null) {
            out.collect(new EntityFact(transaction, type + ":" + id, "ASSOCIATED_ACCOUNT", transaction.sender()));
        }
    }

    public static class EntityFact {
        public String transaction;
        public String subject;
        public String role;
        public String counterparty;
        public String currency;
        public long eventTime;
        public long amount;

        public EntityFact() {}

        EntityFact(ResolvedTransaction transaction, String subject, String role, String counterparty) {
            this.transaction = transaction.transactionId;
            this.subject = subject;
            this.role = role;
            this.counterparty = counterparty;
            this.currency = transaction.currency;
            this.eventTime = transaction.eventTime;
            this.amount = transaction.amountMinor;
        }
    }

    public static class Pane {
        public String subject;
        public String role;
        public String currency;
        public long count;
        public double sum;
        public String[] counterparties = new String[0];
        public String[] evidence = new String[0];
        public byte[] sketch = new byte[DistinctSketch.REGISTER_COUNT];
        public boolean overflow;

        public Pane() {}

        Pane(EntityFact fact) {
            subject = fact.subject;
            role = fact.role;
            currency = fact.currency;
        }
    }

    private static final class Count extends KeyedProcessFunction<String, EntityFact, KafkaEvent> {
        private final int threshold;
        private final int exactLimit;
        private transient MapState<Long, Pane> panes;
        private transient Counter emitted;
        private transient Counter approximated;

        Count(int threshold, int exactLimit) {
            this.threshold = threshold;
            this.exactLimit = Math.max(threshold, exactLimit);
        }

        @Override
        public void open(OpenContext context) {
            panes = getRuntimeContext().getMapState(new MapStateDescriptor<>("panes", Long.class, Pane.class));
            emitted = getRuntimeContext().getMetricGroup().counter("signals_emitted");
            approximated = getRuntimeContext().getMetricGroup().counter("distinct_panes_approximated");
        }

        @Override
        public void processElement(EntityFact fact, Context context, Collector<KafkaEvent> out) throws Exception {
            long end = Math.floorDiv(fact.eventTime, PANE) * PANE + PANE;
            Pane pane = panes.get(end);
            if (pane == null) {
                pane = new Pane(fact);
                context.timerService().registerEventTimeTimer(end);
            }
            pane.count++;
            pane.sum += fact.amount;
            DistinctSketch.offer(pane.sketch, fact.counterparty);
            if (!pane.overflow && !Arrays.asList(pane.counterparties).contains(fact.counterparty)) {
                if (pane.counterparties.length < exactLimit) {
                    pane.counterparties = append(pane.counterparties, fact.counterparty);
                } else {
                    pane.overflow = true;
                    approximated.inc();
                    out.collect(Coverage.issue("DISTINCT_APPROXIMATION", fact.subject, fact.transaction,
                            end - PANE, end));
                }
            }
            if (pane.evidence.length < EVIDENCE_LIMIT) {
                pane.evidence = append(pane.evidence, fact.transaction);
                Arrays.sort(pane.evidence);
            } else if (fact.transaction.compareTo(pane.evidence[EVIDENCE_LIMIT - 1]) < 0) {
                pane.evidence[EVIDENCE_LIMIT - 1] = fact.transaction;
                Arrays.sort(pane.evidence);
            }
            panes.put(end, pane);
        }

        @Override
        public void onTimer(long end, OnTimerContext context, Collector<KafkaEvent> out) throws Exception {
            Pane pane = panes.get(end);
            if (pane == null) {
                return;
            }
            panes.remove(end);
            List<String> identity = List.of(pane.role, pane.currency, Long.toString(end));
            if (pane.count >= threshold) {
                emit(out, "VELOCITY", pane, end, identity,
                        Map.of("transaction_count_5m", (double) pane.count, "amount_minor_5m_" + pane.currency, pane.sum));
            }
            if (pane.counterparties.length >= threshold) {
                double estimate = DistinctSketch.estimate(pane.sketch);
                String algorithm = switch (pane.role) {
                    case "INCOMING" -> "FAN_IN";
                    case "OUTGOING" -> "FAN_OUT";
                    default -> "SHARED_IDENTIFIER";
                };
                double distinct = pane.overflow ? Math.max(exactLimit, Math.round(estimate)) : pane.counterparties.length;
                emit(out, algorithm, pane, end, identity, Map.of("distinct_counterparties_5m", distinct));
                emit(out, "NEIGHBORHOOD_SKETCH", pane, end, identity,
                        Map.of("estimated_unique_neighbors_5m", (double) Math.round(estimate),
                                "relative_standard_error", 1.04 / Math.sqrt(DistinctSketch.REGISTER_COUNT)));
            }
        }

        private void emit(Collector<KafkaEvent> out, String algorithm, Pane pane, long end, List<String> identity,
                          Map<String, Double> features) {
            out.collect(SignalOutput.observation(algorithm, pane.subject, null, end, identity, features,
                    List.of(pane.evidence), pane.overflow || pane.count > EVIDENCE_LIMIT, pane.role + ":" + pane.currency));
            emitted.inc();
        }

        private String[] append(String[] before, String value) {
            String[] after = Arrays.copyOf(before, before.length + 1);
            after[before.length] = value;
            return after;
        }
    }
}
