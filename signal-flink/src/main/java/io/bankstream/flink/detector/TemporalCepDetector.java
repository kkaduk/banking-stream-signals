package io.bankstream.flink.detector;

import io.bankstream.flink.Coverage;
import io.bankstream.flink.FlinkOptions;
import io.bankstream.flink.SignalDetector;
import io.bankstream.flink.SignalOutput;
import io.bankstream.flink.model.KafkaEvent;
import io.bankstream.flink.model.ResolvedTransaction;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public final class TemporalCepDetector implements SignalDetector {
    private static final long WITHIN = Duration.ofMinutes(5).toMillis();

    @Override public String name() { return "temporal-cep"; }

    @Override
    public DataStream<KafkaEvent> attach(DataStream<ResolvedTransaction> canonical, FlinkOptions options) {
        return canonical.filter(TemporalCepDetector::eligible).name("Decline-to-post observations").uid("cep-eligibility-v1")
                .keyBy(ResolvedTransaction::sender)
                .process(new DeclineThenPost(options.motifLimit()))
                .name("Decline-to-post bounded CEP").uid("temporal-decline-to-post-v1");
    }

    private static boolean eligible(ResolvedTransaction transaction) {
        return transaction.firstPosted || "DECLINED".equals(transaction.status);
    }

    private static final class DeclineThenPost extends KeyedProcessFunction<String, ResolvedTransaction, KafkaEvent> {
        private final int limit;
        private transient MapState<Long, List<ResolvedTransaction>> pending;
        private transient ValueState<ResolvedTransaction> lastDecline;
        private transient ValueState<Integer> size;
        private transient ValueState<Long> cappedUntil;
        private transient Counter dropped;
        private transient Counter matched;

        DeclineThenPost(int limit) {
            this.limit = limit;
        }

        @Override
        public void open(OpenContext context) {
            pending = getRuntimeContext().getMapState(new MapStateDescriptor<>("event-time-timestamp-batches",
                    Types.LONG, Types.LIST(Types.POJO(ResolvedTransaction.class))));
            lastDecline = getRuntimeContext().getState(new ValueStateDescriptor<>("last-decline", ResolvedTransaction.class));
            size = getRuntimeContext().getState(new ValueStateDescriptor<>("pending-size", Integer.class));
            cappedUntil = getRuntimeContext().getState(new ValueStateDescriptor<>("coverage-incomplete-until", Long.class));
            dropped = getRuntimeContext().getMetricGroup().counter("pending_limit_drops");
            matched = getRuntimeContext().getMetricGroup().counter("signals_emitted");
        }

        @Override
        public void processElement(ResolvedTransaction transaction, Context context, Collector<KafkaEvent> out) throws Exception {
            Integer count = size.value();
            if (count != null && count >= limit) {
                dropped.inc();
                out.collect(Coverage.issue("CEP_OVERFLOW", context.getCurrentKey(), transaction.transactionId,
                        Math.max(0, transaction.eventTime - WITHIN), transaction.eventTime + WITHIN));
                Long previous = cappedUntil.value();
                long expiry = transaction.eventTime + WITHIN;
                cappedUntil.update(previous == null ? expiry : Math.max(previous, expiry));
                return;
            }
            List<ResolvedTransaction> atTime = pending.get(transaction.eventTime);
            List<ResolvedTransaction> batch = atTime == null ? new ArrayList<>() : new ArrayList<>(atTime);
            batch.add(transaction);
            pending.put(transaction.eventTime, batch);
            size.update(count == null ? 1 : count + 1);
            context.timerService().registerEventTimeTimer(transaction.eventTime);
        }

        @Override
        public void onTimer(long timestamp, OnTimerContext context, Collector<KafkaEvent> out) throws Exception {
            ResolvedTransaction decline = lastDecline.value();
            if (decline != null && timestamp > decline.eventTime + WITHIN) {
                lastDecline.clear();
                decline = null;
            }
            List<ResolvedTransaction> batch = pending.get(timestamp);
            if (batch == null) {
                return;
            }
            pending.remove(timestamp);
            int remaining = size.value() - batch.size();
            if (remaining == 0) {
                size.clear();
            } else {
                size.update(remaining);
            }
            List<ResolvedTransaction> ordered = batch.stream()
                    .sorted(Comparator.comparing(transaction -> transaction.transactionId)).toList();
            if (decline != null) {
                for (ResolvedTransaction candidate : ordered) {
                    if (candidate.firstPosted && timestamp > decline.eventTime) {
                        Long truncatedUntil = cappedUntil.value();
                        List<String> evidence = List.of(decline.transactionId, candidate.transactionId);
                        out.collect(SignalOutput.observation("TEMPORAL_CEP", context.getCurrentKey(),
                                candidate.transactionId, timestamp, evidence,
                                Map.of("decline_to_post_ms", (double) (timestamp - decline.eventTime)), evidence,
                                truncatedUntil != null && truncatedUntil >= timestamp));
                        matched.inc();
                        lastDecline.clear();
                        break;
                    }
                }
            }

            for (ResolvedTransaction candidate : ordered) {
                if ("DECLINED".equals(candidate.status)) {
                    lastDecline.update(candidate);
                    context.timerService().registerEventTimeTimer(timestamp + WITHIN + 1);
                    break;
                }
            }
        }
    }
}
