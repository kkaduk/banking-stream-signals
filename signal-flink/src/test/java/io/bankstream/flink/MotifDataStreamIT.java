package io.bankstream.flink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.bankstream.contracts.Json;
import io.bankstream.contracts.Signal;
import io.bankstream.contracts.TransactionEvent;
import io.bankstream.flink.detector.MotifDetector;
import io.bankstream.flink.model.KafkaEvent;
import io.bankstream.flink.model.ResolvedTransaction;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.Test;

class MotifDataStreamIT {
    @Test
    void joinsClosingTransferThatArrivesBeforeTheOtherTwo() throws Exception {
        long start = 1_767_225_600_000L;
        StreamExecutionEnvironment environment = StreamExecutionEnvironment.createLocalEnvironment(1);
        DataStream<ResolvedTransaction> sample = environment.fromCollection(List.of(
                        posted("closing", "c", "a", start + 3000),
                        posted("first", "a", "b", start + 1000),
                        posted("second", "b", "c", start + 2000)))
                .assignTimestampsAndWatermarks(WatermarkStrategy
                        .<ResolvedTransaction>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                        .withTimestampAssigner((tx, ignored) -> tx.eventTime));
        List<Signal> found = new ArrayList<>();
        try (CloseableIterator<KafkaEvent> records = new MotifDetector()
                .attach(sample, FlinkOptions.parse(new String[0])).executeAndCollect()) {
            while (records.hasNext()) {
                found.add(Json.read(records.next().value, Signal.class));
            }
        }
        List<Signal> cycles = found.stream().filter(signal -> "CIRCULAR_TRANSFER_3".equals(signal.algorithm())).toList();
        assertEquals(1, cycles.size());
        assertEquals(List.of("first", "second", "closing"), cycles.get(0).evidence());
        assertTrue(found.stream().anyMatch(signal -> "RAPID_RELAY".equals(signal.algorithm())));
    }

    private static ResolvedTransaction posted(String txn, String sender, String receiver, long time) {
        ResolvedTransaction transaction = new ResolvedTransaction(new TransactionEvent(txn, 1, time, sender, receiver,
                100, "PLN", "POSTED", null, null, null, null));
        transaction.firstPosted = true;
        return transaction;
    }
}
