package io.bankstream.flink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import io.bankstream.contracts.Json;
import io.bankstream.contracts.Topics;
import io.bankstream.contracts.TransactionEvent;
import io.bankstream.flink.model.KafkaInput;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

class KafkaTransactionReaderTest {
    @Test
    void preservesCanonicalIdentifiersAndQuarantinesInvalidPayloadWithoutCopyingIt() {
        KafkaTransactionReader reader = new KafkaTransactionReader();
        List<KafkaInput> events = new ArrayList<>();
        Collector<KafkaInput> capture = new Collector<>() {
            @Override public void collect(KafkaInput input) { events.add(input); }
            @Override public void close() {}
        };
        TransactionEvent valid = new TransactionEvent("tx-1", 1, 1_767_225_600_000L, "a", "b", 900,
                "PLN", "POSTED", "d", null, null, null);
        reader.deserialize(new ConsumerRecord<>(Topics.RAW, 1, 3, null,
                Json.write(valid).getBytes(StandardCharsets.UTF_8)), capture);
        reader.deserialize(new ConsumerRecord<>(Topics.RAW, 1, 4, null,
                "private-banking-details".getBytes(StandardCharsets.UTF_8)), capture);

        assertEquals(valid, events.get(0).transaction.original());
        assertEquals("ACCOUNT:a", events.get(0).transaction.sender());
        assertNull(events.get(1).transaction);
        assertEquals("INVALID_JSON_OR_FIELDS", events.get(1).error);
        assertEquals(Topics.RAW + ":1:4", events.get(1).position);
    }
}
