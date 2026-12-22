package io.bankstream.flink;

import io.bankstream.contracts.Json;
import io.bankstream.contracts.TransactionEvent;
import io.bankstream.flink.model.KafkaInput;
import io.bankstream.flink.model.ResolvedTransaction;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.StandardCharsets;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;

final class KafkaTransactionReader implements KafkaRecordDeserializationSchema<KafkaInput> {
    @Override
    public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<KafkaInput> out) {
        String position = record.topic() + ":" + record.partition() + ":" + record.offset();
        try {
            if (record.value() == null) {
                out.collect(new KafkaInput(null, position, "NULL_VALUE"));
                return;
            }
            TransactionEvent event = Json.read(StandardCharsets.UTF_8.newDecoder().decode(ByteBuffer.wrap(record.value())).toString(), TransactionEvent.class);
            if (event.eventTime() >= 253_402_300_800_000L
                    || record.timestamp() > 0 && event.eventTime() - record.timestamp() > 300_000) {
                out.collect(new KafkaInput(null, position, "INVALID_FIELDS"));
                return;
            }
            out.collect(new KafkaInput(new ResolvedTransaction(event), position, null));
        } catch (IllegalArgumentException | CharacterCodingException ex) {
            out.collect(new KafkaInput(null, position, "INVALID_JSON_OR_FIELDS"));
        }
    }

    @Override
    public TypeInformation<KafkaInput> getProducedType() {
        return TypeInformation.of(KafkaInput.class);
    }
}
