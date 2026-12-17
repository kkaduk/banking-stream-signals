package io.bankstream.service;

import java.util.HashMap;
import java.util.Map;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("signals.kafka")
record KafkaSettings(String bootstrapServers, String groupId, int workersPerTopic, int batchSize,
                     String rejectedTopic, Map<String, String> properties) {
    KafkaSettings {
        if (workersPerTopic < 1 || workersPerTopic > 32 || batchSize < 1 || batchSize > 1000) {
            throw new IllegalArgumentException("Invalid Kafka projection worker count or batch size");
        }
        if (bootstrapServers == null || bootstrapServers.isBlank() || groupId == null || groupId.isBlank()
                || rejectedTopic == null || rejectedTopic.isBlank()) {
            throw new IllegalArgumentException("Kafka brokers, group ID and rejection topic are required");
        }
        properties = properties == null ? Map.of() : Map.copyOf(properties);
    }

    Map<String, Object> consumerProperties(String role) {
        Map<String, Object> settings = commonProperties();
        settings.put(ConsumerConfig.GROUP_ID_CONFIG, groupId + "-" + role);
        settings.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        settings.put(ConsumerConfig.ALLOW_AUTO_CREATE_TOPICS_CONFIG, false);
        settings.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        settings.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        settings.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, batchSize);
        settings.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        settings.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return settings;
    }

    Map<String, Object> producerProperties() {
        Map<String, Object> settings = commonProperties();
        settings.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        settings.put(ProducerConfig.ACKS_CONFIG, "all");
        settings.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "gzip");
        settings.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        settings.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        settings.putIfAbsent(ProducerConfig.MAX_BLOCK_MS_CONFIG, 10_000);
        settings.putIfAbsent(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 5_000);
        settings.putIfAbsent(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 15_000);
        return settings;
    }

    private Map<String, Object> commonProperties() {
        Map<String, Object> settings = new HashMap<>(properties);
        settings.put(CommonClientConfigs.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        return settings;
    }
}
