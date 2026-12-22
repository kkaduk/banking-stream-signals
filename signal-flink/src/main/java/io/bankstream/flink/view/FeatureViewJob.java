package io.bankstream.flink.view;

import io.bankstream.contracts.Topics;
import io.bankstream.flink.FlinkOptions;
import java.nio.charset.StandardCharsets;
import java.util.Properties;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.ProducerRecord;

/** Runs independently of the transaction job. The source group and producer IDs have a separate suffix. */
public final class FeatureViewJob {
    private FeatureViewJob() {}

    public static void main(String[] args) throws Exception {
        FlinkOptions options = FlinkOptions.parse(args);
        long retention = Long.parseLong(System.getenv().getOrDefault("FEATURE_RETENTION_MS", "86400000"));
        long flushMillis = Long.parseLong(System.getenv().getOrDefault("FEATURE_FLUSH_MS", "100"));

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRestartStrategy(org.apache.flink.api.common.restartstrategy.RestartStrategies
                .fixedDelayRestart(Integer.MAX_VALUE, 10000));
        env.setParallelism(options.parallelism());
        env.setStateBackend(new EmbeddedRocksDBStateBackend(true));
        env.enableCheckpointing(options.checkpointInterval().toMillis(), CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointStorage(options.checkpointDirectory());
        env.getCheckpointConfig().setCheckpointTimeout(options.checkpointTimeout().toMillis());
        env.getCheckpointConfig().setExternalizedCheckpointRetention(
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        wire(env, options, retention, flushMillis);
        env.execute("bankstream-feature-view");
    }

    static void wire(StreamExecutionEnvironment env, FlinkOptions options, long retention, long flushMillis) {
        if (retention <= 0 || flushMillis <= 0 || flushMillis >= retention) {
            throw new IllegalArgumentException("Feature flush interval must be positive and shorter than retention");
        }

        Properties consumer = new Properties();
        consumer.putAll(options.kafkaProperties());
        consumer.setProperty("isolation.level", "read_committed");
        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(options.brokers())
                .setGroupId(options.consumerGroup() + "-features")
                .setTopics(Topics.SIGNALS, Topics.GRAPH_SIGNALS)
                .setStartingOffsets(OffsetsInitializer.committedOffsets(options.strictOffsets() ? OffsetResetStrategy.NONE : OffsetResetStrategy.EARLIEST))
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .setProperties(consumer)
                .build();

        Properties producer = new Properties();
        producer.putAll(options.kafkaProperties());
        producer.setProperty("transaction.timeout.ms", Long.toString(options.transactionTimeout().toMillis()));
        KafkaSink<FeatureView.Update> sink = KafkaSink.<FeatureView.Update>builder()
                .setBootstrapServers(options.brokers())
                .setKafkaProducerConfig(producer)
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix(options.transactionPrefix() + "-features")
                .setRecordSerializer((update, context, timestamp) -> new ProducerRecord<>(
                        update.repair ? Topics.REPAIRS : Topics.FEATURES, update.subjectId.getBytes(StandardCharsets.UTF_8),
                        update.payload.getBytes(StandardCharsets.UTF_8)))
                .build();

        env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka detector signals")
                .uid("feature-view-source-v1")
                .flatMap(new FeatureView.Decode()).name("Decode detector signals").uid("feature-view-decode-v1")
                .keyBy(update -> update.subjectId)
                .process(new FeatureView(retention, flushMillis)).name("Assemble entity vectors").uid("feature-view-v1")
                .sinkTo(sink).name("Kafka entity vectors").uid("feature-view-sink-v1");
    }
}
