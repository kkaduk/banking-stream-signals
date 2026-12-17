package io.bankstream.flink;

import io.bankstream.contracts.Topics;
import io.bankstream.flink.model.KafkaEvent;
import io.bankstream.flink.model.KafkaInput;
import io.bankstream.flink.model.ResolvedTransaction;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Properties;
import java.util.ServiceLoader;
import java.util.Set;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.contrib.streaming.state.EmbeddedRocksDBStateBackend;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.apache.kafka.clients.producer.ProducerRecord;

public final class SignalPipeline {
    private SignalPipeline() {}

    public static void main(String[] args) throws Exception {
        FlinkOptions options = FlinkOptions.parse(args);
        StreamExecutionEnvironment environment = StreamExecutionEnvironment.getExecutionEnvironment();
        environment.setParallelism(options.parallelism());
        environment.setStateBackend(new EmbeddedRocksDBStateBackend(true));
        environment.enableCheckpointing(options.checkpointInterval().toMillis(), CheckpointingMode.EXACTLY_ONCE);
        environment.getCheckpointConfig().setCheckpointStorage(options.checkpointDirectory());
        environment.getCheckpointConfig().setCheckpointTimeout(options.checkpointTimeout().toMillis());
        environment.getCheckpointConfig().setExternalizedCheckpointRetention(
                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
        wire(environment, options);
        environment.execute("bankstream-transaction-signals");
    }

    public static void wire(StreamExecutionEnvironment environment, FlinkOptions options) {
        Properties consumer = new Properties();
        consumer.putAll(options.kafkaProperties());
        consumer.setProperty("isolation.level", "read_committed");
        KafkaSource<KafkaInput> source = KafkaSource.<KafkaInput>builder()
                .setBootstrapServers(options.brokers())
                .setGroupId(options.consumerGroup())
                .setTopics(Topics.RAW)
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setDeserializer(new KafkaTransactionReader())
                .setProperties(consumer)
                .build();

        DataStream<KafkaInput> raw = environment.fromSource(source, watermarks(options),
                "Kafka transactions").uid("transactions-source-v1");

        SingleOutputStreamOperator<ResolvedTransaction> canonical = raw
                .keyBy(input -> input.transaction == null ? "invalid:" + input.position
                        : "transaction:" + input.transaction.transactionId)
                .process(new CanonicalLifecycle(options.dedupRetention()))
                .name("Canonical transaction lifecycle").uid("canonical-lifecycle-v1");

        DataStream<KafkaEvent> output = canonical.getSideOutput(CanonicalLifecycle.OUTPUT);
        for (SignalDetector detector : detectors(options.enabledDetectors())) {
            output = output.union(detector.attach(canonical, options));
        }

        Properties producer = new Properties();
        producer.putAll(options.kafkaProperties());
        producer.setProperty("transaction.timeout.ms", Long.toString(options.transactionTimeout().toMillis()));
        String compression = producer.getProperty("compression.type", "none");
        if (!Set.of("none", "gzip").contains(compression)) {
            throw new IllegalArgumentException("The job supports Kafka compression.type none or gzip");
        }
        KafkaSink<KafkaEvent> sink = KafkaSink.<KafkaEvent>builder()
                .setBootstrapServers(options.brokers())
                .setKafkaProducerConfig(producer)
                .setDeliveryGuarantee(DeliveryGuarantee.EXACTLY_ONCE)
                .setTransactionalIdPrefix(options.transactionPrefix())
                .setRecordSerializer((event, context, timestamp) -> new ProducerRecord<>(
                        event.topic, event.key.getBytes(StandardCharsets.UTF_8), event.value.getBytes(StandardCharsets.UTF_8)))
                .build();
        output.sinkTo(sink).name("Kafka canonical transactions, edges and signals").uid("signals-and-edges-sink-v1");
    }

    private static WatermarkStrategy<KafkaInput> watermarks(FlinkOptions options) {
        WatermarkStrategy<KafkaInput> strategy = WatermarkStrategy
                .<KafkaInput>forBoundedOutOfOrderness(options.outOfOrderness()).withIdleness(options.idleTimeout());
        return WatermarkStrategy.<KafkaInput>forGenerator(context -> {
            WatermarkGenerator<KafkaInput> validEvents = strategy.createWatermarkGenerator(context);
            return new WatermarkGenerator<>() {
                @Override
                public void onEvent(KafkaInput event, long timestamp, WatermarkOutput output) {
                    if (event.transaction != null) {
                        validEvents.onEvent(event, timestamp, output);
                    }
                }

                @Override
                public void onPeriodicEmit(WatermarkOutput output) {
                    validEvents.onPeriodicEmit(output);
                }
            };
        }).withTimestampAssigner((input, ignored) -> input.transaction == null ? 0L : input.transaction.eventTime);
    }

    private static List<SignalDetector> detectors(Set<String> enabled) {
        List<SignalDetector> result = new ArrayList<>();
        Set<String> names = new HashSet<>();
        ServiceLoader.load(SignalDetector.class).forEach(detector -> {
            if (!names.add(detector.name())) {
                throw new IllegalArgumentException("Duplicate detector " + detector.name());
            }
            if (enabled.isEmpty() || enabled.contains(detector.name())) {
                result.add(detector);
            }
        });
        if (!names.containsAll(enabled)) {
            Set<String> unknown = new HashSet<>(enabled);
            unknown.removeAll(names);
            throw new IllegalArgumentException("Unknown detectors " + unknown);
        }
        if (result.isEmpty()) {
            throw new IllegalStateException("No detectors registered in the job artifact");
        }
        result.sort(Comparator.comparing(SignalDetector::name));
        return result;
    }
}
