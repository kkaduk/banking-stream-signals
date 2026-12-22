package io.bankstream.flink;

import io.bankstream.contracts.InputDecision;
import io.bankstream.contracts.Json;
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
import org.apache.flink.api.common.serialization.SimpleStringSchema;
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
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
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
        environment.execute("bankstream-transaction-signals" + suffix(options));
    }

    public static void wire(StreamExecutionEnvironment environment, FlinkOptions options) {
        Properties consumer = new Properties();
        consumer.putAll(options.kafkaProperties());
        consumer.setProperty("isolation.level", "read_committed");
        environment.setRestartStrategy(org.apache.flink.api.common.restartstrategy.RestartStrategies
                .fixedDelayRestart(Integer.MAX_VALUE, 10000));
        DataStream<KafkaEvent> output;
        if ("detectors".equals(options.mode())) {
            output = fromDecisions(environment, options, consumer);
        } else {
            output = fromRaw(environment, options, consumer);
        }
        publish(output, options);
    }

    private static String suffix(FlinkOptions options) {
        return "detectors".equals(options.mode())
                ? "-" + String.join("-", options.enabledDetectors().stream().sorted().toList()) : "";
    }

    private static OffsetsInitializer offsets(FlinkOptions options) {
        return OffsetsInitializer.committedOffsets(options.strictOffsets()
                ? OffsetResetStrategy.NONE : OffsetResetStrategy.EARLIEST);
    }

    private static DataStream<KafkaEvent> fromRaw(StreamExecutionEnvironment environment, FlinkOptions options,
                                                  Properties consumer) {
        KafkaSource<KafkaInput> source = KafkaSource.<KafkaInput>builder()
                .setBootstrapServers(options.brokers())
                .setGroupId(options.consumerGroup())
                .setTopics(Topics.RAW)
                .setStartingOffsets(offsets(options))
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
        if ("intake".equals(options.mode())) {
            return output;
        }
        return detect(canonical, options, output);
    }

    private static final OutputTag<KafkaEvent> LATE = new OutputTag<>("split-late") {};

    private static DataStream<KafkaEvent> fromDecisions(StreamExecutionEnvironment environment, FlinkOptions options,
                                                        Properties consumer) {
        KafkaSource<String> source = KafkaSource.<String>builder()
                .setBootstrapServers(options.brokers()).setGroupId(options.consumerGroup() + suffix(options))
                .setTopics(Topics.DECISIONS).setStartingOffsets(offsets(options))
                .setValueOnlyDeserializer(new SimpleStringSchema()).setProperties(consumer).build();
        var accepted = environment.fromSource(source, WatermarkStrategy.noWatermarks(), "Committed decisions")
                .uid("decisions-source-v1")
                .map(payload -> Json.read(payload, InputDecision.class))
                .filter(row -> "ACCEPTED".equals(row.outcome()))
                .map(row -> {
                    ResolvedTransaction tx = new ResolvedTransaction(row.transaction());
                    tx.firstPosted = row.firstPosted();
                    return tx;
                })
                .assignTimestampsAndWatermarks(WatermarkStrategy
                        .<ResolvedTransaction>forBoundedOutOfOrderness(options.outOfOrderness())
                        .withIdleness(options.idleTimeout()).withTimestampAssigner((tx, ignored) -> tx.eventTime))
                .process(new ProcessFunction<ResolvedTransaction, ResolvedTransaction>() {
                    @Override public void processElement(ResolvedTransaction tx, Context ctx,
                                                           Collector<ResolvedTransaction> out) {
                        if (tx.eventTime <= ctx.timerService().currentWatermark()) {
                            ctx.output(LATE, Coverage.issue("SPLIT_LATE", tx.sender(), tx.transactionId,
                                    tx.eventTime, tx.eventTime));
                        } else {
                            out.collect(tx);
                        }
                    }
                }).uid("decision-eligibility-v1");
        return detect(accepted, options, accepted.getSideOutput(LATE));
    }

    private static DataStream<KafkaEvent> detect(DataStream<ResolvedTransaction> canonical, FlinkOptions options,
                                                  DataStream<KafkaEvent> output) {
        for (SignalDetector detector : detectors(options.enabledDetectors())) {
            output = output.union(detector.attach(canonical, options));
        }

        return output;
    }

    private static void publish(DataStream<KafkaEvent> output, FlinkOptions options) {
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
                .setTransactionalIdPrefix(options.transactionPrefix() + suffix(options))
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

    static List<SignalDetector> detectors(Set<String> enabled) {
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
