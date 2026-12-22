package io.bankstream.flink.view;

import static org.junit.jupiter.api.Assertions.*;

import io.bankstream.contracts.FeatureVector;
import io.bankstream.contracts.Json;
import io.bankstream.contracts.Topics;
import io.bankstream.contracts.TransactionEvent;
import io.bankstream.flink.FlinkOptions;
import io.bankstream.flink.SignalPipeline;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

/** Runs three real checkpointed jobs. Use an isolated, single-partition test broker. */
class FlinkKafkaIT {
    @Test
    void splitJobsCommitAndExpireAQuietSubject() throws Exception {
        String brokers = System.getenv("IT_KAFKA");
        String id = UUID.randomUUID().toString();
        var client = Map.<String, Object>of("bootstrap.servers", brokers);
        try (var admin = Admin.create(client)) {
            var existing = admin.listTopics().names().get();
            admin.createTopics(List.of(Topics.RAW, Topics.DECISIONS, Topics.EDGES, Topics.TRANSACTIONS,
                    Topics.SIGNALS, Topics.GRAPH_SIGNALS, Topics.REJECTED, Topics.REPAIRS, Topics.FEATURES)
                    .stream().filter(t -> !existing.contains(t)).map(t -> new NewTopic(t, 1, (short) 1)).toList())
                    .all().get();
            startAtEnd(admin, id, Topics.RAW);
            startAtEnd(admin, id + "-star-counters", Topics.DECISIONS);
            startAtEnd(admin, id + "-features", Topics.SIGNALS);
            startAtEnd(admin, id + "-features", Topics.GRAPH_SIGNALS);
        }
        List<JobClient> jobs = new ArrayList<>();
        try (var producer = new KafkaProducer<>(client, new StringSerializer(), new StringSerializer());
             var reader = new KafkaConsumer<>(Map.of("bootstrap.servers", brokers, "isolation.level", "read_committed",
                     "enable.auto.commit", false), new StringDeserializer(), new StringDeserializer())) {
            var output = new TopicPartition(Topics.FEATURES, 0);
            reader.assign(List.of(output));
            reader.seek(output, reader.endOffsets(List.of(output)).get(output));
            for (String mode : List.of("intake", "detectors", "features")) {
                var env = StreamExecutionEnvironment.createLocalEnvironment(1);
                env.enableCheckpointing(300);
                var options = FlinkOptions.parse(new String[]{"--brokers", brokers, "--group", id,
                        "--transaction-prefix", id, "--mode", mode.equals("features") ? "combined" : mode,
                        "--detectors", mode.equals("detectors") ? "star-counters" : "", "--strict-offsets", "true"});
                if ("features".equals(mode)) {
                    FeatureViewJob.wire(env, options, 1500, 100);
                } else {
                    SignalPipeline.wire(env, options);
                }
                env.setRestartStrategy(org.apache.flink.api.common.restartstrategy.RestartStrategies.noRestart());
                jobs.add(env.executeAsync(id + mode));
            }
            long pane = System.currentTimeMillis() / 300000 * 300000 - 600000;
            for (int i = 0; i < 4; i++) {
                var tx = new TransactionEvent(id + i, 1, pane + (i == 3 ? 310000 : 1000), id + i, id,
                        100, "PLN", "POSTED", null, null, null, null);
                producer.send(new ProducerRecord<>(Topics.RAW, tx.transactionId(), Json.write(tx))).get();
            }
            long deadline = System.nanoTime() + Duration.ofSeconds(60).toNanos();
            long first = -1;
            while (System.nanoTime() < deadline) {
                for (var job : jobs) {
                    if (job.getJobExecutionResult().isDone()) {
                        job.getJobExecutionResult().get();
                        fail("Unexpected end of unbounded job");
                    }
                }
                for (var record : reader.poll(Duration.ofMillis(500))) {
                    if (("ACCOUNT:" + id).equals(record.key())) {
                        var vector = Json.read(record.value(), FeatureVector.class);
                        if (vector.signals().containsKey("FAN_IN/INCOMING:PLN")) {
                            first = vector.revision();
                        } else if (first > 0 && vector.signals().isEmpty()) {
                            assertTrue(vector.revision() > first);
                            return;
                        }
                    }
                }
            }
            fail("Missing committed feature or expiry, initial revision " + first);
        } finally {
            for (var job : jobs) {
                if (!job.getJobExecutionResult().isDone()) {
                    job.cancel().get(15, TimeUnit.SECONDS);
                }
            }
        }
    }

    private static void startAtEnd(Admin admin, String group, String topic) throws Exception {
        var partition = new TopicPartition(topic, 0);
        long end = admin.listOffsets(Map.of(partition, OffsetSpec.latest())).partitionResult(partition).get().offset();
        admin.alterConsumerGroupOffsets(group, Map.of(partition, new OffsetAndMetadata(end))).all().get();
    }
}
