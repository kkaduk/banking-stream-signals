package io.bankstream.demo;

import io.bankstream.contracts.GraphEdge;
import io.bankstream.contracts.Json;
import io.bankstream.contracts.Signal;
import io.bankstream.contracts.Topics;
import io.bankstream.contracts.TransactionEvent;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

final class DemoRunner {
    private static final long PANE_MS = Duration.ofMinutes(5).toMillis();
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(5);
    private static final List<String> OBSERVATION_TOPICS = List.of(
            Topics.TRANSACTIONS, Topics.EDGES, Topics.SIGNALS, Topics.GRAPH_SIGNALS, Topics.FEATURES);

    private final String brokers;
    private final String signalApi;
    private final Duration wait;
    private final boolean annEnabled;
    private final HttpClient http = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();

    DemoRunner(String brokers, String signalApi, Duration wait, boolean annEnabled) {
        this.brokers = brokers;
        this.signalApi = signalApi.replaceFirst("/+$", "");
        this.wait = wait;
        this.annEnabled = annEnabled;
    }

    void run(String id, Consumer<DemoEvidence.Snapshot> updates) {
        updates.accept(DemoEvidence.Snapshot.beforeRun(id, "STARTING", "Checking the demo Kafka topics", annEnabled));
        DemoEvidence evidence = null;
        int published = 0;
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerConfig());
             KafkaProducer<String, String> producer = new KafkaProducer<>(producerConfig())) {
            long rawTail = readRawTail(consumer);
            Scenario scenario = Scenario.inPane(id, Instant.ofEpochMilli(nextPane(System.currentTimeMillis(), rawTail)));
            evidence = new DemoEvidence(scenario, annEnabled);
            startWatching(consumer);
            updates.accept(evidence.snapshot("PUBLISHING", "Publishing the synthetic transaction scenario", 0));
            for (TransactionEvent event : scenario.transactions()) {
                producer.send(new ProducerRecord<>(Topics.RAW, 0, event.eventTime(), event.transactionId(),
                        Json.write(event))).get(12, TimeUnit.SECONDS);
                published++;
            }
            updates.accept(evidence.snapshot("OBSERVING", "Waiting for committed Flink and Oracle signals", published));
            long stopAt = System.nanoTime() + wait.toNanos();
            long nextOracleProbe = System.nanoTime();
            while (System.nanoTime() < stopAt) {
                for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(400))) {
                    evidence.accept(record.topic(), record.value());
                }
                long now = System.nanoTime();
                if (now >= nextOracleProbe) {
                    probeOracle(scenario, evidence);
                    nextOracleProbe = now + Duration.ofSeconds(2).toNanos();
                }
                if (evidence.checks().stream().allMatch(DemoEvidence.Check::observed)) {
                    updates.accept(evidence.snapshot("COMPLETE", "All expected outputs were observed", published));
                    return;
                }
                updates.accept(evidence.snapshot("OBSERVING", "Waiting for committed Flink and Oracle signals", published));
            }
            updates.accept(evidence.snapshot("INCOMPLETE", "Timed out. Review the missing checks and service logs.", published));
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        } catch (Exception failed) {
            String message = "Demo run stopped: " + failed.getClass().getSimpleName() + ": " + failed.getMessage();
            updates.accept(evidence == null
                    ? DemoEvidence.Snapshot.beforeRun(id, "FAILED", message, annEnabled)
                    : evidence.snapshot("FAILED", message, published));
        }
    }

    private long readRawTail(KafkaConsumer<String, String> consumer) {
        List<PartitionInfo> partitions = consumer.partitionsFor(Topics.RAW, REQUEST_TIMEOUT);
        if (partitions.size() != 1) {
            throw new IllegalStateException("The demo requires one raw Kafka partition. Run kafka-init on the demo broker.");
        }
        TopicPartition partition = new TopicPartition(Topics.RAW, 0);
        List<TopicPartition> raw = List.of(partition);
        long start = consumer.beginningOffsets(raw, REQUEST_TIMEOUT).get(partition);
        long end = consumer.endOffsets(raw, REQUEST_TIMEOUT).get(partition);
        if (start == end) {
            return 0;
        }
        consumer.assign(raw);
        consumer.seek(partition, end - 1);
        long stopAt = System.nanoTime() + REQUEST_TIMEOUT.toNanos();
        while (System.nanoTime() < stopAt) {
            for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(300))) {
                if (record.offset() == end - 1) {
                    return Json.read(record.value(), TransactionEvent.class).eventTime();
                }
            }
        }
        throw new IllegalStateException("Cannot read the demo broker's last transaction.");
    }

    static long nextPane(long now, long rawTail) {
        long finishedPane = Math.floorDiv(now, PANE_MS) * PANE_MS - PANE_MS;
        long afterRaw = (Math.floorDiv(rawTail, PANE_MS) + 1) * PANE_MS;
        return Math.max(finishedPane, afterRaw);
    }

    private void startWatching(KafkaConsumer<String, String> consumer) {
        List<TopicPartition> partitions = new ArrayList<>();
        for (String topic : OBSERVATION_TOPICS) {
            List<PartitionInfo> available = consumer.partitionsFor(topic, REQUEST_TIMEOUT);
            if (available.isEmpty()) {
                throw new IllegalStateException("Demo topic is missing: " + topic);
            }
            for (PartitionInfo partition : available) {
                partitions.add(new TopicPartition(topic, partition.partition()));
            }
        }
        Map<TopicPartition, Long> starts = consumer.endOffsets(partitions, REQUEST_TIMEOUT);
        consumer.assign(partitions);
        starts.forEach(consumer::seek);
    }

    private void probeOracle(Scenario scenario, DemoEvidence evidence) throws InterruptedException {
        if (evidence.needsOracleGraph()) {
            String subject = scenario.subjects().get("hub-a");
            oracleGet("/api/v1/entities/" + subject + "/neighborhood?limit=20&from="
                    + (scenario.paneEnd() - PANE_MS) + "&asOf=" + scenario.asOf(), Neighborhood.class)
                    .ifPresent(value -> evidence.storedNeighborhood(value.edges()));
        }
        if (evidence.needsOracleSignal()) {
            Signal observed = evidence.publishedGraphSignal();
            oracleGet("/api/v1/signals/" + observed.signalId(), Signal.class)
                    .filter(stored -> stored.signalId().equals(observed.signalId()) && stored.revision() >= observed.revision())
                    .ifPresent(evidence::storedSignal);
        }
    }

    private <T> Optional<T> oracleGet(String path, Class<T> type) throws InterruptedException {
        try {
            HttpResponse<String> reply = http.send(HttpRequest.newBuilder(URI.create(signalApi + path))
                    .timeout(Duration.ofSeconds(2)).GET().build(), HttpResponse.BodyHandlers.ofString());
            if (reply.statusCode() == 200) {
                return Optional.of(Json.read(reply.body(), type));
            }
        } catch (IOException transientFailure) {
            // Oracle projection and the service may still be starting.
        }
        return Optional.empty();
    }

    private Properties consumerConfig() {
        Properties result = new Properties();
        result.setProperty("bootstrap.servers", brokers);
        result.setProperty("key.deserializer", StringDeserializer.class.getName());
        result.setProperty("value.deserializer", StringDeserializer.class.getName());
        result.setProperty("enable.auto.commit", "false");
        result.setProperty("allow.auto.create.topics", "false");
        result.setProperty("isolation.level", "read_committed");
        result.setProperty("default.api.timeout.ms", "7000");
        return result;
    }

    private Properties producerConfig() {
        Properties result = new Properties();
        result.setProperty("bootstrap.servers", brokers);
        result.setProperty("key.serializer", StringSerializer.class.getName());
        result.setProperty("value.serializer", StringSerializer.class.getName());
        result.setProperty("enable.idempotence", "true");
        result.setProperty("acks", "all");
        result.setProperty("max.block.ms", "7000");
        result.setProperty("request.timeout.ms", "5000");
        result.setProperty("delivery.timeout.ms", "10000");
        return result;
    }

    record Neighborhood(String subjectId, long from, long asOf, boolean limitReached, List<GraphEdge> edges) {}
}
