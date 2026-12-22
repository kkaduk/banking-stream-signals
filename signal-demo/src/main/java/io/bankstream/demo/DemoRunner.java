package io.bankstream.demo;

import io.bankstream.contracts.GraphEdge;
import io.bankstream.contracts.Json;
import io.bankstream.contracts.Signal;
import io.bankstream.contracts.Topics;
import io.bankstream.contracts.TransactionEvent;
import java.io.IOException;
import java.net.URI;
import java.net.URLEncoder;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

final class DemoRunner {
    private static final long PANE_MS = Scenario.PANE_MS;
    private static final long FUTURE_LIMIT_MS = Duration.ofHours(24).toMillis();
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(5);
    private static final List<String> OBSERVATION_TOPICS = List.of(
            Topics.DECISIONS, Topics.REPAIRS, Topics.TRANSACTIONS, Topics.EDGES, Topics.SIGNALS,
            Topics.GRAPH_SIGNALS, Topics.FEATURES, Topics.REJECTED);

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
        run(id, Request.guided(), new AtomicBoolean(), updates);
    }

    // Only the two small built-in examples can retain evidence for a delayed Oracle lookup.
    Optional<DemoEvidence> run(String id, Request request, AtomicBoolean stop, Consumer<DemoEvidence.Snapshot> updates) {
        DemoEvidence evidence = null;
        Published sent = new Published(request.mode(), request.planned());
        try (request;
             KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerConfig());
             KafkaProducer<String, String> producer = new KafkaProducer<>(producerConfig())) {
            List<TopicPartition> raw = partitions(consumer, Topics.RAW);
            List<Integer> ids = raw.stream().map(TopicPartition::partition).toList();
            sent.initialize(ids);
            if (request.generator() != null
                    && request.generator().partitionStrategy() == StreamInput.PartitionStrategy.PINNED
                    && !ids.contains(request.generator().partition())) {
                throw new IllegalArgumentException("Partition is unavailable. This topic has partitions 0–" + (ids.size() - 1));
            }
            long rawTail = readRawTail(consumer, raw);
            long now = System.currentTimeMillis();
            long paneStart = nextPane(now, rawTail);
            Scenario scenario = request.isGuided() ? Scenario.inPane(id, Instant.ofEpochMilli(paneStart)) : null;
            evidence = scenario == null ? new DemoEvidence(id, request.upload() == null || request.replay(), annEnabled)
                    : new DemoEvidence(scenario, annEnabled);
            long lastExpectedEvent = request.lastExpectedEvent(paneStart);
            long closeAt = Math.max(closeAfter(lastExpectedEvent), Math.addExact(rawTail, 3000));
            if (closeAt > now + FUTURE_LIMIT_MS - 1000) {
                throw new IllegalArgumentException("The selected timeline and closing watermark exceed the demo broker’s one-day clock limit.");
            }
            startWatching(consumer);
            updates.accept(snapshot(evidence, sent, "PUBLISHING", "Publishing transactions to Kafka"));
            try (StreamInput.Cursor cursor = request.upload() == null ? null : request.upload().open()) {
                final EventSource source;
                if (scenario != null) {
                    var events = scenario.transactions().iterator();
                    source = () -> events.hasNext() ? events.next() : null;
                } else if (request.isGraph()) {
                    var events = Scenario.graphPayments(id, paneStart).iterator();
                    source = () -> events.hasNext() ? events.next() : null;
                } else if (cursor != null) {
                    long delta = request.replay() ? paneStart + 1000 - request.upload().minEventTime() : 0;
                    source = () -> {
                        TransactionEvent event = cursor.next();
                        return event == null || !request.replay() ? event : StreamRouting.rebase(event, id, delta);
                    };
                } else {
                    var events = StreamInput.generate(id, Instant.ofEpochMilli(paneStart), request.generator());
                    source = () -> events.hasNext() ? events.next() : null;
                }
                publish(source, request, evidence, sent, ids, producer, consumer, stop, updates);
            }
            if (stop.get() && sent.count == 0) {
                updates.accept(snapshot(evidence, sent, "CANCELLED", "Stopped. Kafka retains transactions already acknowledged."));
                return Optional.empty();
            }
            // Each raw partition must advance before Flink can close the event-time panes.
            sent.expectedClocks = ids.size();
            List<Future<RecordMetadata>> clocks = new ArrayList<>();
            for (int partition : ids) {
                String clockId = "clock-" + id + "~" + partition;
                TransactionEvent marker = new TransactionEvent(clockId, 1, closeAt, clockId, clockId,
                        0, "PLN", "AUTHORIZED", null, null, null, null);
                clocks.add(producer.send(new ProducerRecord<>(
                        Topics.RAW, partition, marker.eventTime(), clockId, Json.write(marker))));
            }
            for (Future<RecordMetadata> clock : clocks) {
                clock.get(12, TimeUnit.SECONDS);
            }
            observe(request, evidence, sent, consumer, stop, updates);
            if (!stop.get() && evidence.onlyStoragePending(sent.metrics())) {
                return Optional.of(evidence);
            }
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            updates.accept(failed(id, evidence, sent, "CANCELLED", "The run was interrupted."));
        } catch (Exception failure) {
            String message = failure instanceof IllegalArgumentException
                    ? failure.getMessage() : "Run stopped during " + sent.phase + " (" + failure.getClass().getSimpleName() + ").";
            updates.accept(failed(id, evidence, sent, "FAILED", message));
        }
        return Optional.empty();
    }

    private DemoEvidence.Snapshot failed(String id, DemoEvidence evidence, Published sent, String state, String message) {
        if (sent.publishStart != 0 && sent.publishEnd == 0) {
            sent.publishEnd = System.nanoTime();
        }
        return evidence == null ? DemoEvidence.Snapshot.beforeRun(id, state, message, annEnabled, sent.metrics())
                : snapshot(evidence, sent, state, message);
    }

    private static DemoEvidence.Snapshot snapshot(DemoEvidence evidence, Published sent, String state, String message) {
        sent.phase = state.toLowerCase(java.util.Locale.ROOT);
        return evidence.snapshot(state, message, sent.count, sent.metrics());
    }

    private void publish(EventSource source, Request request, DemoEvidence evidence, Published sent,
                         List<Integer> partitions, KafkaProducer<String, String> producer,
                         KafkaConsumer<String, String> consumer, AtomicBoolean stop,
                         Consumer<DemoEvidence.Snapshot> updates) throws Exception {
        int rate = request.generator() == null ? 0 : request.generator().ratePerSecond();
        int capacity = rate == 0 ? 512 : Math.max(1, Math.min(512, rate / 20));
        long publishStart = System.nanoTime();
        sent.publishStart = publishStart;
        long nextUpdate = publishStart;
        List<Pending> batch = new ArrayList<>(capacity);
        boolean exhausted = false;
        int ordinal = 0;
        while (!exhausted && !stop.get()) {
            batch.clear();
            pace(publishStart, sent.count, rate, stop);
            for (int index = 0; index < capacity && !stop.get(); index++) {
                TransactionEvent event = source.next();
                if (event == null) {
                    exhausted = true;
                    break;
                }
                evidence.registerInput(event);
                int partition = request.partition(partitions, event, ordinal++);
                String payload = Json.write(event);
                Future<RecordMetadata> result = producer.send(new ProducerRecord<>(
                        Topics.RAW, partition, event.eventTime(), event.transactionId(), payload));
                batch.add(new Pending(result, payload.getBytes(StandardCharsets.UTF_8).length));
            }
            for (Pending pending : batch) {
                RecordMetadata metadata = pending.result().get(12, TimeUnit.SECONDS);
                sent.acknowledge(metadata, pending.bytes());
                evidence.acknowledge(metadata.partition(), metadata.offset());
            }
            collect(consumer, evidence, Duration.ofMillis(1));
            long time = System.nanoTime();
            if (time >= nextUpdate) {
                updates.accept(snapshot(evidence, sent, "PUBLISHING", "Publishing transactions to Kafka"));
                nextUpdate = time + TimeUnit.MILLISECONDS.toNanos(300);
            }
        }
        sent.publishEnd = System.nanoTime();
    }

    private static void pace(long began, int count, int rate, AtomicBoolean stop) throws InterruptedException {
        if (rate == 0) {
            return;
        }
        long target = began + TimeUnit.SECONDS.toNanos(count) / rate;
        long remaining;
        while (!stop.get() && (remaining = target - System.nanoTime()) > 0) {
            TimeUnit.NANOSECONDS.sleep(Math.min(remaining, TimeUnit.MILLISECONDS.toNanos(100)));
        }
    }

    private void observe(Request request, DemoEvidence evidence, Published sent, KafkaConsumer<String, String> consumer,
                         AtomicBoolean stop, Consumer<DemoEvidence.Snapshot> updates) throws InterruptedException {
        long nextProbe = System.nanoTime();
        long stopAt = nextProbe + wait.toNanos();
        long nextUpdate = nextProbe;
        long lastActivity = nextProbe;
        long previous = evidence.observations();
        boolean clocksSeen = false;
        while (!stop.get() && System.nanoTime() < stopAt) {
            collect(consumer, evidence, Duration.ofMillis(300));
            long now = System.nanoTime();
            if (now >= nextProbe) {
                probeOracle(evidence);
                nextProbe = now + Duration.ofSeconds(2).toNanos();
            }
            long observed = evidence.observations();
            if (observed != previous) {
                lastActivity = now;
                previous = observed;
            }
            if (!clocksSeen && evidence.observedClocks() >= sent.expectedClocks) {
                clocksSeen = true;
                lastActivity = now;
            }
            boolean finished = clocksSeen && (request.isGuided()
                    ? evidence.checks().stream().allMatch(DemoEvidence.Check::observed)
                    : request.isGraph() ? evidence.graphExampleComplete()
                    : evidence.customCaptureComplete(now - lastActivity >= Duration.ofSeconds(15).toNanos()));
            if (finished) {
                updates.accept(snapshot(evidence, sent, "COMPLETE", request.isGuided() || request.isGraph()
                        ? "All expected outputs were observed" : "Capture complete. Explore the results this stream produced."));
                return;
            }
            if (now >= nextUpdate) {
                updates.accept(snapshot(evidence, sent, "OBSERVING", "Collecting committed Flink and Oracle outputs"));
                nextUpdate = now + TimeUnit.MILLISECONDS.toNanos(400);
            }
        }
        if (stop.get()) {
            updates.accept(snapshot(evidence, sent, "CANCELLED", "Stopped observing. Already acknowledged records remain in Kafka."));
        } else {
            updates.accept(snapshot(evidence, sent, "INCOMPLETE", "The observation window ended. Review the captured results."));
        }
    }

    private static void collect(KafkaConsumer<String, String> consumer, DemoEvidence evidence,
                                Duration duration) {
        for (ConsumerRecord<String, String> record : consumer.poll(duration)) {
            evidence.accept(record.topic(), record.value());
        }
    }

    private static List<TopicPartition> partitions(KafkaConsumer<String, String> consumer, String topic) {
        List<PartitionInfo> available;
        try {
            available = consumer.partitionsFor(topic, REQUEST_TIMEOUT);
        } catch (TimeoutException unavailable) {
            throw new IllegalArgumentException(
                    "Kafka did not return metadata for " + topic + ". Check Kafka and run kafka-init.", unavailable);
        }
        if (available.isEmpty()) {
            throw new IllegalArgumentException("Demo topic is missing: " + topic + ". Run kafka-init on the demo broker.");
        }
        return available.stream().map(PartitionInfo::partition).sorted()
                .map(partition -> new TopicPartition(topic, partition)).toList();
    }

    private static long readRawTail(KafkaConsumer<String, String> consumer, List<TopicPartition> raw) {
        Map<TopicPartition, Long> starts = consumer.beginningOffsets(raw, REQUEST_TIMEOUT);
        Map<TopicPartition, Long> ends = consumer.endOffsets(raw, REQUEST_TIMEOUT);
        Map<TopicPartition, Long> pending = new HashMap<>();
        ends.forEach((partition, end) -> {
            if (end > starts.get(partition)) {
                pending.put(partition, end - 1);
            }
        });
        if (pending.isEmpty()) {
            return 0;
        }
        consumer.assign(List.copyOf(pending.keySet()));
        pending.forEach(consumer::seek);
        long latest = 0;
        long stopAt = System.nanoTime() + REQUEST_TIMEOUT.toNanos();
        while (!pending.isEmpty() && System.nanoTime() < stopAt) {
            for (ConsumerRecord<String, String> record : consumer.poll(Duration.ofMillis(200))) {
                TopicPartition partition = new TopicPartition(record.topic(), record.partition());
                if (pending.remove(partition, record.offset())) {
                    // The demo broker stores CreateTime and the publisher stamps it with eventTime.
                    latest = Math.max(latest, record.timestamp());
                }
            }
        }
        if (!pending.isEmpty()) {
            throw new IllegalArgumentException("Could not read the end of every Kafka input partition.");
        }
        return latest;
    }

    static long nextPane(long now, long rawTail) {
        long finishedPane = Math.floorDiv(now, PANE_MS) * PANE_MS - PANE_MS;
        long afterRaw = (Math.floorDiv(rawTail, PANE_MS) + 1) * PANE_MS;
        return Math.max(finishedPane, afterRaw);
    }

    private static long closeAfter(long timestamp) {
        return Math.addExact(Math.multiplyExact(Math.floorDiv(timestamp, PANE_MS) + 1, PANE_MS), 3000);
    }

    private static void startWatching(KafkaConsumer<String, String> consumer) {
        List<TopicPartition> targets = OBSERVATION_TOPICS.stream()
                .flatMap(topic -> partitions(consumer, topic).stream()).toList();
        Map<TopicPartition, Long> starts = consumer.endOffsets(targets, REQUEST_TIMEOUT);
        consumer.assign(targets);
        starts.forEach(consumer::seek);
    }

    private void probeOracle(DemoEvidence evidence) throws InterruptedException {
        if (evidence.needsOracleGraph() && evidence.graphSubject() != null) {
            String subject = URLEncoder.encode(evidence.graphSubject(), StandardCharsets.UTF_8).replace("+", "%20");
            long end = evidence.lastEventTime();
            long start = Math.max(Math.max(0, evidence.firstEventTime() - 1), end - Duration.ofDays(7).toMillis());
            oracleGet("/api/v1/entities/" + subject + "/neighborhood?limit=20&from=" + start
                    + "&asOf=" + end, Neighborhood.class).ifPresent(value -> evidence.storedNeighborhood(value.edges()));
        }
        if (evidence.needsOracleSeed()) {
            lookupSignal(evidence.graphSeed()).ifPresent(evidence::storedSeed);
        }
        probeStoredSignal(evidence);
    }

    void probeStoredSignal(DemoEvidence evidence) throws InterruptedException {
        if (evidence.needsOracleSignal()) {
            lookupSignal(evidence.publishedGraphSignal()).ifPresent(evidence::storedSignal);
        }
    }

    private Optional<Signal> lookupSignal(Signal observed) throws InterruptedException {
        return oracleGet("/api/v1/signals/" + URLEncoder.encode(observed.signalId(), StandardCharsets.UTF_8), Signal.class)
                .filter(stored -> stored.signalId().equals(observed.signalId()) && stored.revision() >= observed.revision());
    }

    private <T> Optional<T> oracleGet(String path, Class<T> type) throws InterruptedException {
        try {
            HttpResponse<String> reply = http.send(HttpRequest.newBuilder(URI.create(signalApi + path))
                    .timeout(Duration.ofSeconds(2)).GET().build(), HttpResponse.BodyHandlers.ofString());
            if (reply.statusCode() == 200) {
                return Optional.of(Json.read(reply.body(), type));
            }
        } catch (IOException | IllegalArgumentException transientFailure) {
            // Kafka observations remain available while Oracle or its API is unavailable.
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
        result.setProperty("linger.ms", "5");
        result.setProperty("batch.size", "65536");
        result.setProperty("max.block.ms", "7000");
        result.setProperty("request.timeout.ms", "5000");
        result.setProperty("delivery.timeout.ms", "10000");
        return result;
    }

    record Request(String mode, StreamInput.Generator generator, StreamInput.Upload upload,
                   boolean replay) implements AutoCloseable {
        static Request guided() {
            return new Request("GUIDED", null, null, true);
        }

        static Request graph() {
            return new Request("GRAPH", null, null, true);
        }

        boolean isGraph() {
            return mode.equals("GRAPH");
        }

        boolean isGuided() {
            return mode.equals("GUIDED");
        }

        int planned() {
            if (isGraph()) {
                return Scenario.graphPayments("preview", 0).size();
            }
            return isGuided() ? 25 : upload == null ? generator.count() : upload.count();
        }

        int partition(List<Integer> partitions, TransactionEvent event, int ordinal) {
            if (isGuided() || isGraph()) {
                return partitions.get(0);
            }
            return StreamRouting.route(partitions, generator == null ? StreamInput.PartitionStrategy.KEYED
                    : generator.partitionStrategy(), generator == null ? null : generator.partition(),
                    event.transactionId(), ordinal);
        }

        long lastExpectedEvent(long paneStart) {
            if (upload == null) {
                // The guided fixture contains an existing clock at paneEnd + 3s.
                return paneStart + PANE_MS - 1;
            }
            if (!replay) {
                return upload.maxEventTime();
            }
            return Math.addExact(paneStart + 1000, Math.subtractExact(upload.maxEventTime(), upload.minEventTime()));
        }

        @Override
        public void close() throws IOException {
            if (upload != null) {
                upload.close();
            }
        }
    }

    @FunctionalInterface
    private interface EventSource {
        TransactionEvent next() throws IOException;
    }

    private record Pending(Future<RecordMetadata> result, int bytes) {}

    private static final class Published {
        private final String mode;
        private final int planned;
        private final long startedAt = System.currentTimeMillis();
        private final Map<Integer, Long> partitions = new LinkedHashMap<>();
        private String phase = "broker setup";
        private int count;
        private int expectedClocks;
        private long bytes;
        private long publishStart;
        private long publishEnd;

        private Published(String mode, int planned) {
            this.mode = mode;
            this.planned = planned;
        }

        private void initialize(List<Integer> ids) {
            ids.forEach(id -> partitions.put(id, 0L));
        }

        private void acknowledge(RecordMetadata metadata, int size) {
            count++;
            bytes += size;
            partitions.merge(metadata.partition(), 1L, Long::sum);
        }

        private long publishElapsedMillis() {
            if (publishStart == 0) {
                return 0;
            }
            long end = publishEnd == 0 ? System.nanoTime() : publishEnd;
            return Math.max(1, TimeUnit.NANOSECONDS.toMillis(end - publishStart));
        }

        private DemoEvidence.RunMetrics metrics() {
            return new DemoEvidence.RunMetrics(mode, planned, startedAt, bytes, expectedClocks, partitions,
                    Map.of(), Map.of(), 0, publishElapsedMillis());
        }
    }

    record Neighborhood(String subjectId, long from, long asOf, boolean limitReached, List<GraphEdge> edges) {}
}
