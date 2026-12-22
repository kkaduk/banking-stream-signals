package io.bankstream.service;

import io.bankstream.contracts.Json;
import io.bankstream.contracts.Signal;
import io.bankstream.contracts.Topics;
import io.bankstream.oracle.GraphQueue.Claim;
import io.bankstream.oracle.GraphQueue;
import io.bankstream.oracle.OracleGraphAnalytics;
import io.bankstream.oracle.OracleSignalStore;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import jakarta.annotation.PreDestroy;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "signals.graph.enabled", havingValue = "true")
final class GraphWorker {
    private static final Logger LOG = LogManager.getLogger(GraphWorker.class);

    private final GraphSettings settings;
    private final GraphQueue queue;
    private final KafkaConsumer<String, String> edgeOffsets;
    private final Counter barrierWaits;
    private final Counter expired;
    private List<Claim> pending = List.of();
    private Map<Integer, Long> barrier;
    private long started;
    private final OracleGraphAnalytics analytics;
    private final KafkaProducer<String, String> producer;
    private final MeterRegistry meters;
    private final Timer analysisTime;
    private final Counter seedsStaged;
    private final Counter outputPublished;
    private final Counter outputBacklog;
    private final Counter failures;
    private final Map<String, AtomicLong> backlog = new HashMap<>();

    GraphWorker(GraphSettings settings, KafkaSettings kafka, OracleSignalStore store, KafkaProducer<String, String> producer,
                MeterRegistry meters) {
        this.settings = settings;
        queue = new GraphQueue(store, settings.lease().toMillis());
        var properties = kafka.consumerProperties("graph-barrier");
        // Include pending Kafka transactions so an unfinished sink commit cannot hide a prior edge.
        properties.put("isolation.level", "read_uncommitted");
        edgeOffsets = new KafkaConsumer<>(properties);
        barrierWaits = meters.counter("bank.signals.graph.barrier.waits");
        expired = meters.counter("bank.signals.graph.fenced");
        this.analytics = new OracleGraphAnalytics(store, settings.maxHops(), settings.maxVertices(),
                settings.maxNeighbors(), settings.rounds(), settings.lookback().toMillis(), settings.annEnabled());
        this.producer = producer;
        this.meters = meters;
        analysisTime = meters.timer("bank.signals.graph.seconds");
        seedsStaged = meters.counter("bank.signals.graph.seeds.staged");
        outputPublished = meters.counter("bank.signals.graph.outbox.published");
        outputBacklog = meters.counter("bank.signals.graph.outbox.full.batches");
        failures = meters.counter("bank.signals.graph.retries");
    }

    @PreDestroy
    synchronized void close() {
        edgeOffsets.close(Duration.ofSeconds(2));
    }

    @Scheduled(fixedDelayString = "${signals.graph.poll-delay}")
    synchronized void runOnce() {
        try {
            if (publishOutbox()) {
                // Drain output backlog before creating another batch of graph work.
                outputBacklog.increment();
                return;
            }
            evaluateSeeds();
            publishOutbox();
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
        } catch (Exception failure) {
            failures.increment();
            LOG.warn("Graph worker retry failure={}", KafkaProjection.failureSummary(failure));
        }
    }

    // Opt in on the demo. Avoid extra database queries on production scrapes.
    @Scheduled(cron = "${signals.graph.backlog-cron:-}")
    void sampleBacklog() {
        for (String algorithm : settings.seedAlgorithms()) {
            AtomicLong count = backlog.computeIfAbsent(algorithm, name -> {
                AtomicLong value = new AtomicLong(-1);
                Gauge.builder("bank.signals.graph.pending", value, AtomicLong::doubleValue)
                        .tag("algorithm", name).register(meters);
                return value;
            });
            try {
                count.set(queue.pendingSeeds(algorithm));
            } catch (SQLException failure) {
                count.set(-1);
                LOG.warn("Cannot sample graph backlog algorithm={} code={}", algorithm, failure.getErrorCode());
            }
        }
    }

    private void evaluateSeeds() throws SQLException {
        if (!pending.isEmpty() && System.nanoTime() - started >= settings.lease().toNanos()) {
            pending = List.of();
            expired.increment();
        }
        if (pending.isEmpty()) {
            int perAlgorithm = settings.batchSize() / settings.seedAlgorithms().size();
            List<Claim> batch = new ArrayList<>();
            started = System.nanoTime();
            for (String algorithm : settings.seedAlgorithms()) {
                batch.addAll(queue.seeds(algorithm, settings.settleDelay().toMillis(), perAlgorithm));
            }
            if (batch.isEmpty()) {
                return;
            }
            List<TopicPartition> partitions = edgeOffsets.partitionsFor(Topics.EDGES).stream()
                    .map(p -> new TopicPartition(p.topic(), p.partition())).toList();
            barrier = edgeOffsets.endOffsets(partitions).entrySet().stream()
                    .collect(Collectors.toMap(e -> e.getKey().partition(), Map.Entry::getValue));
            pending = batch;
        }
        if (!queue.covers(barrier)) {
            barrierWaits.increment();
            return;
        }
        List<Claim> batch = pending;
        pending = List.of();
        for (Claim claim : batch) {
            Timer.Sample sample = Timer.start(meters);
            try {
                if (queue.stage(claim, analytics.prepare(claim.signal()), barrier)) {
                    seedsStaged.increment();
                } else {
                    expired.increment();
                }
            } catch (SQLException | RuntimeException failure) {
                failures.increment();
                LOG.warn("Seed will be retried after lease expiry failure={}", KafkaProjection.failureSummary(failure));
            } finally {
                sample.stop(analysisTime);
            }
        }
    }

    private boolean publishOutbox() throws Exception {
        List<Claim> outputs = queue.outbox(settings.outputBatchSize());
        List<Future<RecordMetadata>> deliveries = new ArrayList<>(outputs.size());
        for (Claim claim : outputs) {
            Signal output = claim.signal();
            deliveries.add(producer.send(new ProducerRecord<>(Topics.GRAPH_SIGNALS, output.signalId(),
                    Json.write(output))));
        }
        for (int index = 0; index < outputs.size(); index++) {
            deliveries.get(index).get(20, TimeUnit.SECONDS);
            if (queue.published(outputs.get(index))) {
                outputPublished.increment();
            } else {
                expired.increment();
            }
        }
        return outputs.size() == settings.outputBatchSize();
    }
}
