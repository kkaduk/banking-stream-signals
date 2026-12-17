package io.bankstream.service;

import io.bankstream.contracts.Json;
import io.bankstream.contracts.Signal;
import io.bankstream.contracts.Topics;
import io.bankstream.oracle.OracleGraphAnalytics;
import io.bankstream.oracle.OracleSignalStore;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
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
    private final OracleSignalStore store;
    private final OracleGraphAnalytics analytics;
    private final KafkaProducer<String, String> producer;
    private final MeterRegistry meters;
    private final Timer analysisTime;
    private final Counter seedsStaged;
    private final Counter outputPublished;
    private final Counter outputBacklog;
    private final Counter failures;

    GraphWorker(GraphSettings settings, OracleSignalStore store, KafkaProducer<String, String> producer,
                MeterRegistry meters) {
        this.settings = settings;
        this.store = store;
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

    @Scheduled(fixedDelayString = "${signals.graph.poll-delay}")
    void runOnce() {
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
            LOG.warn("Graph worker retry failure={}", failure.getClass().getSimpleName());
        }
    }

    private void evaluateSeeds() throws SQLException {
        int perAlgorithm = settings.batchSize() / settings.seedAlgorithms().size();
        for (String algorithm : settings.seedAlgorithms()) {
            for (Signal seed : store.pendingSeeds(algorithm, settings.settleDelay().toMillis(), perAlgorithm)) {
                Timer.Sample sample = Timer.start(meters);
                try {
                    if (store.stageSeedOutputs(seed, analytics.analyze(seed))) {
                        seedsStaged.increment();
                    }
                } finally {
                    sample.stop(analysisTime);
                }
            }
        }
    }

    private boolean publishOutbox() throws Exception {
        List<Signal> outputs = store.pendingGraphOutputs(settings.outputBatchSize());
        List<Future<RecordMetadata>> deliveries = new ArrayList<>(outputs.size());
        for (Signal output : outputs) {
            deliveries.add(producer.send(new ProducerRecord<>(Topics.GRAPH_SIGNALS, output.signalId(),
                    Json.write(output))));
        }
        for (int index = 0; index < outputs.size(); index++) {
            deliveries.get(index).get(20, TimeUnit.SECONDS);
            Signal output = outputs.get(index);
            if (store.markGraphOutputPublished(output.signalId(), output.revision())) {
                outputPublished.increment();
            }
        }
        return outputs.size() == settings.outputBatchSize();
    }
}
