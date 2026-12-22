package io.bankstream.service;

import io.bankstream.contracts.Json;
import io.bankstream.contracts.Topics;
import io.bankstream.oracle.OracleSignalStore;
import io.bankstream.oracle.ProjectionStore.Cursor;
import io.bankstream.oracle.ProjectionStore.Delivery;
import io.bankstream.oracle.ProjectionStore.Rejection;
import io.bankstream.oracle.ProjectionStore;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "signals.kafka.enabled", havingValue = "true", matchIfMissing = true)
final class KafkaProjection implements SmartLifecycle {
    private static final Logger LOG = LogManager.getLogger(KafkaProjection.class);
    private static final Duration POLL_TIMEOUT = Duration.ofMillis(500);
    private static final Duration COMMIT_TIMEOUT = Duration.ofSeconds(10);

    private final ProjectionStore projection;
    private final KafkaSettings settings;
    private final KafkaProducer<String, String> producer;
    private final MeterRegistry meters;
    private final List<Worker> workers = new ArrayList<>();
    private volatile boolean running;
    private SourceInventory inventory;

    KafkaProjection(KafkaSettings settings, KafkaProducer<String, String> producer, OracleSignalStore store,
                    MeterRegistry meters) {
        this.settings = settings;
        this.producer = producer;
        this.meters = meters;
        this.projection = new ProjectionStore(store);
        register("source", Topics.RAW);
        register("transactions", Topics.TRANSACTIONS);
        register("edges", Topics.EDGES);
        register("online-signals", Topics.SIGNALS);
        register("graph-signals", Topics.GRAPH_SIGNALS);
        register("decisions", Topics.DECISIONS);
        register("repairs", Topics.REPAIRS);
    }

    private void register(String role, String topic) {
        for (int worker = 0; worker < settings.workersPerTopic(); worker++) {
            workers.add(new Worker(role, topic, worker));
        }
    }

    @Override
    public synchronized void start() {
        if (!running) {
            inventory = new SourceInventory(settings, projection);
            running = true;
            workers.forEach(Worker::start);
        }
    }

    @Override
    public synchronized void stop() {
        running = false;
        workers.forEach(Worker::requestStop);
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15);
        workers.forEach(worker -> worker.awaitStop(deadline));
        if (inventory != null) {
            inventory.close();
            inventory = null;
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    // Driver exceptions may include SQL or record content. Keep only the class and vendor code.
    static String failureSummary(Throwable failure) {
        Throwable current = failure;
        String summary = failure.getClass().getSimpleName();
        for (int depth = 0; depth < 12 && current != null; depth++, current = current.getCause()) {
            if (current instanceof SQLException sql) {
                summary = sql.getClass().getSimpleName() + " code=" + sql.getErrorCode();
                if (sql.getErrorCode() != 0) {
                    break;
                }
            }
        }
        return summary;
    }

    private final class Worker implements Runnable, ConsumerRebalanceListener {
        private final Map<TopicPartition, Cursor> cursors = new HashMap<>();
        private final String role;
        private final String topic;
        private final String name;
        private final Counter written;
        private final Counter replayed;
        private final Counter rejected;
        private final Counter retries;
        private final Timer batchTime;
        private final Timer eventAge;
        private final AtomicLong lag = new AtomicLong(-1);
        private final AtomicLong connected = new AtomicLong();
        private volatile KafkaConsumer<String, byte[]> consumer;
        private volatile Thread thread;

        Worker(String role, String topic, int number) {
            this.role = role;
            this.topic = topic;
            name = "signal-projection-" + role + "-" + number;
            written = meters.counter("bank.signals.projection.records", "topic", topic, "outcome", "written");
            replayed = meters.counter("bank.signals.projection.records", "topic", topic, "outcome", "duplicate-or-stale");
            rejected = meters.counter("bank.signals.projection.records", "topic", topic, "outcome", "rejected");
            retries = meters.counter("bank.signals.projection.retries", "topic", topic);
            batchTime = meters.timer("bank.signals.projection.seconds", "topic", topic);
            eventAge = meters.timer("bank.signals.event.age", "topic", topic);
            Gauge.builder("bank.signals.projection.lag", lag, AtomicLong::doubleValue)
                    .tag("topic", topic).tag("worker", Integer.toString(number)).register(meters);
            Gauge.builder("bank.signals.projection.connected", connected, AtomicLong::doubleValue)
                    .tag("topic", topic).tag("worker", Integer.toString(number)).register(meters);
        }

        void start() {
            Thread worker = new Thread(this, name);
            worker.setDaemon(true);
            thread = worker;
            worker.start();
        }

        void requestStop() {
            KafkaConsumer<String, byte[]> active = consumer;
            if (active != null) {
                active.wakeup();
            }
        }

        void awaitStop(long deadline) {
            Thread active = thread;
            if (active == null) {
                return;
            }
            long waitMillis = Math.max(1, TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()));
            try {
                active.join(waitMillis);
                if (active.isAlive()) {
                    active.interrupt();
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }

        @Override
        public void run() {
            long delay = 1_000;
            while (running && !Thread.currentThread().isInterrupted()) {
                String phase = "connect";
                try {
                    cursors.clear();
                    var properties = settings.consumerProperties(role);
                    properties.put("value.deserializer", ByteArrayDeserializer.class);
                    properties.put("auto.offset.reset", "none");
                    consumer = new KafkaConsumer<>(properties);
                    consumer.subscribe(List.of(topic), this);
                    while (running) {
                        phase = "poll-or-assign";
                        ConsumerRecords<String, byte[]> batch = consumer.poll(POLL_TIMEOUT);
                        phase = "project";
                        updateLag();
                        if (process(batch)) {
                            delay = 1_000;
                        }
                    }
                } catch (WakeupException waking) {
                    if (running) {
                        retries.increment();
                    }
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                } catch (Exception failure) {
                    retries.increment();
                    LOG.warn("Projection retry topic={} phase={} failure={}", topic, phase, failureSummary(failure));
                } finally {
                    disconnect();
                }
                if (running && !Thread.currentThread().isInterrupted()) {
                    backOff(delay);
                    delay = Math.min(delay * 2, 30_000);
                }
            }
        }

        @Override
        public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
            partitions.forEach(cursors::remove);
        }

        @Override
        public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
            if (partitions.isEmpty()) {
                return;
            }
            inventory.verify(List.of(topic));
            Map<TopicPartition, Long> starts = consumer.beginningOffsets(partitions);
            Map<TopicPartition, Long> ends = consumer.endOffsets(partitions);
            var committed = consumer.committed(Set.copyOf(partitions));
            for (TopicPartition partition : partitions) {
                try {
                    OffsetAndMetadata offset = committed.get(partition);
                    Cursor cursor = projection.claim(topic, partition.partition(), starts.get(partition),
                            ends.get(partition), offset == null ? null : offset.offset());
                    consumer.seek(partition, cursor.next());
                    cursors.put(partition, cursor);
                    notifyRejections(cursor);
                } catch (Exception failure) {
                    throw new IllegalStateException("Cannot resume verified partition progress", failure);
                }
            }
        }

        private void notifyRejections(Cursor cursor) throws Exception {
            while (true) {
                List<Rejection> pending = projection.unnotified(cursor);
                if (pending.isEmpty()) {
                    return;
                }
                for (Rejection item : pending) {
                    producer.send(new ProducerRecord<>(settings.rejectedTopic(), item.identity(), Json.write(item)))
                            .get(20, TimeUnit.SECONDS);
                }
                projection.notified(pending);
            }
        }

        private boolean process(ConsumerRecords<String, byte[]> batch) throws Exception {
            Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>();
            Timer.Sample sample = Timer.start(meters);
            try {
                for (var entry : cursors.entrySet()) {
                    TopicPartition partition = entry.getKey();
                    long next = consumer.position(partition);
                    if (entry.getValue().next() == next) {
                        continue;
                    }
                    List<Delivery> items = batch.records(partition).stream()
                            .map(r -> Delivery.decode(topic, r.offset(), r.timestamp(), r.value())).toList();
                    ProjectionStore.Result result = projection.project(entry.getValue(), next, items);
                    entry.setValue(result.cursor());
                    offsets.put(partition, new OffsetAndMetadata(next));
                    written.increment(result.written());
                    rejected.increment(result.quarantined());
                    replayed.increment(Math.max(0, items.size() - result.written() - result.quarantined()));
                    if (result.quarantined() > 0) {
                        notifyRejections(result.cursor());
                    }
                    long now = System.currentTimeMillis();
                    for (Delivery item : items) {
                        if (item.eventTime() != null) {
                            eventAge.record(Math.max(0, now - item.eventTime()), TimeUnit.MILLISECONDS);
                        }
                    }
                }
                if (offsets.isEmpty()) {
                    return false;
                }
                consumer.commitSync(offsets, COMMIT_TIMEOUT);
                return true;
            } finally {
                if (!offsets.isEmpty()) {
                    sample.stop(batchTime);
                }
            }
        }

        private void updateLag() {
            long maxLag = -1;
            boolean hasConnection = false;
            for (Metric metric : consumer.metrics().values()) {
                String metricName = metric.metricName().name();
                if (metricName.equals("records-lag-max") && metric.metricValue() instanceof Number value
                        && Double.isFinite(value.doubleValue())) {
                    maxLag = Math.max(value.longValue(), maxLag);
                }
                if (metricName.equals("connection-count") && metric.metricValue() instanceof Number value) {
                    hasConnection |= value.doubleValue() > 0;
                }
            }
            lag.set(maxLag);
            connected.set(hasConnection ? 1 : 0);
        }

        private void disconnect() {
            KafkaConsumer<String, byte[]> active = consumer;
            consumer = null;
            connected.set(0);
            lag.set(-1);
            if (active != null) {
                try {
                    active.close(Duration.ofSeconds(2));
                } catch (RuntimeException closeFailure) {
                    LOG.debug("Projection close topic={} failure={}", topic, closeFailure.getClass().getSimpleName());
                }
            }
        }

        private void backOff(long delay) {
            try {
                Thread.sleep(delay);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
