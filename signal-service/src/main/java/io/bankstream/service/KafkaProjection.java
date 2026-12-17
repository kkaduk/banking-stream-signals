package io.bankstream.service;

import io.bankstream.contracts.GraphEdge;
import io.bankstream.contracts.Json;
import io.bankstream.contracts.Signal;
import io.bankstream.contracts.Topics;
import io.bankstream.contracts.TransactionEvent;
import io.bankstream.oracle.OracleSignalStore;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.ToLongFunction;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.Metric;
import org.apache.kafka.common.errors.WakeupException;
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

    private final KafkaSettings settings;
    private final KafkaProducer<String, String> producer;
    private final MeterRegistry meters;
    private final List<Worker<?>> workers = new ArrayList<>();
    private volatile boolean running;

    KafkaProjection(KafkaSettings settings, KafkaProducer<String, String> producer, OracleSignalStore store,
                    MeterRegistry meters) {
        this.settings = settings;
        this.producer = producer;
        this.meters = meters;
        register("transactions", Topics.TRANSACTIONS, TransactionEvent.class, TransactionEvent::eventTime,
                store::recordTransactions);
        register("edges", Topics.EDGES, GraphEdge.class, GraphEdge::eventTime, store::recordEdges);
        register("online-signals", Topics.SIGNALS, Signal.class, Signal::eventTime, store::recordSignals);
        register("graph-signals", Topics.GRAPH_SIGNALS, Signal.class, Signal::eventTime, store::recordSignals);
    }

    private <T> void register(String role, String topic, Class<T> type, ToLongFunction<T> eventTime,
                              BatchWriter<T> writer) {
        for (int worker = 0; worker < settings.workersPerTopic(); worker++) {
            workers.add(new Worker<>(role, topic, type, eventTime, writer, worker));
        }
    }

    @Override
    public synchronized void start() {
        if (!running) {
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
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    @FunctionalInterface
    private interface BatchWriter<T> {
        int write(List<T> values) throws SQLException;
    }

    private record Rejection(String topic, int partition, long offset, long kafkaTimestamp, String reason) {
        String identity() {
            return topic + ":" + partition + ":" + offset;
        }
    }

    private final class Worker<T> implements Runnable {
        private final String role;
        private final String topic;
        private final Class<T> type;
        private final ToLongFunction<T> eventTime;
        private final BatchWriter<T> writer;
        private final String name;
        private final Counter written;
        private final Counter replayed;
        private final Counter rejected;
        private final Counter retries;
        private final Timer batchTime;
        private final Timer eventAge;
        private final AtomicLong lag = new AtomicLong(-1);
        private final AtomicLong connected = new AtomicLong();
        private volatile KafkaConsumer<String, String> consumer;
        private volatile Thread thread;

        Worker(String role, String topic, Class<T> type, ToLongFunction<T> eventTime, BatchWriter<T> writer, int number) {
            this.role = role;
            this.topic = topic;
            this.type = type;
            this.eventTime = eventTime;
            this.writer = writer;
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
            KafkaConsumer<String, String> active = consumer;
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
                try {
                    consumer = new KafkaConsumer<>(settings.consumerProperties(role));
                    consumer.subscribe(List.of(topic));
                    while (running) {
                        ConsumerRecords<String, String> batch = consumer.poll(POLL_TIMEOUT);
                        updateLag();
                        if (!batch.isEmpty()) {
                            process(batch);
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
                    LOG.warn("Projection retry topic={} failure={}", topic, failure.getClass().getSimpleName());
                } finally {
                    disconnect();
                }
                if (running && !Thread.currentThread().isInterrupted()) {
                    backOff(delay);
                    delay = Math.min(delay * 2, 30_000);
                }
            }
        }

        private void process(ConsumerRecords<String, String> batch) throws Exception {
            Timer.Sample sample = Timer.start(meters);
            try {
                List<T> accepted = new ArrayList<>(batch.count());
                List<Rejection> invalid = new ArrayList<>();
                for (ConsumerRecord<String, String> record : batch) {
                    try {
                        accepted.add(Json.read(record.value(), type));
                    } catch (IllegalArgumentException malformed) {
                        invalid.add(new Rejection(topic, record.partition(), record.offset(),
                                record.timestamp(), "INVALID_WIRE_RECORD"));
                    }
                }
                if (!accepted.isEmpty()) {
                    int count = writer.write(accepted);
                    written.increment(count);
                    replayed.increment(accepted.size() - count);
                }
                for (Rejection item : invalid) {
                    producer.send(new ProducerRecord<>(settings.rejectedTopic(), item.identity(), Json.write(item)))
                            .get(20, TimeUnit.SECONDS);
                    rejected.increment();
                }

                // Every valid row in the poll is durable, and every malformed record is quarantined.
                // A failed commit replays the batch; Oracle revision keys make projection idempotent.
                consumer.commitSync(COMMIT_TIMEOUT);
                long now = System.currentTimeMillis();
                accepted.forEach(value -> eventAge.record(
                        Math.max(0, now - eventTime.applyAsLong(value)), TimeUnit.MILLISECONDS));
            } finally {
                sample.stop(batchTime);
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
            KafkaConsumer<String, String> active = consumer;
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
