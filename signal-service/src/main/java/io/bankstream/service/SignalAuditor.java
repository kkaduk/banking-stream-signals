package io.bankstream.service;

import io.bankstream.contracts.Topics;
import io.bankstream.oracle.OracleSignalStore;
import io.bankstream.oracle.ProjectionStore.Delivery;
import io.bankstream.oracle.SignalAudit;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import java.sql.SQLException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "signals.audit.enabled", havingValue = "true")
final class SignalAuditor {
    private static final Logger LOG = LogManager.getLogger(SignalAuditor.class);
    private final SignalAudit audit;
    private final int shard;
    private final int shards;
    private final int maxBatches;
    private final SourceInventory inventory;
    private final AtomicLong lastScan = new AtomicLong();
    private final AtomicLong openRepairs = new AtomicLong(-1);
    private final KafkaConsumer<String, byte[]> reader;
    private final MeterRegistry meters;
    private final AtomicLong lag = new AtomicLong(-1);

    SignalAuditor(KafkaSettings settings, OracleSignalStore store, MeterRegistry meters,
                  @Value("${signals.audit.shard:0}") int shard,
                  @Value("${signals.audit.shards:1}") int shards,
                  @Value("${signals.audit.max-batches:8}") int maxBatches) {
        if (shards <= 0 || shard < 0 || shard >= shards || maxBatches < 1 || maxBatches > 1000) {
            throw new IllegalArgumentException("Invalid independent audit partition assignment or batch limit");
        }
        this.shard = shard;
        this.shards = shards;
        this.maxBatches = maxBatches;
        audit = new SignalAudit(store);
        inventory = new SourceInventory(settings, new io.bankstream.oracle.ProjectionStore(store));
        this.meters = meters;
        meters.gauge("bank.signals.audit.scan.epoch", lastScan);
        meters.gauge("bank.signals.repair.open", openRepairs);
        meters.gauge("bank.signals.audit.offsets.remaining", lag);
        var config = settings.consumerProperties("independent-audit");
        config.remove("group.id");
        config.put("auto.offset.reset", "none");
        config.put("value.deserializer", ByteArrayDeserializer.class);
        reader = new KafkaConsumer<>(config);
    }

    @PreDestroy
    synchronized void close() {
        inventory.close();
        reader.close(Duration.ofSeconds(2));
    }

    @Scheduled(fixedDelayString = "${signals.audit.poll-delay:500ms}")
    synchronized void runOnce() {
        var topics = List.of(Topics.RAW, Topics.SIGNALS, Topics.GRAPH_SIGNALS);
        inventory.verify(topics);
        List<TopicPartition> partitions = new ArrayList<>();
        for (String topic : topics) {
            reader.partitionsFor(topic).stream().filter(p -> p.partition() % shards == shard)
                    .forEach(p -> partitions.add(new TopicPartition(topic, p.partition())));
        }
        var starts = reader.beginningOffsets(partitions);
        var ends = reader.endOffsets(partitions);
        long remaining = 0;
        for (TopicPartition partition : partitions) {
            try {
                long end = ends.get(partition);
                long position = -1;
                for (int batch = 0; batch < maxBatches; batch++) {
                    long next = verify(partition, starts.get(partition), end);
                    if (next == position || next == end) {
                        position = next;
                        break;
                    }
                    position = next;
                }
                remaining += end - position;
            } catch (SQLException | RuntimeException failure) {
                meters.counter("bank.signals.audit.failures", "topic", partition.topic()).increment();
                LOG.warn("Unverified partition={} failure={} code={}", partition, failure.getClass().getSimpleName(),
                        failure instanceof SQLException sql ? sql.getErrorCode() : 0);
                remaining += Math.max(1L, ends.get(partition) - starts.get(partition));
            }
        }
        lag.set(remaining);
        try {
            openRepairs.set(audit.openRepairs());
            lastScan.set(System.currentTimeMillis() / 1000);
        } catch (SQLException failure) {
            openRepairs.set(-1);
            LOG.warn("Cannot read repair backlog code={}", failure.getErrorCode());
        }
    }

    private long verify(TopicPartition partition, long start, long end) throws SQLException {
        var range = audit.range(partition.topic(), partition.partition(), start, end);
        if (range.from() == range.until()) {
            return range.from();
        }
        reader.assign(List.of(partition));
        reader.seek(partition, range.from());
        var records = reader.poll(Duration.ofSeconds(1)).records(partition);
        long next = Math.min(reader.position(partition), range.until());
        if (next == range.from()) {
            return next;
        }
        var observed = records.stream().filter(r -> r.offset() < next)
                .map(r -> Delivery.decode(r.topic(), r.offset(), r.timestamp(), r.value())).toList();
        if (!audit.verify(range, next, observed)) {
            throw new SQLException("Receipt or revision mismatch");
        }
        meters.counter("bank.signals.audit.verified", "topic", partition.topic()).increment(observed.size());
        return next;
    }
}
