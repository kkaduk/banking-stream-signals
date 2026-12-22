package io.bankstream.service;

import io.bankstream.oracle.ProjectionStore;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.common.Uuid;

final class SourceInventory implements AutoCloseable {
    private final Admin admin;
    private final ProjectionStore projection;

    SourceInventory(KafkaSettings settings, ProjectionStore projection) {
        this.admin = Admin.create(settings.commonProperties());
        this.projection = projection;
    }

    void verify(List<String> topics) {
        try {
            var descriptions = admin.describeTopics(topics).allTopicNames();
            String cluster = admin.describeCluster().clusterId().get(10, TimeUnit.SECONDS);
            for (var entry : descriptions.get(10, TimeUnit.SECONDS).entrySet()) {
                Uuid id = entry.getValue().topicId();
                if (cluster == null || id == null || Uuid.ZERO_UUID.equals(id)) {
                    throw new IllegalStateException("Broker did not provide a stable identity");
                }
                projection.bind(entry.getKey(), cluster, id.toString());
            }
        } catch (InterruptedException stopped) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted during Kafka inventory", stopped);
        } catch (Exception failure) {
            throw new IllegalStateException("Cannot verify Kafka source identity", failure);
        }
    }

    @Override public void close() {
        admin.close(Duration.ofSeconds(2));
    }
}
