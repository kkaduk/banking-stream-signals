package io.bankstream.flink;

import io.bankstream.flink.model.KafkaEvent;
import io.bankstream.flink.model.ResolvedTransaction;
import org.apache.flink.streaming.api.datastream.DataStream;

/**
 * An independently wired detector. Providers have a public no-argument constructor and are
 * registered through ServiceLoader. Use stable operator UIDs derived from the detector name.
 */
public interface SignalDetector {
    String name();

    DataStream<KafkaEvent> attach(DataStream<ResolvedTransaction> canonical, FlinkOptions options);
}
