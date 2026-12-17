package io.bankstream.flink;

import io.bankstream.contracts.Json;
import io.bankstream.contracts.Signal;
import io.bankstream.contracts.Topics;
import io.bankstream.flink.model.KafkaEvent;
import java.util.List;
import java.util.Map;

public final class SignalOutput {
    private SignalOutput() {}

    public static KafkaEvent observation(String algorithm, String subject, String transaction,
                                         long eventTime, List<String> identity, Map<String, Double> features,
                                         List<String> evidence, boolean truncated) {
        return observation(algorithm, subject, transaction, eventTime, identity, features, evidence, truncated, null);
    }

    public static KafkaEvent observation(String algorithm, String subject, String transaction,
                                         long eventTime, List<String> identity, Map<String, Double> features,
                                         List<String> evidence, boolean truncated, String scope) {
        String id = StableIds.of(algorithm + ":1", subject, StableIds.of(identity.toArray(String[]::new)));
        Signal signal = new Signal(id, algorithm, subject, transaction, eventTime, 1, true,
                features, evidence, truncated, scope);
        return new KafkaEvent(Topics.SIGNALS, id, Json.write(signal));
    }
}
