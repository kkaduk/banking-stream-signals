package io.bankstream.flink;

import io.bankstream.contracts.CoverageIssue;
import io.bankstream.contracts.Json;
import io.bankstream.contracts.Topics;
import io.bankstream.flink.model.KafkaEvent;

public final class Coverage {
    private Coverage() {}

    public static KafkaEvent issue(String reason, String key, String reference, long from, long through) {
        String payload = Json.write(new CoverageIssue(reason, key, reference, from, through));
        return new KafkaEvent(Topics.REPAIRS, StableIds.of(payload), payload);
    }
}
