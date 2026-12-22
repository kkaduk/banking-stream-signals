package io.bankstream.flink.view;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.bankstream.contracts.Json;
import io.bankstream.contracts.Signal;
import io.bankstream.flink.FlinkOptions;
import java.util.List;
import java.util.Map;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.Test;

class FeatureViewTest {
    @Test
    void buildsAStandaloneFeatureTopology() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        FeatureViewJob.wire(env, FlinkOptions.parse(new String[0]), 60000, 50);
        assertTrue(env.getExecutionPlan().contains("Assemble entity vectors"));
    }

    @Test
    void acceptsRevisionsForTheSameOccurrenceWithoutResurrectingStaleEvidence() {
        FeatureView.Update original = update("a", 100, 1, true);
        FeatureView.Update retraction = update("a", 100, 2, false);
        assertTrue(FeatureView.replaces(original, retraction));
        assertFalse(FeatureView.replaces(retraction, original));
    }

    @Test
    void lateChangesToAnOlderOccurrenceCannotReplaceNewEvidence() {
        FeatureView.Update current = update("b", 200, 1, true);
        assertFalse(FeatureView.replaces(current, update("a", 100, 9, true)));
        assertFalse(FeatureView.replaces(current, update("a", 300, 10, false)));
        assertFalse(FeatureView.replaces(current, update("c", 200, 1, true)));
        assertTrue(FeatureView.replaces(current, update("a", 200, 1, true)));
        assertTrue(FeatureView.replaces(current, update("c", 200, 2, true)));
    }

    private static FeatureView.Update update(String id, long time, long revision, boolean active) {
        Signal signal = new Signal(id, "FAN_IN", "ACCOUNT:a", null,
                time, revision, active, Map.of(), List.of(), false);
        return new FeatureView.Update(signal, Json.write(signal), 0);
    }
}
