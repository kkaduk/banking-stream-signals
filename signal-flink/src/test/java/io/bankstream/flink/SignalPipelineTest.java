package io.bankstream.flink;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Set;
import java.util.stream.Collectors;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.graph.StreamNode;
import org.junit.jupiter.api.Test;

class SignalPipelineTest {
    @Test
    void splitsIntakeFromHeavyDetectors() {
        var intake = StreamExecutionEnvironment.getExecutionEnvironment();
        SignalPipeline.wire(intake, FlinkOptions.parse(new String[]{"--mode", "intake"}));
        String plan = intake.getExecutionPlan();
        assertTrue(plan.contains("Canonical transaction lifecycle") && !plan.contains("three-transfer cycles"));
        var heavy = StreamExecutionEnvironment.getExecutionEnvironment();
        SignalPipeline.wire(heavy, FlinkOptions.parse(new String[]{"--mode", "detectors",
                "--detectors", "transfer-motifs", "--strict-offsets", "true"}));
        String detector = heavy.getExecutionPlan();
        assertTrue(detector.contains("Committed decisions") && detector.contains("three-transfer cycles")
                && !detector.contains("Canonical transaction lifecycle") && !detector.contains("Union-Find"));
    }

    @Test
    void wiresRegisteredProvidersAndKafkaSinkIntoStreamGraph() {
        StreamExecutionEnvironment environment = StreamExecutionEnvironment.getExecutionEnvironment();
        environment.enableCheckpointing(1000);
        SignalPipeline.wire(environment, FlinkOptions.parse(new String[0]));

        Set<String> names = environment.getStreamGraph().getStreamNodes().stream()
                .map(StreamNode::getOperatorName).collect(Collectors.toSet());
        assertTrue(names.stream().anyMatch(name -> name.contains("temporal adjacency")), names::toString);
        assertTrue(names.stream().anyMatch(name -> name.contains("three-transfer cycles")), names::toString);
        assertTrue(names.stream().anyMatch(name -> name.contains("Union-Find")), names::toString);
        assertTrue(names.stream().anyMatch(name -> name.contains("bounded CEP")), names::toString);
        assertTrue(names.stream().anyMatch(name -> name.contains("neighborhood sketches")), names::toString);
        assertTrue(names.stream().anyMatch(name -> name.contains("Kafka canonical transactions")), names::toString);
    }
}
