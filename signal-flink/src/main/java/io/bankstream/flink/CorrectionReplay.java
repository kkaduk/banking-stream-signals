package io.bankstream.flink;

import io.bankstream.contracts.Json;
import io.bankstream.contracts.Signal;
import io.bankstream.contracts.Topics;
import io.bankstream.contracts.TransactionEvent;
import io.bankstream.flink.model.KafkaEvent;
import io.bankstream.flink.model.ResolvedTransaction;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/** Local, bounded restatement of final business facts. Has no Kafka or database writer. */
public final class CorrectionReplay {
    private CorrectionReplay() {}

    public record Scope(String subject, String algorithm, String scope, long from, long until,
                        int transactionRows, int baselineRows) {
        public Scope {
            if (subject == null || subject.isBlank() || algorithm == null || algorithm.isBlank()
                    || algorithm.startsWith("GRAPH_") || from < 0 || until <= from
                    || transactionRows < 1 || baselineRows < 0) {
                throw new IllegalArgumentException("Invalid replay manifest");
            }
        }

        boolean includes(Signal s) {
            return algorithm.equals(s.algorithm()) && subject.equals(s.subjectId())
                    && Objects.equals(scope, s.scope()) && !s.signalId().startsWith("GRAPH:")
                    && from <= s.eventTime() && s.eventTime() < until;
        }
    }

    public static void main(String[] args) throws Exception {
        if (args.length < 4) {
            throw new IllegalArgumentException("Expected manifest, transactions, baseline and new output paths");
        }
        Scope scope = Json.read(Files.readString(Path.of(args[0])), Scope.class);
        FlinkOptions options = FlinkOptions.parse(java.util.Arrays.copyOfRange(args, 4, args.length));
        if (!options.enabledDetectors().isEmpty() || !"combined".equals(options.mode())) {
            throw new IllegalArgumentException("Replay requires the complete detector registry");
        }
        var changes = run(scope, read(args[1], TransactionEvent.class), read(args[2], Signal.class), options);
        Files.write(Path.of(args[3]), changes.stream().map(Json::write).toList(), StandardOpenOption.CREATE_NEW);
    }

    private static <T> List<T> read(String file, Class<T> type) throws Exception {
        try (var lines = Files.lines(Path.of(file))) {
            return lines.map(line -> Json.read(line, type)).toList();
        }
    }

    static List<Signal> run(Scope scope, List<TransactionEvent> history, List<Signal> baseline,
                            FlinkOptions options) throws Exception {
        if (scope.transactionRows() != history.size() || scope.baselineRows() != baseline.size()) {
            throw new IllegalArgumentException("Incomplete replay inputs");
        }
        Map<String, TransactionEvent> latest = new HashMap<>();
        Map<String, Map<Long, TransactionEvent>> revisions = new HashMap<>();
        for (TransactionEvent tx : history) {
            var prior = revisions.computeIfAbsent(tx.transactionId(), ignored -> new HashMap<>())
                    .putIfAbsent(tx.revision(), tx);
            if (prior != null && !prior.equals(tx)) {
                throw new IllegalArgumentException("Conflicting source revision");
            }
            latest.merge(tx.transactionId(), tx, (a, b) -> a.revision() > b.revision() ? a : b);
        }
        List<ResolvedTransaction> events = latest.values().stream()
                .sorted(Comparator.comparingLong(TransactionEvent::eventTime).thenComparing(TransactionEvent::transactionId))
                .map(tx -> {
                    var value = new ResolvedTransaction(tx);
                    value.firstPosted = value.posted();
                    return value;
                }).toList();
        var env = StreamExecutionEnvironment.createLocalEnvironment(1);
        var input = env.fromCollection(events).assignTimestampsAndWatermarks(WatermarkStrategy
                .<ResolvedTransaction>forMonotonousTimestamps().withTimestampAssigner((tx, ignored) -> tx.eventTime));
        DataStream<KafkaEvent> output = null;
        for (SignalDetector detector : SignalPipeline.detectors(options.enabledDetectors())) {
            var branch = detector.attach(input, options);
            output = output == null ? branch : output.union(branch);
        }
        Map<String, Signal> desired = new TreeMap<>();
        try (var rows = Objects.requireNonNull(output).executeAndCollect()) {
            while (rows.hasNext()) {
                KafkaEvent row = rows.next();
                if (!Topics.SIGNALS.equals(row.topic)) {
                    throw new IllegalStateException("Incomplete detector coverage. Review limits and replay again");
                }
                Signal s = Json.read(row.value, Signal.class);
                if (scope.includes(s) && desired.putIfAbsent(s.signalId(), s) != null) {
                    throw new IllegalStateException("Duplicate replay identity");
                }
            }
        }
        return compare(scope, baseline, desired);
    }

    static List<Signal> compare(Scope scope, List<Signal> baseline, Map<String, Signal> desired) {
        Map<String, Signal> prior = new TreeMap<>();
        for (Signal s : baseline) {
            if (!scope.includes(s) || prior.putIfAbsent(s.signalId(), s) != null) {
                throw new IllegalArgumentException("Expected one current revision per occurrence in scope");
            }
        }
        List<Signal> changes = new ArrayList<>();
        for (Signal s : desired.values()) {
            Signal old = prior.remove(s.signalId());
            if (old == null) {
                changes.add(s);
            } else if (!old.equals(version(s, old.revision(), true))) {
                changes.add(version(s, Math.incrementExact(old.revision()), true));
            }
        }
        for (Signal old : prior.values()) {
            if (old.active()) {
                changes.add(version(old, Math.incrementExact(old.revision()), false));
            }
        }
        return changes;
    }

    private static Signal version(Signal s, long revision, boolean active) {
        return new Signal(s.signalId(), s.algorithm(), s.subjectId(), s.transactionId(), s.eventTime(), revision,
                active, active ? s.features() : Map.of(), s.evidence(), s.truncated(), s.scope());
    }
}
