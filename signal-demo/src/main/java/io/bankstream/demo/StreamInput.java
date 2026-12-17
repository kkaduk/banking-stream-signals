package io.bankstream.demo;

import io.bankstream.contracts.Json;
import io.bankstream.contracts.TransactionEvent;
import java.io.BufferedInputStream;
import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Arrays;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.SplittableRandom;

/** Validates uploaded inputs and constructs event-time workloads without retaining a full stream. */
final class StreamInput {
    static final int MAX_GENERATED_RECORDS = 1_000_000;
    static final int MAX_UPLOADED_RECORDS = 250_000;
    static final int MAX_ACCOUNTS = 100_000;
    static final int MAX_TARGET_RATE = 100_000;
    static final long MAX_UPLOAD_BYTES = 64L * 1024 * 1024;
    static final int MAX_RECORD_BYTES = 64 * 1024;
    private static final long FIRST_OFFSET_MS = 1_000;
    private static final long LAST_OFFSET_MS = Scenario.PANE_MS - 1_000;

    private StreamInput() {}

    enum Distribution {
        UNIFORM, ZIPF, HOTSPOT, BURST
    }

    enum PartitionStrategy {
        KEYED, EVEN, SKEWED, PINNED
    }

    record Generator(int count, int accounts, long seed, Distribution distribution, int ratePerSecond,
                     PartitionStrategy partitionStrategy, Integer partition) {
        Generator {
            enforceRange("Transaction count", count, 1, MAX_GENERATED_RECORDS);
            enforceRange("Account count", accounts, 2, MAX_ACCOUNTS);
            enforceRange("Transactions per second", ratePerSecond, 0, MAX_TARGET_RATE);
            if (distribution == null || partitionStrategy == null) {
                throw new IllegalArgumentException("Select a distribution and a partition strategy");
            }
            if (partitionStrategy == PartitionStrategy.PINNED && (partition == null || partition < 0)) {
                throw new IllegalArgumentException("Enter a non-negative Kafka partition");
            }
        }
    }

    record Upload(Path path, boolean jsonLines, int count, long minEventTime, long maxEventTime)
            implements AutoCloseable {
        Cursor open() throws IOException {
            return new Cursor(Files.newBufferedReader(path, StandardCharsets.UTF_8));
        }

        @Override
        public void close() throws IOException {
            Files.deleteIfExists(path);
        }
    }

    static final class Cursor implements AutoCloseable {
        private final BufferedReader reader;

        private Cursor(BufferedReader reader) {
            this.reader = reader;
        }

        TransactionEvent next() throws IOException {
            String line = reader.readLine();
            return line == null ? null : Json.read(line, TransactionEvent.class);
        }

        @Override
        public void close() throws IOException {
            reader.close();
        }
    }

    /** Validates the full upload before publication and writes one normalized event per line. */
    static Upload spool(InputStream input, boolean jsonLines) throws IOException {
        Path path = Files.createTempFile("bankstream-upload-", ".jsonl");
        try {
            Upload upload;
            try (BufferedWriter writer = Files.newBufferedWriter(path, StandardCharsets.UTF_8)) {
                upload = jsonLines ? spoolLines(input, path, writer) : spoolOne(input, path, writer);
            }
            return upload;
        } catch (IOException | RuntimeException failure) {
            try {
                Files.deleteIfExists(path);
            } catch (IOException cleanup) {
                failure.addSuppressed(cleanup);
            }
            throw failure;
        }
    }

    private static Upload spoolOne(InputStream input, Path path, BufferedWriter writer) throws IOException {
        byte[] bytes = input.readNBytes(MAX_RECORD_BYTES + 1);
        if (bytes.length > MAX_RECORD_BYTES) {
            throw new IllegalArgumentException("The transaction exceeds 64 KiB");
        }
        TransactionEvent transaction = decode(bytes, 1, false);
        write(transaction, writer);
        return new Upload(path, false, 1, transaction.eventTime(), transaction.eventTime());
    }

    private static Upload spoolLines(InputStream input, Path path, BufferedWriter writer) throws IOException {
        BufferedInputStream buffer = new BufferedInputStream(input);
        ByteArrayOutputStream line = new ByteArrayOutputStream();
        int records = 0;
        long bytes = 0;
        long earliest = Long.MAX_VALUE;
        long latest = Long.MIN_VALUE;
        for (int value = buffer.read(); value >= 0; value = buffer.read()) {
            if (++bytes > MAX_UPLOAD_BYTES) {
                throw new IllegalArgumentException("The JSON Lines file exceeds 64 MiB");
            }
            if (value != '\n') {
                if (line.size() == MAX_RECORD_BYTES) {
                    throw new IllegalArgumentException("Line " + (records + 1) + " exceeds 64 KiB");
                }
                line.write(value);
                continue;
            }
            TransactionEvent transaction = spoolLine(line, ++records, writer);
            earliest = Math.min(earliest, transaction.eventTime());
            latest = Math.max(latest, transaction.eventTime());
            line.reset();
        }
        if (line.size() > 0) {
            TransactionEvent transaction = spoolLine(line, ++records, writer);
            earliest = Math.min(earliest, transaction.eventTime());
            latest = Math.max(latest, transaction.eventTime());
        }
        if (records == 0) {
            throw new IllegalArgumentException("The JSON Lines file is empty");
        }
        return new Upload(path, true, records, earliest, latest);
    }

    private static TransactionEvent spoolLine(ByteArrayOutputStream line, int index, BufferedWriter writer)
            throws IOException {
        if (index > MAX_UPLOADED_RECORDS) {
            throw new IllegalArgumentException("The JSON Lines file exceeds 250,000 transactions");
        }
        TransactionEvent transaction = decode(line.toByteArray(), index, true);
        write(transaction, writer);
        return transaction;
    }

    private static TransactionEvent decode(byte[] bytes, int index, boolean jsonLines) {
        String context = jsonLines ? "Line " + index : "Transaction";
        String json;
        try {
            json = StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException failure) {
            throw new IllegalArgumentException(context + " is not valid UTF-8");
        }
        if (index == 1 && json.startsWith("\uFEFF")) {
            json = json.substring(1);
        }
        try {
            return Json.read(json, TransactionEvent.class);
        } catch (IllegalArgumentException failure) {
            // JSON may contain real transaction data. Only echo the safe location.
            throw new IllegalArgumentException(context + " is not a valid transaction object");
        }
    }

    private static void write(TransactionEvent transaction, BufferedWriter writer) throws IOException {
        writer.write(Json.write(transaction));
        writer.newLine();
    }

    static Iterator<TransactionEvent> generate(String runId, Instant paneStart, Generator options) {
        return new GeneratedTransactions(runId, paneStart.toEpochMilli(), options);
    }

    private static final class GeneratedTransactions implements Iterator<TransactionEvent> {
        private final String prefix;
        private final long start;
        private final Generator options;
        private final double[] zipf;
        private final SplittableRandom random;
        private int index;

        private GeneratedTransactions(String runId, long start, Generator options) {
            if (runId == null || !runId.matches("[A-Za-z0-9][A-Za-z0-9-]{0,40}")) {
                throw new IllegalArgumentException("Use a run ID of up to 41 letters, digits or hyphens");
            }
            if (start < 0 || start % Scenario.PANE_MS != 0) {
                throw new IllegalArgumentException("Generation needs an aligned five-minute event-time pane");
            }
            this.prefix = runId + "~";
            this.start = start;
            this.options = Objects.requireNonNull(options);
            this.zipf = options.distribution() == Distribution.ZIPF ? cumulativeZipf(options.accounts()) : null;
            this.random = new SplittableRandom(options.seed());
        }

        @Override
        public boolean hasNext() {
            return index < options.count();
        }

        @Override
        public TransactionEvent next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            int current = index++;
            int accounts = options.accounts();
            int receiver = receiver(accounts);
            int sender = random.nextInt(accounts - 1);
            if (sender >= receiver) {
                sender++;
            }
            long amount = random.nextLong(100, 25_001);
            return new TransactionEvent(prefix + "tx-" + current, 1, start + eventOffset(current),
                    prefix + "account-" + sender, prefix + "account-" + receiver, amount, "PLN", "POSTED",
                    prefix + "device-" + sender / 4, null, null, null);
        }

        private int receiver(int accounts) {
            return switch (options.distribution()) {
                case UNIFORM, BURST -> random.nextInt(accounts);
                case HOTSPOT -> random.nextDouble() < 0.85
                        ? random.nextInt(Math.max(1, accounts / 100)) : random.nextInt(accounts);
                case ZIPF -> {
                    int match = Arrays.binarySearch(zipf, random.nextDouble(zipf[zipf.length - 1]));
                    yield match < 0 ? -match - 1 : match;
                }
            };
        }

        private long eventOffset(int current) {
            int count = options.count();
            if (options.distribution() != Distribution.BURST) {
                return FIRST_OFFSET_MS + (LAST_OFFSET_MS - FIRST_OFFSET_MS) * current / count;
            }
            int burst = Math.max(1, count * 4 / 5);
            if (current < burst) {
                return FIRST_OFFSET_MS + 8_000L * current / burst;
            }
            return 30_000 + (LAST_OFFSET_MS - 30_000) * (current - burst) / (count - burst);
        }

        private static double[] cumulativeZipf(int size) {
            double[] cumulative = new double[size];
            double total = 0;
            for (int rank = 1; rank <= size; rank++) {
                total += 1.0 / Math.pow(rank, 1.07);
                cumulative[rank - 1] = total;
            }
            return cumulative;
        }
    }

    private static void enforceRange(String field, int value, int minimum, int maximum) {
        if (value < minimum || value > maximum) {
            throw new IllegalArgumentException(field + " must be between " + minimum + " and " + maximum);
        }
    }
}
