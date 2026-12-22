package io.bankstream.demo;

import io.bankstream.contracts.Topics;
import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.Map;

/** Track exact producer acknowledgements, including gaps left by other writers on the broker. */
final class RawPositions {
    private static final String PREFIX = Topics.RAW + ":";
    private final Map<Integer, Offsets> partitions = new HashMap<>();

    void acknowledge(int partition, long offset) {
        partitions.computeIfAbsent(partition, ignored -> new Offsets()).append(offset);
    }

    boolean owns(String position) {
        return matches(position, false);
    }

    boolean firstDecision(String position) {
        return matches(position, true);
    }

    private boolean matches(String position, boolean markDecision) {
        if (position == null || !position.startsWith(PREFIX)) {
            return false;
        }
        int separator = position.indexOf(':', PREFIX.length());
        if (separator < 0) {
            return false;
        }
        try {
            int partition = Integer.parseInt(position, PREFIX.length(), separator, 10);
            long offset = Long.parseLong(position, separator + 1, position.length(), 10);
            Offsets offsets = partitions.get(partition);
            return offsets != null && offsets.matches(offset, markDecision);
        } catch (NumberFormatException invalid) {
            return false;
        }
    }

    private static final class Offsets {
        private long[] values = new long[64];
        private final BitSet decided = new BitSet();
        private int size;

        // The runner drains sends in producer order, with idempotence enabled.
        void append(long offset) {
            if (size == values.length) {
                values = Arrays.copyOf(values, size * 2);
            }
            values[size++] = offset;
        }

        boolean matches(long offset, boolean markDecision) {
            int index = Arrays.binarySearch(values, 0, size, offset);
            if (index < 0 || (markDecision && decided.get(index))) {
                return false;
            }
            if (markDecision) {
                decided.set(index);
            }
            return true;
        }
    }
}
