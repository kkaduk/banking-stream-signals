package io.bankstream.flink.detector;

import io.bankstream.flink.StableIds;

final class DistinctSketch {
    private static final int PRECISION = 7;
    static final int REGISTER_COUNT = 1 << PRECISION;
    private static final double ALPHA = 0.7213 / (1 + 1.079 / REGISTER_COUNT);

    private DistinctSketch() {}

    static void offer(byte[] registers, String value) {
        long hash = Long.parseUnsignedLong(StableIds.of(value), 0, 16, 16);
        int index = (int) hash & (REGISTER_COUNT - 1);
        int rank = Long.numberOfLeadingZeros(hash >>> PRECISION) - PRECISION + 1;
        registers[index] = (byte) Math.max(registers[index], rank);
    }

    static double estimate(byte[] registers) {
        int zero = 0;
        double harmonicSum = 0;
        for (byte register : registers) {
            if (register == 0) {
                zero++;
            }
            harmonicSum += Math.scalb(1.0, -register);
        }
        double raw = ALPHA * REGISTER_COUNT * REGISTER_COUNT / harmonicSum;
        if (zero > 0 && raw <= 2.5 * REGISTER_COUNT) {
            return REGISTER_COUNT * Math.log((double) REGISTER_COUNT / zero);
        }
        return raw;
    }
}
