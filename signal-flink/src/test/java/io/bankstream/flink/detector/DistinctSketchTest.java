package io.bankstream.flink.detector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class DistinctSketchTest {
    @Test
    void approximatesDistinctLargeAndSmallNeighborhoods() {
        byte[] registers = new byte[DistinctSketch.REGISTER_COUNT];
        assertEquals(0, DistinctSketch.estimate(registers));
        for (int id = 0; id < 10; id++) {
            DistinctSketch.offer(registers, "neighbor-" + id);
        }
        assertEquals(10, DistinctSketch.estimate(registers), 2);
        for (int id = 0; id < 10_000; id++) {
            DistinctSketch.offer(registers, "neighbor-" + id);
            DistinctSketch.offer(registers, "neighbor-" + id);
        }
        double estimate = DistinctSketch.estimate(registers);
        assertTrue(estimate > 8_000 && estimate < 12_000, () -> "Unexpected HLL estimate " + estimate);
    }
}
