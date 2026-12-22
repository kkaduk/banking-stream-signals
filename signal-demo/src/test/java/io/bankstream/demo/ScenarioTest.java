package io.bankstream.demo;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.bankstream.contracts.TransactionEvent;
import java.time.Instant;
import java.util.List;
import org.junit.jupiter.api.Test;

class ScenarioTest {
    @Test
    void createsOrderedEventsAndAdvancesTheWatermarkBeyondThePane() {
        Instant start = Instant.parse("2026-04-04T10:00:00Z");
        Scenario scenario = Scenario.inPane("demo-a", start);
        List<TransactionEvent> events = scenario.transactions();
        assertEquals(25, events.size());
        assertEquals(Scenario.graphPayments("demo-a", start.toEpochMilli()), events.subList(2, 16));
        List<Long> timestamps = events.stream().map(TransactionEvent::eventTime).toList();
        assertEquals(timestamps.stream().sorted().toList(), timestamps);
        assertEquals(start.plusSeconds(300).toEpochMilli(), scenario.paneEnd());
        assertTrue(timestamps.subList(0, timestamps.size() - 1).stream().allMatch(at -> at < scenario.paneEnd()));
        TransactionEvent clock = events.get(events.size() - 1);
        assertEquals("AUTHORIZED", clock.status());
        assertEquals(scenario.paneEnd() + 3000, clock.eventTime());
        assertEquals(clock.eventTime(), scenario.asOf());
        assertEquals(scenario, Scenario.create("demo-a", start.plusSeconds(303)));
    }

    @Test
    void includesAnExactDuplicateAndHigherRevisionReversal() {
        Scenario scenario = Scenario.create("demo-a", Instant.parse("2026-04-04T10:00:00Z"));
        List<TransactionEvent> revisions = scenario.transactions().stream()
                .filter(event -> event.transactionId().equals("demo-a~reversal"))
                .toList();
        assertEquals(3, revisions.size());
        assertEquals(revisions.get(0), revisions.get(1));
        assertEquals(1, revisions.get(0).revision());
        assertEquals("POSTED", revisions.get(0).status());
        assertEquals(2, revisions.get(2).revision());
        assertEquals("REVERSED", revisions.get(2).status());
    }

    @Test
    void isolatesRunsAndValidatesInput() {
        Instant start = Instant.parse("2026-04-04T10:00:00Z");
        Scenario first = Scenario.inPane("demo-a", start);
        Scenario second = Scenario.inPane("demo-a-b", start);
        assertTrue(first.subjects().values().stream().allMatch(first::matches));
        assertFalse(second.subjects().values().stream().anyMatch(first::matches));
        assertFalse(first.matches(null));
        assertThrows(IllegalArgumentException.class, () -> Scenario.inPane("demo-a", start.plusSeconds(1)));
        assertThrows(IllegalArgumentException.class, () -> Scenario.inPane("bad~id", start));
    }
}
