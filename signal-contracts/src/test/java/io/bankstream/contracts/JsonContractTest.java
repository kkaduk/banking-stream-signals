package io.bankstream.contracts;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class JsonContractTest {
    @Test
    void roundTripsAnObservedTransactionAndAnEntitySignal() {
        TransactionEvent event = new TransactionEvent(
                "tx1", 1, 1000, "account-a", "account-b", 1900, "PLN",
                "POSTED", "device-a", null, null, null);
        Signal signal = new Signal("fan-in:s1", "FAN_IN", "ACCOUNT:account-b", null,
                1000, 0, true, Map.of("unique_senders", 3.0), List.of("tx1"), false);

        assertEquals(event, Json.read(Json.write(event), TransactionEvent.class));
        assertEquals(signal, Json.read(Json.write(signal), Signal.class));
    }

    @Test
    void rejectedMessagesDoNotEchoTransactionData() {
        String invalid = """
                {"transactionId":"sensitive-customer-token","transactionId":"other-token"}
                """;
        IllegalArgumentException error =
                assertThrows(IllegalArgumentException.class, () -> Json.read(invalid, TransactionEvent.class));
        assertFalse(error.toString().contains("sensitive-customer-token"));
    }

    @Test
    void rejectsNonFiniteFeatures() {
        assertThrows(IllegalArgumentException.class, () -> new Signal(
                "sig1", "EXAMPLE", "ACCOUNT:account-b", "tx1", 1000, 0, true,
                Map.of("score", Double.NaN), List.of("tx1"), false));
    }
}
