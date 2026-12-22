package io.bankstream.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;

import io.micrometer.core.instrument.MeterRegistry;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.context.WebApplicationContext;

@SpringBootTest(properties = {"signals.api.protected=false", "signals.kafka.enabled=false", "signals.graph.enabled=false"})
class SignalServiceTest {
    @Autowired private WebApplicationContext context;
    @Autowired private MeterRegistry meters;

    @Test
    void reportsWrappedSqlCodesWithoutIncludingPayloads() {
        var error = new IllegalStateException("private data", new java.sql.SQLException("private data", "99999", 1461));
        assertEquals("SQLException code=1461", KafkaProjection.failureSummary(new java.sql.SQLException(error)));
    }

    @Test
    void invalidQueriesAreRejectedBeforeOpeningAJdbcConnection() throws Exception {
        MockMvc mvc = MockMvcBuilders.webAppContextSetup(context).build();
        assertEquals(400, mvc.perform(get("/api/v1/entities/ACCOUNT:one/features")
                .param("limit", "201")).andReturn().getResponse().getStatus());
        assertEquals(400, mvc.perform(get("/api/v1/entities/ACCOUNT:one/neighborhood")
                .param("from", "2").param("asOf", "1")).andReturn().getResponse().getStatus());
    }

    @Test
    void actuatorExposesLivenessAndConfiguredTimerBuckets() throws Exception {
        MockMvc mvc = MockMvcBuilders.webAppContextSetup(context).build();
        meters.timer("bank.signals.projection.seconds", "topic", "test").record(Duration.ofMillis(70));

        assertEquals(200, mvc.perform(get("/actuator/health/liveness"))
                .andReturn().getResponse().getStatus());
        var scrape = mvc.perform(get("/actuator/prometheus")).andReturn().getResponse();
        assertEquals(200, scrape.getStatus());
        assertTrue(scrape.getContentAsString().contains("bank_signals_projection_seconds_bucket"));
    }
}
