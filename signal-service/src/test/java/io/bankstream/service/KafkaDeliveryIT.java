package io.bankstream.service;

import static org.junit.jupiter.api.Assertions.*;

import com.zaxxer.hikari.HikariDataSource;
import io.bankstream.contracts.GraphEdge;
import io.bankstream.contracts.Json;
import io.bankstream.contracts.Signal;
import io.bankstream.contracts.Topics;
import io.bankstream.oracle.OracleSignalStore;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;

/** Run only against an isolated broker and schema. Creates one-partition test topics. */
class KafkaDeliveryIT {
    @Test
    void commitsProjectsEnrichesAndVerifiesBothTopics() throws Exception {
        String brokers = System.getenv("IT_KAFKA");
        assertNotNull(brokers);
        var settings = new KafkaSettings(brokers, "test-receipts", 1, 100, "projection.rejected.v1", Map.of());
        var graph = new GraphSettings(true, List.of("FAN_IN"), Duration.ZERO, Duration.ofDays(1),
                8, 100, 2, 128, 32, 10, true, Duration.ofSeconds(30));
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", brokers))) {
            var existing = admin.listTopics().names().get(15, TimeUnit.SECONDS);
            var topics = List.of(Topics.RAW, Topics.EDGES, Topics.SIGNALS, Topics.GRAPH_SIGNALS, Topics.TRANSACTIONS,
                    Topics.REPAIRS, Topics.DECISIONS, settings.rejectedTopic());
            admin.createTopics(topics.stream().filter(t -> !existing.contains(t))
                    .map(t -> new NewTopic(t, 1, (short) 1)).toList()).all().get(15, TimeUnit.SECONDS);
        }
        var meters = new SimpleMeterRegistry();
        try (var db = new HikariDataSource();
             var producer = new KafkaProducer<String, String>(settings.producerProperties())) {
            db.setJdbcUrl(System.getenv("IT_ORACLE_URL"));
            db.setUsername(System.getenv("IT_ORACLE_USER"));
            db.setPassword(System.getenv("IT_ORACLE_PASSWORD"));
            var store = new OracleSignalStore(db);
            checkAccess(store, db);
            var projection = new KafkaProjection(settings, producer, store, meters);
            var worker = new GraphWorker(graph, settings, store, producer, meters);
            var auditor = new SignalAuditor(settings, store, meters, 0, 1, 8);
            String key = UUID.randomUUID().toString();
            long time = System.currentTimeMillis();
            String subject = "ACCOUNT:" + key;
            var edge = new GraphEdge(key, key, 1, time, subject, "ACCOUNT:other-" + key, "TRANSFER", true);
            var seed = new Signal(key, "FAN_IN", subject, null, time, 1, true,
                    Map.of("count", 3.0), List.of("a", "b", "c"), false, "INCOMING:PLN");
            try {
                long offset = producer.send(new ProducerRecord<>(Topics.RAW, key, "invalid")).get().offset();
                String position = Topics.RAW + ":0:" + offset;
                var decision = new io.bankstream.contracts.InputDecision(position, time, "INVALID",
                        "INVALID_JSON_OR_FIELDS", null, false);
                producer.send(new ProducerRecord<>(Topics.DECISIONS, position, Json.write(decision))).get();
                producer.send(new ProducerRecord<>(Topics.EDGES, key, Json.write(edge))).get();
                producer.send(new ProducerRecord<>(Topics.SIGNALS, key, Json.write(seed))).get();
                producer.send(new ProducerRecord<>(Topics.SIGNALS, key, Json.write(seed))).get();
                projection.start();
                await(() -> store.findSignal(key).isPresent());
                await(() -> {
                    worker.runOnce();
                    return store.findFeatures(subject, 50).size() == 6;
                });
                await(() -> {
                    auditor.runOnce();
                    return meters.get("bank.signals.audit.offsets.remaining").gauge().value() == 0
                            && meters.find("bank.signals.audit.verified").tag("topic", Topics.GRAPH_SIGNALS).counter() != null;
                });
                assertTrue(meters.get("bank.signals.audit.verified").tag("topic", Topics.RAW).counter().count() >= 1);
                assertTrue(meters.find("bank.signals.audit.verified").tag("topic", Topics.SIGNALS).counter().count() >= 2);
            } finally {
                projection.stop();
                worker.close();
                auditor.close();
            }
        }
    }

    private static void checkAccess(OracleSignalStore store, HikariDataSource db) throws Exception {
        var controller = new SignalQueryController(store);
        var mvc = org.springframework.test.web.servlet.setup.MockMvcBuilders.standaloneSetup(controller)
                .addInterceptors(new InvestigationAccess(store, true)).build();
        var trust = javax.net.ssl.TrustManagerFactory.getInstance(javax.net.ssl.TrustManagerFactory.getDefaultAlgorithm());
        trust.init((java.security.KeyStore) null);
        var chain = ((javax.net.ssl.X509TrustManager) trust.getTrustManagers()[0]).getAcceptedIssuers();
        var fingerprint = java.util.HexFormat.of().formatHex(java.security.MessageDigest.getInstance("SHA-256")
                .digest(chain[0].getEncoded()));
        String id = UUID.randomUUID().toString();
        try (var connection = db.getConnection();
             var customer = connection.prepareStatement("INSERT INTO bs_customer(customer_id) VALUES(?)");
             var grant = connection.prepareStatement("""
                     INSERT INTO bs_access_grant(client_sha256,purpose,operation,resource_id,valid_to)
                     VALUES(?,'REVIEW','profile',?,SYSTIMESTAMP+INTERVAL '1' MINUTE)
                     """)) {
            customer.setString(1, id);
            customer.executeUpdate();
            grant.setString(1, fingerprint);
            grant.setString(2, id);
            grant.executeUpdate();
        }
        String path = "/api/v1/customers/" + id + "/profile";
        for (String purpose : List.of("REVIEW", "OTHER")) {
            var request = org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get(path)
                    .secure(true).requestAttr("jakarta.servlet.request.X509Certificate", chain)
                    .header("X-Investigation-Purpose", purpose);
            var response = mvc.perform(request).andReturn().getResponse();
            assertEquals("REVIEW".equals(purpose) ? 200 : 403, response.getStatus());
            assertEquals("no-store", response.getHeader("Cache-Control"));
        }
        assertEquals(403, mvc.perform(org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get(path)
                .header("X-Investigation-Purpose", "REVIEW")).andReturn().getResponse().getStatus());
        try (var connection = db.getConnection(); var audit = connection.prepareStatement(
                "SELECT COUNT(*), SUM(allowed) FROM bs_access_audit WHERE resource_id=?")) {
            audit.setString(1, id);
            try (var rows = audit.executeQuery()) {
                assertTrue(rows.next());
                assertEquals(3, rows.getInt(1));
                assertEquals(1, rows.getInt(2));
            }
        }
    }

    private static void await(Check check) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(45).toNanos();
        while (System.nanoTime() < deadline) {
            if (check.ready()) {
                return;
            }
            Thread.sleep(250);
        }
        fail("Timed out waiting for live integration result");
    }

    private interface Check { boolean ready() throws Exception; }
}
