package io.flashflow.payment;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.flashflow.events.*;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.*;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Instant;
import java.util.*;

@Testcontainers
@org.springframework.test.annotation.DirtiesContext
@SpringBootTest(properties = {
    "spring.kafka.listener.auto-startup=false",
    "JWT_SECRET=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
    "outbox.delay-ms=600000",
    "payment.mode=SUCCESS"
})
class PaymentSuccessIT {

    @Container
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka-native:3.9.1");

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", postgres::getJdbcUrl);
        r.add("spring.datasource.username", postgres::getUsername);
        r.add("spring.datasource.password", postgres::getPassword);
        r.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired PaymentSimulator simulator;
    @Autowired EventDelivery delivery;
    @Autowired JdbcTemplate db;
    @Autowired ObjectMapper json;
    @Autowired TransactionTemplate transactions;

    @Test
    void paymentSucceededModeCompletesPaymentFlow() throws Exception {
        UUID orderId = UUID.randomUUID();
        long amount = 1000L;

        // Simulate InitiatePayment command
        SaleEvent initiate = SaleEvent.reserve(orderId, UUID.randomUUID(), 1);
        initiate = new SaleEvent(
                1, initiate.eventId(), initiate.causationId(), orderId, initiate.saleId(),
                1, amount, "InitiatePayment", Instant.now(), orderId.toString());

        String payload = json.writeValueAsString(initiate);
        simulator.receive(payload);

        // Verify payment record created with PaymentSucceeded outcome
        var payments = db.queryForList(
                "select * from payments where order_id=?", orderId);
        assertEquals(1, payments.size());
        assertEquals("PaymentSucceeded", payments.getFirst().get("outcome"));
        assertEquals(amount, payments.getFirst().get("amount_minor"));

        // Verify PaymentSucceeded event enqueued
        var outbox = db.queryForList("select * from outbox where order_id=? and topic='payment.events.v1'", orderId);
        assertEquals(1, outbox.size());
        assertEquals("payment.events.v1", outbox.getFirst().get("topic"));
        String eventPayload = (String) outbox.getFirst().get("payload");
        SagaEvent event = json.readValue(eventPayload, SagaEvent.class);
        assertEquals("PaymentSucceeded", event.type());
    }

    @Test
    void duplicateInitiatePaymentIsIdempotent() throws Exception {
        UUID orderId = UUID.randomUUID();
        long amount = 1000L;

        SaleEvent initiate = SaleEvent.reserve(orderId, UUID.randomUUID(), 1);
        initiate = new SaleEvent(
                1, initiate.eventId(), initiate.causationId(), orderId, initiate.saleId(),
                1, amount, "InitiatePayment", Instant.now(), orderId.toString());

        String payload = json.writeValueAsString(initiate);
        simulator.receive(payload);
        simulator.receive(payload); // Duplicate

        var payments = db.queryForList("select * from payments where order_id=?", orderId);
        assertEquals(1, payments.size(), "Duplicate should not create second payment record");

        var outbox = db.queryForList("select * from outbox where order_id=? and topic='payment.events.v1'", orderId);
        assertEquals(1, outbox.size(), "Duplicate should not create second event");
    }

    // Minimal event type for JSON deserialization in test
    record SagaEvent(
            int schemaVersion,
            UUID eventId,
            UUID causationId,
            UUID orderId,
            UUID saleId,
            int quantity,
            long amountMinor,
            String type,
            Instant occurredAt,
            String correlationId) {}
}