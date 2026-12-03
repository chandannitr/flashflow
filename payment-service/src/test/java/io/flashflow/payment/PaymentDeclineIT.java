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
    "payment.mode=DECLINE"
})
class PaymentDeclineIT {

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
    void paymentDeclinedModeRecordsFailure() throws Exception {
        UUID orderId = UUID.randomUUID();
        long amount = 1000L;

        SaleEvent initiate = SaleEvent.reserve(orderId, UUID.randomUUID(), 1);
        initiate = new SaleEvent(
                1, initiate.eventId(), initiate.causationId(), orderId, initiate.saleId(),
                1, amount, "InitiatePayment", Instant.now(), orderId.toString());

        String payload = json.writeValueAsString(initiate);
        simulator.receive(payload);

        var payments = db.queryForList("select * from payments where order_id=?", orderId);
        assertEquals(1, payments.size());
        assertEquals("PaymentFailed", payments.getFirst().get("outcome"));

        var outbox = db.queryForList("select * from outbox where order_id=? and topic='payment.events.v1'", orderId);
        assertEquals(1, outbox.size());
        String eventPayload = (String) outbox.getFirst().get("payload");
        SagaEvent event = json.readValue(eventPayload, SagaEvent.class);
        assertEquals("PaymentFailed", event.type());
    }

    @Test
    void refundPaymentOnFailedPaymentDoesNothing() throws Exception {
        UUID orderId = UUID.randomUUID();
        long amount = 1000L;

        // Create failed payment
        db.update(
                "insert into payments(order_id, amount_minor, outcome, visible_at, refunded) values (?, ?, 'PaymentFailed', now(), false)",
                orderId, amount);

        SaleEvent refund = new SaleEvent(
                1, UUID.randomUUID(), UUID.randomUUID(), orderId, UUID.randomUUID(),
                1, amount, "RefundPayment", Instant.now(), orderId.toString());

        String payload = json.writeValueAsString(refund);
        simulator.receive(payload);

        var payments = db.queryForList("select * from payments where order_id=?", orderId);
        assertEquals(1, payments.size());
        assertEquals(false, payments.getFirst().get("refunded"));

        var outbox = db.queryForList("select * from outbox where order_id=? and topic='payment.events.v1'", orderId);
        assertEquals(0, outbox.size(), "No refund event for failed payment");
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