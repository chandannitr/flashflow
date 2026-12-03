package io.flashflow.order;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.flashflow.events.EventDelivery;
import io.flashflow.events.SaleEvent;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.test.context.*;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;
import org.testcontainers.kafka.KafkaContainer;

import java.time.*;
import java.util.*;
import java.util.concurrent.*;

@Testcontainers
@org.springframework.test.annotation.DirtiesContext
@SpringBootTest(properties = {
    "spring.kafka.listener.auto-startup=false",
    "JWT_SECRET=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
    "outbox.delay-ms=600000",
    "flashguard.enabled=false"
})
class OrderIT {

    @Container
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka-native:3.9.1");

    @Container
    static final GenericContainer<?> redis = new GenericContainer<>("redis:7-alpine").withExposedPorts(6379);

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", postgres::getJdbcUrl);
        r.add("spring.datasource.username", postgres::getUsername);
        r.add("spring.datasource.password", postgres::getPassword);
        r.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        r.add("spring.data.redis.host", redis::getHost);
        r.add("spring.data.redis.port", () -> redis.getMappedPort(6379));
    }

    @Autowired Orders orders;
    @Autowired OrderSaga saga;
    @Autowired EventDelivery delivery;
    @Autowired JdbcTemplate db;
    @Autowired ObjectMapper json;
    @Autowired TransactionTemplate transactions;
    @Autowired StringRedisTemplate redisTemplate;

    @BeforeEach
    void setupSchema() {
        // Create sales table (from inventory-service V2__inventory.sql)
        db.update("""
            CREATE TABLE IF NOT EXISTS sales (
                id uuid PRIMARY KEY,
                product text NOT NULL,
                opens_at timestamptz NOT NULL,
                closes_at timestamptz NOT NULL CHECK (closes_at > opens_at),
                price_minor bigint NOT NULL CHECK (price_minor > 0),
                total int NOT NULL CHECK (total > 0),
                available int NOT NULL CHECK (available >= 0),
                reserved int NOT NULL DEFAULT 0 CHECK (reserved >= 0),
                sold int NOT NULL DEFAULT 0 CHECK (sold >= 0),
                CHECK (available::bigint + reserved + sold = total)
            )
            """);
        // Create reservation_attempts table (from inventory-service V3__reservation_attempt.sql)
        db.update("""
            CREATE TABLE IF NOT EXISTS reservation_attempts (
                order_id uuid PRIMARY KEY,
                sale_id uuid NOT NULL REFERENCES sales,
                quantity int NOT NULL CHECK (quantity > 0),
                UNIQUE (order_id)
            )
            """);
        // Create reservations table
        db.update("""
            CREATE TABLE IF NOT EXISTS reservations (
                order_id uuid PRIMARY KEY,
                sale_id uuid NOT NULL REFERENCES sales,
                quantity int NOT NULL CHECK (quantity > 0),
                amount_minor bigint NOT NULL,
                state text NOT NULL CHECK (state IN ('RESERVED','COMMITTED','RELEASED'))
            )
            """);
        // Create orders table (from order-service V2__orders.sql)
        db.update("""
            CREATE TABLE IF NOT EXISTS orders (
                id uuid PRIMARY KEY,
                subject text NOT NULL,
                sale_id uuid NOT NULL,
                request_key text NOT NULL,
                quantity int NOT NULL CHECK (quantity BETWEEN 1 AND 1000),
                amount_minor bigint NOT NULL DEFAULT 0,
                status text NOT NULL,
                updated_at timestamptz NOT NULL DEFAULT now(),
                retries int NOT NULL DEFAULT 0,
                UNIQUE (subject, sale_id)
            )
            """);
        // Create outbox table (from event-contracts V1__event_delivery.sql)
        db.update("""
            CREATE TABLE IF NOT EXISTS outbox (
                sequence_id bigserial PRIMARY KEY,
                event_id uuid NOT NULL,
                order_id uuid NOT NULL,
                topic text NOT NULL,
                payload jsonb NOT NULL,
                traceparent text,
                published_at timestamptz
            )
            """);
        // Create processed_events table (from event-contracts V1__event_delivery.sql)
        db.update("""
            CREATE TABLE IF NOT EXISTS processed_events (
                event_id uuid PRIMARY KEY
            )
            """);
        // Create payments table (from payment-service V2__payments.sql)
        db.update("""
            CREATE TABLE IF NOT EXISTS payments (
                order_id uuid PRIMARY KEY,
                amount_minor bigint NOT NULL CHECK (amount_minor > 0),
                outcome text NOT NULL CHECK (outcome IN ('PaymentSucceeded','PaymentFailed')),
                visible_at timestamptz NOT NULL,
                refunded boolean NOT NULL DEFAULT false
            )
            """);
    }

    @Test
    void fullOrderFlowCreatesReservationAndCompletesPayment() throws Exception {
        UUID sale = createSale();
        UUID subject = UUID.randomUUID();
        String idempotencyKey = UUID.randomUUID().toString();
        UUID admissionToken = UUID.randomUUID();

        // Simulate admission token issued by admission service
        String tokenKey = "ff:{" + sale + "}:token:" + admissionToken;
        redisTemplate.opsForHash().put(tokenKey, "subject", subject.toString());
        redisTemplate.opsForHash().put(tokenKey, "request", "1/" + idempotencyKey);

        // Create order - should consume admission token and enqueue ReserveInventory
        var result = orders.create(
                mockJwt(subject),
                idempotencyKey,
                admissionToken,
                new Orders.Request(sale, 1));

        assertNotNull(result.orderId());
        assertEquals("PENDING", result.status());

        // Verify order persisted
        var orderRow = db.queryForMap("select * from orders where id=?", result.orderId());
        assertEquals(subject.toString(), orderRow.get("subject"));
        assertEquals(sale, orderRow.get("sale_id"));
        assertEquals(idempotencyKey, orderRow.get("request_key"));

        // Verify admission token validated (request field updated by redeem script)
        String updatedRequest = (String) redisTemplate.opsForHash().get(tokenKey, "request");
        assertEquals("1/" + idempotencyKey, updatedRequest);

        // Verify ReserveInventory event enqueued in outbox
        var outbox = db.queryForList("select * from outbox where order_id=?", result.orderId());
        assertEquals(1, outbox.size());
        assertEquals("inventory.commands.v1", outbox.getFirst().get("topic"));

        // Simulate inventory service emitting InventoryReserved event
        String reservedPayload = createInventoryEvent(result.orderId(), sale, "InventoryReserved", 100);
        saga.receive(reservedPayload);

        // Verify order advanced to PAYMENT_PENDING and InitiatePayment command enqueued
        var paymentCommands = db.queryForList(
                "select * from outbox where order_id=? and topic='payment.commands.v1'", result.orderId());
        assertEquals(1, paymentCommands.size());
        String initiatePayload = (String) paymentCommands.getFirst().get("payload");
        SagaEvent event = json.readValue(initiatePayload, SagaEvent.class);
        assertEquals("InitiatePayment", event.type());

        // Simulate payment service emitting PaymentSucceeded event
        String succeededPayload = createPaymentEvent(result.orderId(), "PaymentSucceeded", 100);
        saga.receive(succeededPayload);

        // Verify order advanced to CONFIRMING and CommitInventory command enqueued
        var commitCommands = db.queryForList(
                "select * from outbox where order_id=? and topic='inventory.commands.v1'", result.orderId());
        assertEquals(2, commitCommands.size()); // Reserve + Commit
        String commitPayload = (String) commitCommands.get(1).get("payload");
        event = json.readValue(commitPayload, SagaEvent.class);
        assertEquals("CommitInventory", event.type());

        // Simulate inventory service emitting InventoryCommitted event
        String committedPayload = createInventoryEvent(result.orderId(), sale, "InventoryCommitted", 100);
        saga.receive(committedPayload);

        // Verify order advanced to CONFIRMED
        var confirmedEvents = db.queryForList(
                "select * from outbox where order_id=? and topic='order.events.v1'", result.orderId());
        assertEquals(1, confirmedEvents.size());
        String confirmedPayload = (String) confirmedEvents.getFirst().get("payload");
        event = json.readValue(confirmedPayload, SagaEvent.class);
        assertEquals("OrderConfirmed", event.type());

        // Verify final order state
        String status = db.queryForObject("select status from orders where id=?", String.class, result.orderId());
        assertEquals("CONFIRMED", status);
    }

    private String createInventoryEvent(UUID orderId, UUID saleId, String type, long amountMinor) throws Exception {
        var event = new SaleEvent(
                1, UUID.randomUUID(), UUID.randomUUID(), orderId, saleId, 1, amountMinor,
                type, Instant.now(), orderId.toString());
        return json.writeValueAsString(event);
    }

    private String createPaymentEvent(UUID orderId, String type, long amountMinor) throws Exception {
        var event = new SaleEvent(
                1, UUID.randomUUID(), UUID.randomUUID(), orderId, UUID.randomUUID(), 1, amountMinor,
                type, Instant.now(), orderId.toString());
        return json.writeValueAsString(event);
    }

    @Test
    void duplicateIdempotencyKeyWithSameRequestReturnsExistingOrder() throws Exception {
        UUID sale = createSale();
        UUID subject = UUID.randomUUID();
        String idempotencyKey = UUID.randomUUID().toString();
        UUID admissionToken = UUID.randomUUID();

        // Pre-issue admission token for both attempts
        String tokenKey = "ff:{" + sale + "}:token:" + admissionToken;
        redisTemplate.opsForHash().put(tokenKey, "subject", subject.toString());
        redisTemplate.opsForHash().put(tokenKey, "request", "1/" + idempotencyKey);

        // First request
        var first = orders.create(mockJwt(subject), idempotencyKey, admissionToken,
                new Orders.Request(sale, 1));

        // Need new token for second attempt (token consumed)
        UUID admissionToken2 = UUID.randomUUID();
        String tokenKey2 = "ff:{" + sale + "}:token:" + admissionToken2;
        redisTemplate.opsForHash().put(tokenKey2, "subject", subject.toString());
        redisTemplate.opsForHash().put(tokenKey2, "request", "1/" + idempotencyKey);

        // Second request with same key and same details
        var second = orders.create(mockJwt(subject), idempotencyKey, admissionToken2,
                new Orders.Request(sale, 1));

        assertEquals(first.orderId(), second.orderId());
        assertEquals(first.status(), second.status());
    }

    @Test
    void duplicateIdempotencyKeyWithDifferentRequestThrowsConflict() throws Exception {
        UUID sale = createSale();
        UUID subject = UUID.randomUUID();
        String idempotencyKey = UUID.randomUUID().toString();
        UUID admissionToken = UUID.randomUUID();

        String tokenKey = "ff:{" + sale + "}:token:" + admissionToken;
        redisTemplate.opsForHash().put(tokenKey, "subject", subject.toString());
        redisTemplate.opsForHash().put(tokenKey, "request", "1/" + idempotencyKey);

        orders.create(mockJwt(subject), idempotencyKey, admissionToken,
                new Orders.Request(sale, 1));

        UUID admissionToken2 = UUID.randomUUID();
        String tokenKey2 = "ff:{" + sale + "}:token:" + admissionToken2;
        redisTemplate.opsForHash().put(tokenKey2, "subject", subject.toString());
        redisTemplate.opsForHash().put(tokenKey2, "request", "2/" + idempotencyKey);

        ResponseStatusException ex = assertThrows(ResponseStatusException.class, () ->
                orders.create(mockJwt(subject), idempotencyKey, admissionToken2,
                        new Orders.Request(sale, 2)));
        assertEquals(409, ex.getStatusCode().value());
    }

    @Test
    void getOrderReturnsStatusAndOwnershipEnforced() throws Exception {
        UUID sale = createSale();
        UUID subject = UUID.randomUUID();
        String idempotencyKey = UUID.randomUUID().toString();
        UUID admissionToken = UUID.randomUUID();

        String tokenKey = "ff:{" + sale + "}:token:" + admissionToken;
        redisTemplate.opsForHash().put(tokenKey, "subject", subject.toString());
        redisTemplate.opsForHash().put(tokenKey, "request", "1/" + idempotencyKey);

        var result = orders.create(mockJwt(subject), idempotencyKey, admissionToken,
                new Orders.Request(sale, 1));

        // Owner can get
        var getResult = orders.get(result.orderId(), mockJwt(subject));
        assertEquals(result.orderId(), getResult.orderId());
        assertEquals("PENDING", getResult.status());

        // Different user gets 404
        ResponseStatusException ex = assertThrows(ResponseStatusException.class, () ->
                orders.get(result.orderId(), mockJwt(UUID.randomUUID())));
        assertEquals(404, ex.getStatusCode().value());
    }

    private UUID createSale() {
        UUID sale = UUID.randomUUID();
        db.update(
                "insert into sales(id,product,opens_at,closes_at,price_minor,total,available)"
                + " values (?,'test',now(),now()+interval '1 hour',100,5,5)",
                sale);
        return sale;
    }

    private Jwt mockJwt(UUID subject) {
        return org.springframework.security.oauth2.jwt.Jwt.withTokenValue("token")
                .header("alg", "none")
                .claim("sub", subject.toString())
                .claim("exp", Instant.now().plusSeconds(3600))
                .build();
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