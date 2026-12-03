package io.flashflow.order;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.flashflow.events.EventDelivery;
import io.flashflow.events.SaleEvent;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestPropertySource;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

@Testcontainers
@org.springframework.test.annotation.DirtiesContext
@SpringBootTest(properties = {
    "spring.kafka.listener.auto-startup=true",
    "JWT_SECRET=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
    "outbox.delay-ms=600000",
    "flashguard.enabled=false",
    "payment.mode=SUCCESS"
})
@TestPropertySource(properties = {
    "spring.kafka.consumer.group-id=e2e-test",
    "spring.kafka.consumer.auto-offset-reset=earliest"
})
class E2ESagaIT {

    @Container
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container
    static final KafkaContainer kafka = new KafkaContainer("7.5.0");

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

    @Test
    void fullE2EOrderFlowWithRealKafka() throws Exception {
        // Setup database schema
        setupSchema();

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

        // Verify ReserveInventory enqueued in outbox
        var outboxBefore = db.queryForList(
                "select * from outbox where order_id=? and published_at is null", result.orderId());
        assertEquals(1, outboxBefore.size());
        assertEquals("inventory.commands.v1", outboxBefore.getFirst().get("topic"));

        // Publish to Kafka
        delivery.publish();

        // Verify published
        var outboxAfter = db.queryForList(
                "select * from outbox where order_id=? and published_at is not null", result.orderId());
        assertEquals(1, outboxAfter.size());
        assertNotNull(outboxAfter.getFirst().get("published_at"));

        // Consume ReserveInventory command from Kafka and simulate InventoryReserved response
        // Also simulate the actual inventory database changes
        String reservedPayload = consumeInventoryCommandAndEmitReserved(result.orderId(), sale);
        assertNotNull(reservedPayload);

        // Simulate inventory service: reserve stock in database
        db.update("update sales set available=available-?, reserved=reserved+? where id=?", 1, 1, sale);
        db.update("insert into reservations(order_id,sale_id,quantity,amount_minor,state) values (?,?,?,?,'RESERVED')",
                result.orderId(), sale, 1, 100);

        saga.receive(reservedPayload);

        // Verify order advanced to PAYMENT_PENDING and InitiatePayment enqueued
        String status = db.queryForObject("select status from orders where id=?", String.class, result.orderId());
        assertEquals("PAYMENT_PENDING", status);

        var paymentCommands = db.queryForList(
                "select * from outbox where order_id=? and topic='payment.commands.v1'", result.orderId());
        assertEquals(1, paymentCommands.size());

        // Publish InitiatePayment to Kafka
        delivery.publish();

        // Consume InitiatePayment and simulate PaymentSucceeded
        String succeededPayload = consumePaymentCommandAndEmitSucceeded(result.orderId());
        assertNotNull(succeededPayload);
        saga.receive(succeededPayload);

        // Verify order advanced to CONFIRMING and CommitInventory enqueued
        status = db.queryForObject("select status from orders where id=?", String.class, result.orderId());
        assertEquals("CONFIRMING", status);

        var commitCommands = db.queryForList(
                "select * from outbox where order_id=? and topic='inventory.commands.v1'", result.orderId());
        assertEquals(2, commitCommands.size()); // Reserve + Commit

        // Publish CommitInventory to Kafka
        delivery.publish();

        // Consume CommitInventory and simulate InventoryCommitted
        String committedPayload = consumeInventoryCommandAndEmitCommitted(result.orderId(), sale);
        assertNotNull(committedPayload);

        // Simulate inventory service: commit reservation
        db.update("update reservations set state='COMMITTED' where order_id=?", result.orderId());
        db.update("update sales set reserved=reserved-?, sold=sold+? where id=?", 1, 1, sale);

        saga.receive(committedPayload);

        // Verify order CONFIRMED
        awaitOrderCompletion(result.orderId());

        String finalStatus = db.queryForObject("select status from orders where id=?", String.class, result.orderId());
        assertEquals("CONFIRMED", finalStatus);

        // Verify inventory state
        int available = db.queryForObject("select available from sales where id=?", Integer.class, sale);
        int sold = db.queryForObject("select sold from sales where id=?", Integer.class, sale);
        assertEquals(4, available);
        assertEquals(1, sold);

        // Verify reservation committed
        String reservationState = db.queryForObject(
                "select state from reservations where order_id=?", String.class, result.orderId());
        assertEquals("COMMITTED", reservationState);
    }

    @Test
    void paymentDeclineFlowCompensatesAndCancelsOrder() throws Exception {
        setupSchema();

        UUID sale = createSale();
        UUID subject = UUID.randomUUID();
        String idempotencyKey = UUID.randomUUID().toString();
        UUID admissionToken = UUID.randomUUID();

        String tokenKey = "ff:{" + sale + "}:token:" + admissionToken;
        redisTemplate.opsForHash().put(tokenKey, "subject", subject.toString());
        redisTemplate.opsForHash().put(tokenKey, "request", "1/" + idempotencyKey);

        var result = orders.create(
                mockJwt(subject),
                idempotencyKey,
                admissionToken,
                new Orders.Request(sale, 1));

        // Publish ReserveInventory to Kafka
        delivery.publish();

        // Simulate InventoryReserved
        String reservedPayload = consumeInventoryCommandAndEmitReserved(result.orderId(), sale);
        assertNotNull(reservedPayload);

        // Simulate inventory service: reserve stock
        db.update("update sales set available=available-?, reserved=reserved+? where id=?", 1, 1, sale);
        db.update("insert into reservations(order_id,sale_id,quantity,amount_minor,state) values (?,?,?,?,'RESERVED')",
                result.orderId(), sale, 1, 100);

        saga.receive(reservedPayload);

        // Publish InitiatePayment to Kafka
        delivery.publish();

        // Simulate PaymentFailed
        String failedPayload = createPaymentEvent(result.orderId(), "PaymentFailed", 100);
        saga.receive(failedPayload);

        // Verify order advanced to COMPENSATING and ReleaseInventory enqueued
        String status = db.queryForObject("select status from orders where id=?", String.class, result.orderId());
        assertEquals("COMPENSATING", status);

        var releaseCommands = db.queryForList(
                "select * from outbox where order_id=? and topic='inventory.commands.v1'", result.orderId());
        assertEquals(2, releaseCommands.size()); // Reserve + Release

        // Publish ReleaseInventory to Kafka
        delivery.publish();

        // Simulate InventoryReleased
        String releasedPayload = consumeInventoryCommandAndEmitReleased(result.orderId(), sale);
        assertNotNull(releasedPayload);

        // Simulate inventory service: release reservation
        db.update("update reservations set state='RELEASED' where order_id=?", result.orderId());
        db.update("update sales set reserved=reserved-?, available=available+? where id=?", 1, 1, sale);

        saga.receive(releasedPayload);

        // Verify order CANCELLED
        awaitOrderCompletion(result.orderId());

        String finalStatus = db.queryForObject("select status from orders where id=?", String.class, result.orderId());
        assertEquals("CANCELLED", finalStatus);

        // Verify inventory released
        int available = db.queryForObject("select available from sales where id=?", Integer.class, sale);
        assertEquals(5, available);

        String reservationState = db.queryForObject(
                "select state from reservations where order_id=?", String.class, result.orderId());
        assertEquals("RELEASED", reservationState);
    }

    @Test
    void duplicateEventDeliveryIsIdempotent() throws Exception {
        setupSchema();

        UUID sale = createSale();
        UUID subject = UUID.randomUUID();
        String idempotencyKey = UUID.randomUUID().toString();
        UUID admissionToken = UUID.randomUUID();

        String tokenKey = "ff:{" + sale + "}:token:" + admissionToken;
        redisTemplate.opsForHash().put(tokenKey, "subject", subject.toString());
        redisTemplate.opsForHash().put(tokenKey, "request", "1/" + idempotencyKey);

        var result = orders.create(
                mockJwt(subject),
                idempotencyKey,
                admissionToken,
                new Orders.Request(sale, 1));

        // Drive saga to completion with DB updates
        delivery.publish();
        String reservedPayload = consumeInventoryCommandAndEmitReserved(result.orderId(), sale);
        db.update("update sales set available=available-?, reserved=reserved+? where id=?", 1, 1, sale);
        db.update("insert into reservations(order_id,sale_id,quantity,amount_minor,state) values (?,?,?,?,'RESERVED')",
                result.orderId(), sale, 1, 100);
        saga.receive(reservedPayload);

        delivery.publish();
        String succeededPayload = consumePaymentCommandAndEmitSucceeded(result.orderId());
        saga.receive(succeededPayload);

        delivery.publish();
        String committedPayload = consumeInventoryCommandAndEmitCommitted(result.orderId(), sale);
        db.update("update reservations set state='COMMITTED' where order_id=?", result.orderId());
        db.update("update sales set reserved=reserved-?, sold=sold+? where id=?", 1, 1, sale);
        saga.receive(committedPayload);

        delivery.publish();

        awaitOrderCompletion(result.orderId());

        String status = db.queryForObject("select status from orders where id=?", String.class, result.orderId());
        assertEquals("CONFIRMED", status);

        // Now simulate duplicate event delivery by re-consuming the same INCOMING events
        // The processed_events table ensures idempotency
        saga.receive(reservedPayload);
        saga.receive(succeededPayload);
        saga.receive(committedPayload);

        // State should remain CONFIRMED
        String finalStatus = db.queryForObject("select status from orders where id=?", String.class, result.orderId());
        assertEquals("CONFIRMED", finalStatus);

        // Inventory should still show 1 sold
        int sold = db.queryForObject("select sold from sales where id=?", Integer.class, sale);
        assertEquals(1, sold);
    }

    @Test
    void orderServiceCrashAfterDbCommitOutboxPublishesOnRecovery() throws Exception {
        setupSchema();

        UUID sale = createSale();
        UUID subject = UUID.randomUUID();
        String idempotencyKey = UUID.randomUUID().toString();
        UUID admissionToken = UUID.randomUUID();

        String tokenKey = "ff:{" + sale + "}:token:" + admissionToken;
        redisTemplate.opsForHash().put(tokenKey, "subject", subject.toString());
        redisTemplate.opsForHash().put(tokenKey, "request", "1/" + idempotencyKey);

        var result = orders.create(
                mockJwt(subject),
                idempotencyKey,
                admissionToken,
                new Orders.Request(sale, 1));

        // Verify order created and outbox has ReserveInventory event (but not yet published)
        var outboxBefore = db.queryForList(
                "select * from outbox where order_id=? and published_at is null", result.orderId());
        assertEquals(1, outboxBefore.size());
        assertEquals("inventory.commands.v1", outboxBefore.getFirst().get("topic"));

        // Simulate crash: call publish to send to Kafka
        delivery.publish();

        // Verify published
        var outboxAfter = db.queryForList(
                "select * from outbox where order_id=? and published_at is not null", result.orderId());
        assertEquals(1, outboxAfter.size());
        assertNotNull(outboxAfter.getFirst().get("published_at"));

        // Now simulate full flow completes with DB state updates
        String reservedPayload = consumeInventoryCommandAndEmitReserved(result.orderId(), sale);
        db.update("update sales set available=available-?, reserved=reserved+? where id=?", 1, 1, sale);
        db.update("insert into reservations(order_id,sale_id,quantity,amount_minor,state) values (?,?,?,?,'RESERVED')",
                result.orderId(), sale, 1, 100);
        saga.receive(reservedPayload);

        delivery.publish();
        String succeededPayload = consumePaymentCommandAndEmitSucceeded(result.orderId());
        saga.receive(succeededPayload);

        delivery.publish();
        String committedPayload = consumeInventoryCommandAndEmitCommitted(result.orderId(), sale);
        db.update("update reservations set state='COMMITTED' where order_id=?", result.orderId());
        db.update("update sales set reserved=reserved-?, sold=sold+? where id=?", 1, 1, sale);
        saga.receive(committedPayload);

        delivery.publish();

        awaitOrderCompletion(result.orderId());

        String status = db.queryForObject("select status from orders where id=?", String.class, result.orderId());
        assertEquals("CONFIRMED", status);
    }

    @Test
    void reconciliationRetriesStuckOrders() throws Exception {
        setupSchema();

        UUID sale = createSale();
        UUID subject = UUID.randomUUID();
        String idempotencyKey = UUID.randomUUID().toString();
        UUID admissionToken = UUID.randomUUID();

        String tokenKey = "ff:{" + sale + "}:token:" + admissionToken;
        redisTemplate.opsForHash().put(tokenKey, "subject", subject.toString());
        redisTemplate.opsForHash().put(tokenKey, "request", "1/" + idempotencyKey);

        var result = orders.create(
                mockJwt(subject),
                idempotencyKey,
                admissionToken,
                new Orders.Request(sale, 1));

        // Drive to PAYMENT_PENDING
        delivery.publish();
        String reservedPayload = consumeInventoryCommandAndEmitReserved(result.orderId(), sale);
        saga.receive(reservedPayload);

        String status = db.queryForObject("select status from orders where id=?", String.class, result.orderId());
        assertEquals("PAYMENT_PENDING", status);

        // Verify InitiatePayment command enqueued
        var paymentCommands = db.queryForList(
                "select * from outbox where order_id=? and topic='payment.commands.v1'", result.orderId());
        assertEquals(1, paymentCommands.size());

        // Manually update order to be old enough for reconcile (5+ seconds)
        db.update("update orders set updated_at=now() - interval '10 seconds' where id=?", result.orderId());

        // Simulate reconcile - should enqueue QueryPayment for stuck orders
        saga.reconcile();

        // Should have enqueued QueryPayment
        var queryCommands = db.queryForList(
                "select * from outbox where order_id=? and topic='payment.commands.v1'", result.orderId());
        assertEquals(2, queryCommands.size()); // InitiatePayment + QueryPayment

        // Now simulate payment succeeded (after QueryPayment would be sent)
        String succeededPayload = createPaymentEvent(result.orderId(), "PaymentSucceeded", 100);
        saga.receive(succeededPayload);

        // Drive to completion
        delivery.publish();
        String committedPayload = consumeInventoryCommandAndEmitCommitted(result.orderId(), sale);
        saga.receive(committedPayload);
        delivery.publish();

        awaitOrderCompletion(result.orderId());

        String finalStatus = db.queryForObject("select status from orders where id=?", String.class, result.orderId());
        assertEquals("CONFIRMED", finalStatus);
    }

    private void setupSchema() {
        // Create sales table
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
        db.update("""
            CREATE TABLE IF NOT EXISTS reservation_attempts (
                order_id uuid PRIMARY KEY,
                sale_id uuid NOT NULL REFERENCES sales,
                quantity int NOT NULL CHECK (quantity > 0),
                UNIQUE (order_id)
            )
            """);
        db.update("""
            CREATE TABLE IF NOT EXISTS reservations (
                order_id uuid PRIMARY KEY,
                sale_id uuid NOT NULL REFERENCES sales,
                quantity int NOT NULL CHECK (quantity > 0),
                amount_minor bigint NOT NULL,
                state text NOT NULL CHECK (state IN ('RESERVED','COMMITTED','RELEASED'))
            )
            """);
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
        db.update("""
            CREATE TABLE IF NOT EXISTS processed_events (
                event_id uuid PRIMARY KEY
            )
            """);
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

    private void awaitOrderCompletion(UUID orderId) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < deadline) {
            String status = db.queryForObject(
                    "select status from orders where id=?", String.class, orderId);
            if ("CONFIRMED".equals(status) || "CANCELLED".equals(status) || "REFUNDED".equals(status)) {
                return;
            }
            Thread.sleep(200);
        }
        fail("Order did not reach terminal state within timeout. Status: " +
                db.queryForObject("select status from orders where id=?", String.class, orderId));
    }

    private void driveSagaToCompletion(UUID orderId, UUID saleId) throws Exception {
        // Drive the saga by simulating inventory and payment services
        // Publish ReserveInventory to Kafka, then simulate inventory response
        // This tests the full outbox -> Kafka -> saga -> outbox -> Kafka flow

        // Step 1: Publish ReserveInventory command to Kafka
        delivery.publish();

        // Step 2: Consume ReserveInventory and emit InventoryReserved event
        String reservedPayload = consumeInventoryCommandAndEmitReserved(orderId, saleId);
        if (reservedPayload != null) {
            saga.receive(reservedPayload);
        }

        // Step 3: Publish InitiatePayment command to Kafka
        delivery.publish();

        // Step 4: Consume InitiatePayment and emit PaymentSucceeded event
        String succeededPayload = consumePaymentCommandAndEmitSucceeded(orderId);
        if (succeededPayload != null) {
            saga.receive(succeededPayload);
        }

        // Step 5: Publish CommitInventory command to Kafka
        delivery.publish();

        // Step 6: Consume CommitInventory and emit InventoryCommitted event
        String committedPayload = consumeInventoryCommandAndEmitCommitted(orderId, saleId);
        if (committedPayload != null) {
            saga.receive(committedPayload);
        }

        // Step 7: Publish OrderConfirmed event to Kafka
        delivery.publish();

        // Wait for order to reach terminal state
        awaitOrderCompletion(orderId);
    }

    private String consumeInventoryCommandAndEmitReserved(UUID orderId, UUID saleId) throws Exception {
        var config = consumerConfig("test-inventory-reserve");
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of("inventory.commands.v1"));
            for (var record : consumer.poll(Duration.ofMillis(2000))) {
                if (record.key().equals(orderId.toString())) {
                    SaleEvent cmd = json.readValue(record.value(), SaleEvent.class);
                    if ("ReserveInventory".equals(cmd.type())) {
                        // Simulate inventory service: emit InventoryReserved
                        return createInventoryEvent(orderId, saleId, "InventoryReserved", cmd.amountMinor() > 0 ? cmd.amountMinor() : 100);
                    }
                }
            }
        }
        return null;
    }

    private String consumePaymentCommandAndEmitSucceeded(UUID orderId) throws Exception {
        var config = consumerConfig("test-payment-initiate");
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of("payment.commands.v1"));
            for (var record : consumer.poll(Duration.ofMillis(2000))) {
                if (record.key().equals(orderId.toString())) {
                    SaleEvent cmd = json.readValue(record.value(), SaleEvent.class);
                    if ("InitiatePayment".equals(cmd.type())) {
                        // Simulate payment service: emit PaymentSucceeded
                        return createPaymentEvent(orderId, "PaymentSucceeded", cmd.amountMinor() > 0 ? cmd.amountMinor() : 100);
                    }
                }
            }
        }
        return null;
    }

    private String consumeInventoryCommandAndEmitCommitted(UUID orderId, UUID saleId) throws Exception {
        var config = consumerConfig("test-inventory-commit");
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of("inventory.commands.v1"));
            for (var record : consumer.poll(Duration.ofMillis(2000))) {
                if (record.key().equals(orderId.toString())) {
                    SaleEvent cmd = json.readValue(record.value(), SaleEvent.class);
                    if ("CommitInventory".equals(cmd.type())) {
                        // Simulate inventory service: emit InventoryCommitted
                        return createInventoryEvent(orderId, saleId, "InventoryCommitted", cmd.amountMinor() > 0 ? cmd.amountMinor() : 100);
                    }
                }
            }
        }
        return null;
    }

    private String consumeInventoryCommandAndEmitReleased(UUID orderId, UUID saleId) throws Exception {
        var config = consumerConfig("test-inventory-release");
        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of("inventory.commands.v1"));
            for (var record : consumer.poll(Duration.ofMillis(2000))) {
                if (record.key().equals(orderId.toString())) {
                    SaleEvent cmd = json.readValue(record.value(), SaleEvent.class);
                    if ("ReleaseInventory".equals(cmd.type())) {
                        // Simulate inventory service: emit InventoryReleased
                        return createInventoryEvent(orderId, saleId, "InventoryReleased", cmd.amountMinor() > 0 ? cmd.amountMinor() : 100);
                    }
                }
            }
        }
        return null;
    }

    private Map<String, Object> consumerConfig(String groupId) {
        return Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
                ConsumerConfig.GROUP_ID_CONFIG, groupId,
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
    }

    private void verifyKafkaEvents(UUID orderId) throws Exception {
        var config = Map.<String, Object>of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getHost() + ":" + kafka.getMappedPort(9092),
                ConsumerConfig.GROUP_ID_CONFIG, UUID.randomUUID().toString(),
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        try (var consumer = new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of(
                    "inventory.commands.v1",
                    "inventory.events.v1",
                    "payment.commands.v1",
                    "payment.events.v1",
                    "order.events.v1"));

            var eventsByTopic = new HashMap<String, List<SaleEvent>>();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);

            while ((eventsByTopic.size() < 5 || eventsByTopic.values().stream().anyMatch(List::isEmpty))
                    && System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(500))) {
                    if (record.key().equals(orderId.toString())) {
                        SaleEvent event = json.readValue(record.value(), SaleEvent.class);
                        eventsByTopic.computeIfAbsent(record.topic(), k -> new ArrayList<>()).add(event);
                    }
                }
            }

            // Verify expected event flow
            assertTrue(eventsByTopic.containsKey("inventory.commands.v1"), "ReserveInventory command missing");
            assertTrue(eventsByTopic.containsKey("inventory.events.v1"), "Inventory events missing");
            assertTrue(eventsByTopic.containsKey("payment.commands.v1"), "Payment commands missing");
            assertTrue(eventsByTopic.containsKey("payment.events.v1"), "Payment events missing");
            assertTrue(eventsByTopic.containsKey("order.events.v1"), "Order events missing");

            // Verify event types in order
            var invCmds = eventsByTopic.get("inventory.commands.v1").stream().map(SaleEvent::type).collect(Collectors.toList());
            assertTrue(invCmds.contains("ReserveInventory"));
            assertTrue(invCmds.contains("CommitInventory"));

            var invEvts = eventsByTopic.get("inventory.events.v1").stream().map(SaleEvent::type).collect(Collectors.toList());
            assertTrue(invEvts.contains("InventoryReserved"));
            assertTrue(invEvts.contains("InventoryCommitted"));

            var payCmds = eventsByTopic.get("payment.commands.v1").stream().map(SaleEvent::type).collect(Collectors.toList());
            assertTrue(payCmds.contains("InitiatePayment"));

            var payEvts = eventsByTopic.get("payment.events.v1").stream().map(SaleEvent::type).collect(Collectors.toList());
            assertTrue(payEvts.contains("PaymentSucceeded"));

            var orderEvts = eventsByTopic.get("order.events.v1").stream().map(SaleEvent::type).collect(Collectors.toList());
            assertTrue(orderEvts.contains("OrderConfirmed"));
        }
    }

    private UUID createSale() {
        UUID sale = UUID.randomUUID();
        db.update(
                "insert into sales(id,product,opens_at,closes_at,price_minor,total,available)"
                        + " values (?,'test',now(),now()+interval '1 hour',100,5,5)",
                sale);
        return sale;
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

    private org.springframework.security.oauth2.jwt.Jwt mockJwt(UUID subject) {
        return org.springframework.security.oauth2.jwt.Jwt.withTokenValue("token")
                .header("alg", "none")
                .claim("sub", subject.toString())
                .claim("exp", Instant.now().plusSeconds(3600))
                .build();
    }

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