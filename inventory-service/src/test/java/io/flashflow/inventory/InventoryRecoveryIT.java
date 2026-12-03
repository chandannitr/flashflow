package io.flashflow.inventory;

import static org.junit.jupiter.api.Assertions.*;

import com.fasterxml.jackson.databind.ObjectMapper;

import io.flashflow.events.*;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.*;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;

@Testcontainers
@org.springframework.test.annotation.DirtiesContext
@SpringBootTest(
        properties = {
            "spring.kafka.listener.auto-startup=false",
            "JWT_SECRET=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
            "outbox.delay-ms=600000"
        })
class InventoryRecoveryIT {
    @Container
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @Container static final KafkaContainer kafka = new KafkaContainer("apache/kafka-native:3.9.1");

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", postgres::getJdbcUrl);
        r.add("spring.datasource.username", postgres::getUsername);
        r.add("spring.datasource.password", postgres::getPassword);
        r.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired InventoryCommands inventory;
    @Autowired EventDelivery delivery;
    @Autowired JdbcTemplate db;
    @Autowired ObjectMapper json;
    @Autowired TransactionTemplate transactions;

    @Test
    void rolledBackReservationCanBeReplayedAndPublicationCanRepeat() throws Exception {
        UUID sale = createSale();
        SaleEvent reserve = SaleEvent.reserve(UUID.randomUUID(), sale, 1);
        String payload = json.writeValueAsString(reserve);
        transactions.executeWithoutResult(
                tx -> {
                    try {
                        inventory.receive(payload);
                    } catch (Exception e) {
                        throw new RuntimeException(e);
                    }
                    tx.setRollbackOnly();
                });
        assertEquals(1, available(sale));
        assertEquals(
                0,
                db.queryForObject(
                        "select count(*) from outbox where order_id=?",
                        Integer.class,
                        reserve.orderId()));
        inventory.receive(payload);
        inventory.receive(payload);
        assertEquals(0, available(sale));
        drainOutbox();
        db.update("update outbox set published_at=null where order_id=?", reserve.orderId());
        drainOutbox();
        var config =
                Map.<String, Object>of(
                        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                        kafka.getBootstrapServers(),
                        ConsumerConfig.GROUP_ID_CONFIG,
                        UUID.randomUUID().toString(),
                        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                        "earliest");
        try (var consumer =
                new KafkaConsumer<>(config, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of("inventory.events.v1"));
            var ids = new ArrayList<UUID>();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
            while (ids.size() < 2 && System.nanoTime() < deadline) {
                for (var record : consumer.poll(Duration.ofMillis(300))) {
                    if (record.key().equals(reserve.orderId().toString()))
                        ids.add(json.readValue(record.value(), SaleEvent.class).eventId());
                }
            }
            assertEquals(2, ids.size());
            assertEquals(ids.getFirst(), ids.getLast());
        }
        inventory.receive(json.writeValueAsString(reserve.next("CommitInventory", 1)));
        inventory.receive(json.writeValueAsString(reserve.next("ReleaseInventory", 1)));
        assertEquals(
                1, db.queryForObject("select sold from sales where id=?", Integer.class, sale));
    }

    @Test
    void hundredCallersReserveOneUnit() throws Exception {
        UUID sale = createSale();
        var start = new CountDownLatch(1);
        try (var workers = Executors.newVirtualThreadPerTaskExecutor()) {
            var jobs = new ArrayList<Future<Void>>();
            for (int i = 0; i < 100; i++)
                jobs.add(
                        workers.submit(
                                () -> {
                                    start.await();
                                    inventory.receive(
                                            json.writeValueAsString(
                                                    SaleEvent.reserve(UUID.randomUUID(), sale, 1)));
                                    return null;
                                }));
            start.countDown();
            for (var job : jobs) job.get(30, TimeUnit.SECONDS);
        }
        assertEquals(0, available(sale));
        assertEquals(
                1,
                db.queryForObject(
                        "select count(*) from reservations where sale_id=?", Integer.class, sale));
    }

    private void drainOutbox() throws Exception {
        for (int batch = 0; batch < 10; batch++) {
            if (db.queryForObject(
                            "select count(*) from outbox where published_at is null", Integer.class)
                    == 0) return;
            delivery.publish();
        }
        fail("Outbox remained pending");
    }

    private int available(UUID sale) {
        return db.queryForObject("select available from sales where id=?", Integer.class, sale);
    }

    private UUID createSale() {
        UUID sale = UUID.randomUUID();
        db.update(
                "insert into sales(id,product,opens_at,closes_at,price_minor,total,available)"
                    + " values (?,'test',now(),now()+interval '1 hour',1,1,1)",
                sale);
        return sale;
    }
}
