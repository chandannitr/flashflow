package io.flashflow.payment;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.test.context.*;
import org.springframework.web.server.ResponseStatusException;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.*;

import java.util.*;

@Testcontainers
@org.springframework.test.annotation.DirtiesContext
@SpringBootTest(properties = {
    "spring.kafka.listener.auto-startup=false",
    "JWT_SECRET=AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
    "outbox.delay-ms=600000",
    "payment.mode=SUCCESS"
})
class PaymentRestIT {

    @Container
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:16-alpine");

    @DynamicPropertySource
    static void properties(DynamicPropertyRegistry r) {
        r.add("spring.datasource.url", postgres::getJdbcUrl);
        r.add("spring.datasource.username", postgres::getUsername);
        r.add("spring.datasource.password", postgres::getPassword);
    }

    @Autowired JdbcTemplate db;

    @Test
    void restCallbackEndpointAcceptsValidOutcomes() throws Exception {
        UUID orderId = UUID.randomUUID();
        long amount = 1000L;

        Payments.Callback callback = new Payments.Callback(orderId, "PaymentSucceeded", amount);

        // Use RestClient or direct call - here we test the controller logic directly
        Payments paymentsController = new Payments(db);
        var result = paymentsController.callback(callback);

        assertEquals("accepted", result.get("status"));

        var paymentRow = db.queryForList("select * from payments where order_id=?", orderId);
        assertEquals(1, paymentRow.size());
        assertEquals("PaymentSucceeded", paymentRow.getFirst().get("outcome"));
    }

    @Test
    void restCallbackRejectsInvalidOutcome() throws Exception {
        Payments paymentsController = new Payments(db);
        UUID orderId = UUID.randomUUID();
        Payments.Callback callback = new Payments.Callback(orderId, "InvalidOutcome", 1000L);

        ResponseStatusException ex = assertThrows(ResponseStatusException.class, () ->
                paymentsController.callback(callback));
        assertEquals(400, ex.getStatusCode().value());
    }

    @Test
    void restCallbackIsIdempotentForDuplicateOrder() throws Exception {
        UUID orderId = UUID.randomUUID();
        db.update(
                "insert into payments(order_id, amount_minor, outcome, visible_at, refunded) values (?, ?, 'PaymentSucceeded', now(), false)",
                orderId, 1000L);

        Payments paymentsController = new Payments(db);
        Payments.Callback callback = new Payments.Callback(orderId, "PaymentSucceeded", 1000L);

        db.update("update payments set refunded=true where order_id=?",orderId);
        assertThrows(ResponseStatusException.class, () -> paymentsController.callback(
                new Payments.Callback(orderId,"PaymentFailed",1000)));
        // A repeated success callback acknowledges the original charge and retains its refund.
        var result = paymentsController.callback(callback);
        assertEquals("accepted", result.get("status"));
        assertEquals(true,paymentsController.status(orderId).get("refunded"));

        // Verify payment still exists with same data
        var paymentRow = db.queryForList("select * from payments where order_id=?", orderId);
        assertEquals(1, paymentRow.size());
        assertEquals("PaymentSucceeded", paymentRow.getFirst().get("outcome"));
    }

    @Test
    void restGetStatusReturnsPaymentDetails() throws Exception {
        UUID orderId = UUID.randomUUID();
        long amount = 1000L;
        db.update(
                "insert into payments(order_id, amount_minor, outcome, visible_at, refunded) values (?, ?, 'PaymentSucceeded', now(), true)",
                orderId, amount);

        Payments paymentsController = new Payments(db);
        var result = paymentsController.status(orderId);

        assertEquals(orderId.toString(), result.get("orderId").toString());
        assertEquals("PaymentSucceeded", result.get("outcome"));
        assertEquals(amount, result.get("amountMinor"));
        assertEquals(true, result.get("refunded"));
    }

    @Test
    void restGetStatusThrows404ForUnknownOrder() throws Exception {
        Payments paymentsController = new Payments(db);

        ResponseStatusException ex = assertThrows(ResponseStatusException.class, () ->
                paymentsController.status(UUID.randomUUID()));
        assertEquals(404, ex.getStatusCode().value());
    }
}