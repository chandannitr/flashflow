package io.flashflow.order;

import io.flashflow.events.*;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.util.UUID;

@Component
public class OrderSaga {
    private final JdbcTemplate db;
    private final EventDelivery events;

    public OrderSaga(JdbcTemplate db, EventDelivery events) {
        this.db = db;
        this.events = events;
    }

    @KafkaListener(topics = {"inventory.events.v1", "payment.events.v1"})
    public void receive(String message) throws Exception {
        events.consume(
                message,
                event -> {
                    String state =
                            db.queryForObject(
                                    "select status from orders where id=? for update",
                                    String.class,
                                    event.orderId());
                    switch (event.type()) {
                        case "InventoryReserved" -> {
                            if ("PENDING".equals(state))
                                advance(
                                        event,
                                        "PAYMENT_PENDING",
                                        "payment.commands.v1",
                                        "InitiatePayment");
                        }
                        case "InventoryRejected" -> {
                            if ("PENDING".equals(state))
                                advance(event, "CANCELLED", "order.events.v1", "OrderCancelled");
                        }
                        case "PaymentUnknown" -> {
                            if ("PAYMENT_PENDING".equals(state))
                                advance(
                                        event,
                                        "RECONCILING",
                                        "payment.commands.v1",
                                        "QueryPayment");
                        }
                        case "PaymentSucceeded" -> {
                            if ("PAYMENT_PENDING".equals(state) || "RECONCILING".equals(state))
                                advance(
                                        event,
                                        "CONFIRMING",
                                        "inventory.commands.v1",
                                        "CommitInventory");
                            else if ("CANCELLED".equals(state))
                                advance(
                                        event,
                                        "REFUND_PENDING",
                                        "payment.commands.v1",
                                        "RefundPayment");
                        }
                        case "PaymentFailed" -> {
                            if ("PAYMENT_PENDING".equals(state) || "RECONCILING".equals(state))
                                advance(
                                        event,
                                        "COMPENSATING",
                                        "inventory.commands.v1",
                                        "ReleaseInventory");
                        }
                        case "InventoryCommitted" -> {
                            if ("CONFIRMING".equals(state))
                                advance(event, "CONFIRMED", "order.events.v1", "OrderConfirmed");
                        }
                        case "InventoryReleased" -> {
                            if ("COMPENSATING".equals(state))
                                advance(event, "CANCELLED", "order.events.v1", "OrderCancelled");
                        }
                        case "PaymentRefunded" -> {
                            if ("REFUND_PENDING".equals(state))
                                advance(event, "REFUNDED", "order.events.v1", "OrderRefunded");
                        }
                        default -> throw new IllegalArgumentException("Unknown saga event");
                    }
                });
    }

    private void advance(SaleEvent event, String status, String topic, String type) {
        db.update(
                "update orders set status=?, amount_minor=?, updated_at=now() where id=?",
                status,
                event.amountMinor(),
                event.orderId());
        events.enqueue(topic, event.next(type, event.amountMinor()));
    }

    @Scheduled(fixedDelay = 2000)
    @Transactional
    public void reconcile() {
        var due =
                db.queryForList(
                        """
select * from orders where status in ('RECONCILING','PAYMENT_PENDING')
and updated_at < now() - interval '5 seconds' order by updated_at limit 32 for update skip locked
""");
        for (var row : due) {
            UUID id = (UUID) row.get("id");
            var command =
                    SaleEvent.reserve(id, (UUID) row.get("sale_id"), (int) row.get("quantity"));
            events.enqueue(
                    "payment.commands.v1",
                    command.next("QueryPayment", (long) row.get("amount_minor")));
            db.update(
                    "update orders set status='RECONCILING',retries=retries+1,updated_at=now()"
                        + " where id=?",
                    id);
        }
    }
}
