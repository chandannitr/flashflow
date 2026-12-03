package io.flashflow.payment;

import io.flashflow.events.*;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class PaymentSimulator {
    public enum Mode {
        SUCCESS,
        DECLINE,
        TIMEOUT,
        DELAYED,
        DUPLICATE
    }

    private final Mode mode;
    private final EventDelivery events;
    private final JdbcTemplate db;

    public PaymentSimulator(
            @Value("${payment.mode:SUCCESS}") Mode mode, EventDelivery events, JdbcTemplate db) {
        this.mode = mode;
        this.events = events;
        this.db = db;
    }

    @KafkaListener(topics = "payment.commands.v1")
    public void receive(String message) throws Exception {
        events.consume(
                message,
                event -> {
                    switch (event.type()) {
                        case "InitiatePayment" -> {
                            db.update(
                                    """
insert into payments(order_id,amount_minor,outcome,visible_at)
values (?,?,?,now() + (? * interval '1 second')) on conflict do nothing
""",
                                    event.orderId(),
                                    event.amountMinor(),
                                    mode == Mode.DECLINE ? "PaymentFailed" : "PaymentSucceeded",
                                    mode == Mode.DELAYED ? 15 : 0);
                            if (mode == Mode.TIMEOUT || mode == Mode.DELAYED)
                                emit(event, "PaymentUnknown");
                            else {
                                report(event);
                                if (mode == Mode.DUPLICATE) report(event);
                            }
                        }
                        case "QueryPayment" -> report(event);
                        case "RefundPayment" -> {
                            if (db.update(
                                            "update payments set refunded=true where order_id=? and"
                                                + " outcome='PaymentSucceeded' and not refunded",
                                            event.orderId())
                                    == 1) emit(event, "PaymentRefunded");
                        }
                        default -> throw new IllegalArgumentException("Unknown payment command");
                    }
                });
    }

    private void report(SaleEvent event) {
        String outcome =
                db
                        .queryForList(
                                "select outcome from payments where order_id=? and"
                                    + " visible_at<=now()",
                                String.class,
                                event.orderId())
                        .stream()
                        .findFirst()
                        .orElse("PaymentUnknown");
        emit(event, outcome);
    }

    private void emit(SaleEvent event, String type) {
        events.enqueue("payment.events.v1", event.next(type, event.amountMinor()));
    }
}
