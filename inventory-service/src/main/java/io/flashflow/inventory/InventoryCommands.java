package io.flashflow.inventory;

import io.flashflow.events.*;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class InventoryCommands {
    private final EventDelivery events;
    private final JdbcTemplate db;

    public InventoryCommands(EventDelivery events, JdbcTemplate db) {
        this.events = events;
        this.db = db;
    }

    @KafkaListener(topics = "inventory.commands.v1")
    public void receive(String message) throws Exception {
        events.consume(
                message,
                event -> {
                    switch (event.type()) {
                        case "ReserveInventory" -> reserve(event);
                        case "CommitInventory" -> finish(event, true);
                        case "ReleaseInventory" -> finish(event, false);
                        default -> throw new IllegalArgumentException("Unknown inventory command");
                    }
                });
    }

    private void reserve(SaleEvent event) {
        int quantity = event.quantity();
        if (quantity <= 0 || quantity > 1000)
            throw new IllegalArgumentException("Invalid quantity");
        if (db.update(
                        """
                        insert into reservation_attempts(order_id,sale_id,quantity) values (?,?,?)
                        on conflict (order_id) do nothing
                        """,
                        event.orderId(),
                        event.saleId(),
                        quantity)
                == 0) return;
        var amounts =
                db.queryForList(
                        """
                        update sales set available=available-?, reserved=reserved+?
                        where id=? and available>=? and now()>=opens_at and now()<closes_at
                        returning price_minor * ? as amount
                        """,
                        Long.class,
                        quantity,
                        quantity,
                        event.saleId(),
                        quantity,
                        quantity);
        if (amounts.isEmpty()) {
            events.enqueue("inventory.events.v1", event.next("InventoryRejected", 0));
            return;
        }
        long amount = amounts.getFirst();
        db.update(
                """
                insert into reservations(order_id,sale_id,quantity,amount_minor,state)
                values (?,?,?,?,'RESERVED')
                """,
                event.orderId(),
                event.saleId(),
                quantity,
                amount);
        events.enqueue("inventory.events.v1", event.next("InventoryReserved", amount));
    }

    private void finish(SaleEvent event, boolean commit) {
        var changed =
                db.queryForList(
                        """
                        update reservations set state=? where order_id=? and state='RESERVED'
                        returning sale_id,quantity
                        """,
                        commit ? "COMMITTED" : "RELEASED",
                        event.orderId());
        if (changed.isEmpty()) return;
        var row = changed.getFirst();
        String destination = commit ? "sold" : "available";
        db.update(
                "update sales set reserved=reserved-?, "
                        + destination
                        + "="
                        + destination
                        + "+? where id=?",
                row.get("quantity"),
                row.get("quantity"),
                row.get("sale_id"));
        events.enqueue(
                "inventory.events.v1",
                event.next(
                        commit ? "InventoryCommitted" : "InventoryReleased", event.amountMinor()));
    }
}
