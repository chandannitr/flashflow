package io.flashflow.payment;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;

import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.util.*;

@RestController
public class Payments {
    private final JdbcTemplate db;

    public Payments(JdbcTemplate db) {
        this.db = db;
    }

    public record Callback(
            @NotNull UUID orderId,
            @NotNull String outcome,
            @Positive long amountMinor) {
        public boolean isValid() {
            return "PaymentSucceeded".equals(outcome) || "PaymentFailed".equals(outcome);
        }
    }

    @PostMapping("/v1/admin/payments/callback")
    @ResponseStatus(HttpStatus.ACCEPTED)
    public Map<String, String> callback(@Valid @RequestBody Callback callback) {
        if (!callback.isValid()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Invalid outcome");
        }
        int updated = db.update(
                """
                insert into payments(order_id, amount_minor, outcome, visible_at, refunded)
                values (?, ?, ?, now(), false)
                on conflict (order_id) do nothing
                """,
                callback.orderId(), callback.amountMinor(), callback.outcome());
        if (updated == 0 && !Boolean.TRUE.equals(db.queryForObject(
                "select outcome=? and amount_minor=? from payments where order_id=?",Boolean.class,
                callback.outcome(),callback.amountMinor(),callback.orderId()))) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Payment already processed");
        }
        return Map.of("status", "accepted");
    }

    @GetMapping("/v1/payments/{orderId}")
    public Map<String, Object> status(@PathVariable UUID orderId) {
        var row = db.queryForList(
                "select outcome, amount_minor, visible_at, refunded from payments where order_id=?",
                orderId)
                .stream().findFirst()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
        return Map.of(
                "orderId", orderId,
                "outcome", row.get("outcome"),
                "amountMinor", row.get("amount_minor"),
                "visibleAt", row.get("visible_at"),
                "refunded", row.get("refunded"));
    }
}