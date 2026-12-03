package io.flashflow.order;

import io.flashflow.events.*;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;

import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.util.*;

@RestController
public class Orders {
    private final JdbcTemplate db;
    private final EventDelivery events;
    private final StringRedisTemplate redis;
    private final DefaultRedisScript<Long> redeem = new DefaultRedisScript<>();

    public Orders(JdbcTemplate db, EventDelivery events, StringRedisTemplate redis) {
        this.db = db;
        this.events = events;
        this.redis = redis;
        redeem.setLocation(new ClassPathResource("redeem.lua"));
        redeem.setResultType(Long.class);
    }

    public record Request(@NotNull UUID saleId, @Min(1) @Max(1000) int quantity) {}

    public record Result(UUID orderId, String status, String statusUrl) {}

    @PostMapping("/v1/orders")
    @ResponseStatus(HttpStatus.ACCEPTED)
    @Transactional
    public Result create(
            @AuthenticationPrincipal Jwt jwt,
            @RequestHeader("Idempotency-Key") String key,
            @RequestHeader("X-Admission-Token") UUID token,
            @Valid @RequestBody Request request) {
        if (key.isBlank() || key.length() > 128)
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        UUID id = UUID.randomUUID();
        int created =
                db.update(
                        """
insert into orders(id,subject,sale_id,request_key,quantity,status) values (?,?,?,?,?,'PENDING')
on conflict(subject,sale_id) do nothing
""",
                        id,
                        jwt.getSubject(),
                        request.saleId(),
                        key,
                        request.quantity());
        if (created == 0) {
            var existing =
                    db.queryForMap(
                            "select * from orders where subject=? and sale_id=?",
                            jwt.getSubject(),
                            request.saleId());
            if (!key.equals(existing.get("request_key"))
                    || !Integer.valueOf(request.quantity()).equals(existing.get("quantity")))
                throw new ResponseStatusException(
                        HttpStatus.CONFLICT,
                        "An order already exists with different request details");
            return result((UUID) existing.get("id"), (String) existing.get("status"));
        }
        try {
            Long ok =
                    redis.execute(
                            redeem,
                            List.of("ff:{" + request.saleId() + "}:token:" + token),
                            jwt.getSubject(),
                            request.quantity() + "/" + key);
            if (!Long.valueOf(1).equals(ok))
                throw new ResponseStatusException(HttpStatus.FORBIDDEN, "Invalid admission");
        } catch (org.springframework.dao.DataAccessException unavailable) {
            throw new ResponseStatusException(
                    HttpStatus.SERVICE_UNAVAILABLE, "Admission unavailable", unavailable);
        }
        events.enqueue(
                "inventory.commands.v1",
                SaleEvent.reserve(id, request.saleId(), request.quantity()));
        return result(id, "PENDING");
    }

    @GetMapping("/v1/orders/{id}")
    public Result get(@PathVariable UUID id, @AuthenticationPrincipal Jwt jwt) {
        String status =
                db
                        .queryForList(
                                "select status from orders where id=? and subject=?",
                                String.class,
                                id,
                                jwt.getSubject())
                        .stream()
                        .findFirst()
                        .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
        return result(id, status);
    }

    private Result result(UUID id, String status) {
        return new Result(id, status, "/v1/orders/" + id);
    }
}
