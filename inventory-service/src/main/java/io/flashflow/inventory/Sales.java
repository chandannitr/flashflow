package io.flashflow.inventory;

import jakarta.validation.Valid;
import jakarta.validation.constraints.*;

import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.time.OffsetDateTime;
import java.util.Map;
import java.util.UUID;

@RestController
public class Sales {
    private final JdbcTemplate db;

    public Sales(JdbcTemplate db) {
        this.db = db;
    }

    public record Sale(
            @NotBlank @Size(max = 200) String product,
            @NotNull OffsetDateTime opensAt,
            @NotNull OffsetDateTime closesAt,
            @Positive int quantity,
            @Positive @Max(1000000000000L) long priceMinor) {}

    @PostMapping("/v1/admin/sales")
    @ResponseStatus(HttpStatus.CREATED)
    public Map<String, UUID> create(@Valid @RequestBody Sale sale) {
        if (!sale.closesAt().isAfter(sale.opensAt()))
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST);
        UUID id = UUID.randomUUID();
        db.update(
                """
                insert into sales(id,product,opens_at,closes_at,price_minor,total,available)
                values (?,?,?,?,?,?,?)
                """,
                id,
                sale.product(),
                sale.opensAt(),
                sale.closesAt(),
                sale.priceMinor(),
                sale.quantity(),
                sale.quantity());
        return Map.of("saleId", id);
    }

    @io.flashflow.starter.RateLimit(policy = "catalog", key = "#user.subject")
    @GetMapping("/v1/sales/{id}")
    public Map<String, Object> details(
            @PathVariable UUID id,
            @org.springframework.security.core.annotation.AuthenticationPrincipal
                    org.springframework.security.oauth2.jwt.Jwt user) {
        return db
                .queryForList(
                        """
select *, now() >= opens_at and now() < closes_at as open from sales where id=?
""",
                        id)
                .stream()
                .findFirst()
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }
}
