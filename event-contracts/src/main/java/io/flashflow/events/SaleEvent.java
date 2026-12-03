package io.flashflow.events;

import java.time.Instant;
import java.util.UUID;

public record SaleEvent(
        int schemaVersion,
        UUID eventId,
        UUID causationId,
        UUID orderId,
        UUID saleId,
        int quantity,
        long amountMinor,
        String type,
        Instant occurredAt,
        String correlationId) {
    public static SaleEvent reserve(UUID orderId, UUID saleId, int quantity) {
        return new SaleEvent(
                1,
                UUID.randomUUID(),
                null,
                orderId,
                saleId,
                quantity,
                0,
                "ReserveInventory",
                Instant.now(),
                java.util.Objects.requireNonNullElse(
                        org.slf4j.MDC.get("correlationId"), orderId.toString()));
    }

    public SaleEvent next(String nextType, long amount) {
        return new SaleEvent(
                1,
                UUID.randomUUID(),
                eventId,
                orderId,
                saleId,
                quantity,
                amount,
                nextType,
                Instant.now(),
                correlationId == null ? orderId.toString() : correlationId);
    }
}
