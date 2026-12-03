package io.flashflow.payment;

import io.micrometer.core.instrument.*;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
public class BusinessMetrics {
    public BusinessMetrics(MeterRegistry registry, JdbcTemplate db) {
        gauge(
                registry,
                db,
                "flashflow_payments_succeeded",
                "select count(*) from payments where outcome='PaymentSucceeded'");
        gauge(
                registry,
                db,
                "flashflow_payments_failed",
                "select count(*) from payments where outcome='PaymentFailed'");
        gauge(
                registry,
                db,
                "flashflow_payments_refunded",
                "select count(*) from payments where refunded");
        gauge(
                registry,
                db,
                "flashflow_outbox_pending",
                "select count(*) from outbox where published_at is null");
        gauge(
                registry,
                db,
                "flashflow_outbox_oldest_seconds",
                "select coalesce(extract(epoch from now()-min(created_at)),0) from outbox where"
                    + " published_at is null");
    }

    private void gauge(MeterRegistry registry, JdbcTemplate db, String name, String query) {
        Gauge.builder(name, db, jdbc -> jdbc.queryForObject(query, Double.class))
                .register(registry);
    }
}
