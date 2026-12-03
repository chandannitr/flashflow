package io.flashflow.order;

import io.micrometer.core.instrument.*;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
public class BusinessMetrics {
    public BusinessMetrics(MeterRegistry registry, JdbcTemplate db) {
        gauge(
                registry,
                db,
                "flashflow_orders_confirmed",
                "select count(*) from orders where status='CONFIRMED'");
        gauge(
                registry,
                db,
                "flashflow_orders_cancelled",
                "select count(*) from orders where status='CANCELLED'");
        gauge(
                registry,
                db,
                "flashflow_saga_stuck",
                "select count(*) from orders where status not in"
                    + " ('CONFIRMED','CANCELLED','REFUNDED') and (updated_at < now()-interval '2"
                    + " minutes' or retries>20)");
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
