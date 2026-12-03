package io.flashflow.inventory;

import io.micrometer.core.instrument.*;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

@Component
public class BusinessMetrics {
    public BusinessMetrics(MeterRegistry registry, JdbcTemplate db) {
        gauge(
                registry,
                db,
                "flashflow_inventory_available",
                "select coalesce(sum(available),0) from sales");
        gauge(
                registry,
                db,
                "flashflow_inventory_reserved",
                "select coalesce(sum(reserved),0) from sales");
        gauge(registry, db, "flashflow_inventory_sold", "select coalesce(sum(sold),0) from sales");
        gauge(
                registry,
                db,
                "flashflow_inventory_invariant_violations",
                "select count(*) from sales where available::bigint+reserved+sold<>total");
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
