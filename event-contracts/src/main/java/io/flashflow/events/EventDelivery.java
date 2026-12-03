package io.flashflow.events;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

@Component
@EnableScheduling
public class EventDelivery {
    private final JdbcTemplate db;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper json;

    public EventDelivery(JdbcTemplate db, KafkaTemplate<String, String> kafka, ObjectMapper json) {
        this.db = db;
        this.kafka = kafka;
        this.json = json;
    }

    @Transactional(propagation = Propagation.MANDATORY)
    public void enqueue(String topic, SaleEvent event) {
        try {
            var carrier = new java.util.HashMap<String, String>();
            io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator.getInstance()
                    .inject(
                            io.opentelemetry.context.Context.current(),
                            carrier,
                            java.util.Map::put);
            db.update(
                    "insert into outbox(event_id,order_id,topic,payload,traceparent) values"
                        + " (?,?,?,?,?)",
                    event.eventId(),
                    event.orderId(),
                    topic,
                    json.writeValueAsString(event),
                    carrier.get("traceparent"));
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Invalid event", e);
        }
    }

    @Transactional
    public void consume(String payload, Consumer<SaleEvent> handler)
            throws JsonProcessingException {
        SaleEvent event = json.readValue(payload, SaleEvent.class);
        if (event.schemaVersion() != 1)
            throw new IllegalArgumentException("Unsupported schema version");
        try (var context =
                org.slf4j.MDC.putCloseable(
                        "correlationId",
                        java.util.Objects.requireNonNullElse(
                                event.correlationId(), event.orderId().toString()))) {
            if (db.update(
                            "insert into processed_events(event_id) values (?) on conflict do"
                                + " nothing",
                            event.eventId())
                    == 1) handler.accept(event);
        }
    }

    @Scheduled(fixedDelayString = "${outbox.delay-ms:100}")
    @Transactional(rollbackFor = Exception.class)
    public void publish() throws Exception {
        var rows =
                db.queryForList(
                        """
select sequence_id,order_id,topic,payload,traceparent from outbox where published_at is null
order by sequence_id limit 32 for update skip locked
""");
        for (var row : rows) {
            String payload = (String) row.get("payload");
            String id = row.get("order_id").toString();
            var record =
                    new org.apache.kafka.clients.producer.ProducerRecord<String, String>(
                            (String) row.get("topic"), id, payload);
            record.headers()
                    .add(
                            "correlationId",
                            json.readTree(payload)
                                    .path("correlationId")
                                    .asText(id)
                                    .getBytes(java.nio.charset.StandardCharsets.UTF_8));
            if (row.get("traceparent") instanceof String parent)
                record.headers()
                        .add(
                                "traceparent",
                                parent.getBytes(java.nio.charset.StandardCharsets.US_ASCII));
            kafka.send(record).get(12, TimeUnit.SECONDS);
            db.update(
                    "update outbox set published_at=now() where sequence_id=?",
                    row.get("sequence_id"));
        }
    }
}
