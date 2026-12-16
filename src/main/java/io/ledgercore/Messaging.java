package io.ledgercore;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.tracing.Tracer;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import org.springframework.beans.factory.ObjectProvider;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.util.backoff.ExponentialBackOff;

interface EventHandler {
    void handle(Events.Event event);
}

@Component
@ConditionalOnExpression("'${lc.role}' != 'gateway' && '${lc.role}' != 'monitoring'")
class Messaging {
    private final JdbcClient sql;
    private final TransactionTemplate tx;
    private final ObjectProvider<EventHandler> handlers;
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper json;
    private final MeterRegistry metrics;
    private final Tracer tracer;
    private final EventIntegrity integrity;
    private final String role;
    private long retryAt;
    private int failures;

    Messaging(JdbcClient sql, TransactionTemplate tx, ObjectProvider<EventHandler> handlers,
              KafkaTemplate<String, String> kafka, ObjectMapper json, MeterRegistry metrics,
              Tracer tracer, EventIntegrity integrity, @Value("${lc.role}") String role) {
        this.sql = sql;
        this.tx = tx;
        this.handlers = handlers;
        this.kafka = kafka;
        this.json = json;
        this.metrics = metrics;
        this.tracer = tracer;
        this.integrity = integrity;
        this.role = role;
    }

    String encode(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (JsonProcessingException error) {
            throw new IllegalStateException("Cannot serialize internal record", error);
        }
    }

    void emit(Events.Type type, UUID id, UUID correlation, UUID cause, Events.Payload payload) {
        var e = new Events.Event(UUID.randomUUID(), type, 1, id, correlation, cause, Instant.now(), role, payload);
        var span = tracer.currentSpan();
        String traceparent = span == null ? null : "00-" + span.context().traceId() + "-"
            + span.context().spanId() + (Boolean.TRUE.equals(span.context().sampled()) ? "-01" : "-00");
        sql.sql("""
            INSERT INTO outbox(event_id,transaction_id,topic,body,traceparent) VALUES (:id,:tx,:topic,:body,:trace)
            """).param("id", e.eventId()).param("tx", id).param("topic", type.topic)
            .param("body", encode(e)).param("trace", traceparent).update();
    }

    @KafkaListener(topics = "#{' ${lc.listen}'.trim().split(',')}")
    void consume(ConsumerRecord<String, String> raw) {
        Events.Event event;
        try {
            if (!integrity.verifies(raw.topic(),raw.key(),raw.value(),raw.headers().lastHeader(EventIntegrity.HEADER))) {
                throw new IllegalArgumentException("Missing or invalid workflow signature");
            }
            event = json.readValue(raw.value(), Events.Event.class);
            if (event == null) throw new IllegalArgumentException("Missing envelope");
            event.validate(raw.topic(), raw.key());
            if (!Events.accepts(role,event.type())) throw new IllegalArgumentException("Unexpected workflow input for role");
        } catch (JsonProcessingException | IllegalArgumentException error) {
            throw new MalformedEvent(error);
        }

        Header parent = raw.headers().lastHeader("lc-traceparent");
        io.micrometer.tracing.Span linkedSpan = null;
        if (parent != null) {
            String value = new String(parent.value(), StandardCharsets.US_ASCII);
            if (value.matches("00-[0-9a-f]{32}-[0-9a-f]{16}-0[01]")
                    && !value.substring(3,35).equals("0".repeat(32))
                    && !value.substring(36,52).equals("0".repeat(16))) {
                var parts = value.split("-");
                var context = tracer.traceContextBuilder().traceId(parts[1]).spanId(parts[2])
                    .sampled(parts[3].equals("01")).build();
                linkedSpan = tracer.spanBuilder().setParent(context).name("ledgercore.consume").start();
            }
        }
        try (var ignored = tracer.withSpan(linkedSpan == null ? tracer.currentSpan() : linkedSpan)) {
            tx.executeWithoutResult(status -> {
                String fingerprint = TransactionStore.hash(encode(event));
                int inserted = sql.sql("INSERT INTO inbox(event_id,fingerprint) VALUES (?,?) ON CONFLICT DO NOTHING")
                    .params(event.eventId(),fingerprint).update();
                if (inserted == 0) {
                    boolean matches = sql.sql("""
                        SELECT fingerprint IS NULL OR fingerprint=? FROM inbox WHERE event_id=?
                        """).params(fingerprint,event.eventId()).query(Boolean.class).single();
                    if (!matches) throw new MalformedEvent(new IllegalArgumentException("Conflicting event identity"));
                    metrics.counter("ledgercore.event.duplicate").increment();
                    return;
                }
                handlers.forEach(handler -> handler.handle(event));
            });
        } catch (RuntimeException error) {
            if (linkedSpan != null) linkedSpan.error(error);
            throw error;
        } finally {
            if (linkedSpan != null) linkedSpan.end();
        }
    }

    @Scheduled(fixedDelayString = "${lc.outbox-interval-ms:75}")
    void relay() {
        if (System.currentTimeMillis() < retryAt || role.equals("audit")) return;
        try {
            tx.executeWithoutResult(status -> {
                var pending = sql.sql("""
                    SELECT o.sequence,o.transaction_id,o.topic,o.body,o.traceparent FROM outbox o
                    WHERE o.published_at IS NULL AND NOT EXISTS (
                        SELECT 1 FROM outbox earlier WHERE earlier.transaction_id=o.transaction_id
                        AND earlier.published_at IS NULL AND earlier.sequence<o.sequence)
                    ORDER BY o.sequence LIMIT 64 FOR UPDATE OF o SKIP LOCKED
                    """).query().listOfRows();
                var sends = pending.stream().map(this::send).toList();
                try {
                    java.util.concurrent.CompletableFuture.allOf(
                        sends.toArray(java.util.concurrent.CompletableFuture[]::new)).get(9, TimeUnit.SECONDS);
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    throw new IllegalStateException("Outbox interrupted", error);
                } catch (java.util.concurrent.ExecutionException | java.util.concurrent.TimeoutException error) {
                    throw new IllegalStateException("Outbox delivery not confirmed", error);
                }
                for (var row : pending) {
                    sql.sql("UPDATE outbox SET published_at=now() WHERE sequence=?")
                        .param(row.get("sequence")).update();
                }
            });
            failures = 0;
        } catch (RuntimeException error) {
            long ceiling = Math.min(30_000L, 250L << Math.min(failures++, 7));
            retryAt = System.currentTimeMillis() + ThreadLocalRandom.current().nextLong(ceiling / 2, ceiling + 1);
            metrics.counter("ledgercore.outbox.retry").increment();
        }
    }

    private java.util.concurrent.CompletableFuture<?> send(Map<String, Object> row) {
        var headers = new RecordHeaders();
        if (row.get("traceparent") instanceof String parent) {
            headers.add("lc-traceparent", parent.getBytes(StandardCharsets.US_ASCII));
        }
        String topic = (String) row.get("topic");
        String key = row.get("transaction_id").toString();
        String body = (String) row.get("body");
        headers.add(EventIntegrity.HEADER,integrity.sign(topic,key,body));
        return kafka.send(new ProducerRecord<>(topic, null, key, body, headers));
    }

    static class MalformedEvent extends RuntimeException {
        MalformedEvent(Throwable cause) { super("Invalid event envelope", cause); }
    }
}

@Configuration
class KafkaRecovery {
    @Bean
    DefaultErrorHandler errorHandler(KafkaTemplate<String, String> kafka, MeterRegistry metrics) {
        var deadLetter = new DeadLetterPublishingRecoverer(kafka,
            (record, error) -> new TopicPartition(Events.DEAD, -1));
        deadLetter.setFailIfSendResultIsError(true);
        var backoff = new ExponentialBackOff(300L, 2);
        backoff.setMaxInterval(5_000);
        backoff.setMaxElapsedTime(30_000);
        var handler = new DefaultErrorHandler(deadLetter, backoff);
        handler.setBackOffFunction((record,error) -> backoffFor(error,backoff));
        handler.setRetryListeners((record,error,attempt) -> {
            if (StorageFailures.retryable(error)) metrics.counter("ledgercore.event.infrastructure_retry").increment();
        });
        return handler;
    }

    static org.springframework.util.backoff.BackOff backoffFor(Throwable error, ExponentialBackOff backoff) {
        for (Throwable cause = error; cause != null; cause = cause.getCause()) {
            if (cause instanceof Messaging.MalformedEvent) {
                return new org.springframework.util.backoff.FixedBackOff(200L,2L);
            }
        }
        if (StorageFailures.retryable(error)) {
            return () -> () -> ThreadLocalRandom.current().nextLong(1_000,5_001);
        }
        return () -> {
            var execution = backoff.start();
            return () -> {
                long interval = execution.nextBackOff();
                return interval == org.springframework.util.backoff.BackOffExecution.STOP ? interval
                    : ThreadLocalRandom.current().nextLong(interval / 2,interval + 1);
            };
        };
    }

}
