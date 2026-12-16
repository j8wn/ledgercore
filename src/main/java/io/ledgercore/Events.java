package io.ledgercore;

import java.time.Instant;
import java.util.UUID;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

final class Events {
    static final String CREATED = "lc.created.v1";
    static final String EVALUATE = "lc.evaluate.v1";
    static final String DECISION = "lc.decision.v1";
    static final String APPROVED = "lc.approved.v1";
    static final String RESULT = "lc.result.v1";
    static final String REVERSE = "lc.reverse.v1";
    static final String LIFECYCLE = "lc.lifecycle.v1";
    static final String DEAD = "lc.dead.v1";

    enum Type {
        CREATED(Events.CREATED), EVALUATE(Events.EVALUATE), DECISION(Events.DECISION),
        APPROVED(Events.APPROVED), RESULT(Events.RESULT), REVERSE(Events.REVERSE),
        LIFECYCLE(Events.LIFECYCLE);
        final String topic;
        Type(String topic) { this.topic = topic; }
    }

    record Transfer(UUID from, UUID to, long amountMinor, String currency, String location, String kind) {
        void validate() {
            boolean accounts = switch (kind == null ? "" : kind) {
                case "TRANSFER" -> from != null && to != null && !from.equals(to);
                case "DEPOSIT" -> from == null && to != null;
                case "WITHDRAWAL" -> from != null && to == null;
                default -> false;
            };
            if (!accounts || amountMinor <= 0 || amountMinor > 100_000_000_000L
                || !"USD".equals(currency) || location == null || !location.matches("[A-Z]{2}")) {
                throw ApiError.bad("INVALID_MOVEMENT");
            }
        }
    }

    record Payload(String owner, Transfer transfer, String state, String outcome, UUID postingId) { }

    static boolean accepts(String role,Type type) {
        return switch (role) {
            case "transaction" -> type == Type.CREATED || type == Type.DECISION || type == Type.RESULT;
            case "ledger" -> type == Type.APPROVED || type == Type.REVERSE;
            case "fraud" -> type == Type.EVALUATE;
            case "audit" -> type == Type.LIFECYCLE;
            default -> false;
        };
    }

    record Event(UUID eventId, Type type, int schemaVersion, UUID transactionId,
                 UUID correlationId, UUID causationId, Instant timestamp, String producer, Payload payload) {
        void validate(String topic, String key) {
            if (eventId == null || type == null || !type.topic.equals(topic) || schemaVersion != 1
                || transactionId == null || !transactionId.toString().equals(key) || timestamp == null
                || correlationId == null || producer == null || payload == null
                || payload.owner() == null || payload.owner().isBlank()) {
                throw new IllegalArgumentException("Invalid v1 envelope");
            }
            String expectedProducer = switch (type) {
                case DECISION -> "fraud";
                case RESULT -> "ledger";
                default -> "transaction";
            };
            if (!expectedProducer.equals(producer)) {
                throw new IllegalArgumentException("Unexpected producer");
            }
            switch (type) {
                case CREATED, EVALUATE, APPROVED -> {
                    try {
                        payload.transfer().validate();
                    } catch (ApiError | NullPointerException error) {
                        throw new IllegalArgumentException("Invalid movement payload", error);
                    }
                }
                case DECISION -> {
                    if (!java.util.Set.of("APPROVE", "REVIEW", "REJECT").contains(
                            java.util.Objects.toString(payload.outcome(), ""))) {
                        throw new IllegalArgumentException("Invalid decision outcome");
                    }
                }
                case RESULT, REVERSE -> {
                    if (payload.postingId() == null || (type == Type.RESULT && !java.util.Set.of(
                        "POSTED","ORIGINAL_UNAVAILABLE","ALREADY_REVERSED","INVALID_POSTING","PERIOD_CLOSED",
                        "ACCOUNT_UNAVAILABLE","CURRENCY_MISMATCH","INSUFFICIENT_FUNDS","BALANCE_LIMIT",
                        "POSTING_ID_CONFLICT").contains(java.util.Objects.toString(payload.outcome(), "")))) {
                        throw new IllegalArgumentException("Missing posting result data");
                    }
                }
                case LIFECYCLE -> {
                    if (payload.state() == null) throw new IllegalArgumentException("Missing lifecycle state");
                    State.valueOf(payload.state());
                }
            }
        }
    }

    private Events() {}
}

@Configuration
class Topics {
    @Bean
    @ConditionalOnProperty(name = "lc.role", havingValue = "transaction")
    KafkaAdmin.NewTopics ledgerTopics(@Value("${lc.partitions}") int partitions) {
        return new KafkaAdmin.NewTopics(java.util.stream.Stream.of(Events.CREATED, Events.EVALUATE,
            Events.DECISION, Events.APPROVED, Events.RESULT, Events.REVERSE, Events.LIFECYCLE, Events.DEAD)
            .map(name -> TopicBuilder.name(name).partitions(partitions).replicas(1).build())
            .toArray(org.apache.kafka.clients.admin.NewTopic[]::new));
    }
}
