package io.ledgercore;

import static org.assertj.core.api.Assertions.*;
import java.time.Instant;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class RulesTest {
    @Test
    void brokenJdbcConnectionDuringRollbackProducesRetryableServiceUnavailable() {
        var request = new org.springframework.mock.web.MockHttpServletRequest();
        UUID correlation = UUID.randomUUID();
        request.setAttribute(Security.CORRELATION,correlation);
        var advice = new ApiErrors();
        var disconnected = new org.springframework.transaction.TransactionSystemException("JDBC rollback failed",
            new java.sql.SQLException("Connection is closed","08003"));
        var response = advice.transactionOutcome(disconnected,request);
        assertThat(response.getStatusCode().value()).isEqualTo(503);
        assertThat(response.getBody()).isEqualTo(java.util.Map.of(
            "code","TEMPORARILY_UNAVAILABLE","correlationId",correlation));
        var violated = new org.springframework.transaction.TransactionSystemException("JDBC commit failed",
            new java.sql.SQLException("Check constraint was violated","23514"));
        assertThat(advice.transactionOutcome(violated,request).getStatusCode().value()).isEqualTo(500);
    }
    @Test
    void financialWorkflowAuthenticationBindsTheTopicKeyAndExactBody() {
        var integrity = new EventIntegrity("independent-test-workflow-key-contains-more-than-32");
        String key = UUID.randomUUID().toString();
        byte[] proof = integrity.sign(Events.APPROVED,key,"event body");
        var header = new org.apache.kafka.common.header.internals.RecordHeader(EventIntegrity.HEADER,proof);
        assertThat(integrity.verifies(Events.APPROVED,key,"event body",header)).isTrue();
        assertThat(integrity.verifies(Events.REVERSE,key,"event body",header)).isFalse();
        assertThat(integrity.verifies(Events.APPROVED,UUID.randomUUID().toString(),"event body",header)).isFalse();
        assertThat(integrity.verifies(Events.APPROVED,key,"different body",header)).isFalse();
        assertThat(integrity.verifies(Events.APPROVED,key,"event body",null)).isFalse();
        assertThat(Events.accepts("ledger",Events.Type.EVALUATE)).isFalse();
        assertThat(Events.accepts("ledger",Events.Type.APPROVED)).isTrue();
    }

    @Test
    void databaseDisruptionCannotRunOutOfRetryAttemptsButPoisonCan() {
        var normal = new org.springframework.util.backoff.ExponentialBackOff(300,2);
        normal.setMaxElapsedTime(30_000);
        var transientFailure = KafkaRecovery.backoffFor(
            new RuntimeException(new java.sql.SQLException("lock wait","55P03")),normal).start();
        for (int attempt=0;attempt<120;attempt++) assertThat(transientFailure.nextBackOff()).isBetween(1_000L,5_000L);
        var poison = KafkaRecovery.backoffFor(new Messaging.MalformedEvent(new IllegalArgumentException()),normal).start();
        assertThat(poison.nextBackOff()).isEqualTo(200);
        assertThat(poison.nextBackOff()).isEqualTo(200);
        assertThat(poison.nextBackOff()).isEqualTo(org.springframework.util.backoff.BackOffExecution.STOP);
    }
    @Test
    void workflowRequiresRiskAndPostingBeforeCompletion() {
        assertThat(State.RECEIVED.allows(State.COMPLETED)).isFalse();
        assertThat(State.RISK_PENDING.allows(State.PROCESSING)).isFalse();
        assertThat(State.REVIEW_REQUIRED.allows(State.RISK_APPROVED)).isTrue();
        assertThat(State.PROCESSING.allows(State.POSTED)).isTrue();
        assertThat(State.POSTED.allows(State.COMPLETED)).isTrue();
        assertThat(State.REVERSED.allows(State.COMPLETED)).isFalse();
    }

    @Test
    void fraudReturnsExplainableDecision() {
        var request = new Events.Transfer(UUID.randomUUID(), UUID.randomUUID(), 2_000_000, "USD", "GB", "TRANSFER");
        var assessment = FraudRules.assess(request, new FraudRules.Baseline(0, 0, 0, 0));
        assertThat(assessment.decision()).isEqualTo("REJECT");
        assertThat(assessment.reasons()).containsExactly("HIGH_AMOUNT", "UNUSUAL_LOCATION");
        assertThat(assessment.score()).isEqualTo(100);
    }

    @Test
    void movementRejectsCrossCurrencyAndNonpositiveAmounts() {
        UUID from = UUID.randomUUID(), to = UUID.randomUUID();
        assertThatThrownBy(() -> new Events.Transfer(from,to,0,"USD","US","TRANSFER").validate())
            .isInstanceOf(ApiError.class);
        assertThatThrownBy(() -> new Events.Transfer(from,to,10,"EUR","US","TRANSFER").validate())
            .isInstanceOf(ApiError.class);
        assertThatThrownBy(() -> new Events.Transfer(from,from,10,"USD","US","TRANSFER").validate())
            .isInstanceOf(ApiError.class);
        new Events.Transfer(from,to,10,"USD","US","TRANSFER").validate();
    }

    @Test
    void unknownEventVersionAndWrongPartitionKeyAreRejected() {
        UUID id = UUID.randomUUID();
        var request = new Events.Transfer(UUID.randomUUID(), UUID.randomUUID(), 100, "USD", "US", "TRANSFER");
        var payload = new Events.Payload("owner", request, null, null, null);
        var e = new Events.Event(UUID.randomUUID(), Events.Type.EVALUATE, 1, id, UUID.randomUUID(), null,
            Instant.now(), "transaction", payload);
        e.validate(Events.EVALUATE,id.toString());
        assertThatThrownBy(() -> e.validate(Events.EVALUATE, UUID.randomUUID().toString()))
            .isInstanceOf(IllegalArgumentException.class);
        var future = new Events.Event(e.eventId(), e.type(), 2, id, e.correlationId(), null,
            e.timestamp(), e.producer(), payload);
        assertThatThrownBy(() -> future.validate(Events.EVALUATE,id.toString()))
            .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void customerCannotPerformStaffOrAnalystActions() {
        var now = Instant.now();
        var jwt = org.springframework.security.oauth2.jwt.Jwt.withTokenValue("test").header("alg","HS256")
            .subject("customer").issuedAt(now).expiresAt(now.plusSeconds(60))
            .claim("roles",java.util.List.of("CUSTOMER")).build();
        assertThatThrownBy(() -> Security.requireStaff(jwt)).isInstanceOf(ApiError.class);
        assertThatThrownBy(() -> Security.requireFraud(jwt)).isInstanceOf(ApiError.class);
    }
}
