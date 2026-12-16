package io.ledgercore;

import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.stereotype.Component;

@Component
@ConditionalOnProperty(name = "lc.role", havingValue = "ledger")
class LedgerConsumer implements EventHandler {
    private final LedgerStore ledger;
    private final Messaging bus;
    private final MeterRegistry metrics;

    LedgerConsumer(LedgerStore ledger, Messaging bus, MeterRegistry metrics) {
        this.ledger = ledger;
        this.bus = bus;
        this.metrics = metrics;
    }

    @Override
    public void handle(Events.Event event) {
        var payload = event.payload();
        var posting = event.type() == Events.Type.REVERSE ? payload.postingId() : event.transactionId();
        String result = metrics.timer("ledgercore.ledger.posting_sql").record(() -> {
            if (event.type() == Events.Type.REVERSE) {
                return ledger.post(posting, "REVERSAL", null, null, 0, payload.owner(), event.transactionId());
            }
            var transfer = payload.transfer();
            return ledger.post(posting, transfer.kind(),
                transfer.from() == null ? LedgerStore.CASH : transfer.from(),
                transfer.to() == null ? LedgerStore.CASH : transfer.to(),
                transfer.amountMinor(), payload.owner(), null);
        });
        bus.emit(Events.Type.RESULT, event.transactionId(), event.correlationId(), event.eventId(),
            new Events.Payload(payload.owner(), null, null, result, posting));
        org.springframework.transaction.support.TransactionSynchronizationManager.registerSynchronization(
            new org.springframework.transaction.support.TransactionSynchronization() {
                @Override public void afterCommit() {
                    metrics.counter("ledgercore.ledger.result", "outcome", result).increment();
                }
            });
    }
}
