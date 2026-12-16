package io.ledgercore;

import java.util.Set;

enum State {
    RECEIVED, VALIDATED, RISK_PENDING, RISK_APPROVED, REVIEW_REQUIRED, PROCESSING,
    POSTED, COMPLETED, REJECTED, FAILED, REVERSAL_PENDING, REVERSED;

    boolean allows(State next) {
        return switch (this) {
            case RECEIVED -> next == VALIDATED;
            case VALIDATED -> next == RISK_PENDING;
            case RISK_PENDING -> Set.of(RISK_APPROVED, REVIEW_REQUIRED, REJECTED).contains(next);
            case REVIEW_REQUIRED -> next == RISK_APPROVED || next == REJECTED;
            case RISK_APPROVED -> next == PROCESSING;
            case PROCESSING -> next == POSTED || next == FAILED;
            case POSTED -> next == COMPLETED;
            case COMPLETED -> next == REVERSAL_PENDING;
            case REVERSAL_PENDING -> next == REVERSED || next == COMPLETED;
            default -> false;
        };
    }
}
