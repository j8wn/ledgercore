package io.ledgercore;

import java.util.ArrayList;
import java.util.List;

final class FraudRules {
    static final String VERSION = "rules-1";
    record Baseline(long recentCount, long recentRecipients, long historicalAverage, long recipientSeen) {}
    record Assessment(int score, List<String> reasons, String decision) {}

    static Assessment assess(Events.Transfer request, Baseline base) {
        List<String> reasons = new ArrayList<>();
        int score = 0;
        if (request.amountMinor() >= 1_000_000) { reasons.add("HIGH_AMOUNT"); score += 60; }
        if (base.recentCount() >= 20) { reasons.add("HIGH_VELOCITY"); score += 25; }
        if (base.recentRecipients() >= 8 && base.recipientSeen() == 0 && request.to() != null) {
            reasons.add("NEW_RECIPIENT_FANOUT");
            score += 25;
        }
        if (!"US".equals(request.location())) { reasons.add("UNUSUAL_LOCATION"); score += 40; }
        if (base.historicalAverage() > 0 && request.amountMinor() > 5 * base.historicalAverage()
                && request.amountMinor() >= 100_000) {
            reasons.add("SPEND_DEVIATION");
            score += 35;
        }
        return new Assessment(Math.min(score, 100), List.copyOf(reasons),
            score >= 90 ? "REJECT" : score >= 55 ? "REVIEW" : "APPROVE");
    }

    private FraudRules() {}
}
