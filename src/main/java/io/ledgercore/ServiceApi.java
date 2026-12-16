package io.ledgercore;

import jakarta.servlet.http.HttpServletRequest;
import java.net.URI;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.client.RestClient;

@RestController
@RequestMapping("/api/v1/transactions")
@ConditionalOnProperty(name = "lc.role", havingValue = "transaction")
class TransactionApi {
    private final TransactionStore store;

    TransactionApi(TransactionStore store) { this.store = store; }

    @PostMapping
    ResponseEntity<?> submit(@AuthenticationPrincipal Jwt jwt, HttpServletRequest req,
        @RequestHeader("Idempotency-Key") String key, @RequestBody Events.Transfer movement) {
        movement.validate();
        if (movement.kind().equals("DEPOSIT")) Security.requireStaff(jwt);
        UUID id = store.submit(jwt.getSubject(), Security.key(key), Security.correlation(req), movement);
        return ResponseEntity.accepted().location(URI.create("/api/v1/transactions/" + id))
            .body(Map.of("transactionId", id));
    }

    @GetMapping("/{id}")
    Map<String,Object> get(@AuthenticationPrincipal Jwt jwt, @PathVariable UUID id) {
        return store.get(id, jwt.getSubject(), Security.staff(jwt));
    }

    @GetMapping
    List<Map<String,Object>> list(@AuthenticationPrincipal Jwt jwt,
        @RequestParam(required = false) String state, @RequestParam(defaultValue = "40") int limit,
        @RequestParam(defaultValue = "0") int offset) {
        return store.recent(jwt.getSubject(), Security.staff(jwt), state, Security.limit(limit), Security.offset(offset));
    }

    @GetMapping("/pending")
    Map<String,Long> pending(@AuthenticationPrincipal Jwt jwt) {
        Security.requireStaff(jwt);
        return Map.of("pending", store.pendingCount());
    }

    @PostMapping("/{id}/reverse")
    ResponseEntity<?> reverse(@AuthenticationPrincipal Jwt jwt, HttpServletRequest req, @PathVariable UUID id,
                               @RequestHeader("Idempotency-Key") String key) {
        Security.requireStaff(jwt);
        UUID posting = store.reverse(id, jwt.getSubject(), Security.key(key), Security.correlation(req));
        return ResponseEntity.accepted().location(URI.create("/api/v1/transactions/" + id + "/reversals/" + posting))
            .body(Map.of("transactionId", id, "reversalId", posting));
    }

    @GetMapping("/{id}/reversals/{posting}")
    Map<String,Object> reversal(@AuthenticationPrincipal Jwt jwt, @PathVariable UUID id, @PathVariable UUID posting) {
        return store.reversal(id, posting, jwt.getSubject(), Security.staff(jwt));
    }
}

@RestController
@RequestMapping("/api/v1")
@ConditionalOnProperty(name = "lc.role", havingValue = "ledger")
class LedgerApi {
    private final LedgerStore store;
    private final java.util.concurrent.atomic.AtomicLong discrepancies = new java.util.concurrent.atomic.AtomicLong(-1);

    LedgerApi(LedgerStore store, io.micrometer.core.instrument.MeterRegistry metrics) {
        this.store = store;
        metrics.gauge("ledgercore.ledger.reconciliation_discrepancies", discrepancies);
    }

    record Opening(Long openingMinor, String currency, String owner) {}

    @PostMapping("/accounts")
    ResponseEntity<?> open(@AuthenticationPrincipal Jwt jwt, @RequestHeader("Idempotency-Key") String key,
                           @RequestBody Opening request) {
        if (request.openingMinor() == null || request.openingMinor() < 0
            || request.openingMinor() > 100_000_000_000L || !"USD".equals(request.currency())) {
            throw ApiError.bad("INVALID_OPENING_BALANCE");
        }
        if (request.owner() != null || request.openingMinor() > 0) Security.requireStaff(jwt);
        String owner = request.owner() == null ? jwt.getSubject() : request.owner();
        if (!Security.validSubject(owner)) throw ApiError.bad("INVALID_OWNER");
        UUID id = store.open(jwt.getSubject(),owner,Security.key(key),request.openingMinor());
        return ResponseEntity.status(HttpStatus.CREATED).location(URI.create("/api/v1/accounts/" + id))
            .body(Map.of("accountId", id, "synthetic", true));
    }

    @GetMapping("/accounts/{id}")
    Map<String,Object> account(@AuthenticationPrincipal Jwt jwt, @PathVariable UUID id) {
        return store.account(id, jwt.getSubject(), Security.staff(jwt));
    }

    @GetMapping("/accounts/{id}/balance")
    Map<String,Object> balance(@AuthenticationPrincipal Jwt jwt, @PathVariable UUID id) {
        var account = account(jwt, id);
        return Map.of("accountId", id, "balanceMinor", account.get("balance_minor"), "currency", account.get("currency"));
    }

    @GetMapping("/accounts/{id}/transactions")
    List<Map<String,Object>> history(@AuthenticationPrincipal Jwt jwt, @PathVariable UUID id,
        @RequestParam(defaultValue = "40") int limit, @RequestParam(defaultValue = "0") int offset) {
        return store.history(id,jwt.getSubject(),Security.staff(jwt),Security.limit(limit),Security.offset(offset));
    }

    @GetMapping("/ledger/journals")
    List<Map<String,Object>> journals(@AuthenticationPrincipal Jwt jwt, @RequestParam(defaultValue = "40") int limit,
                                     @RequestParam(defaultValue = "0") int offset) {
        Security.requireStaff(jwt);
        return store.journals(Security.limit(limit),Security.offset(offset));
    }

    @GetMapping("/ledger/reconcile")
    Map<String,Object> reconcile(@AuthenticationPrincipal Jwt jwt) {
        Security.requireStaff(jwt);
        var report = store.reconcile();
        discrepancies.set(((Number) report.get("discrepancies")).longValue());
        return report;
    }
}

@RestController
@RequestMapping("/api/v1/fraud")
@ConditionalOnProperty(name = "lc.role", havingValue = "fraud")
class FraudApi {
    private final FraudStore store;
    FraudApi(FraudStore store) { this.store = store; }

    record Review(String decision) {}

    @GetMapping("/alerts")
    List<Map<String,Object>> alerts(@AuthenticationPrincipal Jwt jwt, @RequestParam(defaultValue = "40") int limit,
                                   @RequestParam(defaultValue = "0") int offset) {
        Security.requireFraud(jwt);
        return store.alerts(Security.limit(limit),Security.offset(offset));
    }

    @PostMapping("/reviews/{id}/decision")
    ResponseEntity<?> review(@AuthenticationPrincipal Jwt jwt, @PathVariable UUID id,
                             @RequestHeader("Idempotency-Key") String key, @RequestBody Review body) {
        Security.requireFraud(jwt);
        store.review(id, jwt.getSubject(), Security.key(key), body.decision());
        return ResponseEntity.noContent().build();
    }
}

@RestController
@RequestMapping("/api/v1")
@ConditionalOnProperty(name = "lc.role", havingValue = "audit")
class AuditApi {
    private final AuditStore store;
    private final RestClient ledger;

    AuditApi(AuditStore store, RestClient.Builder builder, @Value("${lc.ledger-url}") String url) {
        this.store = store;
        this.ledger = Upstream.build(builder.baseUrl(url));
    }

    @GetMapping("/audit/transactions/{id}")
    List<Map<String,Object>> history(@AuthenticationPrincipal Jwt jwt, @PathVariable UUID id,
        @RequestParam(defaultValue = "40") int limit, @RequestParam(defaultValue = "0") int offset) {
        return store.history(id,jwt.getSubject(),Security.staff(jwt),Security.limit(limit),Security.offset(offset));
    }

    @GetMapping("/reconciliation/reports")
    Map<String,Object> report(@AuthenticationPrincipal Jwt jwt, HttpServletRequest req) {
        Security.requireStaff(jwt);
        @SuppressWarnings("unchecked")
        Map<String,Object> result = ledger.get().uri("/api/v1/ledger/reconcile")
            .headers(headers -> headers.setBearerAuth(jwt.getTokenValue()))
            .header(Security.CORRELATION,Security.correlation(req).toString())
            .retrieve().body(Map.class);
        if (result == null) throw new ApiError(HttpStatus.SERVICE_UNAVAILABLE,"RECONCILIATION_UNAVAILABLE");
        var report = new java.util.LinkedHashMap<>(result);
        report.put("observedAt", java.time.Instant.now());
        return report;
    }
}
