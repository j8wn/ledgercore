package io.ledgercore;

import jakarta.servlet.http.HttpServletRequest;
import java.net.URI;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClient;

final class Upstream {
    static RestClient build(RestClient.Builder builder) {
        var factory = new JdkClientHttpRequestFactory(HttpClient.newBuilder()
            .connectTimeout(Duration.ofMillis(800)).build());
        factory.setReadTimeout(Duration.ofSeconds(5));
        return builder.requestFactory(factory).build();
    }

    private Upstream() {}
}

@RestController
@ConditionalOnProperty(name = "lc.role", havingValue = "gateway")
class Gateway {
    static final DefaultRedisScript<Long> LIMIT = new DefaultRedisScript<>("""
        local count = redis.call('INCR', KEYS[1])
        if count == 1 then redis.call('EXPIRE', KEYS[1], 60) end
        return count
        """, Long.class);
    private final RestClient client;
    private final StringRedisTemplate redis;
    private final io.micrometer.core.instrument.MeterRegistry metrics;
    private final long maxRequests;
    private final Map<String, String> upstreams;

    Gateway(RestClient.Builder builder, StringRedisTemplate redis,
            io.micrometer.core.instrument.MeterRegistry metrics,
            @Value("${lc.rate-limit}") long maxRequests,
            @Value("${lc.transaction-url}") String transaction,
            @Value("${lc.ledger-url}") String ledger,
            @Value("${lc.fraud-url}") String fraud,
            @Value("${lc.audit-url}") String audit,
            @Value("${lc.monitoring-url}") String monitoring) {
        this.client = Upstream.build(builder);
        this.redis = redis;
        this.metrics = metrics;
        this.maxRequests = maxRequests;
        this.upstreams = Map.of("transactions", transaction, "accounts", ledger, "ledger", ledger,
            "fraud", fraud, "audit", audit, "reconciliation", audit, "operations", monitoring);
    }

    @RequestMapping("/api/v1/**")
    ResponseEntity<byte[]> proxy(@AuthenticationPrincipal Jwt jwt, HttpServletRequest req,
                                 @RequestBody(required = false) byte[] body) {
        if (!List.of("GET", "POST").contains(req.getMethod())) {
            throw new ApiError(HttpStatus.METHOD_NOT_ALLOWED, "METHOD_NOT_ALLOWED");
        }
        if (body != null && body.length > 8192) throw new ApiError(HttpStatus.PAYLOAD_TOO_LARGE, "PAYLOAD_TOO_LARGE");
        String path = req.getRequestURI();
        if (!path.matches("/api/v1/[A-Za-z0-9/-]+") || path.contains("//")) {
            throw ApiError.bad("INVALID_PATH");
        }
        String destination = upstreams.get(path.substring("/api/v1/".length()).split("/")[0]);
        if (destination == null) throw ApiError.notFound("ROUTE_UNAVAILABLE");
        rateLimit(jwt.getSubject());
        String query = req.getQueryString();
        var outbound = client.method(HttpMethod.valueOf(req.getMethod()))
            .uri(URI.create(destination + path + (query == null ? "" : "?" + query)))
            .header(HttpHeaders.AUTHORIZATION, "Bearer " + jwt.getTokenValue())
            .header(Security.CORRELATION, Security.correlation(req).toString());
        for (String header : List.of(HttpHeaders.CONTENT_TYPE,"Idempotency-Key")) {
            if (req.getHeader(header) != null) outbound.header(header, req.getHeader(header));
        }
        if (body != null && body.length > 0) outbound.body(body);
        return outbound.exchange((request,response) -> {
            var result = ResponseEntity.status(response.getStatusCode());
            for (String header : List.of(HttpHeaders.CONTENT_TYPE, HttpHeaders.LOCATION, HttpHeaders.RETRY_AFTER)) {
                var value = response.getHeaders().getFirst(header);
                if (value != null) result.header(header, value);
            }
            return result.body(response.getBody().readAllBytes());
        });
    }

    private void rateLimit(String subject) {
        try {
            long bucket = java.time.Instant.now().getEpochSecond() / 60;
            Long calls = redis.execute(LIMIT, List.of("lc:rate:" + subject + ":" + bucket));
            if (calls != null && calls > maxRequests) {
                throw new ApiError(HttpStatus.TOO_MANY_REQUESTS, "RATE_LIMITED");
            }
        } catch (org.springframework.dao.DataAccessException unavailable) {
            metrics.counter("ledgercore.rate_limit.degraded").increment();
        }
    }
}
