package io.ledgercore;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.crypto.spec.SecretKeySpec;
import org.slf4j.MDC;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.Ordered;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.annotation.web.configurers.AbstractHttpConfigurer;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.oauth2.core.DelegatingOAuth2TokenValidator;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.jwt.JwtClaimValidator;
import org.springframework.security.oauth2.jwt.JwtDecoder;
import org.springframework.security.oauth2.jwt.JwtValidators;
import org.springframework.security.oauth2.jwt.NimbusJwtDecoder;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationConverter;
import org.springframework.security.oauth2.server.resource.authentication.JwtGrantedAuthoritiesConverter;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.filter.OncePerRequestFilter;

@Configuration
class Security {
    static final String CORRELATION = "X-Correlation-Id";

    @Bean
    JwtDecoder decoder(@Value("${lc.jwt-secret}") String secret) {
        if (secret.getBytes(StandardCharsets.UTF_8).length < 32) {
            throw new IllegalArgumentException("JWT_SECRET must contain at least 32 bytes");
        }
        var decoder = NimbusJwtDecoder.withSecretKey(new SecretKeySpec(
            secret.getBytes(StandardCharsets.UTF_8), "HmacSHA256")).build();
        decoder.setJwtValidator(new DelegatingOAuth2TokenValidator<>(
            JwtValidators.createDefaultWithIssuer("ledgercore-local"),
            new JwtClaimValidator<List<String>>("aud", aud -> aud != null && aud.contains("ledgercore")),
            new JwtClaimValidator<String>("sub", Security::validSubject),
            new JwtClaimValidator<Object>("exp", java.util.Objects::nonNull)));
        return decoder;
    }

    @Bean
    SecurityFilterChain securityChain(HttpSecurity http, ObjectMapper json) throws Exception {
        var roles = new JwtGrantedAuthoritiesConverter();
        roles.setAuthoritiesClaimName("roles");
        roles.setAuthorityPrefix("ROLE_");
        var auth = new JwtAuthenticationConverter();
        auth.setJwtGrantedAuthoritiesConverter(roles);
        return http.csrf(AbstractHttpConfigurer::disable)
            .sessionManagement(session -> session.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
            .authorizeHttpRequests(requests -> requests
                .requestMatchers("/actuator/health/liveness", "/actuator/health/readiness").permitAll()
                .requestMatchers("/actuator/**").hasAnyRole("OPS", "ADMIN", "METRICS")
                .requestMatchers("/api/**").hasAnyRole("CUSTOMER", "OPS", "FRAUD", "ADMIN")
                .anyRequest().denyAll())
            .exceptionHandling(errors -> errors
                .authenticationEntryPoint((req,res,error) -> write(json, res, 401, "UNAUTHENTICATED"))
                .accessDeniedHandler((req,res,error) -> write(json, res, 403, "FORBIDDEN")))
            .oauth2ResourceServer(oauth -> oauth
                .authenticationEntryPoint((req,res,error) -> write(json, res, 401, "UNAUTHENTICATED"))
                .jwt(jwt -> jwt.jwtAuthenticationConverter(auth))).build();
    }

    @Bean
    FilterRegistrationBean<OncePerRequestFilter> correlation() {
        OncePerRequestFilter filter = new OncePerRequestFilter() {
            @Override
            protected void doFilterInternal(HttpServletRequest req, HttpServletResponse res, FilterChain chain)
                    throws ServletException, IOException {
                UUID id;
                try {
                    String supplied = req.getHeader(CORRELATION);
                    id = supplied != null && supplied.length() == 36 ? UUID.fromString(supplied) : UUID.randomUUID();
                } catch (IllegalArgumentException invalid) {
                    id = UUID.randomUUID();
                }
                res.setHeader(CORRELATION, id.toString());
                req.setAttribute(CORRELATION, id);
                try (var ignored = MDC.putCloseable("correlationId", id.toString())) {
                    chain.doFilter(req, res);
                }
            }
        };
        var result = new FilterRegistrationBean<>(filter);
        result.setOrder(Ordered.HIGHEST_PRECEDENCE);
        return result;
    }

    static boolean has(Jwt jwt, String role) {
        List<String> roles = jwt.getClaimAsStringList("roles");
        return roles != null && roles.contains(role);
    }

    static boolean staff(Jwt jwt) { return has(jwt, "OPS") || has(jwt, "ADMIN"); }

    static boolean validSubject(String subject) {
        return subject != null && subject.matches("[A-Za-z0-9_.@-]{1,96}");
    }

    static void requireStaff(Jwt jwt) {
        if (!staff(jwt)) throw ApiError.forbidden();
    }

    static void requireFraud(Jwt jwt) {
        if (!has(jwt, "FRAUD") && !has(jwt, "ADMIN")) throw ApiError.forbidden();
    }

    static String key(String key) {
        if (key == null || !key.matches("[A-Za-z0-9._:-]{1,128}")) throw ApiError.bad("INVALID_IDEMPOTENCY_KEY");
        return key;
    }

    static int limit(int limit) {
        if (limit < 1 || limit > 100) throw ApiError.bad("INVALID_LIMIT");
        return limit;
    }

    static int offset(int offset) {
        if (offset < 0 || offset > 100_000) throw ApiError.bad("INVALID_OFFSET");
        return offset;
    }

    static UUID correlation(HttpServletRequest request) { return (UUID) request.getAttribute(CORRELATION); }

    private static void write(ObjectMapper json, HttpServletResponse res, int status, String code) throws IOException {
        res.setStatus(status);
        if (status == 401) res.setHeader("WWW-Authenticate", "Bearer");
        res.setContentType("application/json");
        json.writeValue(res.getOutputStream(), Map.of("code", code, "correlationId", res.getHeader(CORRELATION)));
    }
}

@RestControllerAdvice
class ApiErrors {
    @ExceptionHandler(ApiError.class)
    ResponseEntity<?> api(ApiError error, HttpServletRequest request) {
        return response(error.status, error.code, request);
    }

    @ExceptionHandler({org.springframework.http.converter.HttpMessageNotReadableException.class,
        org.springframework.web.bind.ServletRequestBindingException.class,
        org.springframework.web.method.annotation.MethodArgumentTypeMismatchException.class})
    ResponseEntity<?> invalid(Exception error, HttpServletRequest request) {
        return response(HttpStatus.BAD_REQUEST, "INVALID_REQUEST", request);
    }

    @ExceptionHandler({org.springframework.dao.DataAccessResourceFailureException.class,
        org.springframework.dao.TransientDataAccessException.class,
        org.springframework.transaction.CannotCreateTransactionException.class,
        org.springframework.web.client.ResourceAccessException.class})
    ResponseEntity<?> unavailable(Exception error, HttpServletRequest request) {
        return response(HttpStatus.SERVICE_UNAVAILABLE, "TEMPORARILY_UNAVAILABLE", request);
    }

    @ExceptionHandler(org.springframework.transaction.TransactionSystemException.class)
    ResponseEntity<?> transactionOutcome(org.springframework.transaction.TransactionSystemException error,
                                         HttpServletRequest request) {
        // A failed commit response or rollback can obscure whether the request reached PostgreSQL.
        if (StorageFailures.retryable(error)) return unavailable(error,request);
        return response(HttpStatus.INTERNAL_SERVER_ERROR,"TRANSACTION_OUTCOME_UNKNOWN",request);
    }

    private ResponseEntity<?> response(HttpStatus status, String code, HttpServletRequest req) {
        return ResponseEntity.status(status).body(Map.of("code", code, "correlationId", Security.correlation(req)));
    }
}
