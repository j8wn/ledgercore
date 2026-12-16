package io.ledgercore;

import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.security.core.annotation.AuthenticationPrincipal;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.client.RestClient;

@RestController
@ConditionalOnProperty(name = "lc.role", havingValue = "monitoring")
class MonitoringApi {
    private static final Map<String,List<String>> INPUTS = Map.of(
        "transaction", List.of(Events.CREATED,Events.DECISION,Events.RESULT),
        "ledger", List.of(Events.APPROVED,Events.REVERSE),
        "fraud", List.of(Events.EVALUATE),
        "audit", List.of(Events.LIFECYCLE));
    private final Admin kafka;
    private final Map<String,String> targets;
    private final Map<String,java.util.concurrent.atomic.AtomicLong> lagGauges;
    private final java.util.concurrent.atomic.AtomicLong deadGauge;
    private final java.util.concurrent.atomic.AtomicLong kafkaAvailable;
    private final RestClient http;
    private final String prometheus;
    private volatile Map<String,Object> snapshot = Map.of("status","STARTING");

    MonitoringApi(KafkaAdmin admin, MeterRegistry registry, RestClient.Builder builder,
        @Value("${lc.transaction-url}") String transaction, @Value("${lc.ledger-url}") String ledger,
        @Value("${lc.fraud-url}") String fraud, @Value("${lc.audit-url}") String audit,
        @Value("${lc.prometheus-url}") String prometheus) {
        var properties = new java.util.HashMap<String,Object>(admin.getConfigurationProperties());
        properties.put("default.api.timeout.ms",3000);
        properties.put("request.timeout.ms",2500);
        kafka = Admin.create(properties);
        targets = Map.of("transaction",transaction,"ledger",ledger,"fraud",fraud,"audit",audit);
        http = Upstream.build(builder);
        this.prometheus = prometheus;
        lagGauges = INPUTS.keySet().stream().collect(Collectors.toMap(role -> role, role ->
            registry.gauge("ledgercore.kafka.lag",List.of(io.micrometer.core.instrument.Tag.of("consumer",role)),
                new java.util.concurrent.atomic.AtomicLong(-1))));
        deadGauge = registry.gauge("ledgercore.kafka.dead.retained",new java.util.concurrent.atomic.AtomicLong(-1));
        kafkaAvailable = registry.gauge("ledgercore.kafka.available",new java.util.concurrent.atomic.AtomicLong());
    }

    @Scheduled(fixedDelay = 10_000)
    void measure() {
        try {
            var topics = INPUTS.values().stream().flatMap(List::stream).collect(Collectors.toSet());
            topics.add(Events.DEAD);
            var descriptions = kafka.describeTopics(topics).allTopicNames().get(4,TimeUnit.SECONDS);
            Map<TopicPartition,OffsetSpec> latest = new LinkedHashMap<>();
            descriptions.forEach((topic,description) -> description.partitions()
                .forEach(part -> latest.put(new TopicPartition(topic,part.partition()),OffsetSpec.latest())));
            var heads = kafka.listOffsets(latest).all().get(4,TimeUnit.SECONDS);
            Map<TopicPartition,OffsetSpec> earliest = new LinkedHashMap<>();
            latest.keySet().forEach(part -> earliest.put(part,OffsetSpec.earliest()));
            var tails = kafka.listOffsets(earliest).all().get(4,TimeUnit.SECONDS);
            Map<String,Long> lag = new LinkedHashMap<>();
            Set<String> groups = kafka.listConsumerGroups().all().get(4,TimeUnit.SECONDS).stream()
                .map(group -> group.groupId()).collect(Collectors.toSet());
            for (var entry : INPUTS.entrySet()) {
                String group = "ledgercore-" + entry.getKey();
                var offsets = groups.contains(group)
                    ? kafka.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(4,TimeUnit.SECONDS)
                    : Map.<TopicPartition,org.apache.kafka.clients.consumer.OffsetAndMetadata>of();
                long pending = latest.keySet().stream().filter(p -> entry.getValue().contains(p.topic()))
                    .mapToLong(p -> Math.max(0, heads.get(p).offset() - (offsets.containsKey(p)
                        ? Math.max(tails.get(p).offset(), offsets.get(p).offset()) : tails.get(p).offset()))).sum();
                lag.put(entry.getKey(),pending);
                lagGauges.get(entry.getKey()).set(pending);
            }
            long dead = latest.keySet().stream().filter(p -> p.topic().equals(Events.DEAD))
                .mapToLong(p -> heads.get(p).offset()-tails.get(p).offset()).sum();
            deadGauge.set(dead);
            kafkaAvailable.set(1);
            snapshot = Map.of("status","UP","observedAt",Instant.now(),"consumerLag",lag,"deadLetterRetained",dead);
        } catch (InterruptedException stop) {
            Thread.currentThread().interrupt();
        } catch (Exception unavailable) {
            lagGauges.values().forEach(gauge -> gauge.set(-1));
            deadGauge.set(-1);
            kafkaAvailable.set(0);
            snapshot = Map.of("status","UNAVAILABLE","observedAt",Instant.now());
        }
    }

    @GetMapping("/api/v1/operations/overview")
    Map<String,Object> overview(@AuthenticationPrincipal Jwt jwt) {
        Security.requireStaff(jwt);
        var services = new ArrayList<Map<String,String>>();
        targets.forEach((service,target) -> {
            String status;
            try {
                http.get().uri(target + "/actuator/health/readiness").retrieve().toBodilessEntity();
                status = "UP";
            } catch (org.springframework.web.client.RestClientException unavailable) {
                status = "UNAVAILABLE";
            }
            services.add(Map.of("service",service,"status",status));
        });
        return Map.of("services",services,"kafka",snapshot);
    }

    @GetMapping("/api/v1/operations/performance")
    Map<String,Double> performance(@AuthenticationPrincipal Jwt jwt) {
        Security.requireStaff(jwt);
        var measures = Map.of(
            "completedPerSecond", "sum(rate(ledgercore_completion_seconds_count[2m]))",
            "p99Millis", "1000 * histogram_quantile(0.99,sum by(le) (rate(ledgercore_completion_seconds_bucket[2m])))",
            "successPercent", "100 * sum(rate(ledgercore_ledger_result_total{outcome=\"POSTED\"}[2m]))"
                + " / sum(rate(ledgercore_ledger_result_total[2m]))");
        var values = new LinkedHashMap<String,Double>();
        for (var measure : measures.entrySet()) {
            try {
                var payload = http.get().uri(prometheus + "/api/v1/query?query={query}", measure.getValue())
                    .retrieve().body(com.fasterxml.jackson.databind.JsonNode.class);
                if (payload == null) continue;
                String raw = payload.path("data").path("result").path(0).path("value").path(1).asText("NaN");
                double value = Double.parseDouble(raw);
                if (Double.isFinite(value)) values.put(measure.getKey(),value);
            } catch (org.springframework.web.client.RestClientException ignored) {
                break;
            }
        }
        return values;
    }

    @PreDestroy void close() { kafka.close(Duration.ofSeconds(2)); }
}
