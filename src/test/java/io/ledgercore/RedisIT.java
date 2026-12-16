package io.ledgercore;

import static org.assertj.core.api.Assertions.assertThat;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.connection.RedisStandaloneConfiguration;
import org.springframework.data.redis.connection.lettuce.LettuceConnectionFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.utility.DockerImageName;

class RedisIT {
    @Test
    void rateLimitIncrementSetsOneExpiryAndDoesNotLoseConcurrentIncrements() throws Exception {
        try (var redis = new GenericContainer<>(DockerImageName.parse("redis:7.4-alpine")).withExposedPorts(6379)) {
            redis.start();
            var factory = new LettuceConnectionFactory(
                new RedisStandaloneConfiguration(redis.getHost(),redis.getMappedPort(6379)));
            factory.afterPropertiesSet();
            try (var workers = Executors.newFixedThreadPool(8)) {
                var template = new StringRedisTemplate(factory);
                List<String> key = List.of("lc:rate:integration");
                var calls = java.util.stream.IntStream.range(0,32).mapToObj(
                    ignored -> (Callable<Long>) () -> template.execute(Gateway.LIMIT,key)).toList();
                var futures = workers.invokeAll(calls,10,TimeUnit.SECONDS);
                var seen = new java.util.HashSet<Long>();
                for (var future : futures) seen.add(future.get());
                assertThat(seen).hasSize(32).contains(1L,32L);
                assertThat(template.getExpire(key.getFirst())).isBetween(1L,60L);
                assertThat(template.opsForValue().get(key.getFirst())).isEqualTo("32");
            } finally {
                factory.destroy();
            }
        }
    }
}
