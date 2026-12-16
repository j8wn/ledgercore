package io.ledgercore;

import static org.assertj.core.api.Assertions.*;
import static org.awaitility.Awaitility.await;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.nimbusds.jose.JOSEObjectType;
import com.nimbusds.jose.JWSAlgorithm;
import com.nimbusds.jose.JWSHeader;
import com.nimbusds.jose.crypto.MACSigner;
import com.nimbusds.jwt.JWTClaimsSet;
import com.nimbusds.jwt.SignedJWT;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.testcontainers.kafka.KafkaContainer;

class PipelineIT {
    private static final String SECRET = "integration-only-key-not-used-outside-this-test";
    private final HttpClient web = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(3)).build();
    private final ObjectMapper json = new ObjectMapper();
    private final List<ServletWebServerApplicationContext> contexts = new ArrayList<>();
    private final List<String> schemas = new ArrayList<>();

    @Test
    void durableWorkflowRecoversAfterFraudRestartAndReplaysWithoutMoneyMovement() throws Exception {
        String external = System.getenv("LC_TEST_KAFKA");
        KafkaContainer container = external == null ? new KafkaContainer("apache/kafka:3.9.2") : null;
        try (var pg = new PostgresFixture(); container) {
            if (container != null) container.start();
            String broker = container == null ? external : container.getBootstrapServers();
            pg.provisionLedgerRuntime();
            try {
                var transaction = start(pg,broker,"transaction","lc.created.v1,lc.decision.v1,lc.result.v1");
                var ledger = start(pg,broker,"ledger","lc.approved.v1,lc.reverse.v1");
                var audit = start(pg,broker,"audit","lc.lifecycle.v1");
                String ledgerUrl = url(ledger), txUrl = url(transaction);
                var gateway = start(pg,broker,"gateway","", "--lc.ledger-url="+ledgerUrl,
                    "--lc.transaction-url="+txUrl, "--lc.audit-url="+url(audit),
                    "--spring.data.redis.port=1");
                String edge = url(gateway);
                String owner = token("alice","CUSTOMER"), other = token("bob","CUSTOMER"), staff = token("operator","OPS");
                assertThat(request(edge,"/api/v1/transactions","GET",null,null,null).statusCode()).isEqualTo(401);
                assertThat(request(edge,"/api/v1/accounts","POST",owner,"unauthorized-cash",
                    "{\"openingMinor\":1000,\"currency\":\"USD\"}").statusCode()).isEqualTo(403);
                assertThat(request(edge,"/api/v1/accounts","POST",owner,"unauthorized-owner",
                    "{\"openingMinor\":0,\"currency\":\"USD\",\"owner\":\"bob\"}").statusCode()).isEqualTo(403);
                String a = open(edge,staff,"open-a",1000,"alice"), b = open(edge,other,"open-b",0,null);
                assertThat(request(edge,"/api/v1/accounts/"+a,"GET",other,null,null).statusCode()).isEqualTo(404);
                assertThat(request(edge,"/api/v1/accounts/"+a+"/transactions","GET",other,null,null).statusCode()).isEqualTo(404);
                assertThat(ledger.getBean(JdbcClient.class).sql("SELECT current_user").query(String.class).single())
                    .isEqualTo("ledger_runtime");

                String body = json.writeValueAsString(Map.of("from",a,"to",b,"currency","USD",
                    "kind","TRANSFER","amountMinor",250,"location","US"));
                var first = request(edge,"/api/v1/transactions","POST",owner,"movement-1",body);
                assertThat(first.statusCode()).isEqualTo(202);
                String id = read(first).path("transactionId").asText();
                var repeat = request(edge,"/api/v1/transactions","POST",owner,"movement-1",body);
                assertThat(read(repeat).path("transactionId").asText()).isEqualTo(id);
                assertThat(request(edge,"/api/v1/transactions","POST",owner,"movement-1",
                    body.replace("250","251")).statusCode()).isEqualTo(409);
                assertThat(read(request(edge,"/api/v1/transactions/"+id,"GET",owner,null,null)).path("state").asText())
                    .isEqualTo("RISK_PENDING");
                assertThat(balance(edge,a,owner)).isEqualTo(1000);

                @SuppressWarnings("unchecked")
                var kafka = (KafkaTemplate<String,String>) transaction.getBean(KafkaTemplate.class);
                var integrity = transaction.getBean(EventIntegrity.class);
                var listener = ledger.getBean(KafkaListenerEndpointRegistry.class);
                listener.stop();
                start(pg,broker,"fraud","lc.evaluate.v1");
                waitState(edge,id,owner,"PROCESSING");
                var row = read(request(edge,"/api/v1/transactions/"+id,"GET",owner,null,null));
                UUID transactionId = UUID.fromString(id);
                var unrelated = new Events.Event(UUID.randomUUID(),Events.Type.RESULT,1,transactionId,
                    UUID.fromString(row.path("correlation_id").asText()),UUID.randomUUID(),Instant.now(),"ledger",
                    new Events.Payload("alice",null,null,"POSTED",transactionId));
                String unrelatedBody = transaction.getBean(ObjectMapper.class).writeValueAsString(unrelated);
                assertQuarantined(broker,signed(integrity,Events.RESULT,id,unrelatedBody));
                assertThat(read(request(edge,"/api/v1/transactions/"+id,"GET",owner,null,null)).path("state").asText())
                    .isEqualTo("PROCESSING");
                assertThat(balance(edge,a,owner)).isEqualTo(1000);
                listener.start();
                waitState(edge,id,owner,"COMPLETED");
                assertThat(balance(edge,a,owner)).isEqualTo(750);
                assertThat(balance(edge,b,other)).isEqualTo(250);

                var event = transaction.getBean(JdbcClient.class).sql("""
                    SELECT body FROM outbox WHERE transaction_id=? AND topic=?
                    """).params(UUID.fromString(id),Events.APPROVED).query(String.class).single();
                var duplicate = signed(integrity,Events.APPROVED,id,event);
                kafka.send(duplicate).get(10,TimeUnit.SECONDS);
                await().atMost(Duration.ofSeconds(15)).untilAsserted(() ->
                    assertThat(ledger.getBean(io.micrometer.core.instrument.MeterRegistry.class)
                        .counter("ledgercore.event.duplicate").count()).isGreaterThanOrEqualTo(1));
                assertThat(balance(edge,a,owner)).isEqualTo(750);
                assertThat(balance(edge,b,other)).isEqualTo(250);
                var differentContent = json.readTree(event);
                ((com.fasterxml.jackson.databind.node.ObjectNode) differentContent.path("payload").path("transfer"))
                    .put("amountMinor",251);
                assertQuarantined(broker,signed(integrity,Events.APPROVED,id,differentContent.toString()));
                assertQuarantined(broker,new ProducerRecord<>(Events.APPROVED,id,event));
                assertThat(balance(edge,a,owner)).isEqualTo(750);
                assertThat(balance(edge,b,other)).isEqualTo(250);

                var reverse = request(edge,"/api/v1/transactions/"+id+"/reverse","POST",staff,"reverse-1","{}");
                assertThat(reverse.statusCode()).isEqualTo(202);
                await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
                    assertThat(read(request(edge,"/api/v1/transactions/"+id,"GET",staff,null,null)).path("state").asText())
                        .isEqualTo("REVERSED"));
                await().atMost(Duration.ofSeconds(12)).untilAsserted(() ->
                    assertThat(read(request(edge,"/api/v1/audit/transactions/"+id,"GET",staff,null,null)).toString())
                        .contains("REVERSED","RISK_PENDING"));
                assertThat(balance(edge,a,owner)).isEqualTo(1000);
                assertThat(balance(edge,b,other)).isZero();
                String reversalLocation = reverse.headers().firstValue("location").orElseThrow();
                assertThat(read(request(edge,reversalLocation,"GET",owner,null,null)).path("state").asText())
                    .isEqualTo("REVERSED");
                assertThat(request(edge,reversalLocation,"GET",other,null,null).statusCode()).isEqualTo(404);
                assertThat(read(request(edge,"/api/v1/ledger/reconcile","GET",staff,null,null)).path("discrepancies").asLong(-1))
                    .isZero();
                assertQuarantined(broker,signed(integrity,Events.APPROVED,UUID.randomUUID().toString(),"{invalid-json"));
                assertReversalAttemptsRemainDistinct(edge,owner,other,staff,a,b);
                assertLedgerLockSurvivesPriorRetryCutoff(pg,ledger,edge,owner,other,staff,a,b);
                String benchmark = System.getenv("LC_TEST_BENCHMARK_FILE");
                if (benchmark != null) benchmark(edge, owner, staff, ledger, transaction, java.nio.file.Path.of(benchmark));
            } finally {
                for (var context : contexts.reversed()) context.close();
                for (String schema : schemas.reversed()) pg.drop(schema);
            }
        }
    }

    private void assertQuarantined(String broker, ProducerRecord<String,String> event) throws Exception {
        var options = Map.<String,Object>of("bootstrap.servers",broker,"group.id","dead-test-"+UUID.randomUUID(),
            "auto.offset.reset","earliest","enable.auto.commit",false);
        try (var consumer = new KafkaConsumer<>(options,new StringDeserializer(),new StringDeserializer())) {
            consumer.subscribe(List.of(Events.DEAD));
            consumer.poll(Duration.ofSeconds(2));
            var producer = contexts.getFirst().getBean(KafkaTemplate.class);
            @SuppressWarnings("unchecked")
            var typed = (KafkaTemplate<String,String>) producer;
            typed.send(event).get(10,TimeUnit.SECONDS);
            await().pollInSameThread().atMost(Duration.ofSeconds(20)).until(() ->
                java.util.stream.StreamSupport.stream(consumer.poll(Duration.ofMillis(300)).spliterator(),false)
                    .anyMatch(record -> event.key().equals(record.key()) && event.value().equals(record.value())));
        }
    }

    private ProducerRecord<String,String> signed(EventIntegrity integrity,String topic,String key,String body) {
        var record = new ProducerRecord<>(topic,key,body);
        record.headers().add(EventIntegrity.HEADER,integrity.sign(topic,key,body));
        return record;
    }

    private void waitState(String edge,String id,String bearer,String state) {
        await().atMost(Duration.ofSeconds(40)).untilAsserted(() ->
            assertThat(read(request(edge,"/api/v1/transactions/"+id,"GET",bearer,null,null)).path("state").asText())
                .isEqualTo(state));
    }

    private void assertReversalAttemptsRemainDistinct(String edge,String alice,String bob,String staff,String a,String b)
            throws Exception {
        var movement = request(edge,"/api/v1/transactions","POST",alice,"movement-2",
            json.writeValueAsString(Map.of("kind","TRANSFER","from",a,"to",b,"amountMinor",100,"currency","USD","location","US")));
        String original = read(movement).path("transactionId").asText();
        waitState(edge,original,alice,"COMPLETED");
        var withdrawal = request(edge,"/api/v1/transactions","POST",bob,"withdraw-1",
            json.writeValueAsString(Map.of("kind","WITHDRAWAL","from",b,"amountMinor",100,"currency","USD","location","US")));
        waitState(edge,read(withdrawal).path("transactionId").asText(),bob,"COMPLETED");

        String path = "/transactions/"+original+"/reverse";
        var first = request(edge,"/api/v1"+path,"POST",staff,"declined-reversal","{}");
        String statusPath = first.headers().firstValue("location").orElseThrow();
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() ->
            assertThat(read(request(edge,statusPath,"GET",staff,null,null)).path("outcome").asText())
                .isEqualTo("INSUFFICIENT_FUNDS"));
        var replenishment = request(edge,"/api/v1/transactions","POST",staff,"replenish-bob",
            json.writeValueAsString(Map.of("kind","DEPOSIT","to",b,"amountMinor",100,"currency","USD","location","US")));
        waitState(edge,read(replenishment).path("transactionId").asText(),staff,"COMPLETED");
        var next = request(edge,"/api/v1"+path,"POST",staff,"successful-reversal","{}");
        assertThat(next.statusCode()).isEqualTo(202);
        waitState(edge,original,alice,"REVERSED");
        var oldRetry = request(edge,"/api/v1"+path,"POST",staff,"declined-reversal","{}");
        assertThat(oldRetry.headers().firstValue("location")).contains(statusPath);
        assertThat(read(request(edge,statusPath,"GET",staff,null,null)).path("state").asText()).isEqualTo("DECLINED");
        assertThat(balance(edge,a,alice)).isEqualTo(1000);
        assertThat(balance(edge,b,bob)).isZero();
        assertThat(read(request(edge,"/api/v1/ledger/reconcile","GET",staff,null,null)).path("discrepancies").asLong(-1))
            .isZero();
    }

    private void assertLedgerLockSurvivesPriorRetryCutoff(PostgresFixture pg, ServletWebServerApplicationContext ledger,
        String edge,String alice,String bob,String staff,String from,String to) throws Exception {
        var ledgerUrl = ledger.getEnvironment().getRequiredProperty("spring.datasource.url");
        var metrics = ledger.getBean(io.micrometer.core.instrument.MeterRegistry.class);
        var retries = metrics.counter("ledgercore.event.infrastructure_retry");
        double previousRetries = retries.count();
        String id;
        try (var blocker = java.sql.DriverManager.getConnection(ledgerUrl,pg.user,pg.password)) {
            blocker.setAutoCommit(false);
            try (var locking = blocker.prepareStatement("SELECT id FROM accounts WHERE id=? FOR UPDATE")) {
                locking.setObject(1,UUID.fromString(from));
                locking.executeQuery().close();
            }
            var moved = request(edge,"/api/v1/transactions","POST",alice,"storage-lock-recovery",
                json.writeValueAsString(Map.of("kind","TRANSFER","from",from,"to",to,
                    "amountMinor",10,"currency","USD","location","US")));
            assertThat(moved.statusCode()).isEqualTo(202);
            id = read(moved).path("transactionId").asText();
            await().atMost(Duration.ofSeconds(20)).until(() -> retries.count()>previousRetries);
            await().pollInterval(Duration.ofSeconds(1)).during(Duration.ofSeconds(34))
                .atMost(Duration.ofSeconds(39)).untilAsserted(() -> {
                    var status = read(request(edge,"/api/v1/transactions/"+id,"GET",alice,null,null));
                    assertThat(status.path("state").asText()).isEqualTo("PROCESSING");
                    assertThat(balance(edge,from,alice)).isEqualTo(1000);
                });
            blocker.rollback();
        }
        waitState(edge,id,alice,"COMPLETED");
        assertThat(balance(edge,from,alice)).isEqualTo(990);
        assertThat(balance(edge,to,bob)).isEqualTo(10);
        assertThat(read(request(edge,"/api/v1/ledger/reconcile","GET",staff,null,null)).path("discrepancies").asLong(-1))
            .isZero();
    }

    private void benchmark(String edge, String owner, String staff, ServletWebServerApplicationContext ledger,
                           ServletWebServerApplicationContext transaction, java.nio.file.Path output) throws Exception {
        final int count = 48;
        final int parallelism = 12;
        var accounts = new ArrayList<String>();
        for (int index=0; index<8; index++) accounts.add(open(edge,staff,"bench-open-"+index,10000,"alice"));
        var finalBefore = read(request(edge,"/api/v1/ledger/reconcile","GET",staff,null,null)).path("customer_minor").asText();
        String run = "native-" + UUID.randomUUID();
        var started = Instant.now();
        long begin = System.nanoTime();
        var ids = new ArrayList<UUID>();
        try (var pool = java.util.concurrent.Executors.newFixedThreadPool(parallelism)) {
            var work = new ArrayList<java.util.concurrent.Callable<UUID>>();
            for (int index=0;index<count;index++) {
                final int number = index;
                work.add(() -> {
                    String from = accounts.get(number % accounts.size());
                    String to = accounts.get((number + 1) % accounts.size());
                    String body = json.writeValueAsString(Map.of("from",from,"to",to,"amountMinor",1,
                        "kind","TRANSFER","currency","USD","location","US"));
                    var reply = request(edge,"/api/v1/transactions","POST",owner,run+"-"+number,body);
                    assertThat(reply.statusCode()).isEqualTo(202);
                    return UUID.fromString(read(reply).path("transactionId").asText());
                });
            }
            for (var future : pool.invokeAll(work,30,TimeUnit.SECONDS)) ids.add(future.get());
        }
        double admissionSeconds = (System.nanoTime()-begin)/1_000_000_000d;
        var db = transaction.getBean(JdbcClient.class);
        await().atMost(Duration.ofSeconds(60)).untilAsserted(() -> assertThat(db.sql("""
                SELECT count(*) FROM transfers WHERE request_key LIKE ? AND state='COMPLETED'
                """).param(run+"-%").query(Long.class).single()).isEqualTo(count));
        double drainedSeconds = (System.nanoTime()-begin)/1_000_000_000d;
        var latencies = db.sql("""
            SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY extract(epoch FROM modified_at-created_at)*1000) AS p50_ms,
                   percentile_cont(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM modified_at-created_at)*1000) AS p95_ms,
                   percentile_cont(0.99) WITHIN GROUP (ORDER BY extract(epoch FROM modified_at-created_at)*1000) AS p99_ms
              FROM transfers WHERE request_key LIKE ?
            """).param(run+"-%").query().singleRow();
        for (var account : accounts) assertThat(balance(edge,account,owner)).isEqualTo(10000);
        var report = ledger.getBean(LedgerStore.class).reconcile();
        assertThat(report).containsEntry("discrepancies",0L).containsEntry("customer_minor",finalBefore);
        var result = new java.util.LinkedHashMap<String,Object>();
        result.put("startedUtc",started.toString());
        result.put("method","Fixed native integration cohort, measured through workflow completion");
        result.put("offered",count);
        result.put("http202",ids.size());
        result.put("completed",count);
        result.put("parallelClients",parallelism);
        result.put("accounts",accounts.size());
        result.put("amountMinor",1);
        result.put("admissionSeconds",admissionSeconds);
        result.put("drainedSeconds",drainedSeconds);
        result.put("admittedPerSecond",count/admissionSeconds);
        result.put("completedPerSecondIncludingDrain",count/drainedSeconds);
        result.put("latency",latencies);
        result.put("reconciliation",report);
        result.put("environment",Map.of("os",System.getProperty("os.name"),"version",System.getProperty("os.version"),
            "java",System.getProperty("java.version"),"processors",Runtime.getRuntime().availableProcessors(),
            "postgres",db.sql("SHOW server_version").query(String.class).single(),"kafka","3.9.2",
            "kafkaPartitions",2,"kafkaConsumersPerRole",1,"dbPoolPerRole",4,"redis","unavailable"));
        json.writerWithDefaultPrettyPrinter().writeValue(output.toFile(),result);
    }

    private ServletWebServerApplicationContext start(PostgresFixture pg,String broker,String role,String topics,String... extra) {
        var args = new ArrayList<>(List.of("--lc.role="+role,"--lc.listen="+topics,"--lc.jwt-secret="+SECRET,
            "--lc.event-secret=independent-integration-signing-key-contains-32-bytes",
            "--spring.kafka.bootstrap-servers="+broker,"--spring.kafka.listener.concurrency=1","--lc.partitions=2",
            "--server.port=0","--logging.level.root=WARN","--management.tracing.sampling.probability=0",
            "--spring.datasource.hikari.maximum-pool-size=4","--spring.datasource.hikari.minimum-idle=0",
            "--spring.main.banner-mode=off"));
        if (role.equals("gateway")) {
            args.add("--spring.autoconfigure.exclude=org.springframework.boot.autoconfigure.jdbc.DataSourceAutoConfiguration");
        } else {
            String schema = pg.newSchema();
            schemas.add(schema);
            args.addAll(List.of("--spring.datasource.url="+pg.url(schema),"--spring.datasource.username="+pg.user,
                "--spring.datasource.password="+pg.password,"--spring.flyway.default-schema="+schema));
            if (role.equals("ledger")) {
                args.addAll(List.of("--spring.datasource.hikari.connection-init-sql=SET ROLE ledger_runtime; SET lock_timeout='250ms'",
                    "--spring.flyway.url="+pg.url(schema),"--spring.flyway.user="+pg.user,
                    "--spring.flyway.password="+pg.password));
            }
        }
        args.addAll(List.of(extra));
        var ctx = (ServletWebServerApplicationContext) new SpringApplicationBuilder(LedgerCore.class)
            .run(args.toArray(String[]::new));
        contexts.add(ctx);
        return ctx;
    }

    private String open(String base,String jwt,String key,long minor,String owner) throws Exception {
        var body = json.createObjectNode().put("currency","USD").put("openingMinor",minor);
        if (owner != null) body.put("owner",owner);
        var reply = request(base,"/api/v1/accounts","POST",jwt,key,body.toString());
        assertThat(reply.statusCode()).isEqualTo(201);
        return read(reply).path("accountId").asText();
    }

    private long balance(String base,String account,String jwt) throws Exception {
        return read(request(base,"/api/v1/accounts/"+account+"/balance","GET",jwt,null,null)).path("balanceMinor").asLong(-1);
    }

    private HttpResponse<String> request(String base,String path,String method,String jwt,String key,String body) throws Exception {
        var req = HttpRequest.newBuilder(URI.create(base+path)).timeout(Duration.ofSeconds(10));
        if (jwt != null) req.header("Authorization","Bearer "+jwt);
        if (key != null) req.header("Idempotency-Key",key);
        if (body != null) req.header("Content-Type","application/json");
        return web.send(req.method(method,body == null ? HttpRequest.BodyPublishers.noBody() :
            HttpRequest.BodyPublishers.ofString(body)).build(),HttpResponse.BodyHandlers.ofString());
    }

    private JsonNode read(HttpResponse<String> response) throws Exception { return json.readTree(response.body()); }
    private static String url(ServletWebServerApplicationContext ctx) {
        return "http://127.0.0.1:"+ctx.getWebServer().getPort();
    }

    static String token(String subject,String role) throws Exception {
        var claims = new JWTClaimsSet.Builder().subject(subject).issuer("ledgercore-local").audience("ledgercore")
            .claim("roles",List.of(role)).expirationTime(Date.from(Instant.now().plusSeconds(600))).build();
        var jwt = new SignedJWT(new JWSHeader.Builder(JWSAlgorithm.HS256).type(JOSEObjectType.JWT).build(),claims);
        jwt.sign(new MACSigner(SECRET));
        return jwt.serialize();
    }
}
