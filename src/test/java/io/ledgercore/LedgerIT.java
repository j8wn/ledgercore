package io.ledgercore;

import static org.assertj.core.api.Assertions.*;
import java.util.ArrayList;
import java.util.Random;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.*;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

class LedgerIT {
    static PostgresFixture pg;
    String schema;
    JdbcClient sql;
    TransactionTemplate tx;
    LedgerStore ledger;
    com.zaxxer.hikari.HikariDataSource pool;

    @BeforeAll static void postgres() {
        pg = new PostgresFixture();
        pg.provisionLedgerRuntime();
    }
    @AfterAll static void shutdown() { if (pg != null) pg.close(); }

    @BeforeEach void schema() {
        schema = pg.newSchema();
        pg.migrate(schema, "ledger");
        var config = new com.zaxxer.hikari.HikariConfig();
        config.setJdbcUrl(pg.url(schema));
        config.setUsername(pg.user);
        config.setPassword(pg.password);
        config.setMaximumPoolSize(8);
        config.setMinimumIdle(0);
        pool = new com.zaxxer.hikari.HikariDataSource(config);
        sql = JdbcClient.create(pool);
        tx = new TransactionTemplate(new DataSourceTransactionManager(pool));
        ledger = new LedgerStore(sql);
    }

    @AfterEach void cleanup() {
        if (pool != null) pool.close();
        if (schema != null) pg.drop(schema);
    }

    @Test
    void twoConcurrentSpendsCanOnlyPostOnce() throws Exception {
        UUID source = open("owner", 100), left = open("left", 0), right = open("right", 0);
        var outcomes = race(java.util.List.of(
            () -> transfer(UUID.randomUUID(), source,left,100,"owner"),
            () -> transfer(UUID.randomUUID(), source,right,100,"owner")));
        assertThat(outcomes).containsExactlyInAnyOrder("POSTED","INSUFFICIENT_FUNDS");
        assertThat(balance(source)).isZero();
        assertThat(balance(left) + balance(right)).isEqualTo(100);
        assertReconciled(100);
    }

    @Test
    void replayAndConcurrentReversalProduceOneCompensation() throws Exception {
        UUID source = open("owner", 100), target = open("other", 0), id = UUID.randomUUID();
        assertThat(transfer(id, source,target,90,"owner")).isEqualTo("POSTED");
        assertThat(transfer(id, source,target,90,"owner")).isEqualTo("POSTED");
        assertThat(transfer(id, source,target,91,"owner")).isEqualTo("POSTING_ID_CONFLICT");
        var outcomes = race(java.util.List.of(() -> reverse(UUID.randomUUID(),id), () -> reverse(UUID.randomUUID(),id)));
        assertThat(outcomes).containsExactlyInAnyOrder("POSTED","ALREADY_REVERSED");
        assertThat(balance(source)).isEqualTo(100);
        assertThat(balance(target)).isZero();
        assertThat(sql.sql("SELECT count(*) FROM journals WHERE reversal_of=?").param(id).query(Long.class).single())
            .isEqualTo(1);
        assertReconciled(100);
    }

    @Test
    void concurrentDepositAndWithdrawalLeaveCashAndLiabilityInAgreement() throws Exception {
        UUID account = open("customer",500);
        var results = race(java.util.List.of(
            () -> tx.execute(status -> ledger.post(UUID.randomUUID(),"DEPOSIT",LedgerStore.CASH,
                account,100,"operations",null)),
            () -> tx.execute(status -> ledger.post(UUID.randomUUID(),"WITHDRAWAL",account,
                LedgerStore.CASH,75,"customer",null))));
        assertThat(results).containsOnly("POSTED");
        assertThat(balance(account)).isEqualTo(525);
        assertReconciled(525);
    }

    @Test
    void reversedLockOrderDoesNotDeadlockUnderContention() throws Exception {
        UUID left = open("left",500), right = open("right",500);
        var work = new ArrayList<Callable<String>>();
        for (int i=0; i<40; i++) {
            boolean forwards = i % 2 == 0;
            work.add(() -> transfer(UUID.randomUUID(), forwards ? left : right, forwards ? right : left,
                15, forwards ? "left" : "right"));
        }
        assertThat(race(work)).allMatch("POSTED"::equals);
        assertThat(balance(left)).isEqualTo(500);
        assertThat(balance(right)).isEqualTo(500);
        assertReconciled(1000);
    }

    @Test
    void journalConstraintAndImmutabilityAreEnforcedInPostgres() {
        UUID source = open("owner",100);
        UUID id = UUID.randomUUID();
        assertThatThrownBy(() -> sql.sql("""
            INSERT INTO journals(id,kind,currency,period_id) VALUES (?,'TRANSFER','USD','2020-01-01')
            """).param(id).update()).isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class);
        assertThatThrownBy(() -> sql.sql("UPDATE entries SET amount=1 WHERE account_id=?").param(source).update())
            .isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class);
        assertThatThrownBy(() -> sql.sql("DELETE FROM journals").update())
            .isInstanceOf(org.springframework.dao.DataIntegrityViolationException.class);
        assertThat(balance(source)).isEqualTo(100);
        assertReconciled(100);
    }

    @Test
    void randomizedSequencesConserveFundsAndReconcile() {
        UUID[] accounts = new UUID[8];
        for (int i=0;i<accounts.length;i++) accounts[i] = open("owner",1000);
        Random random = new Random(85891);
        for (int i=0;i<200;i++) {
            int source = random.nextInt(accounts.length), target = (source + 1 + random.nextInt(7)) % 8;
            long amount = random.nextInt(1500) + 1L;
            UUID id = UUID.randomUUID();
            long before = balance(accounts[source]);
            String outcome = transfer(id, accounts[source], accounts[target], amount,"owner");
            if (before >= amount) {
                assertThat(outcome).isEqualTo("POSTED");
                assertThat(transfer(id, accounts[source], accounts[target],amount,"owner")).isEqualTo("POSTED");
                assertThat(balance(accounts[source])).isEqualTo(before-amount);
                if (i % 5 == 0) {
                    assertThat(reverse(UUID.randomUUID(),id)).isEqualTo("POSTED");
                    assertThat(balance(accounts[source])).isEqualTo(before);
                }
            } else {
                assertThat(outcome).isEqualTo("INSUFFICIENT_FUNDS");
                assertThat(balance(accounts[source])).isEqualTo(before);
            }
        }
        assertReconciled(8000);
        assertThat(sql.sql("""
            SELECT count(*) FROM (SELECT journal_id FROM entries GROUP BY journal_id
                HAVING sum(CASE WHEN side='DEBIT' THEN amount ELSE -amount END)<>0) imbalanced
            """).query(Long.class).single()).isZero();
    }

    @Test
    void accountCreationKeyIsDurableAndOwnershipIsEnforced() throws Exception {
        var same = race(java.util.List.of(
            () -> tx.execute(status -> ledger.open("operator","owner","same",100)).toString(),
            () -> tx.execute(status -> ledger.open("operator","owner","same",100)).toString()));
        assertThat(same).hasSize(2).containsOnly(same.getFirst());
        UUID id = UUID.fromString(same.getFirst());
        assertThatThrownBy(() -> tx.execute(status -> ledger.open("operator","owner","same",101))).isInstanceOf(ApiError.class);
        assertThatThrownBy(() -> tx.execute(status -> ledger.open("operator","different","same",100)))
            .isInstanceOf(ApiError.class);
        assertThatThrownBy(() -> ledger.account(id,"stranger",false)).isInstanceOf(ApiError.class);
        assertThat(balance(id)).isEqualTo(100);
        assertReconciled(100);
    }

    @Test
    void deniedPostingCannotBecomeACommitWhenFundsArrive() {
        UUID source = open("owner",0), target = open("other",0), id = UUID.randomUUID();
        assertThat(transfer(id,source,target,50,"owner")).isEqualTo("INSUFFICIENT_FUNDS");
        tx.execute(status -> ledger.post(UUID.randomUUID(),"DEPOSIT",LedgerStore.CASH,source,100,"operator",null));
        assertThat(transfer(id,source,target,50,"owner")).isEqualTo("INSUFFICIENT_FUNDS");
        assertThat(transfer(id,source,target,51,"owner")).isEqualTo("POSTING_ID_CONFLICT");
        assertThat(balance(source)).isEqualTo(100);
        assertThat(balance(target)).isZero();
        assertReconciled(100);
    }

    @Test
    void runtimeCanPostThroughContractButCannotWriteJournalOrBalances() {
        UUID source = open("owner",100), target = open("target",0);
        var directDml = java.util.List.of(
            "UPDATE accounts SET balance=900",
            "INSERT INTO journals(id,kind,currency,period_id) VALUES (gen_random_uuid(),'DEPOSIT','USD','2020-01-01')",
            "INSERT INTO entries SELECT * FROM entries LIMIT 1",
            "DELETE FROM posting_receipts",
            "SELECT apply_posting(gen_random_uuid(),'DEPOSIT',NULL,NULL,20,'operator',NULL)");
        for (String statement : directDml) {
            assertThatThrownBy(() -> tx.executeWithoutResult(status -> {
                sql.sql("SET LOCAL ROLE ledger_runtime").update();
                if (statement.startsWith("SELECT")) sql.sql(statement).query(String.class).single();
                else sql.sql(statement).update();
            })).rootCause().isInstanceOf(org.postgresql.util.PSQLException.class)
                .hasMessageContaining("permission denied");
        }
        String posted = tx.execute(status -> {
            sql.sql("SET LOCAL ROLE ledger_runtime").update();
            return ledger.post(UUID.randomUUID(),"TRANSFER",source,target,25,"owner",null);
        });
        assertThat(posted).isEqualTo("POSTED");
        assertThat(balance(source)).isEqualTo(75);
        assertThat(balance(target)).isEqualTo(25);
        assertReconciled(100);
    }

    @Test
    void collidingReversalPostingIdsDoNotBookDifferentOriginals() throws Exception {
        UUID source = open("owner",200), target = open("other",0);
        UUID first = UUID.randomUUID(), second = UUID.randomUUID(), sameReversal = UUID.randomUUID();
        assertThat(transfer(first,source,target,50,"owner")).isEqualTo("POSTED");
        assertThat(transfer(second,source,target,70,"owner")).isEqualTo("POSTED");
        var outcomes = race(java.util.List.of(() -> reverse(sameReversal,first), () -> reverse(sameReversal,second)));
        assertThat(outcomes).containsExactlyInAnyOrder("POSTED","POSTING_ID_CONFLICT");
        assertThat(sql.sql("SELECT count(*) FROM journals WHERE kind='REVERSAL'").query(Long.class).single()).isEqualTo(1);
        assertReconciled(200);
    }

    @Test
    void reconciliationSeparatelyDetectsBrokenJournalShapeAndBalanceDrift() {
        UUID owner = open("owner",100);
        UUID firstJournal = sql.sql("SELECT journal_id FROM entries WHERE account_id=?")
            .param(owner).query(UUID.class).single();
        // This fixture acts as the migration owner to simulate damage from a privileged repair.
        tx.executeWithoutResult(status -> {
            sql.sql("ALTER TABLE entries DISABLE TRIGGER immutable_entries").update();
            sql.sql("DELETE FROM entries WHERE journal_id=? AND account_id=?").params(firstJournal,owner).update();
            sql.sql("ALTER TABLE entries ENABLE TRIGGER immutable_entries").update();
        });
        var result = ledger.reconcile();
        assertThat(result).containsEntry("invalid_journals",1L).containsEntry("mismatched_balances",1L)
            .containsEntry("discrepancies",2L);
    }

    @Test
    void postingCannotUseAnAccountAbsentFromItsLockSnapshot() throws Exception {
        UUID source = open("owner",100), lateAccount = UUID.randomUUID();
        String marker = "late-account-" + UUID.randomUUID();
        try (var blocker = pool.getConnection(); var executor = Executors.newSingleThreadExecutor()) {
            blocker.setAutoCommit(false);
            try (var locking = blocker.prepareStatement("SELECT id FROM accounts WHERE id=? FOR UPDATE")) {
                locking.setObject(1,source);
                locking.executeQuery().close();
            }
            var posting = executor.submit(() -> tx.execute(status -> {
                sql.sql("SELECT set_config('application_name',?,true)").param(marker).query(String.class).single();
                return ledger.post(UUID.randomUUID(),"TRANSFER",source,lateAccount,50,"owner",null);
            }));
            try {
                org.awaitility.Awaitility.await().atMost(java.time.Duration.ofSeconds(8)).until(() ->
                    sql.sql("SELECT EXISTS(SELECT FROM pg_stat_activity WHERE application_name=? AND wait_event_type='Lock')")
                        .param(marker).query(Boolean.class).single());
                sql.sql("INSERT INTO accounts(id,owner_id,classification,currency) VALUES (?,'other','LIABILITY','USD')")
                    .param(lateAccount).update();
            } finally {
                blocker.rollback();
            }
            assertThat(posting.get(8,TimeUnit.SECONDS)).isEqualTo("ACCOUNT_UNAVAILABLE");
        }
        assertThat(balance(source)).isEqualTo(100);
        assertThat(balance(lateAccount)).isZero();
        assertReconciled(100);
    }

    @Test
    void legacyDeniedResultsBackfillAndConflictingPriorEvidenceStopsMigration() {
        String legacySchema = pg.newSchema();
        try {
            var source = new org.springframework.jdbc.datasource.DriverManagerDataSource(
                pg.url(legacySchema),pg.user,pg.password);
            var migration = org.flywaydb.core.Flyway.configure().dataSource(source).defaultSchema(legacySchema)
                .locations("classpath:db/common","classpath:db/ledger");
            migration.target("2").load().migrate();
            var old = JdbcClient.create(source);
            UUID denied = UUID.randomUUID();
            for (String outcome : java.util.List.of("INSUFFICIENT_FUNDS","POSTED")) {
                old.sql("""
                    INSERT INTO outbox(event_id,transaction_id,topic,body)
                    VALUES (gen_random_uuid(),?,'lc.result.v1',jsonb_build_object('payload',
                        jsonb_build_object('postingId',cast(? as text),'outcome',cast(? as text)))::text)
                    """).params(denied,denied,outcome).update();
            }
            assertThatThrownBy(() -> migration.target("4").load().migrate())
                .hasMessageContaining("Legacy ledger results disagree");
            old.sql("DELETE FROM outbox WHERE body::jsonb #>> '{payload,outcome}'='POSTED'").update();
            migration.target("4").load().migrate();
            var upgraded = new LedgerStore(old);
            UUID from = upgraded.open("operator","source","legacy-a",100);
            UUID to = upgraded.open("operator","target","legacy-b",0);
            assertThat(upgraded.post(denied,"TRANSFER",from,to,50,"source",null)).isEqualTo("INSUFFICIENT_FUNDS");
            assertThat(upgraded.reconcile()).containsEntry("discrepancies",0L).containsEntry("customer_minor","100");
        } finally {
            pg.drop(legacySchema);
        }
    }

    private java.util.List<String> race(java.util.List<Callable<String>> operations) throws Exception {
        try (var executor = Executors.newVirtualThreadPerTaskExecutor()) {
            var start = new CountDownLatch(1);
            var futures = operations.stream().map(operation -> executor.submit(() -> {
                start.await();
                return operation.call();
            })).toList();
            start.countDown();
            var results = new ArrayList<String>();
            for (var future : futures) results.add(future.get(20, TimeUnit.SECONDS));
            return results;
        }
    }

    private UUID open(String owner,long money) {
        return tx.execute(status -> ledger.open("operator",owner,UUID.randomUUID().toString(),money));
    }
    private String transfer(UUID id,UUID from,UUID to,long money,String owner) {
        return tx.execute(status -> ledger.post(id,"TRANSFER",from,to,money,owner,null));
    }
    private String reverse(UUID id,UUID original) {
        return tx.execute(status -> ledger.post(id,"REVERSAL",null,null,0,"staff",original));
    }
    private long balance(UUID account) {
        return sql.sql("SELECT balance FROM accounts WHERE id=?").param(account).query(Long.class).single();
    }
    private void assertReconciled(long total) {
        assertThat(ledger.reconcile()).containsEntry("discrepancies",0L)
            .containsEntry("customer_minor",Long.toString(total)).containsEntry("cash_minor",Long.toString(total));
    }
}
