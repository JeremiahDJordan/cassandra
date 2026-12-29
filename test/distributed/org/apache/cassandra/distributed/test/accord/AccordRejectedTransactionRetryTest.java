/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.distributed.test.accord;

import java.io.IOException;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import com.google.common.util.concurrent.Uninterruptibles;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.Argument;
import net.bytebuddy.implementation.bind.annotation.SuperCall;
import net.bytebuddy.implementation.bind.annotation.This;

import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import accord.api.RoutingKey;
import accord.coordinate.CheckInvalidated;
import accord.coordinate.CoordinateTransaction;
import accord.coordinate.Infer.InvalidIf;
import accord.coordinate.Outcome;
import accord.local.CommandStore;
import accord.local.CommandStores.LatentStoreSelector;
import accord.local.Node;
import accord.local.SafeCommandStore;
import accord.messages.Accept;
import accord.primitives.FullKeyRoute;
import accord.primitives.Timestamp;
import accord.primitives.TxnId;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.impl.Instance;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.WriteFailureException;
import org.apache.cassandra.exceptions.WriteTimeoutException;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.api.TokenKey;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Shared;

import static java.util.concurrent.TimeUnit.SECONDS;
import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.SERIAL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

public class AccordRejectedTransactionRetryTest extends AccordTestBase
{
    private static final int WRITE_TIMEOUT_SECONDS = 6;
    private static final String INSERT = "INSERT INTO %s (k, v) VALUES (1, 1)";
    private static final String SELECT = "SELECT v FROM %s WHERE k = 1";
    private static final String INCREMENT = "BEGIN TRANSACTION UPDATE %s SET v += 1 WHERE k = 1; COMMIT TRANSACTION";

    @Override
    protected Logger logger()
    {
        return LoggerFactory.getLogger(AccordRejectedTransactionRetryTest.class);
    }

    @BeforeClass
    public static void setupClass() throws IOException
    {
        setupCluster(builder -> builder.withInstanceInitializer(Reject::install)
                                       .appendConfig(c -> c.with(NETWORK)
                                                           .set("paxos_variant", "v2")
                                                           .set("write_request_timeout", WRITE_TIMEOUT_SECONDS + "s")
                                                           .set("read_request_timeout", "25s")
                                                           .set("accord.expire_txn", "6s")
                                                           .set("accord.recover_txn", "30s")), 3);
    }

    @After
    public void clearRejections()
    {
        Rejections.current = null;
    }

    @Test
    public void testInsert()
    {
        createTable("k int, id timeuuid, v int, PRIMARY KEY (k, id)");
        retry("INSERT INTO %s (k, id, v) VALUES (1, now(), 1)");
        assertRows(execute(SELECT), row(1));

        retry("INSERT INTO %s (k, id, v) VALUES (2, now(), 2) USING TTL 600");
        Object[][] rows = execute("SELECT v, ttl(v) FROM %s WHERE k = 2");
        assertEquals(1, rows.length);
        assertEquals(2, rows[0][0]);
        int ttl = (int) rows[0][1];
        assertTrue(ttl > 0 && ttl <= 600);
    }

    @Test
    public void testListUpdates()
    {
        createTable("k int PRIMARY KEY, l list<int>");
        retry("UPDATE %s SET l = l + [3, 4] WHERE k = 1");
        retry("UPDATE %s SET l = [1, 2] + l WHERE k = 1");
        assertRows(execute("SELECT l FROM %s WHERE k = 1"), row(Arrays.asList(1, 2, 3, 4)));
    }

    @Test
    public void testConditionalUpdateAndIncrement()
    {
        createTable();
        execute(INSERT);
        assertRows(retry("UPDATE %s SET v = 2 WHERE k = 1 IF v = 1"), row(true));
        assertRows(execute(SELECT), row(2));
        retry(INCREMENT);
        assertRows(execute(SELECT), row(3));
    }

    @Test
    public void testReads()
    {
        createTable();
        execute(INSERT);
        assertRows(retry(SELECT), row(1));

        // A scan can coordinate a transaction for each range.
        Rejections rejections = reject(1);
        assertRows(execute("SELECT k, v FROM %s"), row(1, 1));
        assertTrue(rejections.didReject);
        assertTrue(rejections.attempts.get() >= 2);
    }

    @Test
    public void testAllAttemptsRejected()
    {
        createTable();
        reject(Integer.MAX_VALUE);
        assertFailure(INSERT, WriteFailureException.class, 3);
        reject(Integer.MAX_VALUE);
        assertFailure(SELECT, ReadFailureException.class, 3);
        assertRows(execute(SELECT));
    }

    @Test
    public void testInvalidationWithoutQuorum()
    {
        createTable();
        SHARED_CLUSTER.filters().verbs(Verb.ACCORD_NOT_ACCEPT_REQ.id).from(1).to(2, 3).drop();
        reject(1);
        assertFailure(SELECT, ReadFailureException.class, 1);
    }

    @Test
    public void testOverloaded()
    {
        createTable();
        reject(1).overloaded = true;
        assertFailure(INSERT, OverloadedException.class, 1);
        assertRows(execute(SELECT));
    }

    @Test
    public void testWriteDeadline()
    {
        createTable();
        Rejections rejections = reject(1);
        rejections.delayFirst = true;
        SHARED_CLUSTER.filters().verbs(Verb.ACCORD_PRE_ACCEPT_REQ.id).from(1).to(2, 3)
                                .messagesMatching((from, to, message) -> rejections.attempts.get() == 2).drop();
        long start = System.nanoTime();
        assertFailure(INSERT, WriteTimeoutException.class, 2);
        // less than the delay of the first attempt and another whole timeout
        assertTrue(System.nanoTime() - start < SECONDS.toNanos(WRITE_TIMEOUT_SECONDS / 2 + WRITE_TIMEOUT_SECONDS));
    }

    @Test
    public void testRecoveryDuringRetry() throws Exception
    {
        testRecoveryBefore(2, reject(1));
    }

    /**
     * The replicas refuse the first attempt, as they know that it is invalidated
     */
    @Test
    public void testRecoveryBeforeFirstAttempt() throws Exception
    {
        Rejections rejections = reject(0);
        rejections.didReject = true;
        testRecoveryBefore(1, rejections);
    }

    private void testRecoveryBefore(int attempt, Rejections rejections) throws Exception
    {
        Rejections.current = null;
        createTable();
        execute(INSERT);
        rejections.heldAttempt = attempt;
        Rejections.current = rejections;
        Future<?> result = SHARED_CLUSTER.coordinator(1).asyncExecuteWithResult(String.format(INCREMENT, qualifiedAccordTableName), QUORUM);
        Runnable start = rejections.held.get(10, SECONDS);
        try
        {
            if (attempt > 1)
                awaitInvalidated(); // the recovery is refused while node 2 doesn't know it yet
            assertEquals("Invalidated", recover(2));
            awaitInvalidated();
        }
        finally
        {
            start.run();
        }
        result.get(10, SECONDS);
        assertAttempts(2);
        assertRows(execute(SELECT), row(2));
    }

    @Test
    public void testKeyMigration()
    {
        createTable();
        execute(INSERT);
        SHARED_CLUSTER.schemaChange("ALTER TABLE " + qualifiedAccordTableName + " WITH transactional_mode = 'off'");
        reject(1);
        assertRows(SHARED_CLUSTER.coordinator(1).execute(String.format(SELECT, qualifiedAccordTableName), SERIAL), row(1));
        assertAttempts(2);
    }

    /**
     * The recovery completes the first attempt, so there must be no second one
     */
    @Test
    public void testRecoveryAppliesFirstAttempt() throws Exception
    {
        createTable();
        execute(INSERT);
        Rejections rejections = reject(0);
        rejections.didReject = true;
        rejections.isSlow = true;
        // one replica accepts it, and the other gets the request once it has been recovered
        AtomicLong acceptId = new AtomicLong();
        CompletableFuture<Integer> accepted = new CompletableFuture<>();
        CountDownLatch recovered = new CountDownLatch(1);
        SHARED_CLUSTER.filters().verbs(Verb.ACCORD_ACCEPT_REQ.id).from(1).to(2, 3).messagesMatching((from, to, message) -> {
            boolean isWrite = SHARED_CLUSTER.get(to).callOnInstance(() -> ((Accept) Instance.deserializeMessage(message).payload).txnId.isWrite());
            if (isWrite && !acceptId.compareAndSet(0, message.id()))
                Uninterruptibles.awaitUninterruptibly(recovered, 20, SECONDS);
            return false;
        }).drop();
        SHARED_CLUSTER.filters().verbs(Verb.ACCORD_ACCEPT_RSP.id).to(1).messagesMatching((from, to, message) -> {
            if (message.id() != acceptId.get())
                return false;
            accepted.complete(from);
            return true;
        }).drop();
        Future<?> result = SHARED_CLUSTER.coordinator(1).asyncExecuteWithResult(String.format(INCREMENT, qualifiedAccordTableName), QUORUM);
        try
        {
            assertNotEquals("Invalidated", recover(accepted.get(10, SECONDS)));
        }
        finally
        {
            recovered.countDown();
        }
        assertThatThrownBy(() -> result.get(20, SECONDS)).isInstanceOf(ExecutionException.class);
        assertAttempts(1);
        assertRows(execute(SELECT), row(2));
    }

    // node 2 only waits until it has invalidated it itself
    private void awaitInvalidated()
    {
        String table = accordTableName;
        SHARED_CLUSTER.get(2).runOnInstance(() -> {
            TableMetadata metadata = Schema.instance.getTableMetadata(KEYSPACE, table);
            RoutingKey key = new TokenKey(metadata.id, metadata.partitioner.getToken(Int32Type.instance.decompose(1)));
            TxnId id = TxnId.parse(Rejections.current.first);
            Awaitility.await().atMost(Duration.ofSeconds(5)).until(() -> FBUtilities.waitOnFuture(AccordService.toFuture(CheckInvalidated.checkInvalidated(AccordService.instance().node(), id, key))));
        });
    }

    // recovers the first attempt through the given node
    private String recover(int coordinator)
    {
        String table = accordTableName;
        return SHARED_CLUSTER.get(coordinator).callOnInstance(() -> {
            Node node = AccordService.instance().node();
            TableMetadata metadata = Schema.instance.getTableMetadata(KEYSPACE, table);
            RoutingKey key = new TokenKey(metadata.id, metadata.partitioner.getToken(Int32Type.instance.decompose(1)));
            FullKeyRoute route = new FullKeyRoute(key, new RoutingKey[]{ key });
            TxnId id = TxnId.parse(Rejections.current.first);
            Future<? extends Outcome> recovery = AccordService.toFuture(node.recover(id, InvalidIf.NotKnownToBeInvalid, route,
                                                                                     LatentStoreSelector.standard()));
            return FBUtilities.waitOnFuture(recovery, Duration.ofSeconds(10)).asProgressToken().status.name();
        });
    }

    private void createTable()
    {
        createTable("k int PRIMARY KEY, v int");
    }

    private void createTable(String columns)
    {
        SHARED_CLUSTER.schemaChange("CREATE TABLE " + qualifiedAccordTableName + " (" + columns + ") WITH transactional_mode = 'full'");
        String table = accordTableName;
        SHARED_CLUSTER.get(1).runOnInstance(() -> Reject.table = Schema.instance.getTableMetadata(KEYSPACE, table).id);
    }

    private Object[][] execute(String cql)
    {
        return SHARED_CLUSTER.coordinator(1).execute(String.format(cql, qualifiedAccordTableName), QUORUM);
    }

    private Object[][] retry(String cql)
    {
        reject(1);
        Object[][] result = execute(cql);
        assertAttempts(2);
        return result;
    }

    private void assertFailure(String cql, Class<? extends Throwable> type, int attempts)
    {
        assertThatThrownBy(() -> execute(cql)).matches(t -> t.getClass().getName().equals(type.getName()), type.getName());
        assertAttempts(attempts);
    }

    private static Rejections reject(int count)
    {
        Rejections.current = new Rejections(count);
        return Rejections.current;
    }

    private static void assertAttempts(int expected)
    {
        Rejections rejections = Rejections.current;
        Rejections.current = null;
        assertTrue(rejections.didReject);
        assertEquals(expected, rejections.attempts.get());
    }

    @Shared
    public static class Rejections
    {
        public static volatile Rejections current;
        public final AtomicInteger attempts = new AtomicInteger();
        public final int count;
        public volatile String rejected;
        public volatile boolean didReject;
        public volatile boolean overloaded;
        public volatile boolean delayFirst;
        public volatile String first;
        public volatile int heldAttempt;
        public volatile boolean isSlow;
        public final CompletableFuture<Runnable> held = new CompletableFuture<>();

        public Rejections(int count)
        {
            this.count = count;
        }
    }

    public static class Reject
    {
        static volatile TableId table;

        static void install(ClassLoader loader, int node)
        {
            new ByteBuddy().rebase(CommandStore.class)
                           .method(named("preaccept"))
                           .intercept(MethodDelegation.to(Reject.class))
                           .make()
                           .load(loader, ClassLoadingStrategy.Default.INJECTION);
            if (node == 1)
                new ByteBuddy().rebase(CoordinateTransaction.class)
                               .method(named("start"))
                               .intercept(MethodDelegation.to(Reject.class))
                               .make()
                               .load(loader, ClassLoadingStrategy.Default.INJECTION);
        }

        public static void start(@This CoordinateTransaction txn, @SuperCall Runnable start)
        {
            Rejections rejections = Rejections.current;
            if (rejections != null && ((TokenKey) txn.scope().homeKey()).table().equals(table))
            {
                int attempt = rejections.attempts.incrementAndGet();
                if (attempt == 1)
                    rejections.first = txn.txnId().toString();
                if (attempt <= rejections.count)
                    rejections.rejected = txn.txnId().toString();
                if (attempt == 1 && rejections.delayFirst)
                {
                    // Use half the request timeout before the retry.
                    AccordService.instance().node().scheduler().once(start, WRITE_TIMEOUT_SECONDS / 2, SECONDS);
                    return;
                }
                if (attempt == rejections.heldAttempt)
                {
                    rejections.held.complete(() -> txn.executor().execute(start));
                    return;
                }
            }
            start.run();
        }

        public static Timestamp preaccept(@Argument(0) TxnId id, @Argument(2) SafeCommandStore store,
                                          @SuperCall Callable<Timestamp> preaccept) throws Exception
        {
            Rejections rejections = Rejections.current;
            if (rejections != null && rejections.isSlow && id.toString().equals(rejections.first))
                return store.node().uniqueTimestamp(id);
            if (rejections == null || !id.toString().equals(rejections.rejected))
                return preaccept.call();

            rejections.didReject = true;
            Timestamp later = store.node().uniqueTimestamp(id);
            return rejections.overloaded ? later.addFlag(Timestamp.Flag.SOFT_REJECT) : later.asRejected();
        }
    }
}
