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
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.awaitility.Awaitility;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import accord.messages.PreAccept;

import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IMessage;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.impl.Instance;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

/**
 * Transactions that read a table while it migrates to Accord. Node 1 coordinates them and doesn't have the latest value.
 */
public class AccordMigrationTransactionTest extends AccordTestBase
{
    private static final Logger logger = LoggerFactory.getLogger(AccordMigrationTransactionTest.class);

    @BeforeClass
    public static void setupClass() throws IOException
    {
        // without the dynamic snitch node 1 reads from itself and node 2 at a quorum
        setupCluster(builder -> builder.withConfig(config -> config.set("dynamic_snitch", false)
                                                                   .set("accord.migration_concurrency", "2")
                                                                   .set("paxos_variant", "v2")), 3);
    }

    @Override
    protected Logger logger()
    {
        return logger;
    }

    /**
     * The conditional update is the earlier transaction, but its read starts after the reads of the later one, which wait for it
     */
    @Test
    public void testReadsWaitForEarlierTransaction() throws Exception
    {
        createTables();
        repair();
        ExecutorService executor = Executors.newFixedThreadPool(2);
        try
        {
            // a recovery by another node would finish the update
            SHARED_CLUSTER.filters().outbound().verbs(Verb.ACCORD_BEGIN_RECOVER_REQ.id).drop();
            List<IMessage> held = new CopyOnWriteArrayList<>();
            IMessageFilters.Filter replies = SHARED_CLUSTER.filters().outbound().verbs(Verb.ACCORD_PRE_ACCEPT_RSP.id).from(2, 3).to(1)
                                                           .messagesMatching((from, to, message) -> isForWrite(from, message) && held.add(message)).drop();
            Future<Object[][]> update = executor.submit(() -> SHARED_CLUSTER.coordinator(1).execute("UPDATE " + qualifiedAccordTableName + " SET v = 2 WHERE k = 1 IF v = 1", ConsistencyLevel.SERIAL, ConsistencyLevel.QUORUM));
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> held.size() == 2);

            AtomicInteger reads = new AtomicInteger();
            SHARED_CLUSTER.filters().outbound().verbs(Verb.ACCORD_INTEROP_STABLE_THEN_READ_REQ.id).from(1).to(2).messagesMatching((from, to, message) -> {
                reads.incrementAndGet();
                return false;
            }).drop();
            Future<Object[][]> read = executor.submit(() -> execute("LET a = (SELECT v FROM " + qualifiedAccordTableName + " WHERE k = 1);\n" +
                                                                    "LET b = (SELECT * FROM " + qualifiedAccordTableName + " WHERE k = 1);\n" +
                                                                    "SELECT a.v, b.v;"));
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> reads.get() == 2);

            replies.off();
            for (IMessage message : held)
                SHARED_CLUSTER.get(1).receiveMessage(message);
            assertRows(update.get(1, TimeUnit.MINUTES), row(true));
            assertRows(read.get(1, TimeUnit.MINUTES), row(2, 2));
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    @Test
    public void testCondition() throws Exception
    {
        createTables();
        repair();
        writeOnNodes2And3();
        executeConditionally();
        assertRows(read(qualifiedAccordTableName, 1), row(2));
    }

    @Test
    public void testIncrement() throws Exception
    {
        createTables();
        repair();
        writeOnNodes2And3();
        execute("UPDATE " + qualifiedAccordTableName + " SET v += 10 WHERE k = 1;");
        assertRows(read(qualifiedAccordTableName, 1), row(12));
    }

    @Test
    public void testSeveralKeysAndTables() throws Exception
    {
        createTables();
        repair();
        writeOnNodes2And3();
        Object[][] result = execute("LET a = (SELECT v FROM " + qualifiedAccordTableName + " WHERE k = 1);\n" +
                                    "LET b = (SELECT * FROM " + qualifiedAccordTableName + " WHERE k = 2);\n" +
                                    "LET c = (SELECT v FROM " + qualifiedRegularTableName + " WHERE k = 1);\n" +
                                    "SELECT a.v, b.v, c.v;\n" +
                                    "UPDATE " + qualifiedAccordTableName + " SET v += 10 WHERE k = 1;\n" +
                                    "UPDATE " + qualifiedRegularTableName + " SET v = b.v WHERE k = 2;");
        assertRows(result, row(2, 2, 1));
        assertRows(read(qualifiedAccordTableName, 1), row(12));
        assertRows(read(qualifiedRegularTableName, 2), row(2));
    }

    private void createTables()
    {
        SHARED_CLUSTER.schemaChange("CREATE TABLE " + qualifiedAccordTableName + " (k int PRIMARY KEY, v int)");
        SHARED_CLUSTER.schemaChange("CREATE TABLE " + qualifiedRegularTableName + " (k int PRIMARY KEY, v int) WITH transactional_mode='full'");
        for (int k = 1; k <= 2; k++)
        {
            SHARED_CLUSTER.coordinator(1).execute("INSERT INTO " + qualifiedAccordTableName + " (k, v) VALUES (?, 1)", ConsistencyLevel.ALL, k);
            SHARED_CLUSTER.coordinator(1).execute("INSERT INTO " + qualifiedRegularTableName + " (k, v) VALUES (?, 1)", ConsistencyLevel.ALL, k);
        }
        SHARED_CLUSTER.schemaChange("ALTER TABLE " + qualifiedAccordTableName + " WITH transactional_mode='full'");
    }

    private void repair()
    {
        SHARED_CLUSTER.get(1).nodetoolResult("repair", "-full", "-skip-paxos", "-skip-accord", KEYSPACE, accordTableName).asserts().success();
    }

    // as after a Paxos commit at QUORUM
    private void writeOnNodes2And3()
    {
        for (int node = 2; node <= 3; node++)
            for (int k = 1; k <= 2; k++)
                SHARED_CLUSTER.get(node).executeInternal("UPDATE " + qualifiedAccordTableName + " SET v = 2 WHERE k = ?", k);
    }

    private void executeConditionally()
    {
        execute("LET r = (SELECT v FROM " + qualifiedAccordTableName + " WHERE k = 1);\n" +
                "IF r.v = 1 THEN\n" +
                "  UPDATE " + qualifiedAccordTableName + " SET v = 3 WHERE k = 1;\n" +
                "END IF");
    }

    private static boolean isForWrite(int node, IMessage message)
    {
        return SHARED_CLUSTER.get(node).callsOnInstance(() -> {
            Object reply = Instance.deserializeMessage(message).payload;
            return reply instanceof PreAccept.PreAcceptOk && ((PreAccept.PreAcceptOk) reply).txnId.isWrite();
        }).call();
    }

    private static Object[][] execute(String statements)
    {
        return SHARED_CLUSTER.coordinator(1).execute("BEGIN TRANSACTION\n" + statements + "\nCOMMIT TRANSACTION", ConsistencyLevel.QUORUM);
    }

    private static Object[][] read(String table, int k)
    {
        return SHARED_CLUSTER.coordinator(2).execute("SELECT v FROM " + table + " WHERE k = ?", ConsistencyLevel.SERIAL, k);
    }
}
