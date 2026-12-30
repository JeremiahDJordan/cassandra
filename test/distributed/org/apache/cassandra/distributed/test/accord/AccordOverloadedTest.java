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
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.batchlog.BatchlogManager;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.exceptions.OverloadedException;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.WriteTimeoutException;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.test.ExecUtil.rethrow;
import static org.apache.cassandra.net.Verb.ACCORD_APPLY_AND_WAIT_REQ;
import static org.apache.cassandra.net.Verb.ACCORD_APPLY_REQ;
import static org.apache.cassandra.net.Verb.ACCORD_BEGIN_RECOVER_REQ;
import static org.apache.cassandra.net.Verb.ACCORD_CHECK_STATUS_REQ;
import static org.apache.cassandra.net.Verb.ACCORD_COMMIT_REQ;
import static org.apache.cassandra.net.Verb.ACCORD_FETCH_DATA_REQ;
import static org.apache.cassandra.net.Verb.ACCORD_NOT_ACCEPT_REQ;
import static org.apache.cassandra.net.Verb.ACCORD_STABLE_THEN_READ_REQ;
import static org.apache.cassandra.utils.AssertionUtils.isInstanceof;
import static org.apache.cassandra.utils.AssertionUtils.isThrowableInstanceof;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Accord rejects transactions while too many earlier ones on their keys have not been applied, here a single one.
 */
public class AccordOverloadedTest extends TestBaseImpl
{
    // what replicas need to apply a transaction, or to recover it
    private static final int[] EXECUTE = Stream.of(ACCORD_COMMIT_REQ, ACCORD_STABLE_THEN_READ_REQ, ACCORD_APPLY_REQ, ACCORD_APPLY_AND_WAIT_REQ,
                                                   ACCORD_BEGIN_RECOVER_REQ, ACCORD_CHECK_STATUS_REQ, ACCORD_FETCH_DATA_REQ)
                                               .mapToInt(verb -> verb.id).toArray();
    private static Cluster cluster;

    @BeforeClass
    public static void setUp() throws IOException
    {
        cluster = init(Cluster.build(3)
                              .withoutVNodes()
                              .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                .set("read_request_timeout", "30s")
                                                .set("write_request_timeout", "2s")
                                                .set("accord.min_soft_reject_count", 0)
                                                .set("accord.max_soft_reject_count", 0))
                              .start());
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'"));
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.normal (k int PRIMARY KEY, v int)"));
    }

    @AfterClass
    public static void tearDown()
    {
        if (cluster != null)
            cluster.close();
    }

    @After
    public void resetFilters()
    {
        cluster.filters().reset();
    }

    @Test
    public void testReadAndWrite()
    {
        leaveWriteUnapplied(1);
        for (String statement : new String[]{ read(1),
                                              "INSERT INTO %s.tbl (k, v) VALUES (1, 2)",
                                              "BEGIN TRANSACTION UPDATE %s.tbl SET v += 1 WHERE k = 1; COMMIT TRANSACTION" })
            assertThatThrownBy(() -> execute(statement)).is(isInstanceof(OverloadedException.class))
                                                        .hasMessageContaining("too many earlier transactions");
    }

    /**
     * A transaction that was not invalidated can still be recovered and executed.
     */
    @Test
    public void testRejectedButNotInvalidated()
    {
        leaveWriteUnapplied(3);
        cluster.filters().verbs(ACCORD_NOT_ACCEPT_REQ.id).drop();
        long start = System.nanoTime();
        assertThatThrownBy(() -> execute(read(3))).is(isInstanceof(ReadFailureException.class));
        // the invalidation has timed out, not the request
        assertThat(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start)).isLessThan(20);
    }

    /**
     * The batch log applies the batch later, so it is a timeout for the client.
     */
    @Test
    public void testLoggedBatchWithNormalTable()
    {
        leaveWriteUnapplied(5);
        assertThatThrownBy(() -> execute("BEGIN BATCH INSERT INTO %1$s.tbl (k, v) VALUES (5, 3); INSERT INTO %1$s.normal (k, v) VALUES (5, 3); APPLY BATCH"))
            .is(isInstanceof(WriteTimeoutException.class))
            .hasMessageContaining("too many earlier transactions")
            .extracting("writeType").hasToString("BATCH");
        assertThat(batches()).isGreaterThan(0);

        // the replay hands the batch over to the hints
        await().atMost(1, TimeUnit.MINUTES).until(() -> {
            cluster.forEach(i -> i.runOnInstance(rethrow(() -> BatchlogManager.instance.forceBatchlogReplay())));
            return batches() == 0;
        });
    }

    private static void leaveWriteUnapplied(int k)
    {
        cluster.filters().verbs(EXECUTE).drop();
        try
        {
            execute("INSERT INTO %s.tbl (k, v) VALUES (" + k + ", 1)");
        }
        catch (Throwable t)
        {
            // the replicas know the write also if it times out
            assertThat(t).is(isThrowableInstanceof(WriteTimeoutException.class));
        }
    }

    private static String read(int k)
    {
        return "BEGIN TRANSACTION LET a = (SELECT v FROM %1$s.tbl WHERE k = " + k + "); LET b = (SELECT v FROM %1$s.tbl WHERE k = " + (k + 1) + "); " +
               "SELECT a.v, b.v; COMMIT TRANSACTION";
    }

    private static Object[][] execute(String statement)
    {
        return cluster.coordinator(1).execute(String.format(statement, KEYSPACE), ConsistencyLevel.QUORUM);
    }

    private static int batches()
    {
        return cluster.stream().mapToInt(i -> i.executeInternal("SELECT id FROM system.batches").length).sum();
    }
}
