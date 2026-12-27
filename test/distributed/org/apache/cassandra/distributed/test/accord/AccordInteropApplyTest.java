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

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;

import org.awaitility.Awaitility;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.exceptions.WriteTimeoutException;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.tcm.ClusterMetadata;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertEquals;

/**
 * Writes that are acknowledged at a consistency level, while a replica needs the whole transaction to apply it
 */
@RequiresClusterMetadataService
public class AccordInteropApplyTest extends TestBaseImpl
{
    private static final String INSERT = withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)");
    private static final String SELECT = withKeyspace("SELECT k, v FROM %s.tbl WHERE k = ?");

    private static Cluster cluster;

    @BeforeClass
    public static void setUpCluster() throws Throwable
    {
        cluster = init(Cluster.build(3).withConfig(c -> c.with(NETWORK, GOSSIP).set("write_request_timeout", "10s")).start(), 3);
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='mixed_reads'"));
    }

    @AfterClass
    public static void tearDownCluster()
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
    public void testReplicaWithoutTransaction()
    {
        cluster.filters().verbs(Verb.ACCORD_PRE_ACCEPT_REQ.id, Verb.ACCORD_COMMIT_REQ.id, Verb.ACCORD_STABLE_THEN_READ_REQ.id).to(3).drop();
        cluster.coordinator(1).execute(INSERT, ConsistencyLevel.ALL, 1, 1);
        assertRows(cluster.get(3).executeInternal(SELECT, 1), row(1, 1));
    }

    /**
     * The replicas have promised a recovery, which never ends, before they get the write
     */
    @Test
    public void testRecoveryHasBegun() throws Throwable
    {
        String delay = cluster.get(1).callOnInstance(DatabaseDescriptor::getAccordRecoverTxnDelay);
        cluster.forEach(i -> i.runOnInstance(() -> DatabaseDescriptor.setAccordRecoverTxnDelay("1s")));
        CountDownLatch promised = new CountDownLatch(1);
        cluster.filters().outbound().verbs(Verb.ACCORD_BEGIN_RECOVER_RSP.id).from(2, 3).messagesMatching((from, to, message) -> {
            promised.countDown();
            return true;
        }).drop();
        // otherwise nodes 2 and 3 get the write from node 1 in another way
        cluster.filters().verbs(Verb.ACCORD_BEGIN_RECOVER_RSP.id, Verb.ACCORD_CHECK_STATUS_RSP.id).from(1).drop();
        cluster.filters().outbound().verbs(Verb.ACCORD_INTEROP_APPLY_REQ.id).from(1).messagesMatching((from, to, message) -> {
            Uninterruptibles.awaitUninterruptibly(promised, 1, TimeUnit.MINUTES);
            return false;
        }).drop();

        ExecutorService executor = Executors.newSingleThreadExecutor();
        try
        {
            Future<?> write = executor.submit(() -> cluster.coordinator(1).execute(INSERT, ConsistencyLevel.QUORUM, 3, 3));
            for (int node = 2; node <= 3; node++)
            {
                IInvokableInstance replica = cluster.get(node);
                Awaitility.await().atMost(1, TimeUnit.MINUTES).untilAsserted(() -> assertRows(replica.executeInternal(SELECT, 3), row(3, 3)));
            }
            try
            {
                write.get(1, TimeUnit.MINUTES);
            }
            catch (ExecutionException e)
            {
                // the answer of a replica that has promised a recovery doesn't count for the level
                assertEquals(WriteTimeoutException.class.getName(), e.getCause().getClass().getName());
            }
        }
        finally
        {
            promised.countDown();
            executor.shutdownNow();
            cluster.forEach(i -> i.runOnInstance(() -> DatabaseDescriptor.setAccordRecoverTxnDelay(delay)));
        }
    }

    @Test
    public void testStaleReplica()
    {
        // the coordinator sends to the replicas in this order, so that node 2 comes after the stale one
        int id = cluster.get(1).callOnInstance(() -> ClusterMetadata.current().myNodeId().id());
        cluster.get(2).nodetoolResult("accord", "mark_stale", Integer.toString(id)).asserts().success();
        try
        {
            cluster.coordinator(3).execute(INSERT, ConsistencyLevel.QUORUM, 2, 2);
            assertRows(cluster.coordinator(2).execute(SELECT, ConsistencyLevel.QUORUM, 2), row(2, 2));
        }
        finally
        {
            cluster.get(2).nodetoolResult("accord", "mark_rejoining", "--force", Integer.toString(id)).asserts().success();
        }
    }
}
