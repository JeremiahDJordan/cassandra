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

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.Test;

import accord.local.BootstrapReason;
import accord.local.CommandStore;
import accord.local.ExecutionContext;
import accord.local.Node;
import accord.primitives.Ranges;
import accord.primitives.Timestamp;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.accord.AccordCommandStore;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.api.TokenKey;
import org.apache.cassandra.tcm.ClusterMetadata;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.net.Verb.ACCORD_GET_MAX_CONFLICT_RSP;
import static org.apache.cassandra.net.Verb.VALIDATION_REQ;
import static org.apache.cassandra.service.accord.AccordService.getBlocking;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

@RequiresClusterMetadataService
public class AccordRebootstrapReadTest extends TestBaseImpl
{
    private static final int KEYS = 20;

    /**
     * Node 3 repairs its data after it has lost its log. The data contains transactions that were applied during the repair,
     * so node 3 mustn't answer reads that execute before them.
     */
    @Test
    public void testUnsafeToReadBeforeWritesDuringRepair() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withoutVNodes()
                                           .withConfig(c -> c.with(NETWORK, GOSSIP))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));
            write(cluster, 1);

            CountDownLatch repairing = new CountDownLatch(1);
            CountDownLatch written = new CountDownLatch(1);
            cluster.filters().verbs(VALIDATION_REQ.id).from(3).messagesMatching((from, to, message) -> {
                repairing.countDown();
                Uninterruptibles.awaitUninterruptibly(written, 2, TimeUnit.MINUTES);
                return false;
            }).drop();
            Future<?> rebootstrap = cluster.get(3).asyncRunsOnInstance(() -> getBlocking(((AccordService) AccordService.instance()).rebootstrap(BootstrapReason.LOG_INCOMPLETE, true))).call();
            assertTrue(repairing.await(2, TimeUnit.MINUTES));
            // timestamps are ordered by the epoch first, and the rebootstrap ends in a later one
            long epoch = cluster.get(3).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
            write(cluster, 2);
            written.countDown();
            rebootstrap.get(5, TimeUnit.MINUTES);

            for (int k = 0; k < KEYS; k++)
            {
                Object[][] rows = cluster.get(3).executeInternal(withKeyspace("SELECT v, writetime(v) FROM %s.tbl WHERE k = ?"), k);
                assertEquals(2, rows[0][0]);
                long writtenAt = (long) rows[0][1];
                int key = k;
                assertTrue("Key " + k, cluster.get(3).callOnInstance(() -> isUnsafeToReadAt(key, epoch, writtenAt)));
                assertFalse("Key " + k, cluster.get(3).callOnInstance(() -> isUnsafeToReadAt(key, node().epoch(), node().uniqueNow())));
            }
        }
    }

    /**
     * The data is there, but the bound for reads isn't. The first repair fails because of that, and the next one succeeds.
     */
    @Test
    public void testRebootstrapWithoutQuorumAfterRepair() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withoutVNodes()
                                           .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                             .set("accord.range_syncpoint_timeout", "5s")
                                                             .set("accord.retry_bootstrap", "1s"))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));
            write(cluster, 1);

            IInvokableInstance node = cluster.get(3);
            AtomicBoolean repaired = new AtomicBoolean();
            cluster.filters().verbs(VALIDATION_REQ.id).from(3).messagesMatching((from, to, message) -> {
                repaired.set(true);
                return false;
            }).drop();
            IMessageFilters.Filter unanswered = cluster.filters().verbs(ACCORD_GET_MAX_CONFLICT_RSP.id).to(3).messagesMatching((from, to, message) -> repaired.get()).drop();
            Future<?> rebootstrap = node.asyncRunsOnInstance(() -> getBlocking(((AccordService) AccordService.instance()).rebootstrap(BootstrapReason.LOG_INCOMPLETE, true))).call();
            node.logs().watchFor(Duration.ofMinutes(2), "Failed bootstrap at PartialFetch .*Retrying");
            assertFalse(rebootstrap.isDone());

            unanswered.off();
            rebootstrap.get(3, TimeUnit.MINUTES);
            for (int k = 0; k < KEYS; k++)
                assertRows(cluster.coordinator(3).execute(withKeyspace("SELECT v FROM %s.tbl WHERE k = ?"), ConsistencyLevel.SERIAL, k), row(1));
        }
    }

    private static void write(Cluster cluster, int v)
    {
        for (int k = 0; k < KEYS; k++)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)"), ConsistencyLevel.QUORUM, k, v);
    }

    private static Node node()
    {
        return ((AccordService) AccordService.instance()).node();
    }

    private static boolean isUnsafeToReadAt(int k, long epoch, long micros)
    {
        TableMetadata table = Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl").metadata();
        TokenKey key = new TokenKey(table.id, table.partitioner.getToken(Int32Type.instance.decompose(k)));
        Timestamp at = Timestamp.fromValues(epoch, micros, Node.Id.NONE);
        for (CommandStore commandStore : node().commandStores().all())
        {
            if (!((AccordCommandStore) commandStore).tableId().equals(table.id))
                continue;

            Ranges safe = getBlocking(commandStore.submit((ExecutionContext.Empty) () -> "Test", safeStore -> safeStore.safeToReadAt(at)));
            if (safe.contains(key))
                return false;
        }
        return true;
    }
}
