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

import org.awaitility.Awaitility;
import org.junit.Test;

import accord.local.RedundantBefore;
import accord.primitives.Ranges;
import accord.primitives.TxnId;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.TokenRange;
import org.apache.cassandra.service.accord.journal.AccordJournal;

import static accord.local.durability.DurabilityService.SyncLocal.Self;
import static accord.local.durability.DurabilityService.SyncReadable.UnknownReadable;
import static accord.local.durability.DurabilityService.SyncRemote.All;
import static org.apache.cassandra.cql3.QueryProcessor.executeInternal;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.service.accord.AccordService.getBlocking;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

@RequiresClusterMetadataService
public class AccordLostJournalTest extends TestBaseImpl
{
    @Test
    public void testStartWithoutJournal() throws IOException
    {
        try (Cluster cluster = startCluster())
        {
            IInvokableInstance node = cluster.get(2);
            ClusterUtils.stopUnchecked(node);
            node.startup();
            assertRead(cluster, 1);

            awaitShardBounds(node);
            // only nodes 2 and 3 have the second write
            int[] verbs = Stream.of(Verb.values()).filter(verb -> verb.name().startsWith("ACCORD_")).mapToInt(verb -> verb.id).toArray();
            cluster.filters().verbs(verbs).from(1).drop();
            cluster.filters().verbs(verbs).to(1).drop();
            write(cluster, 2);
            compactJournal(node);
            stopAndRemoveJournal(node);
            cluster.filters().reset();
            node.config().set("accord.journal.replay", "REBOOTSTRAP_INCOMPLETE");
            node.startup();
            assertEquals(0, node.executeInternal("SELECT * FROM system_accord.journal").length);
            ClusterUtils.stopUnchecked(cluster.get(3));
            assertRead(cluster, 2);

            stopAndRemoveJournal(node);
            node.config().set("accord.journal.replay", "PART_NON_DURABLE");
            assertStartIsRefused(node);
        }
    }

    @Test
    public void testUnsafeStartWithoutJournal() throws IOException
    {
        testUnsafeStart(false);
    }

    @Test
    public void testUnsafeStartWithCompactedJournal() throws IOException
    {
        testUnsafeStart(true);
    }

    private static void testUnsafeStart(boolean compactJournal) throws IOException
    {
        try (Cluster cluster = startCluster())
        {
            IInvokableInstance node = cluster.get(2);
            awaitShardBounds(node);
            write(cluster, 2);
            if (compactJournal)
                compactJournal(node);
            stopAndRemoveJournal(node);
            node.config().set("accord.journal.stop_marker_failure_policy", "ALLOW_UNSAFE_STARTUP");
            node.startup();
            assertEquals(compactJournal ? 1 : 0, node.executeInternal("SELECT * FROM system_accord.commands_for_key").length);
            assertRead(cluster, 2);
            write(cluster, 3);
            assertRead(cluster, 3);
        }
    }

    @Test
    public void testRebootstrapWithEmptyStartMarker() throws IOException
    {
        try (Cluster cluster = startCluster())
        {
            IInvokableInstance node = cluster.get(2);
            ClusterUtils.stopUnchecked(node);
            File marker = new File(ClusterUtils.getJournalDirectory(node), "started");
            marker.delete();
            marker.createFileIfNotExists();
            node.config().set("accord.journal.replay", "REBOOTSTRAP_INCOMPLETE");
            node.startup();
            assertRead(cluster, 1);
        }
    }

    /**
     * A node that has last run a version without system_accord.node_state still has its compacted segments
     */
    @Test
    public void testStartWithoutJournalAfterUpgrade() throws IOException
    {
        try (Cluster cluster = startCluster())
        {
            IInvokableInstance node = cluster.get(2);
            compactJournal(node);
            node.runOnInstance(() -> executeInternal("DELETE FROM system_accord.node_state WHERE key = 'local'"));
            node.flush("system_accord");
            stopAndRemoveJournal(node);
            assertStartIsRefused(node);
        }
    }

    private static Cluster startCluster() throws IOException
    {
        Cluster cluster = init(Cluster.build(3)
                                      .withoutVNodes()
                                      .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                  .set("accord.journal.enable_compaction", false)
                                                                  .set("accord.catchup_on_start", false))
                                      .start());
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int) WITH transactional_mode='full'"));
        write(cluster, 1);
        return cluster;
    }

    private static void assertStartIsRefused(IInvokableInstance node)
    {
        assertThatThrownBy(node::startup).hasMessageContaining("Accord has run on this node before");
        // the failed start leaves its port in use
        node.runOnInstance(() -> MessagingService.instance().shutdown());
    }

    /**
     * What is saved for the key from here on depends on bounds that are only in the journal
     */
    private static void awaitShardBounds(IInvokableInstance node)
    {
        node.runOnInstance(() -> {
            AccordService accord = (AccordService) AccordService.instance();
            ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl");
            TableMetadata table = cfs.metadata();
            Ranges ranges = Ranges.single(TokenRange.fullRange(table.id, table.partitioner));
            getBlocking(accord.sync(null, TxnId.NONE, ranges, null, null, Self, All, UnknownReadable, 1L, TimeUnit.MINUTES));
            // the bounds wait for a flush of the table
            cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);
            Awaitility.await().until(() -> Stream.of(accord.node().commandStores().all())
                                                 .allMatch(store -> store.unsafeGetRedundantBefore().min(ranges, RedundantBefore.Bounds::cleanCfkBefore).hlc() > 0));
        });
    }

    private static void compactJournal(IInvokableInstance node)
    {
        node.runOnInstance(() -> {
            AccordJournal journal = ((AccordService) AccordService.instance()).journal();
            journal.closeCurrentSegmentForTestingIfNonEmpty();
            journal.runCompactorForTesting();
        });
    }

    private static void write(Cluster cluster, int value)
    {
        cluster.coordinator(3).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, ?)"), ConsistencyLevel.QUORUM, value);
    }

    private static void assertRead(Cluster cluster, int value)
    {
        for (int node = 1; node <= 2; node++)
            assertRows(cluster.coordinator(node).execute(withKeyspace("SELECT * FROM %s.tbl WHERE k = 1"), ConsistencyLevel.SERIAL), row(1, value));
    }

    private static void stopAndRemoveJournal(IInvokableInstance node)
    {
        ClusterUtils.stopUnchecked(node);
        ClusterUtils.getJournalDirectory(node).deleteRecursive();
    }
}
