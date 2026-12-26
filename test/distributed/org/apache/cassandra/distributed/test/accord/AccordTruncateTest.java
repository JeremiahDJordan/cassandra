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
import java.nio.ByteBuffer;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.Test;

import accord.local.Command;
import accord.local.CommandStore;
import accord.primitives.Status;
import accord.primitives.Txn;
import accord.primitives.TxnId;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.journal.Journal;
import org.apache.cassandra.journal.RecordPointer;
import org.apache.cassandra.service.accord.AccordCommandStore;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.JournalKey;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.FBUtilities;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.utils.Clock.Global.currentTimeMillis;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class AccordTruncateTest extends TestBaseImpl
{
    @Test
    public void testReplayLeavesOutTruncatedRows() throws Throwable
    {
        try (Cluster cluster = cluster())
        {
            insert(cluster, 1);
            cluster.coordinator(1).execute(withKeyspace("TRUNCATE %s.tbl"), ConsistencyLevel.ALL);
            insert(cluster, 2);
            restartAndReplayAll(cluster);
            assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT k FROM %s.tbl")), row(2));
            // the transactions also wrote to this table
            assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT k FROM %s.other")), row(1), row(2));
        }
    }

    @Test
    public void testReplayAfterCompactionOfJournal() throws Throwable
    {
        try (Cluster cluster = cluster())
        {
            insert(cluster, 1);
            cluster.coordinator(1).execute(withKeyspace("TRUNCATE %s.tbl"), ConsistencyLevel.ALL);
            cluster.get(1).runOnInstance(() -> {
                ((AccordService) AccordService.instance()).journal().closeCurrentSegmentForTestingIfNonEmpty();
                ((AccordService) AccordService.instance()).journal().runCompactorForTesting();
            });
            insert(cluster, 2);
            restartAndReplayAll(cluster);
            assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT k FROM %s.tbl")), row(2));
        }
    }

    /**
     * The clock of a coordinator can be behind, so by time its transaction can be older than the truncation
     */
    @Test
    public void testReplayKeepsLaterWriteWithEarlierTimestamp() throws Throwable
    {
        try (Cluster cluster = cluster())
        {
            insert(cluster, 1);
            cluster.coordinator(1).execute(withKeyspace("TRUNCATE %s.tbl"), ConsistencyLevel.ALL);
            cluster.get(1).runOnInstance(() -> {
                ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl");
                RecordPointer position = SystemKeyspace.getTruncatedAccordPosition(cfs.metadata.id);
                SystemKeyspace.saveTruncationRecord(cfs, currentTimeMillis() + TimeUnit.HOURS.toMillis(1), CommitLogPosition.NONE, position);
            });
            insert(cluster, 2);
            restartAndReplayAll(cluster);
            assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT k FROM %s.tbl")), row(2));
        }
    }

    @Test
    public void testTruncationRecord() throws Throwable
    {
        try (Cluster cluster = cluster())
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.plain (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE MATERIALIZED VIEW %1$s.mv AS SELECT * FROM %1$s.plain WHERE k IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k)"));
            for (String table : new String[]{ "tbl", "plain" })
                cluster.coordinator(1).execute(withKeyspace("TRUNCATE %s." + table), ConsistencyLevel.ALL);

            cluster.get(1).runOnInstance(() -> {
                assertNoAccordPosition("plain");
                assertNoAccordPosition("mv");

                ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl");
                assertNotNull(SystemKeyspace.getTruncatedAccordPosition(cfs.metadata.id));

                // as 5.0 and older read it
                try (DataInputBuffer in = new DataInputBuffer(truncationRecord("tbl"), true))
                {
                    assertEquals(SystemKeyspace.getTruncatedPosition(cfs.metadata.id), CommitLogPosition.serializer.deserialize(in));
                    assertEquals(SystemKeyspace.getTruncatedAt(cfs.metadata.id), in.available() > 0 ? in.readLong() : Long.MIN_VALUE);
                }
                catch (IOException e)
                {
                    throw new RuntimeException(e);
                }
            });
        }
    }

    /**
     * The store of an index has the id of its base table
     */
    @Test
    public void testTruncationOfIndex() throws Throwable
    {
        try (Cluster cluster = cluster())
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.indexed (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'"));
            cluster.schemaChange(withKeyspace("CREATE INDEX idx ON %s.indexed (v) USING 'legacy_local_table'"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.indexed (k, v) VALUES (1, 1)"), ConsistencyLevel.QUORUM);
            cluster.get(1).runOnInstance(() -> {
                ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("indexed");
                ColumnFamilyStore index = cfs.indexManager.getAllIndexColumnFamilyStores().iterator().next();
                assertTrue(index.rebuildOnFailedScrub(new RuntimeException("The scrub of the index fails")));
                assertNull(SystemKeyspace.getTruncatedAccordPosition(cfs.metadata.id));
            });
        }
    }

    /**
     * The ids of the segments come from the clock, which can go back while the node is down
     */
    @Test
    public void testNewSegmentsAreAfterTruncation() throws Throwable
    {
        try (Cluster cluster = cluster())
        {
            long segment = cluster.get(1).callOnInstance(() -> {
                ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl");
                RecordPointer position = new RecordPointer(currentTimeMillis() + TimeUnit.HOURS.toMillis(1), 0);
                SystemKeyspace.saveTruncationRecord(cfs, currentTimeMillis(), CommitLogPosition.NONE, position);
                return position.segment;
            });
            restartAndReplayAll(cluster);
            assertTrue(cluster.get(1).callOnInstance(() -> ((AccordService) AccordService.instance()).journal().unsafeGetJournal().currentPosition().segment) > segment);
        }
    }

    private static String truncatedAccordPosition(Cluster cluster)
    {
        return cluster.get(1).callOnInstance(() -> SystemKeyspace.getTruncatedAccordPosition(Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl").metadata.id).toString());
    }

    private static void assertNoAccordPosition(String table)
    {
        assertEquals(CommitLogPosition.serializer.serializedSize(CommitLogPosition.NONE) + Long.BYTES, truncationRecord(table).remaining());
    }

    private static ByteBuffer truncationRecord(String table)
    {
        return QueryProcessor.executeInternal("SELECT truncated_at FROM system.local").one()
                             .getMap("truncated_at", UUIDType.instance, BytesType.instance)
                             .get(Keyspace.open(KEYSPACE).getColumnFamilyStore(table).metadata.id.asUUID());
    }

    @Test
    public void testTruncateIfJournalCannotBeSynced() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(1)
                                           .withInstanceInitializer(FailFsync::install)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP))
                                           .start()))
        {
            createTables(cluster);
            cluster.coordinator(1).execute(withKeyspace("TRUNCATE %s.tbl"), ConsistencyLevel.ALL);
            String position = truncatedAccordPosition(cluster);
            insert(cluster, 1);
            cluster.get(1).runOnInstance(() -> FailFsync.enabled = true);
            cluster.coordinator(1).execute(withKeyspace("TRUNCATE %s.tbl"), ConsistencyLevel.ALL);
            cluster.get(1).runOnInstance(() -> FailFsync.enabled = false);
            assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT k FROM %s.tbl")));
            // the position of the first truncation is still right
            assertEquals(position, truncatedAccordPosition(cluster));
        }
    }

    private static Cluster cluster() throws IOException
    {
        Cluster cluster = init(Cluster.build(1)
                                      .withoutVNodes()
                                      .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                  .set("accord.catchup_on_start", "false")
                                                                  .set("materialized_views_enabled", "true"))
                                      .start());
        createTables(cluster);
        return cluster;
    }

    private static void createTables(Cluster cluster)
    {
        for (String table : new String[]{ "tbl", "other" })
            cluster.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (k int PRIMARY KEY) WITH transactional_mode = 'full'"));
    }

    private static void insert(Cluster cluster, int k)
    {
        cluster.coordinator(1).execute("BEGIN TRANSACTION\n" +
                                       "INSERT INTO " + KEYSPACE + ".tbl (k) VALUES (?);\n" +
                                       "INSERT INTO " + KEYSPACE + ".other (k) VALUES (?);\n" +
                                       "COMMIT TRANSACTION", ConsistencyLevel.QUORUM, k, k);
        // a transaction can return before it is recorded as applied, and it gets another record when it is durable
        cluster.get(1).runOnInstance(() -> Util.spinUntilTrue(AccordTruncateTest::allWritesAreDurable, 60));
    }

    private static boolean allWritesAreDurable()
    {
        AccordService service = (AccordService) AccordService.instance();
        for (CommandStore commandStore : service.node().commandStores().all())
        {
            JournalKey min = new JournalKey(TxnId.NONE, JournalKey.Type.COMMAND_DIFF, commandStore.id());
            JournalKey max = new JournalKey(TxnId.MAX.withoutNonIdentityFlags(), JournalKey.Type.COMMAND_DIFF, commandStore.id());
            try (CloseableIterator<Journal.KeyRefs<JournalKey>> keys = service.journal().keyIterator(min, max, true, 0))
            {
                while (keys.hasNext())
                {
                    TxnId txnId = keys.next().key().id;
                    if (!txnId.is(Txn.Kind.Write))
                        continue;

                    Command command = ((AccordCommandStore) commandStore).loadCommand(txnId);
                    if (command == null || !command.hasBeen(Status.Applied) || !command.durability().isDurable())
                        return false;
                }
            }
        }
        return true;
    }

    /**
     * Restart without the unflushed data of the table, so that only the replay can bring back its last rows
     */
    private static void restartAndReplayAll(Cluster cluster)
    {
        cluster.get(1).runOnInstance(() -> FBUtilities.waitOnFuture(Keyspace.open(KEYSPACE).getColumnFamilyStore("tbl").dumpMemtable()));
        ClusterUtils.stopUnchecked(cluster.get(1));
        cluster.get(1).config().set("accord.journal.replay_save_point", "NO");
        cluster.get(1).startup();
    }

    public static class FailFsync
    {
        static volatile boolean enabled;

        static void install(ClassLoader classLoader, int node)
        {
            new ByteBuddy().rebase(Journal.class)
                           .method(named("fsync"))
                           .intercept(MethodDelegation.to(FailFsync.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static void fsync(@SuperCall Callable<Void> zuper) throws Exception
        {
            if (enabled)
                throw new IllegalStateException("The journal can't be synced");
            zuper.call();
        }
    }
}
