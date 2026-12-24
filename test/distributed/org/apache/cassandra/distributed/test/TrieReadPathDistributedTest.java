/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import com.google.common.collect.Iterables;
import org.junit.Test;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.DataStorageSpec;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.SimpleQueryResult;
import org.apache.cassandra.distributed.shared.AssertUtils;
import org.apache.cassandra.exceptions.ReadSizeAbortException;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.FSErrorHandler;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.metrics.ReadCoordinationMetrics;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.awaitility.Awaitility;

import static org.apache.cassandra.config.DataStorageSpec.DataStorageUnit.KIBIBYTES;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/// Multi-node in-JVM distributed tests for the coordinator trie read path covering digest fast paths over tombstones,
/// summarized deletion checks with blocking read repair, coverage-window short read protection, range scans and paging,
/// complex and nested deletion repair, and disabled-feature parity.
public class TrieReadPathDistributedTest extends TestBaseImpl
{
    private Cluster buildTrieCluster(int nodes, boolean trieReadEnabled, int exactBudget) throws Exception
    {
        return init(Cluster.build(nodes)
                           .withConfig(cfg -> cfg.with(Feature.NETWORK, Feature.GOSSIP)
                                                 .set("storage_compatibility_mode", StorageCompatibilityMode.NONE.name())
                                                 .set("sstable.selected_format", TrieTableFormat.NAME)
                                                 .set("trie_read_path_enabled", trieReadEnabled)
                                                 .set("trie_read_exact_tombstone_budget", exactBudget))
                           .start(),
                    nodes);
    }

    @Test
    public void testInSyncDigestFastPathOverManyTombstones() throws Throwable
    {
        try (Cluster cluster = buildTrieCluster(3, true, 16))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_insync (pk int, ck int, v text, PRIMARY KEY (pk, ck))"));

            // Write 2,000 row tombstones and 3 live rows at CL=ALL across RF=3.
            for (int ck = 0; ck < 2000; ck++)
                cluster.coordinator(1).execute(withKeyspace("DELETE FROM %s.t_insync USING TIMESTAMP 100 WHERE pk = 1 AND ck = ?"), ConsistencyLevel.ALL, ck);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_insync (pk, ck, v) VALUES (1, 100, 'a') USING TIMESTAMP 200"), ConsistencyLevel.ALL);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_insync (pk, ck, v) VALUES (1, 1000, 'b') USING TIMESTAMP 200"), ConsistencyLevel.ALL);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_insync (pk, ck, v) VALUES (1, 2500, 'c') USING TIMESTAMP 200"), ConsistencyLevel.ALL);

            cluster.forEach(i -> i.flush(KEYSPACE));

            Object[][] expected = new Object[][]{ row(1, 100, "a"), row(1, 1000, "b"), row(1, 2500, "c") };
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT pk, ck, v FROM %s.t_insync WHERE pk = 1"), ConsistencyLevel.QUORUM), expected);
            assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT pk, ck, v FROM %s.t_insync WHERE pk = 1"), ConsistencyLevel.ALL), expected);
            assertRows(cluster.coordinator(3).execute(withKeyspace("SELECT pk, ck, v FROM %s.t_insync WHERE pk = 1 ORDER BY ck DESC LIMIT 2"), ConsistencyLevel.QUORUM),
                       row(1, 2500, "c"), row(1, 1000, "b"));
        }
    }

    @Test
    public void testOutOfSyncStep2SummarizedAndBlockingReadRepair() throws Throwable
    {
        try (Cluster cluster = buildTrieCluster(3, true, 16))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_step2 (pk int, ck int, v text, PRIMARY KEY (pk, ck))"));

            // Seed rows 1..5 at ts=100 on all 3 nodes.
            for (int ck = 1; ck <= 5; ck++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_step2 (pk, ck, v) VALUES (1, ?, ?) USING TIMESTAMP 100"),
                                               ConsistencyLevel.ALL, ck, "v" + ck);

            // Write 200 tombstones ONLY on node 1 (forcing SUMMARIZED mode), including deleting ck=1 and ck=2 at ts=200.
            cluster.get(1).executeInternal(withKeyspace("DELETE FROM %s.t_step2 USING TIMESTAMP 200 WHERE pk = 1 AND ck = 1"));
            cluster.get(1).executeInternal(withKeyspace("DELETE FROM %s.t_step2 USING TIMESTAMP 200 WHERE pk = 1 AND ck = 2"));
            for (int ck = 100; ck < 300; ck++)
                cluster.get(1).executeInternal(withKeyspace("DELETE FROM %s.t_step2 USING TIMESTAMP 200 WHERE pk = 1 AND ck = ?"), ck);

            // Also write a newer live value for ck=5 ONLY on node 2 at ts=300.
            cluster.get(2).executeInternal(withKeyspace("INSERT INTO %s.t_step2 (pk, ck, v) VALUES (1, 5, 'v5-new') USING TIMESTAMP 300"));

            // CL=ALL read reconciles via Step 2 + blocking read repair (awaitWrites completes before return).
            Object[][] expected = new Object[][]{ row(1, 3, "v3"), row(1, 4, "v4"), row(1, 5, "v5-new") };
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT pk, ck, v FROM %s.t_step2 WHERE pk = 1"), ConsistencyLevel.ALL), expected);

            // Every individual replica must now hold the repaired state!
            for (int n = 1; n <= 3; n++)
            {
                assertRows(cluster.get(n).executeInternal(withKeyspace("SELECT pk, ck, v FROM %s.t_step2 WHERE pk = 1")), expected);
            }
        }
    }

    @Test
    public void testCoverageWindowShortReadProtectionWithLimit() throws Throwable
    {
        try (Cluster cluster = buildTrieCluster(2, true, 16))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_srp (pk int, ck int, v text, PRIMARY KEY (pk, ck))"));

            // Write rows 1..10 to both nodes at ts=100.
            for (int ck = 1; ck <= 10; ck++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_srp (pk, ck, v) VALUES (1, ?, ?) USING TIMESTAMP 100"),
                                               ConsistencyLevel.ALL, ck, "v" + ck);

            // Delete rows 1, 2, 3 ONLY on node 1 at ts=200 (plus 100 extra tombstones for SUMMARIZED mode).
            for (int ck = 1; ck <= 3; ck++)
                cluster.get(1).executeInternal(withKeyspace("DELETE FROM %s.t_srp USING TIMESTAMP 200 WHERE pk = 1 AND ck = ?"), ck);
            for (int ck = 100; ck < 200; ck++)
                cluster.get(1).executeInternal(withKeyspace("DELETE FROM %s.t_srp USING TIMESTAMP 200 WHERE pk = 1 AND ck = ?"), ck);

            // LIMIT 5 at CL=ALL: node 2 returns {1,2,3,4,5} (hasMore=true), node 1 returns {4,5,6,7,8}.
            // Coverage-window SRP must extend node 2 past 5 and return all 5 surviving rows {4,5,6,7,8}.
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT pk, ck, v FROM %s.t_srp WHERE pk = 1 LIMIT 5"), ConsistencyLevel.ALL),
                       row(1, 4, "v4"),
                       row(1, 5, "v5"),
                       row(1, 6, "v6"),
                       row(1, 7, "v7"),
                       row(1, 8, "v8"));
        }
    }

    @Test
    public void testReadRepairNoneRangeScansAndPaging() throws Throwable
    {
        try (Cluster cluster = buildTrieCluster(2, true, 16))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_none (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH read_repair = 'NONE'"));

            for (int pk = 1; pk <= 3; pk++)
            {
                for (int ck = 1; ck <= 4; ck++)
                    cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_none (pk, ck, v) VALUES (?, ?, ?) USING TIMESTAMP 100"),
                                                   ConsistencyLevel.ALL, pk, ck, "p" + pk + "c" + ck);
            }

            // Delete (pk=1, ck=1) ONLY on node 1 at ts=200.
            cluster.get(1).executeInternal(withKeyspace("DELETE FROM %s.t_none USING TIMESTAMP 200 WHERE pk = 1 AND ck = 1"));

            // CL=ALL read returns reconciled result without (1, 1)...
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT pk, ck, v FROM %s.t_none WHERE pk = 1"), ConsistencyLevel.ALL),
                       row(1, 2, "p1c2"), row(1, 3, "p1c3"), row(1, 4, "p1c4"));

            // ...while node 2 was NOT repaired because read_repair = 'NONE'!
            assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT pk, ck, v FROM %s.t_none WHERE pk = 1")),
                       row(1, 1, "p1c1"), row(1, 2, "p1c2"), row(1, 3, "p1c3"), row(1, 4, "p1c4"));

            // Paged range scan across all 3 partitions at CL=ALL with pageSize=3.
            Iterator<Object[]> paged = cluster.coordinator(1).executeWithPaging(
                withKeyspace("SELECT pk, ck, v FROM %s.t_none"), ConsistencyLevel.ALL, 3);
            Set<String> seen = new HashSet<>();
            List<Object[]> allRows = new ArrayList<>();
            while (paged.hasNext())
            {
                Object[] r = paged.next();
                allRows.add(r);
                seen.add(r[0] + ":" + r[1] + ":" + r[2]);
            }
            assertEquals(11, allRows.size());
            assertEquals(11, seen.size());
            assertEquals(false, seen.contains("1:1:p1c1"));
            assertEquals(true, seen.contains("1:2:p1c2"));
            assertEquals(true, seen.contains("3:4:p3c4"));

            // Range scan with PER PARTITION LIMIT 2 must return 2 surviving rows per partition (SRP extends pk=1 past deleted ck=1).
            Object[][] perPart = cluster.coordinator(1).execute(
                withKeyspace("SELECT pk, ck, v FROM %s.t_none PER PARTITION LIMIT 2"), ConsistencyLevel.ALL);
            assertEquals(6, perPart.length);
        }
    }

    @Test
    public void testReversedStaticDeadKeyExactAndNestedComplexRepair() throws Throwable
    {
        try (Cluster cluster = buildTrieCluster(2, true, 64))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_rep (pk int, ck int, s text static, v text, m map<text, int>, PRIMARY KEY (pk, ck))"));

            // 1. Reversed + static row reconciliation after digest mismatch.
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_rep (pk, s) VALUES (1, 's-old') USING TIMESTAMP 100"), ConsistencyLevel.ALL);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_rep (pk, ck, v) VALUES (1, 1, 'v1') USING TIMESTAMP 100"), ConsistencyLevel.ALL);
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_rep (pk, ck, v) VALUES (1, 2, 'v2') USING TIMESTAMP 100"), ConsistencyLevel.ALL);
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.t_rep (pk, s) VALUES (1, 's-new') USING TIMESTAMP 200"));
            cluster.get(1).executeInternal(withKeyspace("DELETE FROM %s.t_rep USING TIMESTAMP 200 WHERE pk = 1 AND ck = 2"));

            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT pk, ck, s, v FROM %s.t_rep WHERE pk = 1 ORDER BY ck DESC LIMIT 1"), ConsistencyLevel.ALL),
                       row(1, 1, "s-new", "v1"));
            assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT pk, ck, s, v FROM %s.t_rep WHERE pk = 1")),
                       row(1, 1, "s-new", "v1"));

            // 2. Complex-column deletion repair.
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_rep (pk, ck, v, m) VALUES (2, 1, 'keep', {'a': 1, 'b': 2}) USING TIMESTAMP 100"), ConsistencyLevel.ALL);
            cluster.get(1).executeInternal(withKeyspace("DELETE m FROM %s.t_rep USING TIMESTAMP 200 WHERE pk = 2 AND ck = 1"));
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT pk, ck, v, m FROM %s.t_rep WHERE pk = 2"), ConsistencyLevel.ALL),
                       row(2, 1, "keep", null));
            assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT pk, ck, v, m FROM %s.t_rep WHERE pk = 2")),
                       row(2, 1, "keep", null));

            // 3. Dead-key-only EXACT tombstone repair onto an empty replica.
            cluster.get(1).executeInternal(withKeyspace("DELETE FROM %s.t_rep USING TIMESTAMP 200 WHERE pk = 3"));
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT pk, ck, v FROM %s.t_rep WHERE pk = 3"), ConsistencyLevel.ALL));
            // Writing an older row on node 2 must stay suppressed by the repaired partition tombstone.
            cluster.get(2).executeInternal(withKeyspace("INSERT INTO %s.t_rep (pk, ck, v) VALUES (3, 1, 'old') USING TIMESTAMP 100"));
            assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT pk, ck, v FROM %s.t_rep WHERE pk = 3")));

            // 4. Nested range deletion [1..10] at ts=200 + row deletion ck=5 at ts=300 repaired cleanly onto node 2.
            for (int ck = 1; ck <= 10; ck++)
                cluster.get(2).executeInternal(withKeyspace("INSERT INTO %s.t_rep (pk, ck, v) VALUES (4, ?, 'stale') USING TIMESTAMP 100"), ck);
            cluster.get(1).executeInternal(withKeyspace("DELETE FROM %s.t_rep USING TIMESTAMP 200 WHERE pk = 4 AND ck >= 1 AND ck <= 10"));
            cluster.get(1).executeInternal(withKeyspace("DELETE FROM %s.t_rep USING TIMESTAMP 300 WHERE pk = 4 AND ck = 5"));
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT pk, ck, v FROM %s.t_rep WHERE pk = 4"), ConsistencyLevel.ALL));
            assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT pk, ck, v FROM %s.t_rep WHERE pk = 4")));
        }
    }

    @Test
    public void testFeatureDisabledMatchesBaseBehavior() throws Throwable
    {
        try (Cluster cluster = buildTrieCluster(2, false, 16))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_off (pk int, ck int, v text, PRIMARY KEY (pk, ck))"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_off (pk, ck, v) VALUES (1, 1, 'ok')"), ConsistencyLevel.ALL);
            SimpleQueryResult res = cluster.coordinator(1).executeWithResult(withKeyspace("SELECT pk, ck, v FROM %s.t_off WHERE pk = 1"), ConsistencyLevel.ALL);
            AssertUtils.assertRows(res.toObjectArrays(), row(1, 1, "ok"));
        }
    }

    @Test
    public void testReadRepairSpeculationAndCoordinationMetrics() throws Throwable
    {
        try (Cluster cluster = buildTrieCluster(3, true, 16))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_metrics (pk int, ck int, v text, PRIMARY KEY (pk, ck)) WITH speculative_retry = '200ms'"));

            // 1. Read repair requests metric must increment per repair mutation sent.
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.t_metrics (pk, ck, v) VALUES (1, 1, 'only-on-1') USING TIMESTAMP 100"));
            long rrBefore = cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("t_metrics").metric.readRepairRequests.getCount());
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT pk, ck, v FROM %s.t_metrics WHERE pk = 1"), ConsistencyLevel.ALL),
                       row(1, 1, "only-on-1"));
            long rrAfter = cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("t_metrics").metric.readRepairRequests.getCount());
            assertTrue("Expected readRepairRequests metric to increment on repair (before=" + rrBefore + ", after=" + rrAfter + ")",
                       rrAfter >= rrBefore + 2);

            // 2. Speculative retry must fire when node 2 drops messages and succeed via node 3.
            cluster.filters().allVerbs().from(1).to(2).drop();
            long specBefore = cluster.get(1).callOnInstance(() -> {
                ColumnFamilyStore cfs = Keyspace.open(KEYSPACE).getColumnFamilyStore("t_metrics");
                cfs.sampleReadLatencyMicros = 200_000L;
                return cfs.metric.speculativeRetries.getCount();
            });
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT pk, ck, v FROM %s.t_metrics WHERE pk = 1"), ConsistencyLevel.QUORUM),
                       row(1, 1, "only-on-1"));
            long specAfter = cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("t_metrics").metric.speculativeRetries.getCount());
            assertEquals("Expected speculativeRetries to increment by 1", specBefore + 1, specAfter);
            cluster.filters().reset();

            // 3. ReadCoordinationMetrics.nonreplicaRequests must increment when coordinator is not a replica.
            cluster.schemaChange("CREATE KEYSPACE ks_rf1 WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            cluster.schemaChange("CREATE TABLE ks_rf1.t_rf1 (pk int PRIMARY KEY, v int)");
            long nonReplicaBefore = cluster.get(1).callOnInstance(() -> ReadCoordinationMetrics.nonreplicaRequests.getCount());
            for (int pk = 0; pk < 10; pk++)
            {
                cluster.coordinator(1).execute("INSERT INTO ks_rf1.t_rf1 (pk, v) VALUES (?, ?)", ConsistencyLevel.ONE, pk, pk);
                cluster.coordinator(1).execute("SELECT v FROM ks_rf1.t_rf1 WHERE pk = ?", ConsistencyLevel.ONE, pk);
            }
            long nonReplicaAfter = cluster.get(1).callOnInstance(() -> ReadCoordinationMetrics.nonreplicaRequests.getCount());
            assertTrue("Expected nonreplicaRequests metric to increment (before=" + nonReplicaBefore + ", after=" + nonReplicaAfter + ")",
                       nonReplicaAfter > nonReplicaBefore);
        }
    }

    @Test
    public void testDamagedSSTableOfCoordinatorReachesErrorHandler() throws Throwable
    {
        try (Cluster cluster = buildTrieCluster(3, true, 16))
        {
            cluster.setUncaughtExceptionsFilter(t -> t.getClass().getName().equals(CorruptSSTableException.class.getName()));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_damaged (pk int, ck int, v text, PRIMARY KEY (pk, ck)) " +
                                              "WITH compression = {'enabled': false} AND speculative_retry = 'ALWAYS'"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_damaged (pk, ck, v) VALUES (1, 1, 'a')"), ConsistencyLevel.ALL);
            cluster.get(1).flush(KEYSPACE);
            cluster.get(1).runOnInstance(() -> {
                SSTableReader sstable = Iterables.getOnlyElement(Keyspace.open(KEYSPACE).getColumnFamilyStore("t_damaged").getLiveSSTables());
                try
                {
                    Files.write(sstable.getDataFile().toPath(), new byte[(int) sstable.uncompressedLength()]);
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
                if (ChunkCache.instance != null)
                    ChunkCache.instance.invalidateFileNow(sstable.getDataFile());
                FileUtils.setFSErrorHandler(new CorruptionCounter());
            });

            // The other replicas are enough for the read.
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT pk, ck, v FROM %s.t_damaged WHERE pk = 1"), ConsistencyLevel.QUORUM),
                       row(1, 1, "a"));
            Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> cluster.get(1).callOnInstance(() -> CorruptionCounter.count.get()) > 0);
        }
    }

    private static class CorruptionCounter implements FSErrorHandler
    {
        static final AtomicInteger count = new AtomicInteger();

        @Override
        public void handleCorruptSSTable(CorruptSSTableException e)
        {
            count.incrementAndGet();
        }

        @Override
        public void handleFSError(FSError e)
        {
        }
    }

    @Test
    public void testCollectionThatTheCoordinatorDropped() throws Throwable
    {
        try (Cluster cluster = buildTrieCluster(3, true, 64))
        {
            // Reads can have data of two replicas, the first of which is the coordinator.
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (pk int PRIMARY KEY, a map<int, int>, b int, m map<int, int>) WITH speculative_retry = 'ALWAYS'"));
            cluster.coordinator(1).execute(withKeyspace("UPDATE %s.t SET a[1] = 1, b = 2 WHERE pk = 1"), ConsistencyLevel.ALL);
            cluster.forEach(node -> node.flush(KEYSPACE));

            cluster.filters().verbs(Verb.SCHEMA_PUSH_REQ.id, Verb.SCHEMA_PULL_REQ.id, Verb.SCHEMA_PULL_RSP.id).drop();
            cluster.get(1).schemaChangeInternal(withKeyspace("ALTER TABLE %s.t DROP a"));
            for (int silent = 2; silent <= 3; silent++)
            {
                IMessageFilters.Filter filter = cluster.filters().verbs(Verb.TRIE_READ_REQ.id).to(silent).drop();
                assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT * FROM %s.t WHERE pk = 1"), ConsistencyLevel.QUORUM), row(1, 2, null));
                filter.off();
            }
        }
    }

    @Test
    public void testElementsOfRowsWithColumnThatTheCoordinatorDropped() throws Throwable
    {
        try (Cluster cluster = buildTrieCluster(3, true, 64))
        {
            cluster.schemaChange("CREATE KEYSPACE ks_dropped WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            cluster.schemaChange("CREATE TABLE ks_dropped.t (pk int PRIMARY KEY, a int, b int, m map<int, int>)");
            for (int pk = 0; pk < 20; pk++)
                cluster.coordinator(1).execute("UPDATE ks_dropped.t SET a = 1, b = 2 WHERE pk = ?", ConsistencyLevel.ALL, pk);

            // Reads of this table can have data of two replicas, the first of which is the coordinator.
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_dropped (pk int PRIMARY KEY, a map<int, int>, b int, m map<int, int>) WITH speculative_retry = 'ALWAYS'"));
            cluster.coordinator(1).execute(withKeyspace("UPDATE %s.t_dropped SET a[1] = 1, b = 2 WHERE pk = 1"), ConsistencyLevel.ALL);
            cluster.forEach(node -> node.flush(KEYSPACE));

            cluster.filters().verbs(Verb.SCHEMA_PUSH_REQ.id, Verb.SCHEMA_PULL_REQ.id, Verb.SCHEMA_PULL_RSP.id).drop();
            cluster.get(1).schemaChangeInternal("ALTER TABLE ks_dropped.t DROP a");
            cluster.get(1).schemaChangeInternal(withKeyspace("ALTER TABLE %s.t_dropped DROP a"));
            for (int silent = 2; silent <= 3; silent++)
            {
                IMessageFilters.Filter filter = cluster.filters().verbs(Verb.TRIE_READ_REQ.id).to(silent).drop();
                assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT pk, m[1] FROM %s.t_dropped WHERE pk = 1"), ConsistencyLevel.QUORUM), row(1, null));
                filter.off();
            }

            int remote = 0;
            for (int pk = 0; pk < 20; pk++)
            {
                if (cluster.get(1).executeInternal("SELECT pk FROM ks_dropped.t WHERE pk = ?", pk).length == 0)
                    remote++;
                for (ConsistencyLevel cl : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.ALL })
                {
                    assertRows(cluster.coordinator(1).execute("SELECT pk, m[1] FROM ks_dropped.t WHERE pk = ?", cl, pk), row(pk, null));
                    assertRows(cluster.coordinator(1).execute("SELECT pk, m[1] FROM ks_dropped.t WHERE token(pk) = token(?)", cl, pk), row(pk, null));
                }
            }
            // Reads of these only have responses of replicas that still have the column.
            assertTrue(remote > 0);
        }
    }

    @Test
    public void testLocalReadSizeThresholdsAndWarnings() throws Throwable
    {
        try (Cluster cluster = buildTrieCluster(2, true, 16))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_size (pk int, ck int, v blob, PRIMARY KEY (pk, ck))"));
            cluster.forEach(inst -> inst.runOnInstance(() -> {
                DatabaseDescriptor.setCoordinatorReadSizeWarnThreshold(null);
                DatabaseDescriptor.setCoordinatorReadSizeFailThreshold(null);
                DatabaseDescriptor.setLocalReadSizeWarnThreshold(new DataStorageSpec.LongBytesBound(1, KIBIBYTES));
                DatabaseDescriptor.setLocalReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(2, KIBIBYTES));
            }));

            byte[] payload = new byte[512];
            for (int i = 0; i < payload.length; i++)
                payload[i] = (byte) (i & 0xFF);
            for (int ck = 1; ck <= 2; ck++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_size (pk, ck, v) VALUES (1, ?, ?)"),
                                               ConsistencyLevel.ALL, ck, ByteBuffer.wrap(payload));

            // With read_thresholds_enabled=false: no warnings and localReadSize histogram must NOT update.
            cluster.forEach(inst -> inst.runOnInstance(() -> DatabaseDescriptor.setReadThresholdsEnabled(false)));
            long histBeforeDisabled = cluster.get(1).metrics().getCounter("org.apache.cassandra.metrics.keyspace.LocalReadSize." + KEYSPACE);
            SimpleQueryResult disabledRes = cluster.coordinator(1).executeWithResult(withKeyspace("SELECT * FROM %s.t_size WHERE pk = 1"), ConsistencyLevel.ALL);
            assertEquals(2, disabledRes.toObjectArrays().length);
            assertTrue("Expected no warnings when read_thresholds_enabled=false, got: " + disabledRes.warnings(), disabledRes.warnings().isEmpty());
            long histAfterDisabled = cluster.get(1).metrics().getCounter("org.apache.cassandra.metrics.keyspace.LocalReadSize." + KEYSPACE);
            assertEquals("Expected localReadSize histogram unchanged when disabled", histBeforeDisabled, histAfterDisabled);

            // With read_thresholds_enabled=true: warn threshold triggers client warning and updates histogram.
            cluster.forEach(inst -> inst.runOnInstance(() -> DatabaseDescriptor.setReadThresholdsEnabled(true)));
            SimpleQueryResult warnRes = cluster.coordinator(1).executeWithResult(withKeyspace("SELECT * FROM %s.t_size WHERE pk = 1"), ConsistencyLevel.ALL);
            assertEquals(2, warnRes.toObjectArrays().length);
            assertEquals(1, warnRes.warnings().size());
            assertTrue("Expected local_read_size_warn_threshold warning, got: " + warnRes.warnings(),
                       warnRes.warnings().get(0).contains("local_read_size_warn_threshold"));
            long histAfterWarn = cluster.get(1).metrics().getCounter("org.apache.cassandra.metrics.keyspace.LocalReadSize." + KEYSPACE);
            assertTrue("Expected localReadSize histogram to update when enabled", histAfterWarn > histAfterDisabled);

            // What is not queried counts too.
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_size_of_map (pk int PRIMARY KEY, m map<text, int>)"));
            for (int i = 10; i < 22; i++)
                cluster.coordinator(1).execute(withKeyspace("UPDATE %s.t_size_of_map SET m[?] = 1 WHERE pk = 1"), ConsistencyLevel.ALL, String.format("%0100d", i));
            String element = withKeyspace("SELECT m['a'] FROM %s.t_size_of_map WHERE pk = 1");
            assertEquals(1, cluster.coordinator(1).executeWithResult(element, ConsistencyLevel.ALL).warnings().size());
            // Also if the coordinator does not have the thresholds that a replica has.
            cluster.get(1).runOnInstance(() -> {
                DatabaseDescriptor.setLocalReadSizeWarnThreshold(null);
                DatabaseDescriptor.setLocalReadSizeFailThreshold(null);
            });
            assertEquals(1, cluster.coordinator(1).executeWithResult(element, ConsistencyLevel.ALL).warnings().size());
            cluster.get(1).runOnInstance(() -> {
                DatabaseDescriptor.setLocalReadSizeWarnThreshold(new DataStorageSpec.LongBytesBound(1, KIBIBYTES));
                DatabaseDescriptor.setLocalReadSizeFailThreshold(new DataStorageSpec.LongBytesBound(2, KIBIBYTES));
            });

            // Push past fail threshold (5 * 512B > 2KiB).
            for (int ck = 3; ck <= 5; ck++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_size (pk, ck, v) VALUES (1, ?, ?)"),
                                               ConsistencyLevel.ALL, ck, ByteBuffer.wrap(payload));

            // Disabled: succeeds with 5 rows.
            cluster.forEach(inst -> inst.runOnInstance(() -> DatabaseDescriptor.setReadThresholdsEnabled(false)));
            assertEquals(5, cluster.coordinator(1).execute(withKeyspace("SELECT * FROM %s.t_size WHERE pk = 1"), ConsistencyLevel.ALL).length);

            // Enabled: aborts with ReadSizeAbortException (not raw LocalReadSizeTooLargeException) and updates histogram.
            cluster.forEach(inst -> inst.runOnInstance(() -> DatabaseDescriptor.setReadThresholdsEnabled(true)));
            long histBeforeFail = cluster.get(1).metrics().getCounter("org.apache.cassandra.metrics.keyspace.LocalReadSize." + KEYSPACE);
            try
            {
                cluster.coordinator(1).executeWithResult(withKeyspace("SELECT * FROM %s.t_size WHERE pk = 1"), ConsistencyLevel.ALL);
                fail("Expected ReadSizeAbortException when exceeding local_read_size_fail_threshold");
            }
            catch (Throwable t)
            {
                boolean isReadSizeAbort = false;
                for (Throwable cur = t; cur != null; cur = cur.getCause())
                {
                    if (cur.getClass().getName().equals(ReadSizeAbortException.class.getName()))
                    {
                        isReadSizeAbort = true;
                        break;
                    }
                }
                assertTrue("Expected ReadSizeAbortException, got: " + t, isReadSizeAbort);
            }
            long histAfterFail = cluster.get(1).metrics().getCounter("org.apache.cassandra.metrics.keyspace.LocalReadSize." + KEYSPACE);
            assertTrue("Expected localReadSize histogram to update even on abort", histAfterFail > histBeforeFail);
        }
    }

    @Test
    public void testReadRepairUnqueriedColumnLazyInAndPagedRangeTombstone() throws Throwable
    {
        try (Cluster cluster = buildTrieCluster(2, true, 64))
        {
            // 1. Unqueried column deletion must NOT be repaired when selecting a different column.
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_unq (k int PRIMARY KEY, a int, b int)"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t_unq (k, a, b) VALUES (1, 10, 100)"), ConsistencyLevel.ALL);
            cluster.get(1).executeInternal(withKeyspace("DELETE a FROM %s.t_unq WHERE k = 1"));
            long rrBefore = cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("t_unq").metric.readRepairRequests.getCount());
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT b FROM %s.t_unq WHERE k = 1"), ConsistencyLevel.ALL), row(100));
            long rrAfter = cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("t_unq").metric.readRepairRequests.getCount());
            assertEquals("Unqueried column deletion must not trigger read repair", rrBefore, rrAfter);
            // Node 2 still retains old value of a until a is queried.
            assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT k, a, b FROM %s.t_unq WHERE k = 1")), row(1, 10, 100));

            // 2. Multi-partition IN query with LIMIT 1 must NOT eagerly repair unread second partition.
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_in (k int PRIMARY KEY, a int)"));
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.t_in (k, a) VALUES (1, 10)"));
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.t_in (k, a) VALUES (3, 30)"));
            long inBefore = cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("t_in").metric.readRepairRequests.getCount());
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT a FROM %s.t_in WHERE k IN (1, 3) LIMIT 1"), ConsistencyLevel.ALL), row(10));
            long inAfter = cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("t_in").metric.readRepairRequests.getCount());
            assertEquals("IN query with LIMIT 1 should only repair k=1", inBefore + 1, inAfter);

            // 3. Paged query over a range tombstone clamps deletions to page frontier so already-repaired pages match digests.
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_rt (k int, c int, PRIMARY KEY (k, c))"));
            cluster.get(1).executeInternal(withKeyspace("DELETE FROM %s.t_rt USING TIMESTAMP 1 WHERE k = 0 AND c >= 1 AND c <= 5"));
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.t_rt (k, c) VALUES (0, 2)"));
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.t_rt (k, c) VALUES (0, 3)"));
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.t_rt (k, c) VALUES (0, 4)"));

            // First paged query [2..3] repairs page c=2 and page c=3 (2 repairs).
            Iterator<Object[]> p1 = cluster.coordinator(1).executeWithPaging(withKeyspace("SELECT * FROM %s.t_rt WHERE k = 0 AND c >= 2 AND c <= 3"), ConsistencyLevel.ALL, 1);
            List<Object[]> p1Rows = new ArrayList<>();
            while (p1.hasNext())
                p1Rows.add(p1.next());
            assertEquals(2, p1Rows.size());

            // Second paged query [3..4] should hit digest match on page c=3 (0 repairs) and only repair page c=4 (1 repair total).
            long rtBefore = cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("t_rt").metric.readRepairRequests.getCount());
            Iterator<Object[]> p2 = cluster.coordinator(1).executeWithPaging(withKeyspace("SELECT * FROM %s.t_rt WHERE k = 0 AND c >= 3 AND c <= 4"), ConsistencyLevel.ALL, 1);
            List<Object[]> p2Rows = new ArrayList<>();
            while (p2.hasNext())
                p2Rows.add(p2.next());
            assertEquals(2, p2Rows.size());
            long rtAfter = cluster.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("t_rt").metric.readRepairRequests.getCount());
            assertEquals("Expected only 1 repair on [3..4] after [2..3] already repaired c=3", rtBefore + 1, rtAfter);

            // 4. Unqueried cell deletion on another replica must still suppress an UPDATE-only row or static-only
            //    partition during reconciliation (even though unqueried columns are not read-repaired).
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_upd (pk int, ck text, v1 int, v2 int, PRIMARY KEY (pk, ck)) WITH read_repair='NONE'"));
            cluster.get(1).executeInternal(withKeyspace("UPDATE %s.t_upd USING TIMESTAMP 1000 SET v2 = 2 WHERE pk = 1 AND ck = '1'"));
            cluster.get(1).flush(KEYSPACE);
            cluster.get(2).executeInternal(withKeyspace("DELETE v2 FROM %s.t_upd USING TIMESTAMP 2000 WHERE pk = 1 AND ck = '1'"));
            cluster.get(2).flush(KEYSPACE);
            assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT v1 FROM %s.t_upd WHERE pk = 1 AND ck = '1'"), ConsistencyLevel.ALL));

            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_stat (pk int, ck int, s1 int static, s2 int static, v int, PRIMARY KEY (pk, ck)) WITH read_repair='NONE'"));
            cluster.get(1).executeInternal(withKeyspace("UPDATE %s.t_stat USING TIMESTAMP 1000 SET s2 = 2 WHERE pk = 1"));
            cluster.get(1).flush(KEYSPACE);
            cluster.get(2).executeInternal(withKeyspace("DELETE s2 FROM %s.t_stat USING TIMESTAMP 2000 WHERE pk = 1"));
            cluster.get(2).flush(KEYSPACE);
            assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT s1 FROM %s.t_stat WHERE pk = 1"), ConsistencyLevel.ALL));

            // 5. Range-tombstone read repair must clamp to the shared read window frontier when LIMIT stops early:
            //    node 1 is tombstone-only with RT [1..5] (ts 100, unclipped because it hit no row limit);
            //    node 2 has live row 1 (ts 200) + unread rows 2..3 (ts 50, truncated at LIMIT 1).
            //    Reading LIMIT 1 returns row 1 and must NOT repair RT past clustering 1 onto unread rows 2 and 3.
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_clamp (k int, c int, v int, PRIMARY KEY (k, c))"));
            cluster.get(1).executeInternal(withKeyspace("DELETE FROM %s.t_clamp USING TIMESTAMP 100 WHERE k = 0 AND c >= 1 AND c <= 5"));
            cluster.get(2).executeInternal(withKeyspace("INSERT INTO %s.t_clamp (k, c, v) VALUES (0, 1, 100) USING TIMESTAMP 200"));
            cluster.get(2).executeInternal(withKeyspace("INSERT INTO %s.t_clamp (k, c, v) VALUES (0, 2, 20) USING TIMESTAMP 50"));
            cluster.get(2).executeInternal(withKeyspace("INSERT INTO %s.t_clamp (k, c, v) VALUES (0, 3, 30) USING TIMESTAMP 50"));
            assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT k, c, v FROM %s.t_clamp WHERE k = 0 LIMIT 1"), ConsistencyLevel.ALL),
                       row(0, 1, 100));
            // Node 2 still retains unread rows 2 and 3 locally until those rows are actually read.
            assertRows(cluster.get(2).executeInternal(withKeyspace("SELECT k, c, v FROM %s.t_clamp WHERE k = 0")),
                       row(0, 1, 100), row(0, 2, 20), row(0, 3, 30));
        }
    }

    @Test
    public void testReversedReadWithCrossReplicaDeletionsRepairAndShortRead() throws Throwable
    {
        for (int budget : new int[]{ 64, 1 })
        {
            try (Cluster cluster = buildTrieCluster(3, true, budget))
            {
                String table = "t_rev_del_" + budget;
                cluster.schemaChange(withKeyspace("CREATE TABLE %s." + table
                                                  + " (pk int, ck int, v text, PRIMARY KEY (pk, ck))"));

                for (int ck = 0; ck <= 7; ck++)
                    cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s." + table
                                                                + " (pk, ck, v) VALUES (1, ?, ?) USING TIMESTAMP 100"),
                                                   ConsistencyLevel.ALL, ck, "v" + ck);
                cluster.forEach(inst -> inst.flush(KEYSPACE));

                // Apply deletions only on replica 1 (leaving replicas 2 and 3 with live rows in flushed SSTables):
                // row deletion at ck=6, inclusive range [3, 4], and exclusive range ck > 6 (deletes ck=7).
                cluster.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 200 WHERE pk = 1 AND ck = 6"));
                cluster.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 200 WHERE pk = 1 AND ck >= 3 AND ck <= 4"));
                cluster.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 200 WHERE pk = 1 AND ck > 6"));

                // Reversed QUORUM read with LIMIT 2: top rows 7 and 6 are deleted on replica 1, so short-read protection
                // must extend backward to deliver 5 and 2 (and must not return deleted rows).
                assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT pk, ck, v FROM %s." + table
                                                                       + " WHERE pk = 1 ORDER BY ck DESC LIMIT 2"),
                                                          ConsistencyLevel.QUORUM),
                           row(1, 5, "v5"),
                           row(1, 2, "v2"));

                // Full reversed QUORUM read must omit 7, 6, 4, 3 and repair the deletions onto contacted replicas.
                assertRows(cluster.coordinator(1).execute(withKeyspace("SELECT pk, ck, v FROM %s." + table
                                                                       + " WHERE pk = 1 ORDER BY ck DESC"),
                                                          ConsistencyLevel.QUORUM),
                           row(1, 5, "v5"),
                           row(1, 2, "v2"),
                           row(1, 1, "v1"),
                           row(1, 0, "v0"));

                // Full reversed ALL read verifies all replicas agree and blocking read repair converges every node.
                assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT pk, ck, v FROM %s." + table
                                                                       + " WHERE pk = 1 ORDER BY ck DESC"),
                                                          ConsistencyLevel.ALL),
                           row(1, 5, "v5"),
                           row(1, 2, "v2"),
                           row(1, 1, "v1"),
                           row(1, 0, "v0"));

                for (int node = 1; node <= 3; node++)
                {
                    assertRows(cluster.get(node).executeInternal(withKeyspace("SELECT pk, ck, v FROM %s." + table
                                                                              + " WHERE pk = 1 ORDER BY ck DESC")),
                               row(1, 5, "v5"),
                               row(1, 2, "v2"),
                               row(1, 1, "v1"),
                               row(1, 0, "v0"));
                }
            }
        }
    }
}
