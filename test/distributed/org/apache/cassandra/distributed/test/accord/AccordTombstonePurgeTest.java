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
import java.util.Arrays;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.awaitility.Awaitility;
import org.junit.BeforeClass;
import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import accord.local.CommandStores.StoreFinder;
import accord.local.Node;
import accord.primitives.Ranges;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.IIsolatedExecutor.SerializableCallable;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.accord.AccordCommandStore;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.service.accord.TokenRange;
import org.apache.cassandra.utils.Clock;

import static accord.local.RedundantStatus.Property.LOCALLY_APPLIED;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

public class AccordTombstonePurgeTest extends AccordTestBase
{
    private static final Logger logger = LoggerFactory.getLogger(AccordTombstonePurgeTest.class);

    @Override
    protected Logger logger()
    {
        return logger;
    }

    @BeforeClass
    public static void setupClass() throws IOException
    {
        AccordTestBase.setupCluster(builder -> builder.withConfig(config -> config.with(Feature.NETWORK)
                                                                                  .set("paxos_variant", "v2")
                                                                                  .set("hinted_handoff_enabled", false)
                                                                                  .set("accord.shard_durability_cycle", "10s")
                                                                                  .set("accord.global_durability_cycle", "10s")), 3);
    }

    /**
     * Node 3 misses a delete from before the table was altered. The repair of the migration must not bring the row back.
     */
    @Test
    public void testDeleteBeforeMigration() throws Exception
    {
        String keyspace = KEYSPACE;
        String table = accordTableName;
        test("CREATE TABLE " + qualifiedAccordTableName + " (k int PRIMARY KEY, v int)", cluster -> {
            cluster.coordinator(1).execute("INSERT INTO " + qualifiedAccordTableName + " (k, v) VALUES (1, 1)", ConsistencyLevel.ALL);
            IMessageFilters.Filter filter = cluster.filters().verbs(Verb.MUTATION_REQ.id).to(3).drop();
            cluster.coordinator(1).execute("DELETE FROM " + qualifiedAccordTableName + " WHERE k = 1", ConsistencyLevel.QUORUM);
            filter.off();
            long deleted = TimeUnit.MILLISECONDS.toMicros(Clock.Global.currentTimeMillis());
            cluster.schemaChange("ALTER TABLE " + qualifiedAccordTableName + " WITH transactional_mode = 'full'");
            for (int node = 1; node <= 2; node++)
            {
                int id = node;
                // tombstones have a time in seconds
                Awaitility.await().atMost(3, TimeUnit.MINUTES)
                          .until(() -> cluster.get(id).callOnInstance(() -> appliedBefore(keyspace, table)) > deleted + TimeUnit.SECONDS.toMicros(2));
                cluster.get(id).flush(KEYSPACE);
                cluster.get(id).forceCompact(KEYSPACE, table);
            }

            cluster.get(1).nodetoolResult("repair", "-full", KEYSPACE, table).asserts().success();
            assertRows(cluster.coordinator(1).execute("SELECT * FROM " + qualifiedAccordTableName + " WHERE k = 1", ConsistencyLevel.QUORUM));
        });
    }

    /**
     * Node 3 hasn't applied a delete when the table is altered back. The other nodes must not purge its tombstone.
     */
    @Test
    public void testDeleteBeforeMigrationFromAccord() throws Exception
    {
        String table = accordTableName;
        test("CREATE TABLE " + qualifiedAccordTableName + " (k int PRIMARY KEY, v int) WITH transactional_mode = 'full' AND gc_grace_seconds = 1 AND read_repair = 'NONE'", cluster -> {
            String select = "SELECT * FROM " + qualifiedAccordTableName + " WHERE k = 1";
            cluster.coordinator(1).execute("INSERT INTO " + qualifiedAccordTableName + " (k, v) VALUES (1, 1)", ConsistencyLevel.QUORUM);
            Awaitility.await().atMost(1, TimeUnit.MINUTES).untilAsserted(() -> assertRows(cluster.get(3).executeInternal(select), row(1, 1)));
            IMessageFilters.Filter filter = cluster.filters().allVerbs().to(3).messagesMatching((from, to, message) -> Verb.fromId(message.verb()).name().startsWith("ACCORD_")).drop();
            cluster.coordinator(1).execute("DELETE FROM " + qualifiedAccordTableName + " WHERE k = 1", ConsistencyLevel.QUORUM);
            for (int node = 1; node <= 2; node++)
            {
                int id = node;
                Awaitility.await().atMost(1, TimeUnit.MINUTES).untilAsserted(() -> assertRows(cluster.get(id).executeInternal(select)));
            }
            cluster.schemaChange("ALTER TABLE " + qualifiedAccordTableName + " WITH transactional_mode = 'off'");
            // tombstones have a time in seconds
            Thread.sleep(3000);
            for (int node = 1; node <= 2; node++)
            {
                cluster.get(node).flush(KEYSPACE);
                cluster.get(node).forceCompact(KEYSPACE, table);
            }
            assertRows(cluster.coordinator(1).execute(select, ConsistencyLevel.ALL));

            filter.off();
            cluster.get(1).nodetoolResult("repair", "-full", KEYSPACE, table).asserts().success();
            assertRows(cluster.coordinator(1).execute(select, ConsistencyLevel.ALL));
        });
    }

    @Test
    public void testPurgeAfterGcGrace() throws Exception
    {
        String keyspace = KEYSPACE;
        String table = accordTableName;
        test("CREATE TABLE " + qualifiedAccordTableName + " (k int PRIMARY KEY, v int) WITH transactional_mode = 'full' AND gc_grace_seconds = 0", cluster -> {
            cluster.coordinator(1).execute("INSERT INTO " + qualifiedAccordTableName + " (k, v) VALUES (1, 1)", ConsistencyLevel.QUORUM);
            cluster.coordinator(1).execute("DELETE FROM " + qualifiedAccordTableName + " WHERE k = 1", ConsistencyLevel.QUORUM);
            Awaitility.await().atMost(3, TimeUnit.MINUTES).until(() -> {
                cluster.get(1).flush(KEYSPACE);
                cluster.get(1).forceCompact(KEYSPACE, table);
                return cluster.get(1).callOnInstance(() -> ColumnFamilyStore.getIfExists(keyspace, table).getLiveSSTables().isEmpty());
            });
        });
    }

    /**
     * Nothing else compacts the sstables of older windows. An expired sstable stays if it hides a value in another one.
     */
    @Test
    public void testExpiredSSTableIsDropped() throws Exception
    {
        testExpiredSSTableIsDropped("TimeWindowCompactionStrategy");
    }

    @Test
    public void testExpiredSSTableIsDroppedWithUnifiedCompactionStrategy() throws Exception
    {
        testExpiredSSTableIsDropped("UnifiedCompactionStrategy");
    }

    private void testExpiredSSTableIsDropped(String strategy) throws Exception
    {
        String keyspace = KEYSPACE;
        String table = accordTableName;
        test(createTable("{'class': '" + strategy + "', 'expired_sstable_check_frequency_seconds': 1}"), cluster -> {
            cluster.get(1).nodetoolResult("disableautocompaction", KEYSPACE, table).asserts().success();
            writeSSTable(cluster, "(k, v) VALUES (2, 2) USING TTL 1");
            String expired = cluster.get(1).callOnInstance(() -> ColumnFamilyStore.getIfExists(keyspace, table).getLiveSSTables().iterator().next().getFilename());
            writeSSTable(cluster, "(k, v) VALUES (1, 1)");
            writeSSTable(cluster, "(k, v) VALUES (1, 2) USING TTL 1");
            cluster.get(1).nodetoolResult("enableautocompaction", KEYSPACE, table).asserts().success();

            Awaitility.await().atMost(3, TimeUnit.MINUTES).until(() -> !compactAndGetSSTables(cluster).contains(expired));
            assertRows(cluster.get(1).executeInternal("SELECT k, v FROM " + qualifiedAccordTableName));
        });
    }

    @Test
    public void testExpiredSSTableIsKeptUntilAppliedAndPastGcGrace() throws Exception
    {
        String keyspace = KEYSPACE;
        String table = accordTableName;
        test(createTable("{'class': 'TimeWindowCompactionStrategy', 'expired_sstable_check_frequency_seconds': 1}"), cluster -> {
            int[] accordVerbs = Arrays.stream(Verb.values()).filter(verb -> verb.name().startsWith("ACCORD_")).mapToInt(verb -> verb.id).toArray();
            IMessageFilters.Filter filter = cluster.filters().verbs(accordVerbs).to(3).drop();
            writeSSTable(cluster, "(k, v) VALUES (1, 1) USING TTL 1");
            Awaitility.await().during(20, TimeUnit.SECONDS).atMost(1, TimeUnit.MINUTES).until(() -> compactAndGetSSTables(cluster).size() == 1);

            cluster.schemaChange("ALTER TABLE " + qualifiedAccordTableName + " WITH gc_grace_seconds = 86400");
            filter.off();
            long expired = TimeUnit.MILLISECONDS.toMicros(Clock.Global.currentTimeMillis());
            Awaitility.await().atMost(3, TimeUnit.MINUTES).until(() -> cluster.get(1).callOnInstance(() -> appliedBefore(keyspace, table)) > expired);
            Awaitility.await().during(5, TimeUnit.SECONDS).atMost(1, TimeUnit.MINUTES).until(() -> compactAndGetSSTables(cluster).size() == 1);

            cluster.schemaChange("ALTER TABLE " + qualifiedAccordTableName + " WITH gc_grace_seconds = 0");
            Awaitility.await().atMost(3, TimeUnit.MINUTES).until(() -> compactAndGetSSTables(cluster).isEmpty());
        });
    }

    @Test
    public void testTombstoneCompaction() throws Exception
    {
        test(createTable("{'class': 'SizeTieredCompactionStrategy', 'tombstone_compaction_interval': 1}"), cluster -> {
            cluster.get(1).nodetoolResult("disableautocompaction", KEYSPACE, accordTableName).asserts().success();
            writeSSTable(cluster, "(k, v) VALUES (1, 1) USING TTL 1");
            cluster.get(1).nodetoolResult("enableautocompaction", KEYSPACE, accordTableName).asserts().success();
            Awaitility.await().atMost(3, TimeUnit.MINUTES).until(() -> compactAndGetSSTables(cluster).isEmpty());
        });
    }

    private String createTable(String compaction)
    {
        return "CREATE TABLE " + qualifiedAccordTableName + " (k int PRIMARY KEY, v int) WITH transactional_mode = 'full' AND gc_grace_seconds = 0 AND compaction = " + compaction;
    }

    private void writeSSTable(Cluster cluster, String values)
    {
        String keyspace = KEYSPACE;
        String table = accordTableName;
        SerializableCallable<Integer> count = () -> ColumnFamilyStore.getIfExists(keyspace, table).getLiveSSTables().size();
        int sstables = cluster.get(1).callOnInstance(count);
        cluster.coordinator(1).execute("INSERT INTO " + qualifiedAccordTableName + ' ' + values, ConsistencyLevel.QUORUM);
        Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> {
            cluster.get(1).flush(KEYSPACE);
            return cluster.get(1).callOnInstance(count) > sstables;
        });
    }

    private Set<String> compactAndGetSSTables(Cluster cluster)
    {
        String keyspace = KEYSPACE;
        String table = accordTableName;
        return cluster.get(1).callOnInstance(() -> {
            ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(keyspace, table);
            CompactionManager.instance.submitBackground(cfs);
            return cfs.getLiveSSTables().stream().map(SSTableReader::getFilename).collect(Collectors.toSet());
        });
    }

    /**
     * The time in microseconds up to which this node and all other replicas have applied the transactions
     */
    private static long appliedBefore(String keyspace, String table)
    {
        ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(keyspace, table);
        Ranges ranges = Ranges.of(TokenRange.fullRange(cfs.metadata().id, cfs.getPartitioner()));
        Node node = AccordService.unsafeInstance().node();
        long universal = node.durableBefore().foldlWithDefault(ranges, (e, v) -> e == null ? 0L : Math.min(e.universal.hlc(), v), null, Long.MAX_VALUE);
        return node.commandStores().mapReduceUnsafe(StoreFinder.selector(ranges, Long.MIN_VALUE, Long.MAX_VALUE),
                                                    (ignore, store) -> ((AccordCommandStore) store).safeGetRedundantBefore().foldl(ranges, (bounds, v) -> Math.min(v, bounds.maxBound(LOCALLY_APPLIED).hlc()), Long.MAX_VALUE),
                                                    Math::min, universal);
    }
}
