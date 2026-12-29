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

package org.apache.cassandra.distributed.test.sai;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.ScanningJsonIndex;
import org.apache.cassandra.index.json.TextModel;
import org.apache.cassandra.index.json.search.JsonSearchMetrics;
import org.apache.cassandra.index.json.search.SearchScoresTest;
import org.apache.cassandra.net.Verb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * Racks that have one replica of each row. Two nodes of different racks can have all rows, some twice.
 */
public class JsonTextIndexRacksTest extends JsonIndexTestBase
{
    private static final String TABLE = "racks.t";
    private static final String TOO_MANY = "INDEX_TOO_MANY_SEARCHES";

    private static Cluster threeRacks;
    private static WithProperties rackProperties;
    private static double defaultBadnessThreshold;

    /** The nodes that were asked for the counts of a search, and its coordinator if that is one of them. */
    private final Set<Integer> asked = new ConcurrentSkipListSet<>();

    @BeforeClass
    public static void startThreeRackCluster() throws Exception
    {
        rackProperties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_STATISTICS_VALIDITY_IN_MS, 0)
                                             .set(CassandraRelevantProperties.JSON_INDEX_NAMED_PARTITIONS, true)
                                             .set(CassandraRelevantProperties.JSON_INDEX_MAX_RANKED_SEARCHES, 1);
        threeRacks = Cluster.build()
                            .withRacks(1, 3, 1)
                            .withConfig(config -> config.with(Feature.GOSSIP, Feature.NETWORK)
                                                        .set("hinted_handoff_enabled", false)
                                                        .set("dynamic_snitch", false)
                                                        // a search is held as long as both allow
                                                        .set("range_request_timeout", "60s")
                                                        .set("native_transport_timeout", "60s"))
                            .start();
        threeRacks.setUncaughtExceptionsFilter(e -> ScanningJsonIndex.FAILURE.equals(e.getMessage()));
        defaultBadnessThreshold = threeRacks.get(1).callOnInstance(DatabaseDescriptor::getDynamicBadnessThreshold);
        threeRacks.schemaChange("CREATE KEYSPACE racks WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 3}");
        threeRacks.schemaChange("CREATE TABLE " + TABLE + ' ' + JsonTableModel.COLUMNS);
        threeRacks.schemaChange("CREATE CUSTOM INDEX t_idx ON " + TABLE + " (doc) USING '" + ScanningJsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
        SAIUtil.waitForIndexQueryableOnAllNodes(threeRacks, "racks", "t_idx");
        for (int i = 0; i < 20; i++)
            threeRacks.get(1).coordinator().execute("INSERT INTO " + TABLE + " (id, doc) VALUES (?, ?)", ConsistencyLevel.ALL, "k" + i,
                                                    "{\"price\": " + i + ", \"title\": \"shoe zorb" + (char) ('a' + i) + "\"}");
    }

    @AfterClass
    public static void stopThreeRackCluster()
    {
        try (WithProperties restore = rackProperties)
        {
            if (threeRacks != null)
                threeRacks.close();
        }
    }

    @After
    public void resetThreeRacks()
    {
        threeRacks.filters().reset();
        final double threshold = defaultBadnessThreshold;
        threeRacks.forEach(node -> node.runOnInstance(() -> {
            ScanningJsonIndex.isHeld = false;
            ScanningJsonIndex.failingStatistics.set(0);
            DatabaseDescriptor.setDynamicBadnessThreshold(threshold);
            SearchScoresTest.reset();
        }));
    }

    private List<Row> search(Cluster cluster, int coordinator, TextModel.Search search)
    {
        return search(cluster, coordinator, search, ConsistencyLevel.ONE);
    }

    private List<Row> search(Cluster cluster, int coordinator, TextModel.Search search, ConsistencyLevel consistency)
    {
        asked.clear();
        for (int node = 1; node <= cluster.size(); node++)
        {
            if (!cluster.get(node).isShutdown())
                cluster.get(node).runOnInstance(() -> ScanningJsonIndex.statistics.set(0));
        }
        List<Row> rows = new ArrayList<>();
        for (Object[] row : cluster.get(coordinator).coordinator().execute("SELECT id, doc, note FROM " + TABLE + " WHERE expr(t_idx, '{\"sort\": " + search.sort() + "}') LIMIT 500",
                                                                           consistency))
            rows.add(new Row((String) row[0], (String) row[1], (String) row[2]));
        if (cluster.get(coordinator).callOnInstance(() -> ScanningJsonIndex.statistics.get()) > 0)
            asked.add(coordinator);
        return rows;
    }

    @Test
    public void testCountsOfOneRack() throws Exception
    {
        try (Cluster cluster = Cluster.build()
                                      .withSubnet(1)
                                      .withRacks(1, 2, 3)
                                      .withConfig(config -> config.with(Feature.GOSSIP, Feature.NETWORK).set("hinted_handoff_enabled", false)
                                                                  // Equal searches have to count on the same replicas.
                                                                  .set("dynamic_snitch_badness_threshold", Double.MAX_VALUE))
                                      .start())
        {
            cluster.schemaChange("CREATE KEYSPACE racks WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 2}");
            cluster.schemaChange("CREATE TABLE " + TABLE + ' ' + JsonTableModel.COLUMNS);
            cluster.schemaChange("CREATE CUSTOM INDEX t_idx ON " + TABLE + " (doc) USING '" + ScanningJsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, "racks", "t_idx");
            String[] words = { "red", "blue", "shoe", "shoe", "shoe", "wool", "coat" };
            Random random = new Random(1);
            List<Row> rows = new ArrayList<>();
            for (int i = 0; i < 180; i++)
            {
                StringBuilder title = new StringBuilder();
                for (int j = 1 + random.nextInt(6); j > 0; j--)
                    title.append(words[random.nextInt(words.length)]).append(' ');
                rows.add(new Row("k" + i, "{\"title\": \"" + title + "\"}", null));
                cluster.get(1).coordinator().execute("INSERT INTO " + TABLE + " (id, doc) VALUES (?, ?)", ConsistencyLevel.ALL, "k" + i, rows.get(i).doc);
            }

            cluster.filters().outbound().verbs(Verb.JSON_STATISTICS_REQ.id).messagesMatching((from, to, message) -> {
                asked.add(to);
                return false;
            }).drop();
            TextModel.Search search = new TextModel.Search("red shoe coat", Map.of("title", 1.0), false, 0, 0, false);
            // each row counts once
            TextModel model = new TextModel(search, TextModel.Counts.of(search, rows));
            Set<Integer> ofFirst = null;
            for (int coordinator = 1; coordinator <= 6; coordinator++)
            {
                model.assertPage("node " + coordinator, rows, null, 500, search(cluster, coordinator, search));
                if (ofFirst == null)
                    ofFirst = new TreeSet<>(asked);
                assertThat(asked).isEqualTo(ofFirst);
            }
            assertThat(ofFirst).isIn(Set.of(1, 2, 3), Set.of(4, 5, 6));

            // both racks count for some searches, each of these through all coordinators
            Set<Set<Integer>> racks = new HashSet<>();
            for (String word : List.of("red", "blue", "shoe", "wool", "coat", "red blue", "blue shoe", "wool coat", "coat red", "shoe wool"))
            {
                TextModel.Search other = new TextModel.Search(word, Map.of("title", 1.0), false, 0, 0, false);
                Set<Set<Integer>> ofSearch = new HashSet<>();
                for (int coordinator : new int[]{ 1, 5 })
                {
                    search(cluster, coordinator, other);
                    ofSearch.add(new TreeSet<>(asked));
                }
                assertThat(ofSearch).as(word).hasSize(1);
                racks.addAll(ofSearch);
            }
            assertThat(racks).isEqualTo(Set.of(Set.of(1, 2, 3), Set.of(4, 5, 6)));

            // more words can match than the first replica has, but each row counts once
            TextModel.Search prefix = new TextModel.Search("red sho", Map.of("title", 1.0), false, 0, 0, true);
            TextModel.Counts counts = TextModel.Counts.of(prefix, rows);
            new TextModel(prefix, counts).assertPage("prefix at ONE", rows, null, 500, search(cluster, 2, prefix));
            assertThat(asked).isIn(Set.of(1, 2, 3), Set.of(4, 5, 6));
            new TextModel(prefix, counts).assertPage("prefix at QUORUM", rows, null, 500, search(cluster, 2, prefix, ConsistencyLevel.QUORUM));
            assertThat(asked).containsExactlyInAnyOrder(1, 2, 3, 4, 5, 6);
            search(cluster, 2, search, ConsistencyLevel.QUORUM);
            assertThat(asked).isEqualTo(ofFirst);

            // the other rack is whole
            int down = ofFirst.iterator().next();
            Set<Integer> others = ofFirst.contains(1) ? Set.of(4, 5, 6) : Set.of(1, 2, 3);
            cluster.get(down).shutdown().get();
            int coordinator = others.iterator().next();
            ClusterUtils.awaitRingStatus(cluster.get(coordinator), cluster.get(down), "Down");
            model.assertPage("one node down", rows, null, 500, search(cluster, coordinator, search));
            assertThat(asked).isEqualTo(others);
        }
    }

    /**
     * Nodes 1 and 2 have a half of the rows each, and nodes 3 and 4 of another datacenter have all.
     */
    @Test
    public void testReplicasOfSeveralDatacenters() throws Exception
    {
        try (Cluster cluster = Cluster.build()
                                      .withSubnet(2)
                                      .withRacks(2, 1, 2)
                                      .withConfig(config -> config.with(Feature.GOSSIP, Feature.NETWORK).set("hinted_handoff_enabled", false)
                                                                  // Equal searches have to count on the same replicas.
                                                                  .set("dynamic_snitch_badness_threshold", Double.MAX_VALUE))
                                      .start())
        {
            cluster.schemaChange("CREATE KEYSPACE racks WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1, 'datacenter2': 2}");
            cluster.schemaChange("CREATE TABLE " + TABLE + ' ' + JsonTableModel.COLUMNS);
            cluster.schemaChange("CREATE CUSTOM INDEX t_idx ON " + TABLE + " (doc) USING '" + ScanningJsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title'}");
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, "racks", "t_idx");
            for (int i = 0; i < 20; i++)
                cluster.get(1).coordinator().execute("INSERT INTO " + TABLE + " (id, doc) VALUES (?, '{\"title\": \"shoe\"}')", ConsistencyLevel.ALL, "k" + i);
            cluster.filters().outbound().verbs(Verb.JSON_STATISTICS_REQ.id).messagesMatching((from, to, message) -> {
                asked.add(to);
                return false;
            }).drop();

            TextModel.Search prefix = new TextModel.Search("sho", Map.of("title", 1.0), false, 0, 0, true);
            assertAsked(cluster, 1, prefix, ConsistencyLevel.ONE, Set.of(1, 2));
            assertAsked(cluster, 1, prefix, ConsistencyLevel.LOCAL_QUORUM, Set.of(1, 2));
            assertAsked(cluster, 1, prefix, ConsistencyLevel.QUORUM, Set.of(1, 2, 3), Set.of(1, 2, 4));
            assertAsked(cluster, 3, prefix, ConsistencyLevel.ONE, Set.of(3), Set.of(4));
            assertAsked(cluster, 3, prefix, ConsistencyLevel.LOCAL_QUORUM, Set.of(3, 4));
            assertAsked(cluster, 3, prefix, ConsistencyLevel.QUORUM, Set.of(3, 4));
            for (int coordinator : new int[]{ 1, 3 })
            {
                assertAsked(cluster, coordinator, prefix, ConsistencyLevel.EACH_QUORUM, Set.of(1, 2, 3, 4));
                assertAsked(cluster, coordinator, prefix, ConsistencyLevel.ALL, Set.of(1, 2, 3, 4));
            }
            assertAsked(cluster, 3, new TextModel.Search("shoe", Map.of("title", 1.0), false, 0, 0, false), ConsistencyLevel.EACH_QUORUM, Set.of(3), Set.of(4));
        }
    }

    @SafeVarargs
    private void assertAsked(Cluster cluster, int coordinator, TextModel.Search search, ConsistencyLevel consistency, Set<Integer>... expected)
    {
        assertThat(search(cluster, coordinator, search, consistency)).hasSize(20);
        assertThat(asked).as("%s at node %d", consistency, coordinator).isIn((Object[]) expected);
    }

    /**
     * Three nodes in three racks have all partitions of a search, so one of them counts them all,
     * and different searches rotate across all three replicas.
     */
    @Test
    public void testRequestsForNamedPartitions()
    {
        threeRacks.forEach(node -> node.runOnInstance(() -> DatabaseDescriptor.setDynamicBadnessThreshold(Double.MAX_VALUE)));
        List<String> ids = new ArrayList<>();
        for (int i = 0; i < 20; i++)
            ids.add("'k" + i + '\'');

        TextModel.Search word = new TextModel.Search("shoe", Map.of("title", 1.0), false, 0, 0, false);
        TextModel.Search prefix = new TextModel.Search("sho", Map.of("title", 1.0), false, 0, 0, true);
        TextModel.Search widePrefix = new TextModel.Search("zorb", Map.of("title", 1.0), false, 0, 0, true, 5);
        for (int coordinator = 1; coordinator <= 3; coordinator++)
        {
            assertRequests(threeRacks, coordinator, ids, word, 1, 0);
            assertRequests(threeRacks, coordinator, ids, prefix, 2, 0);
            // the rows are counted as well, as more words match than stand for the prefix
            assertRequests(threeRacks, coordinator, ids, widePrefix, 2, 2);
        }

        // different searches count in different racks, and equal ones in the same
        Set<Set<Integer>> racks = new HashSet<>();
        for (int i = 0; i < 20; i++)
        {
            TextModel.Search other = new TextModel.Search("shoe w" + i, Map.of("title", 1.0), false, 0, 0, false);
            Set<Integer> first = assertRequests(threeRacks, 1, ids, other, 1, 0);
            for (int coordinator = 2; coordinator <= 3; coordinator++)
                assertThat(assertRequests(threeRacks, coordinator, ids, other, 1, 0)).isEqualTo(first);
            racks.add(first);
        }
        assertThat(racks).isEqualTo(Set.of(Set.of(1), Set.of(2), Set.of(3)));

        // another node counts all partitions of the one that fails
        int counting = assertRequests(threeRacks, 1, ids, word, 1, 0).iterator().next();
        threeRacks.get(counting).runOnInstance(() -> ScanningJsonIndex.failingStatistics.set(1));
        assertThat(assertRequests(threeRacks, 1, ids, word, 1, 0)).doesNotContain(counting);
        assertThat(threeRacks.get(counting).callOnInstance(() -> ScanningJsonIndex.failingStatistics.get())).isZero();
    }

    /**
     * Runs a search in some partitions, whose hits two nodes give in one request each.
     *
     * @param statistics the requests for the counts of the words that nodes answer
     * @param filters those for the number of rows
     * @return the nodes that have counted words
     */
    private static Set<Integer> assertRequests(Cluster cluster, int coordinator, List<String> ids, TextModel.Search search, int statistics, int filters)
    {
        for (int node = 1; node <= cluster.size(); node++)
        {
            cluster.get(node).runOnInstance(() -> {
                ScanningJsonIndex.statistics.set(0);
                ScanningJsonIndex.countedFilters.set(0);
                ScanningJsonIndex.countedPartitions.set(0);
                ScanningJsonIndex.searches.set(0);
            });
        }
        assertThat(cluster.get(coordinator).coordinator().execute("SELECT id FROM " + TABLE + " WHERE id IN (" + String.join(", ", ids) + ") AND expr(t_idx, '{\"sort\": " + search.sort() + "}') LIMIT 20",
                                                                  ConsistencyLevel.LOCAL_QUORUM)).hasNumberOfRows(ids.size());
        int[] all = new int[4];
        Set<Integer> counting = new TreeSet<>();
        for (int node = 1; node <= cluster.size(); node++)
        {
            int[] ofNode = cluster.get(node).callOnInstance(() -> new int[]{ ScanningJsonIndex.statistics.get(), ScanningJsonIndex.countedFilters.get(),
                                                                             ScanningJsonIndex.countedPartitions.get(), ScanningJsonIndex.searches.get() });
            for (int i = 0; i < all.length; i++)
                all[i] += ofNode[i];
            if (ofNode[0] > 0)
                counting.add(node);
        }
        String description = search.sort() + " at node " + coordinator;
        assertThat(all[0]).as(description).isEqualTo(statistics);
        assertThat(all[1]).as(description).isEqualTo(filters);
        assertThat(all[2]).as(description).isEqualTo(ids.size() * statistics);
        // the requests for the counts are among them
        assertThat(all[3] - all[0]).as(description).isEqualTo(2);
        return counting;
    }

    /**
     * The two other racks can answer even when all scores are close enough to prefer the nearest replicas.
     */
    @Test
    public void testFullNodeWithEqualScores() throws Exception
    {
        threeRacks.forEach(node -> node.runOnInstance(() -> DatabaseDescriptor.setDynamicBadnessThreshold(Double.MAX_VALUE)));
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try
        {
            int before = turnedAway(threeRacks);
            Future<Integer> held = hold(threeRacks, executor, 1);
            try
            {
                // one after the other, as the other nodes have only one place as well
                for (int i = 0; i < 6; i++)
                    assertThat(count(threeRacks, 1, "shoe w" + i, ConsistencyLevel.LOCAL_QUORUM)).isEqualTo(20);
                assertThat(turnedAway(threeRacks) - before).isPositive();
            }
            finally
            {
                release(threeRacks, held);
            }
        }
        finally
        {
            executor.shutdown();
        }
    }

    /**
     * A search goes to other racks when a node has too many, and asks twice at most.
     * Sorts by a path are not limited by the ranked search cap.
     */
    @Test
    public void testSearchesThatAreTurnedAway() throws Exception
    {
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try
        {
            for (int full = 1; full <= 3; full++)
            {
                threeRacks.forEach(node -> node.runOnInstance(SearchScoresTest::reset));
                Future<Integer> held = hold(threeRacks, executor, full);
                try
                {
                    for (int coordinator = 1; coordinator <= 3; coordinator++)
                    {
                        int beforeAll = turnedAway(threeRacks);
                        for (ConsistencyLevel consistency : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.LOCAL_QUORUM, ConsistencyLevel.QUORUM })
                        {
                            // so many that each rack counts the words of some
                            for (int i = 0; i < 20; i++)
                                assertThat(count(threeRacks, coordinator, "shoe w" + i, consistency)).isEqualTo(20);
                        }
                        assertThat(turnedAway(threeRacks) - beforeAll).isEqualTo(1);
                        threeRacks.get(coordinator).runOnInstance(() -> SearchScoresTest.advance(2));
                        int before = turnedAway(threeRacks);
                        assertThat(count(threeRacks, coordinator, "shoe", ConsistencyLevel.LOCAL_QUORUM)).isEqualTo(20);
                        assertThat(turnedAway(threeRacks)).isEqualTo(before);
                        // which needs all nodes
                        assertTurnedAway(threeRacks, coordinator, ConsistencyLevel.ALL, 1);
                    }
                }
                finally
                {
                    release(threeRacks, held);
                }
            }

            Future<Integer> held = hold(threeRacks, executor, 1, 2, 3);
            try
            {
                for (int coordinator = 1; coordinator <= 3; coordinator++)
                {
                    for (ConsistencyLevel consistency : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.QUORUM })
                    {
                        threeRacks.get(coordinator).runOnInstance(SearchScoresTest::reset);
                        searches(threeRacks);
                        assertTurnedAway(threeRacks, coordinator, consistency, 2);
                        assertThat(searches(threeRacks)).as("%s at node %d", consistency, coordinator).isZero();
                    }
                    assertThat(threeRacks.get(coordinator).coordinator()
                                         .execute("SELECT id FROM " + TABLE + " WHERE expr(t_idx, '{\"sort\": {\"price\": 1}}') LIMIT 100", ConsistencyLevel.QUORUM))
                    .hasNumberOfRows(20);
                }
                assertThat(held.isDone()).isFalse();
            }
            finally
            {
                release(threeRacks, held);
            }
            for (int coordinator = 1; coordinator <= 3; coordinator++)
                assertThat(count(threeRacks, coordinator, "shoe", ConsistencyLevel.ALL)).isEqualTo(20);
        }
        finally
        {
            executor.shutdown();
        }
    }

    private static int searches(Cluster cluster)
    {
        int searches = 0;
        for (int node = 1; node <= cluster.size(); node++)
            searches += cluster.get(node).callOnInstance(() -> ScanningJsonIndex.searches.getAndSet(0));
        return searches;
    }

    private static int count(Cluster cluster, int coordinator, String words, ConsistencyLevel consistency)
    {
        TextModel.Search search = new TextModel.Search(words, Map.of("title", 1.0), false, 0, 0, false);
        return cluster.get(coordinator).coordinator().execute("SELECT id FROM " + TABLE + " WHERE expr(t_idx, '{\"sort\": " + search.sort() + "}') LIMIT 100", consistency).length;
    }

    private static void assertTurnedAway(Cluster cluster, int coordinator, ConsistencyLevel consistency, int times)
    {
        int before = turnedAway(cluster);
        assertThatThrownBy(() -> count(cluster, coordinator, "shoe", consistency)).hasMessageContaining(TOO_MANY);
        assertThat(turnedAway(cluster) - before).as("%s at node %d", consistency, coordinator).isEqualTo(times);
    }

    private static int turnedAway(Cluster cluster)
    {
        int turnedAway = 0;
        for (int node = 1; node <= cluster.size(); node++)
            turnedAway += cluster.get(node).callOnInstance(() -> (int) JsonSearchMetrics.turnedAway.getCount());
        return turnedAway;
    }

    /**
     * Lets one search take the only place of some nodes.
     */
    private static Future<Integer> hold(Cluster cluster, ExecutorService executor, int... nodes)
    {
        for (int node : nodes)
            cluster.get(node).runOnInstance(() -> ScanningJsonIndex.isHeld = true);
        Future<Integer> held = executor.submit(() -> count(cluster, 1, "shoe", ConsistencyLevel.ALL));
        for (int node : nodes)
            await().until(() -> cluster.get(node).callOnInstance(() -> ScanningJsonIndex.heldSearches.get()) == 1);
        return held;
    }

    private static void release(Cluster cluster, Future<Integer> held) throws Exception
    {
        for (int node = 1; node <= cluster.size(); node++)
            cluster.get(node).runOnInstance(() -> ScanningJsonIndex.isHeld = false);
        assertThat(held.get()).isEqualTo(20);
    }
}
