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

package org.apache.cassandra.distributed.upgrade;

import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;

import org.assertj.core.api.Assertions;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.impl.AbstractCluster;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.sai.EndpointGroupingMessagingVersionTest;
import org.apache.cassandra.distributed.test.sai.SAIUtil;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;

/**
 * Apache Cassandra 5.0 nodes and nodes of this release in CASSANDRA_5, as they share a cluster during the upgrade from
 * Apache Cassandra 5.0: nodes 1 and 2 have moved to this release, node 3 runs Apache Cassandra 5.0. The schema is
 * created before the first node moves. The Apache nodes run from the single dtest jar in the directory named by
 * {@code cassandra.test.apache_dtest_jar_dir}; without that property the tests are skipped.
 */
public class Apache50MixedVersionTest extends UpgradeTestBase
{
    private static final String RF1 = "ks_rf1";
    private static final String RF2 = "ks_rf2";
    /** The keyspace that the streaming test rebuilds, so that the rebuilds don't change the data of the other tests. */
    private static final String STREAMED = "ks_streamed";
    private static final int ANN_ROWS = 10;
    private static final int GROUPING_ROWS = 30;
    private static final int STREAMED_ROWS = 100;

    /** The queries that this release sends with parts Apache Cassandra 5.0 nodes don't read, and those parts. */
    private static final List<String[]> DATASTAX_ONLY_QUERIES = Arrays.asList(
        new String[]{ "SELECT k FROM %s.t WHERE s NOT CONTAINS 1 ALLOW FILTERING", "The NOT CONTAINS operator" },
        new String[]{ "SELECT k FROM %s.t WHERE a IN ('APPLE', 'pear')", "The OR operator" },
        new String[]{ "SELECT k FROM %s.t WHERE m['a'] > 0", "The > operator on a map entry" },
        new String[]{ "SELECT k FROM %s.t WHERE n > 0 AND n != 2 ALLOW FILTERING", RowFilter.SAI_EXCLUSION },
        new String[]{ "SELECT k FROM %s.t WHERE n = 1 OR n = 2", "The OR operator" },
        new String[]{ "SELECT k FROM %s.t WHERE GEO_DISTANCE(vec, [1, 1]) < 1000", "GEO_DISTANCE" },
        new String[]{ "SELECT k FROM %s.t ORDER BY n ASC LIMIT 3", "ORDER BY on a non-clustering column" },
        new String[]{ "SELECT k FROM %s.t WHERE a = 'APPLE' AND n NOT IN (1, 2) ALLOW FILTERING", RowFilter.SAI_EXCLUSION },
        new String[]{ "SELECT k FROM %s.t WHERE n = 1 AND fs CONTAINS 1 ALLOW FILTERING", RowFilter.FROZEN_COLLECTION_ELEMENT_RESTRICTION });

    /**
     * Queries that Apache Cassandra 5.0 nodes read, with the rows of {@link #FILTERED_ROWS} they find, by their index
     * in it.
     */
    private static final Map<String, List<Integer>> APACHE_QUERIES = new LinkedHashMap<>();
    static
    {
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE n = 1", Arrays.asList(1));
        // NOT IN is sent as != expressions, which Apache Cassandra 5.0 nodes filter without SAI
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE n NOT IN (1, 2) ALLOW FILTERING", Arrays.asList(0, 3));
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE n > 0 AND n < 2", Arrays.asList(1));
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE n != 2 ALLOW FILTERING", Arrays.asList(0, 1, 3));
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE s CONTAINS 1 ALLOW FILTERING", Arrays.asList(0, 1, 2));
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE fs CONTAINS 1 ALLOW FILTERING", Arrays.asList(0, 1, 2));
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE n = 1 AND fs = {1, 2} ALLOW FILTERING", Arrays.asList(1));
        // sent as the analyzed equality it is on a non-tokenizing index
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE a = 'APPLE'", Arrays.asList(0, 1, 2));
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE a : 'APPLE'", Arrays.asList(0, 1, 2));
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE a = 'pear'", Arrays.asList(3));
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE m['a'] = 1", Arrays.asList(0, 1, 2));
        APACHE_QUERIES.put("SELECT k FROM %s.t ORDER BY vec ANN OF [1, 1] LIMIT 3", Arrays.asList(0, 1, 2));
    }

    /** The values of the rows of the tables t, by their index, which is also their value of n. */
    private static final List<String> FILTERED_ROWS = Arrays.asList("0, {1, 2}, {1, 2}, 'Apple', {'a': 1}, [1, 1]",
                                                                    "1, {1, 2}, {1, 2}, 'Apple', {'a': 1}, [1, 1]",
                                                                    "2, {1, 2}, {1, 2}, 'Apple', {'a': 1}, [1, 1]",
                                                                    "3, {3}, {3}, 'Pear', {'b': 2}, [9, 9]");

    /** ANN queries of the rows nearest to [1, 0], which isn't their token or clustering order. */
    private static final List<String> ANN_QUERIES = Arrays.asList("SELECT k FROM %s.ann ORDER BY v ANN OF [1, 0] LIMIT 5",
                                                                  "SELECT * FROM %s.ann ORDER BY v ANN OF [1, 0] LIMIT 5",
                                                                  "SELECT c FROM %s.wide WHERE k = ? ORDER BY v ANN OF [1, 0] LIMIT 5",
                                                                  "SELECT * FROM %s.wide WHERE k = ? ORDER BY v ANN OF [1, 0] LIMIT 5");
    private static final List<Integer> ANN_EXPECTED = Arrays.asList(9, 8, 7, 6, 5);

    /** The keys of the rows of {@link #FILTERED_ROWS} in the RF 1 keyspace, which only the Apache Cassandra 5.0 node has. */
    private static List<Integer> apacheKeys;
    private static WithProperties properties;
    private static UpgradeableCluster cluster;

    @BeforeClass
    public static void setUpCluster() throws Throwable
    {
        Version apache = ApacheMixedClusterTestBase.apacheVersion();
        // each range read batch reads a single token range; the coordinator sends ANN reads with synthetic scores
        properties = new WithProperties().set(CassandraRelevantProperties.MAX_CONCURRENT_RANGE_REQUESTS, 1)
                                         .set(CassandraRelevantProperties.SAI_ANN_USE_SYNTHETIC_SCORE, true);
        cluster = UpgradeableCluster.build(3)
                                    .withVersion(apache)
                                    // Apache Cassandra 5.0 refuses ANN indexes on several data directories
                                    .withDataDirCount(1)
                                    .withConfig(config -> config.with(NETWORK, GOSSIP, NATIVE_PROTOCOL)
                                                                .set("storage_compatibility_mode", "NONE"))
                                    // Apache Cassandra 5.0's NativeLibrary classes have other method signatures than this build's
                                    .withSharedClasses(name -> !name.startsWith("org.apache.cassandra.utils.NativeLibrary") && AbstractCluster.SHARED_PREDICATE.test(name))
                                    .start();
        createSchema();
        for (int node = 1; node <= 2; node++)
        {
            IUpgradeableInstance instance = cluster.get(node);
            instance.shutdown().get();
            useCassandra5Mode(instance);
            instance.setVersion(CURRENT_VERSION);
            instance.startup();
            assertCassandra5Mode(instance);
        }
        cluster.forEach(ClusterUtils::awaitRingHealthy);
        for (int node = 1; node <= 2; node++)
        {
            IInvokableInstance instance = (IInvokableInstance) cluster.get(node);
            for (String[] index : new String[][]{ { RF2, "t", "n_idx" }, { RF2, "t", "a_idx" }, { RF2, "t", "m_idx" },
                                                  { RF2, "t", "vec_idx" }, { RF1, "t", "n_idx" }, { RF1, "t", "a_idx" },
                                                  { RF1, "t", "m_idx" }, { RF1, "t", "vec_idx" }, { RF1, "ann", "ann_idx" }, { RF1, "wide", "wide_idx" },
                                                  { RF2, "g", "g_v_idx" },
                                                  { RF2, "split", "split_a_idx" }, { RF2, "split", "split_b_idx" } })
                SAIUtil.awaitIndexQueryableQuietly(instance, index[0], index[1], index[2]);
        }
    }

    @AfterClass
    public static void tearDownCluster() throws Exception
    {
        try
        {
            if (cluster != null)
                cluster.close();
        }
        finally
        {
            if (properties != null)
                properties.close();
        }
    }

    /**
     * The coordinators of this release refuse the parts of a filter that the Apache Cassandra 5.0 replica doesn't
     * read, and LIKE, which it evaluates with other semantics, and read the queries it reads, in an RF 2 table and in
     * an RF 1 table whose rows only the Apache Cassandra 5.0 node has.
     */
    @Test
    public void testFiltersWithApacheReplica()
    {
        for (int coordinator = 1; coordinator <= 2; coordinator++)
        {
            for (String[] query : DATASTAX_ONLY_QUERIES)
            {
                String expected = String.format(RowFilter.DATASTAX_ONLY_FEATURE_ERROR, query[1]);
                int node = coordinator;
                Assertions.assertThatThrownBy(() -> cluster.coordinator(node).execute(String.format(query[0], RF2), ConsistencyLevel.ALL))
                          .as(query[0] + " on node " + node)
                          .hasMessageContaining(expected);
            }
            int node = coordinator;
            // b has no index: a LIKE on a column with an analyzed index is refused whatever the nodes
            Assertions.assertThatThrownBy(() -> cluster.coordinator(node).execute(String.format("SELECT k FROM %s.t WHERE b LIKE 'app%%' ALLOW FILTERING", RF2),
                                                                                  ConsistencyLevel.ALL))
                      .hasMessageContaining("isn't supported while the query can contact nodes on a messaging version below DS 21");

            for (Map.Entry<String, List<Integer>> query : APACHE_QUERIES.entrySet())
            {
                // in RF2, keys 0 to 3; in RF1, keys that only the Apache Cassandra 5.0 node has
                for (String keyspace : Arrays.asList(RF2, RF1))
                {
                    List<Integer> expected = new ArrayList<>();
                    for (int row : query.getValue())
                        expected.add(keyspace.equals(RF2) ? row : apacheKeys.get(row));
                    Object[][] rows = cluster.coordinator(coordinator).execute(String.format(query.getKey(), keyspace), ConsistencyLevel.ALL);
                    Assertions.assertThat(keys(rows)).as(query.getKey() + " in " + keyspace + " on node " + coordinator)
                              .containsExactlyInAnyOrderElementsOf(expected);
                }
            }
        }
    }

    /**
     * ANN reads of the coordinators of this release send the Apache Cassandra 5.0 replica the vector column instead
     * of the synthetic score, which it doesn't read, and score its rows.
     */
    @Test
    public void testAnnWithApacheReplica()
    {
        int partition = partitionOf(3);
        for (int coordinator = 1; coordinator <= 2; coordinator++)
            for (String query : ANN_QUERIES)
                Assertions.assertThat(annRows(coordinator, query, partition)).as(query + " on node " + coordinator).isEqualTo(ANN_EXPECTED);
    }

    /**
     * Range reads are grouped by endpoint for the nodes of this release, and not for the Apache Cassandra 5.0 node,
     * which doesn't know multi-range reads, also when this node was told a later version for it than its connection
     * has. Limits and paging work across both kinds of read.
     */
    @Test
    public void testRangeReadsWithApacheReplica()
    {
        String query = String.format("SELECT k FROM %s.g WHERE v = 0", RF2);
        List<Integer> expected = new ArrayList<>();
        for (int k = 0; k < GROUPING_ROWS; k += 3)
            expected.add(k);

        Set<String> requests = EndpointGroupingMessagingVersionTest.recordRangeRequests(cluster);
        try
        {
            Assertions.assertThat(keys(cluster.coordinator(1).execute(query, ConsistencyLevel.ALL))).containsExactlyInAnyOrderElementsOf(expected);
            Assertions.assertThat(requests).contains("RANGE_REQ to 3", "MULTI_RANGE_REQ to 1", "MULTI_RANGE_REQ to 2")
                      .doesNotContain("MULTI_RANGE_REQ to 3");

            Assertions.assertThat(cluster.coordinator(1).execute(query + " LIMIT 4", ConsistencyLevel.ALL).length).isEqualTo(4);
            List<Integer> paged = new ArrayList<>();
            cluster.coordinator(1).executeWithPaging(query, ConsistencyLevel.ALL, 3).forEachRemaining(row -> paged.add((Integer) row[0]));
            Assertions.assertThat(paged).containsExactlyInAnyOrderElementsOf(expected);

            InetSocketAddress node3 = cluster.get(3).broadcastAddress();
            setVersion(1, node3, MessagingService.VERSION_DS_21);
            requests.clear();
            Assertions.assertThat(keys(cluster.coordinator(1).execute(query, ConsistencyLevel.ALL))).containsExactlyInAnyOrderElementsOf(expected);
            Assertions.assertThat(requests).contains("RANGE_REQ to 3").doesNotContain("MULTI_RANGE_REQ to 3");
        }
        finally
        {
            setVersion(1, cluster.get(3).broadcastAddress(), MessagingService.VERSION_50);
            cluster.filters().reset();
        }
    }

    /**
     * An Apache Cassandra 5.0 coordinator reads a query restricting two columns over the partition range and filters
     * the reconciled rows itself, so the replicas of this release relax their filtering of it and it finds a row split
     * across them, as a coordinator of this release that asks for relaxed filtering does.
     */
    @Test
    public void testSplitRowWithApacheCoordinator()
    {
        int key = splitKey();
        String query = String.format("SELECT k, c FROM %s.split WHERE k = ? AND a = 1 AND b = 2", RF2);
        assertRows(cluster.coordinator(3).execute(query, ConsistencyLevel.ALL, key), new Object[]{ key, 0 });

        SAIUtil.setNonStrictReplicaFiltering((IInvokableInstance) cluster.get(1), true);
        try
        {
            assertRows(cluster.coordinator(1).execute(query, ConsistencyLevel.ALL, key), new Object[]{ key, 0 });
        }
        finally
        {
            SAIUtil.setNonStrictReplicaFiltering((IInvokableInstance) cluster.get(1), false);
        }
    }

    /**
     * A node of this release and the Apache Cassandra 5.0 node stream sstables to each other: the rows are on keys
     * whose replicas are nodes 1 and 3, so the target of the rebuild streams them from the other one.
     */
    @Test
    public void testStreamingWithApacheNode() throws Exception
    {
        testStreaming(3, 1);
        testStreaming(1, 3);
    }

    private static void testStreaming(int source, int target) throws Exception
    {
        String table = STREAMED + ".streamed_" + source;
        for (int k : streamedKeys())
            cluster.get(source).executeInternal("INSERT INTO " + table + " (k, v) VALUES (?, 'value')", k);
        cluster.get(source).flush(STREAMED);

        cluster.get(target).executeInternal("TRUNCATE system.available_ranges");
        Assertions.assertThat(cluster.get(target).executeInternal("SELECT k FROM " + table).length).isZero();
        cluster.get(target).nodetoolResult("rebuild", "-ks", STREAMED).asserts().success();
        Assertions.assertThat(cluster.get(target).executeInternal("SELECT k FROM " + table).length).isEqualTo(STREAMED_ROWS);
    }

    private static List<Integer> streamedKeys()
    {
        List<Integer> keys = new ArrayList<>();
        Set<String> replicas = new TreeSet<>(Arrays.asList(cluster.get(1).broadcastAddress().getAddress().getHostAddress(),
                                                           cluster.get(3).broadcastAddress().getAddress().getHostAddress()));
        for (int k = 0; keys.size() < STREAMED_ROWS; k++)
        {
            if (endpoints(STREAMED, "streamed_1", k).equals(replicas))
                keys.add(k);
        }
        return keys;
    }

    private static void createSchema()
    {
        cluster.schemaChange("CREATE KEYSPACE " + RF1 + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        cluster.schemaChange("CREATE KEYSPACE " + RF2 + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
        cluster.schemaChange("CREATE KEYSPACE " + STREAMED + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");

        for (String keyspace : Arrays.asList(RF1, RF2))
        {
            cluster.schemaChange("CREATE TABLE " + keyspace + ".t (k int PRIMARY KEY, n int, s set<int>, fs frozen<set<int>>, a text, " +
                                 "b text, m map<text, int>, vec vector<float, 2>)");
            cluster.schemaChange("CREATE CUSTOM INDEX n_idx ON " + keyspace + ".t(n) USING 'StorageAttachedIndex'");
            cluster.schemaChange("CREATE CUSTOM INDEX a_idx ON " + keyspace + ".t(a) USING 'StorageAttachedIndex' WITH OPTIONS = { 'case_sensitive': 'false' }");
            cluster.schemaChange("CREATE CUSTOM INDEX m_idx ON " + keyspace + ".t(entries(m)) USING 'StorageAttachedIndex'");
            cluster.schemaChange("CREATE CUSTOM INDEX vec_idx ON " + keyspace + ".t(vec) USING 'StorageAttachedIndex' WITH OPTIONS = { 'similarity_function': 'euclidean' }");
        }
        apacheKeys = keysWithReplicas(RF1, "t", FILTERED_ROWS.size(), 3);
        for (int row = 0; row < FILTERED_ROWS.size(); row++)
        {
            String values = " (k, n, s, fs, a, m, vec) VALUES (?, " + FILTERED_ROWS.get(row) + ")";
            cluster.coordinator(3).execute("INSERT INTO " + RF2 + ".t" + values, ConsistencyLevel.ALL, row);
            cluster.coordinator(3).execute("INSERT INTO " + RF1 + ".t" + values, ConsistencyLevel.ALL, apacheKeys.get(row));
        }

        cluster.schemaChange("CREATE TABLE " + RF1 + ".ann (k int PRIMARY KEY, n int, v vector<float, 2>)");
        cluster.schemaChange("CREATE CUSTOM INDEX ann_idx ON " + RF1 + ".ann(v) USING 'StorageAttachedIndex'");
        cluster.schemaChange("CREATE TABLE " + RF1 + ".wide (k int, c int, n int, v vector<float, 2>, PRIMARY KEY (k, c))");
        cluster.schemaChange("CREATE CUSTOM INDEX wide_idx ON " + RF1 + ".wide(v) USING 'StorageAttachedIndex'");
        int partition = partitionOf(3);
        for (int i = 0; i < ANN_ROWS; i++)
        {
            // the rows get nearer to [1, 0] as their key grows
            String vector = "[1, " + (ANN_ROWS - 1 - i) + "]";
            cluster.coordinator(3).execute("INSERT INTO " + RF1 + ".ann (k, n, v) VALUES (?, ?, " + vector + ")", ConsistencyLevel.ONE, i, i);
            cluster.coordinator(3).execute("INSERT INTO " + RF1 + ".wide (k, c, n, v) VALUES (?, ?, ?, " + vector + ")", ConsistencyLevel.ONE, partition, i, i);
        }

        cluster.schemaChange("CREATE TABLE " + RF2 + ".g (k int PRIMARY KEY, v int)");
        cluster.schemaChange("CREATE CUSTOM INDEX g_v_idx ON " + RF2 + ".g(v) USING 'StorageAttachedIndex'");
        for (int k = 0; k < GROUPING_ROWS; k++)
            cluster.coordinator(3).execute("INSERT INTO " + RF2 + ".g (k, v) VALUES (?, ?)", ConsistencyLevel.ALL, k, k % 3);

        // a row split across nodes 1 and 2, which only matches both restrictions once reconciled
        cluster.schemaChange("CREATE TABLE " + RF2 + ".split (k int, c int, a int, b int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'");
        cluster.schemaChange("CREATE CUSTOM INDEX split_a_idx ON " + RF2 + ".split(a) USING 'StorageAttachedIndex'");
        cluster.schemaChange("CREATE CUSTOM INDEX split_b_idx ON " + RF2 + ".split(b) USING 'StorageAttachedIndex'");
        cluster.get(1).executeInternal("INSERT INTO " + RF2 + ".split (k, c, a) VALUES (?, 0, 1) USING TIMESTAMP 1", splitKey());
        cluster.get(2).executeInternal("INSERT INTO " + RF2 + ".split (k, c, b) VALUES (?, 0, 2) USING TIMESTAMP 2", splitKey());

        for (int source : new int[]{ 1, 3 })
            cluster.schemaChange("CREATE TABLE " + STREAMED + ".streamed_" + source + " (k int PRIMARY KEY, v text)");
    }

    private static int splitKey()
    {
        return keyWithReplicas(RF2, "split", 1, 2);
    }

    /** The first partition key that only node {@code node} has, in the RF 1 keyspace. */
    private static int partitionOf(int node)
    {
        return keyWithReplicas(RF1, "wide", node);
    }

    /** The first keys whose replicas are exactly the given nodes, as node 3 sees them. */
    private static List<Integer> keysWithReplicas(String keyspace, String table, int count, int... nodes)
    {
        Set<String> expected = new TreeSet<>();
        for (int node : nodes)
            expected.add(cluster.get(node).broadcastAddress().getAddress().getHostAddress());
        List<Integer> keys = new ArrayList<>();
        for (int k = 0; keys.size() < count; k++)
        {
            if (endpoints(keyspace, table, k).equals(expected))
                keys.add(k);
        }
        return keys;
    }

    /** The first key whose replicas are exactly the given nodes, as node 3 sees them. */
    private static int keyWithReplicas(String keyspace, String table, int... nodes)
    {
        Set<String> expected = new TreeSet<>();
        for (int node : nodes)
            expected.add(cluster.get(node).broadcastAddress().getAddress().getHostAddress());
        for (int k = 0; ; k++)
        {
            if (endpoints(keyspace, table, k).equals(expected))
                return k;
        }
    }

    /** The addresses of the replicas of the given key, as node 3 sees them. */
    private static Set<String> endpoints(String keyspace, String table, int key)
    {
        Set<String> endpoints = new TreeSet<>();
        for (String endpoint : cluster.get(3).nodetoolResult("getendpoints", keyspace, table, String.valueOf(key))
                                      .getStdout().trim().split("\\s+"))
            endpoints.add(endpoint.replaceFirst("^/", "").replaceFirst(":\\d+$", ""));
        return endpoints;
    }

    private static List<Integer> annRows(int coordinator, String query, int partition)
    {
        Object[] values = query.contains("?") ? new Object[]{ partition } : new Object[0];
        List<Integer> rows = new ArrayList<>();
        for (Object[] row : cluster.coordinator(coordinator).execute(String.format(query, RF1), ConsistencyLevel.ALL, values))
            rows.add((Integer) row[query.startsWith("SELECT * FROM %s.wide") ? 1 : 0]);
        return rows;
    }

    private static List<Integer> keys(Object[][] rows)
    {
        List<Integer> keys = new ArrayList<>();
        for (Object[] row : rows)
            keys.add((Integer) row[0]);
        return keys;
    }

    /** Sets the messaging version that the given node of this release knows for the given node. */
    private static void setVersion(int node, InetSocketAddress of, int version)
    {
        ((IInvokableInstance) cluster.get(node)).runOnInstance(() -> MessagingService.instance().versions.set(InetAddressAndPort.getByAddress(of), version));
    }
}
