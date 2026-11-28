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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.impl.AbstractCluster;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.distributed.test.sai.EndpointGroupingMessagingVersionTest;
import org.apache.cassandra.distributed.test.sai.SAIUtil;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_DATASTAX_50_DTEST_JAR_DIR;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A DataStax 5.0 node and nodes of this release in HCD_2 work together, as they do during the upgrade: writes, batches,
 * lightweight transactions and counters coordinated by either version, and reads at every consistency level, paged or
 * not, and SAI reads with the DataStax features both versions have. Repairs between them are refused, coordinated by
 * either version. The DataStax 5.0 nodes run from the single dtest jar in the directory named by
 * {@code cassandra.test.datastax_50_dtest_jar_dir}; without that property the test is skipped.
 */
public class DataStax50MixedVersionTest extends UpgradeTestBase
{
    private static final String MIXED_MAJOR_VERSION_REPAIR = "Repair is not supported in mixed major version clusters";

    @Test
    public void testMixedVersions() throws Throwable
    {
        Version v50 = ApacheMixedClusterTestBase.dtestJarVersion(TEST_DATASTAX_50_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = UpgradeableCluster.build(3)
                                                           .withVersion(v50)
                                                           // the upgrade to this release in HCD_2 starts from DataStax 5.0 nodes in NONE
                                                           .withConfig(config -> config.with(NETWORK, GOSSIP, NATIVE_PROTOCOL)
                                                                                       .set("storage_compatibility_mode", "NONE"))
                                                           // DataStax 5.0's NativeLibrary classes have other method signatures than this build's
                                                           .withSharedClasses(name -> !name.startsWith("org.apache.cassandra.utils.NativeLibrary") && AbstractCluster.SHARED_PREDICATE.test(name))
                                                           .start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, v int, w int, PRIMARY KEY (k, c))"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.counters (k int PRIMARY KEY, n counter)"));
            createSaiSchema(cluster);
            for (IUpgradeableInstance node : cluster)
                assertRows(node.executeInternal("SELECT value FROM system_views.settings WHERE name = 'storage_compatibility_mode'"),
                           row("NONE"));

            for (int node = 3; node >= 2; node--)
            {
                IUpgradeableInstance upgraded = cluster.get(node);
                upgraded.shutdown().get();
                upgraded.config().set("storage_compatibility_mode", "HCD_2");
                upgraded.setVersion(CURRENT_VERSION);
                upgraded.startup();
                cluster.forEach(ClusterUtils::awaitRingHealthy);
                assertThat(storageCompatibilityMode(upgraded)).isEqualTo("HCD_2");
            }

            for (int coordinator = 1; coordinator <= 3; coordinator++)
            {
                cluster.coordinator(coordinator)
                       .execute(withKeyspace("INSERT INTO %s.t (k, c, v, w) VALUES (?, 0, 1, 1)"),
                                ConsistencyLevel.ALL, coordinator);
                cluster.coordinator(coordinator).execute("BEGIN BATCH " +
                                                         "INSERT INTO " + KEYSPACE + ".t (k, c, v) VALUES (?, 1, 2); " +
                                                         "INSERT INTO " + KEYSPACE + ".t (k, c, v) VALUES (?, 2, 3); " +
                                                         "APPLY BATCH",
                                                         ConsistencyLevel.ALL, coordinator, coordinator + 10);
                cluster.coordinator(coordinator)
                       .execute(withKeyspace("UPDATE %s.t SET v = 5 WHERE k = ? AND c = 0 IF v = 1"),
                                ConsistencyLevel.QUORUM, coordinator);
                cluster.coordinator(coordinator)
                       .execute(withKeyspace("UPDATE %s.counters SET n = n + 1 WHERE k = 0"), ConsistencyLevel.ALL);
            }

            for (int coordinator = 1; coordinator <= 3; coordinator++)
            {
                for (int k = 1; k <= 3; k++)
                {
                    for (ConsistencyLevel consistency : new ConsistencyLevel[]{ ConsistencyLevel.QUORUM,
                                                                                ConsistencyLevel.ALL,
                                                                                ConsistencyLevel.SERIAL })
                    {
                        assertRows(cluster.coordinator(coordinator)
                                          .execute(withKeyspace("SELECT c, v FROM %s.t WHERE k = ?"), consistency, k),
                                   row(0, 5), row(1, 2));
                    }
                    assertRows(cluster.coordinator(coordinator)
                                      .execute(withKeyspace("SELECT c, v FROM %s.t WHERE k = ?"),
                                               ConsistencyLevel.ALL, k + 10),
                               row(2, 3));
                }
                assertThat(cluster.coordinator(coordinator).execute(withKeyspace("SELECT * FROM %s.t"),
                                                                    ConsistencyLevel.ALL).length).isEqualTo(9);
                assertThat(cluster.coordinator(coordinator).executeWithPaging(withKeyspace("SELECT * FROM %s.t"),
                                                                              ConsistencyLevel.ALL, 2))
                .toIterable()
                .hasSize(9);
                assertRows(cluster.coordinator(coordinator)
                                  .execute(withKeyspace("SELECT n FROM %s.counters WHERE k = 0"), ConsistencyLevel.ALL),
                           row(3L));
            }

            assertSaiReads(cluster);

            for (int coordinator : new int[]{ 1, 3 })
            {
                long mark = cluster.get(3).logs().mark();
                cluster.get(coordinator).nodetoolResult("repair", "--full", KEYSPACE).asserts().failure();
                assertThat(cluster.get(3).logs().grep(mark, MIXED_MAJOR_VERSION_REPAIR).getResult()).isNotEmpty();
            }
        }
    }

    /** The LIKE queries and the keys they select with the DataStax semantics, which DataStax 5.0 shares. */
    private static final String[] LIKE_QUERIES = { "SELECT k FROM %s.sai WHERE %s LIKE 'abc'",
                                                   "SELECT k FROM %s.sai WHERE %s LIKE 'a%%c'",
                                                   "SELECT k FROM %s.sai WHERE i = 0 AND %s LIKE 'a%%c'" };
    private static final Integer[][] LIKE_EXPECTED = { { 1 }, { 1, 3, 4 }, { 1, 3 } };

    /** The queries with parts that need every node on DataStax 5.0 or later, and the keys they select. */
    private static final Map<String, List<Integer>> DATASTAX_QUERIES = new LinkedHashMap<>();
    static
    {
        DATASTAX_QUERIES.put("SELECT k FROM %s.sai WHERE i = 0 OR i = 1", Arrays.asList(1, 2, 3, 4));
        DATASTAX_QUERIES.put("SELECT k FROM %s.sai ORDER BY vec ANN OF [1, 0] LIMIT 2", Arrays.asList(4, 3));
        DATASTAX_QUERIES.put("SELECT k FROM %s.sai ORDER BY vec ANN OF [1, 0] LIMIT 2 WITH ann_options = {'rerank_k': 10}", Arrays.asList(4, 3));
        DATASTAX_QUERIES.put("SELECT k FROM %s.sai WHERE i = 0 WITH optimizer_options = {'use_term_statistics': 'false'}", Arrays.asList(1, 3));
        DATASTAX_QUERIES.put("SELECT k FROM %s.sai WHERE i = 0 WITH included_indexes = {sai_i_idx}", Arrays.asList(1, 3));
    }

    private static void createSaiSchema(UpgradeableCluster cluster)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.sai (k int PRIMARY KEY, v text, u text, i int, vec vector<float, 2>)"));
        cluster.schemaChange(withKeyspace("CREATE INDEX sai_v_idx ON %s.sai(v) USING 'sai'"));
        cluster.schemaChange(withKeyspace("CREATE INDEX sai_i_idx ON %s.sai(i) USING 'sai'"));
        cluster.schemaChange(withKeyspace("CREATE INDEX sai_vec_idx ON %s.sai(vec) USING 'sai'"));
        String[] values = { "abc", "xabcx", "a%c", "axxc" };
        for (int k = 1; k <= values.length; k++)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.sai (k, v, u, i, vec) VALUES (?, ?, ?, ?, [1, " + (values.length - k) + "])"),
                                           ConsistencyLevel.ALL, k, values[k - 1], values[k - 1], (k - 1) % 2);
    }

    /**
     * Every coordinator reads with the DataStax features that DataStax 5.0 nodes support, with the semantics they
     * share: LIKE, served by an index or filtered, OR, ANN with its options, optimizer options and index hints. A node
     * of this release groups the token ranges of its range reads by endpoint for the DataStax 5.0 node too.
     */
    private static void assertSaiReads(UpgradeableCluster cluster)
    {
        for (int i = 2; i <= 3; i++)
            for (String index : new String[]{ "sai_v_idx", "sai_i_idx", "sai_vec_idx" })
                SAIUtil.awaitIndexQueryableQuietly((IInvokableInstance) cluster.get(i), KEYSPACE, "sai", index);

        for (int coordinator = 1; coordinator <= 3; coordinator++)
        {
            for (int q = 0; q < LIKE_QUERIES.length; q++)
            {
                assertThat(keys(cluster, coordinator, String.format(LIKE_QUERIES[q], KEYSPACE, "v"))).as(LIKE_QUERIES[q] + " on node " + coordinator)
                                                                                                    .containsExactly(LIKE_EXPECTED[q]);
                assertThat(keys(cluster, coordinator, String.format(LIKE_QUERIES[q], KEYSPACE, "u") + " ALLOW FILTERING")).as(LIKE_QUERIES[q] + " on node " + coordinator)
                                                                                                                         .containsExactly(LIKE_EXPECTED[q]);
            }
            for (Map.Entry<String, List<Integer>> query : DATASTAX_QUERIES.entrySet())
                assertThat(keys(cluster, coordinator, String.format(query.getKey(), KEYSPACE))).as(query.getKey() + " on node " + coordinator)
                                                                                              .containsExactlyElementsOf(query.getValue());
        }

        Set<String> requests = EndpointGroupingMessagingVersionTest.recordRangeRequests(cluster, 2);
        try
        {
            assertThat(keys(cluster, 2, withKeyspace("SELECT k FROM %s.sai WHERE i = 0"))).containsExactly(1, 3);
            assertThat(requests).contains("MULTI_RANGE_REQ to 1").noneMatch(request -> request.startsWith("RANGE_REQ"));
        }
        finally
        {
            cluster.filters().reset();
        }
    }

    /** The keys the query selects on the given coordinator at ALL, sorted unless the query orders them. */
    private static List<Integer> keys(UpgradeableCluster cluster, int coordinator, String query)
    {
        List<Integer> keys = new ArrayList<>();
        for (Object[] row : cluster.coordinator(coordinator).execute(query, ConsistencyLevel.ALL))
            keys.add((Integer) row[0]);
        if (!query.contains("ORDER BY"))
            Collections.sort(keys);
        return keys;
    }
}
