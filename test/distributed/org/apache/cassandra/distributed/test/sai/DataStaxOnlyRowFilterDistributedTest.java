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

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.Test;

import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.assertj.core.api.Assertions;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;

/**
 * Tests that queries using parts of {@link RowFilter} that only exist in DataStax's Cassandra (see
 * {@link RowFilter#dataStaxOnlyFeature()}) work without nodes below DS 10.
 */
public class DataStaxOnlyRowFilterDistributedTest extends TestBaseImpl
{
    private static final int NUM_REPLICAS = 2;
    private static final int RF = 2;

    /** Queries using DataStax-only operators, disjunctions and expressions. */
    private static final List<String> DATASTAX_ONLY_QUERIES = Arrays.asList(
        "SELECT k FROM %s.t WHERE s NOT CONTAINS 1 ALLOW FILTERING",
        "SELECT k FROM %s.t WHERE n IN (1, 2)",
        "SELECT k FROM %s.t WHERE am CONTAINS KEY 'apple'",
        "SELECT k FROM %s.t WHERE v : 'apple'",
        "SELECT k FROM %s.t WHERE v = 'apple'",
        "SELECT k FROM %s.t WHERE a = 'APPLE'",
        "SELECT k FROM %s.t WHERE m['a'] > 0",
        "SELECT k FROM %s.t WHERE n = 1 OR n = 2",
        "SELECT k FROM %s.t ORDER BY vec ANN OF [1, 1] LIMIT 1",
        "SELECT k FROM %s.t WHERE GEO_DISTANCE(vec, [1, 1]) < 1000",
        "SELECT k FROM %s.t ORDER BY n ASC LIMIT 3",
        "SELECT k FROM %s.t ORDER BY v BM25 OF 'apple' LIMIT 3");

    /** Queries that Apache Cassandra 4.0 and 4.1 nodes can deserialize, with the number of rows they find. */
    private static final Map<String, Integer> APACHE_QUERIES = new LinkedHashMap<>();
    static
    {
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE n = 1", 1);
        // NOT IN is sent as != expressions
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE n NOT IN (1, 2) ALLOW FILTERING", 1);
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE n > 0 AND n < 2", 1);
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE n != 2 ALLOW FILTERING", 2);
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE s CONTAINS 1 ALLOW FILTERING", 3);
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE m['a'] = 1", 3);
    }

    /**
     * Without nodes below DS 10, the DataStax-only parts of the filter are accepted.
     */
    @Test
    public void testAllDS12() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(NUM_REPLICAS)
                                           .withConfig(config -> config.with(GOSSIP).with(NETWORK))
                                           .start(), RF))
        {
            createSchema(cluster);

            for (String query : DATASTAX_ONLY_QUERIES)
            {
                // BM25 needs a later SAI version than the default one of this cluster, and isn't about messaging
                if (query.contains("BM25"))
                    continue;
                assertAccepted(cluster, query);
            }
            assertRowCounts(cluster, APACHE_QUERIES);
        }
    }

    private static void waitForIndexes(Cluster cluster, int node)
    {
        for (String index : Arrays.asList("n_idx", "v_idx", "a_idx", "m_idx", "am_idx", "vec_idx"))
            SAIUtil.waitForIndexQueryable(cluster, KEYSPACE, index, node);
    }

    /**
     * Creates the schema and inserts some data.
     */
    private static void createSchema(Cluster cluster)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, n int, s set<int>, v text, a text, " +
                                          "m map<text, int>, am map<text, text>, vec vector<float, 2>)"));
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX n_idx ON %s.t(n) USING 'StorageAttachedIndex'"));
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX v_idx ON %s.t(v) USING 'StorageAttachedIndex' " +
                                          "WITH OPTIONS = { 'index_analyzer': 'standard' }"));
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX a_idx ON %s.t(a) USING 'StorageAttachedIndex' " +
                                          "WITH OPTIONS = { 'case_sensitive': 'false' }"));
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX m_idx ON %s.t(entries(m)) USING 'StorageAttachedIndex'"));
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX am_idx ON %s.t(keys(am)) USING 'StorageAttachedIndex' " +
                                          "WITH OPTIONS = { 'index_analyzer': 'standard' }"));
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX vec_idx ON %s.t(vec) USING 'StorageAttachedIndex' " +
                                          "WITH OPTIONS = { 'similarity_function': 'euclidean' }"));
        for (int node = 1; node <= cluster.size(); node++)
            waitForIndexes(cluster, node);

        for (int k = 0; k < 3; k++)
        {
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, n, s, v, a, m, am, vec) " +
                                                        "VALUES (?, ?, {1, 2}, 'apple pie', 'Apple', {'a': 1}, {'Golden Apple': 'Green Pear'}, [1, 1])"),
                                           ConsistencyLevel.ALL, k, k);
        }
    }

    private static void assertAccepted(Cluster cluster, String query)
    {
        for (int i = 1; i <= cluster.size(); i++)
            cluster.coordinator(i).execute(withKeyspace(query), ConsistencyLevel.ALL);
    }

    /**
     * Checks the number of rows each query finds from every coordinator, at ALL, so that every node is a replica of the
     * query.
     */
    private static void assertRowCounts(Cluster cluster, Map<String, Integer> queries)
    {
        for (Map.Entry<String, Integer> query : queries.entrySet())
        {
            for (int i = 1; i <= cluster.size(); i++)
            {
                Object[][] rows = cluster.coordinator(i).execute(withKeyspace(query.getKey()), ConsistencyLevel.ALL);
                Assertions.assertThat(rows.length).as("node" + i + ": " + query.getKey()).isEqualTo(query.getValue());
            }
        }
    }
}
