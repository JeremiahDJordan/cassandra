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

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

import org.junit.Test;

import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.assertj.core.api.Assertions;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;

/**
 * Tests queries using parts of {@link RowFilter} that only exist in DataStax's Cassandra (see
 * {@link RowFilter#dataStaxOnlyFeature()}), which are rejected while the query can contact nodes on a messaging version
 * below DS 10, such as Apache Cassandra 5.0 nodes: without such nodes they are accepted, and the queries Apache
 * Cassandra supports still work. {@code Apache50MixedVersionTest} checks the refusal with a real Apache Cassandra 5.0
 * node, and {@code RowFilterPeerGateTest} the nodes the check counts.
 */
public class DataStaxOnlyRowFilterDistributedTest extends TestBaseImpl
{
    private static final int NUM_REPLICAS = 2;
    private static final int RF = 2;

    /** Queries using DataStax-only operators, disjunctions and expressions, with the feature named by the error. */
    private static final List<String[]> DATASTAX_ONLY_QUERIES = Arrays.asList(
        new String[]{ "SELECT k FROM %s.t WHERE s NOT CONTAINS 1 ALLOW FILTERING", "The NOT CONTAINS operator" },
        new String[]{ "SELECT k FROM %s.t WHERE v : 'apple'", "The : operator (and = on an analyzed index)" },
        new String[]{ "SELECT k FROM %s.t WHERE v = 'apple'", "The : operator (and = on an analyzed index)" },
        // the index of u has equals_behaviour_when_analyzed: unsupported, so it can't serve = in place of :
        new String[]{ "SELECT k FROM %s.t WHERE u : 'APPLE'", "The : operator (and = on an analyzed index)" },
        new String[]{ "SELECT k FROM %s.t WHERE v IN ('apple')", "The : operator (and = on an analyzed index)" },
        // an IN on an analyzed index is the disjunction of the : of its values
        new String[]{ "SELECT k FROM %s.t WHERE v IN ('apple', 'pear')", "The OR operator" },
        new String[]{ "SELECT k FROM %s.t WHERE a IN ('APPLE', 'pear')", "The OR operator" },
        new String[]{ "SELECT k FROM %s.t WHERE m['a'] > 0", "The > operator on a map entry" },
        new String[]{ "SELECT k FROM %s.t WHERE n = 1 OR n = 2", "The OR operator" },
        new String[]{ "SELECT k FROM %s.t WHERE GEO_DISTANCE(vec, [1, 1]) < 1000", "GEO_DISTANCE" },
        new String[]{ "SELECT k FROM %s.t ORDER BY n ASC LIMIT 3", "ORDER BY on a non-clustering column" },
        new String[]{ "SELECT k FROM %s.t ORDER BY v BM25 OF 'apple' LIMIT 3", "ORDER BY BM25" },
        // the SAI filtering of Apache Cassandra 5.0 nodes ignores !=, which NOT IN is sent as
        new String[]{ "SELECT k FROM %s.t WHERE n >= 0 AND n != 1 ALLOW FILTERING", RowFilter.SAI_EXCLUSION },
        new String[]{ "SELECT k FROM %s.t WHERE a = 'APPLE' AND n NOT IN (1, 2) ALLOW FILTERING", RowFilter.SAI_EXCLUSION },
        // the SAI filtering of Apache Cassandra 5.0 nodes compares the whole frozen collection with the element
        new String[]{ "SELECT k FROM %s.t WHERE n = 1 AND fs CONTAINS 1 ALLOW FILTERING", RowFilter.FROZEN_COLLECTION_ELEMENT_RESTRICTION });

    /** A query whose IN the SAI of Apache Cassandra 5.0 nodes refuses at a consistency level that needs reconciliation. */
    private static final String NON_STRICT_IN_QUERY = "SELECT k FROM %s.t WHERE n = 1 AND u IN ('Apple', 'pear') ALLOW FILTERING";

    /** Queries that Apache Cassandra 5.0 nodes can deserialize, with the number of rows they find. */
    private static final Map<String, Integer> APACHE_QUERIES = new LinkedHashMap<>();
    static
    {
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE n = 1", 1);
        // NOT IN is sent as != expressions
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE n NOT IN (1, 2) ALLOW FILTERING", 1);
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE n > 0 AND n < 2", 1);
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE n != 2 ALLOW FILTERING", 2);
        // a read of a single row doesn't use the index
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE k = 1 AND n >= 0 AND n != 1 ALLOW FILTERING", 0);
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE s CONTAINS 1 ALLOW FILTERING", 3);
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE fs CONTAINS 1 ALLOW FILTERING", 3);
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE n = 1 AND fs = {1, 2} ALLOW FILTERING", 1);
        // sent as the analyzed equality it is on a non-tokenizing index
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE a = 'APPLE'", 3);
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE a : 'APPLE'", 3);
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE a = 'pear'", 0);
        // the index of u can't serve IN, which is filtered on the raw values
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE u IN ('Apple', 'pear') ALLOW FILTERING", 3);
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE m['a'] = 1", 3);
        APACHE_QUERIES.put("SELECT k FROM %s.t ORDER BY vec ANN OF [1, 1] LIMIT 1", 1);
        // top-k reads are read at ONE, which needs no reconciliation
        APACHE_QUERIES.put("SELECT k FROM %s.t WHERE m['a'] = 1 AND n IN (0, 1) ORDER BY vec ANN OF [1, 1] LIMIT 1", 1);
    }

    /**
     * Without nodes below DS 10, the DataStax-only parts of the filter are accepted.
     */
    @Test
    public void testAllDS20() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(NUM_REPLICAS)
                                           .withConfig(config -> config.with(GOSSIP).with(NETWORK))
                                           .start(), RF))
        {
            createSchema(cluster);

            for (String[] query : DATASTAX_ONLY_QUERIES)
            {
                // BM25 needs a later SAI version than the default one of this cluster, and isn't about messaging
                if (query[1].contains("BM25"))
                    continue;
                assertAccepted(cluster, query[0]);
            }
            assertRowCounts(cluster, APACHE_QUERIES);
            assertRowCounts(cluster, Collections.singletonMap(NON_STRICT_IN_QUERY, 1));
        }
    }

    /**
     * Creates the schema locally on each node, with fixed ids, and inserts some data.
     */
    private static void createSchema(Cluster cluster)
    {
        String tableId = UUID.nameUUIDFromBytes(KEYSPACE.getBytes(StandardCharsets.UTF_8)).toString();
        for (int node = 1; node <= cluster.size(); node++)
        {
            cluster.get(node).schemaChangeInternal(withKeyspace("CREATE TABLE IF NOT EXISTS %s.t " +
                                                                "(k int PRIMARY KEY, n int, s set<int>, fs frozen<set<int>>, v text, a text, " +
                                                                "u text, m map<text, int>, vec vector<float, 2>) " +
                                                                "WITH ID = " + tableId));
            cluster.get(node).schemaChangeInternal(withKeyspace("CREATE CUSTOM INDEX IF NOT EXISTS n_idx ON %s.t(n) USING 'StorageAttachedIndex'"));
            cluster.get(node).schemaChangeInternal(withKeyspace("CREATE CUSTOM INDEX IF NOT EXISTS v_idx ON %s.t(v) USING 'StorageAttachedIndex' " +
                                                                "WITH OPTIONS = { 'index_analyzer': 'standard' }"));
            cluster.get(node).schemaChangeInternal(withKeyspace("CREATE CUSTOM INDEX IF NOT EXISTS a_idx ON %s.t(a) USING 'StorageAttachedIndex' " +
                                                                "WITH OPTIONS = { 'case_sensitive': 'false' }"));
            cluster.get(node).schemaChangeInternal(withKeyspace("CREATE CUSTOM INDEX IF NOT EXISTS u_idx ON %s.t(u) USING 'StorageAttachedIndex' " +
                                                                "WITH OPTIONS = { 'case_sensitive': 'false', 'equals_behaviour_when_analyzed': 'unsupported' }"));
            cluster.get(node).schemaChangeInternal(withKeyspace("CREATE CUSTOM INDEX IF NOT EXISTS m_idx ON %s.t(entries(m)) USING 'StorageAttachedIndex'"));
            cluster.get(node).schemaChangeInternal(withKeyspace("CREATE CUSTOM INDEX IF NOT EXISTS vec_idx ON %s.t(vec) USING 'StorageAttachedIndex' " +
                                                                "WITH OPTIONS = { 'similarity_function': 'euclidean' }"));
        }
        // the local schema changes don't reach schema agreement, so wait for each index on each node without it
        for (int node = 1; node <= cluster.size(); node++)
            for (String index : Arrays.asList("n_idx", "v_idx", "a_idx", "u_idx", "m_idx", "vec_idx"))
                SAIUtil.waitForIndexQueryable(cluster, KEYSPACE, index, node);

        for (int k = 0; k < 3; k++)
        {
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, n, s, fs, v, a, u, m, vec) " +
                                                        "VALUES (?, ?, {1, 2}, {1, 2}, 'apple pie', 'Apple', 'Apple', {'a': 1}, [1, 1])"),
                                           ConsistencyLevel.ALL, k, k);
        }
    }

    private static void assertAccepted(Cluster cluster, String query)
    {
        for (int i = 1; i <= cluster.size(); i++)
            cluster.coordinator(i).execute(withKeyspace(query), ConsistencyLevel.ALL);
    }

    /**
     * Checks the number of rows each query finds from every coordinator, at ALL.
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
