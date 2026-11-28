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
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.assertj.core.api.Assertions;
import org.junit.Test;

import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;

/**
 * Tests queries using parts of {@link RowFilter} that only exist in DataStax's Cassandra (see
 * {@link RowFilter#unsupportedFeature(int)}), which are rejected while the query can contact nodes on a messaging
 * version below DS 10, such as Apache Cassandra 5.0 nodes, which would fail to deserialize them or drop them.
 * {@code RowFilterPeerGateTest} checks that refusal, and {@code Apache50MixedVersionTest} and
 * {@code Apache50ReadRefusalTest} check it with real Apache Cassandra 5.0 nodes.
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
        // the SAI filtering of Apache Cassandra 5.0 nodes ignores != with a restriction that it serves
        new String[]{ "SELECT k FROM %s.t WHERE n > 0 AND n != 2 ALLOW FILTERING", RowFilter.SAI_EXCLUSION },
        new String[]{ "SELECT k FROM %s.t WHERE n > 0 AND n NOT IN (1, 2) ALLOW FILTERING", RowFilter.SAI_EXCLUSION },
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
        // NOT IN is sent as != expressions, which Apache Cassandra 5.0 nodes filter without SAI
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
     * With every node on the current version, the DataStax-only parts of the filter are accepted.
     */
    @Test
    public void testAllCurrentVersion() throws Throwable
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

    private static void createSchema(Cluster cluster)
    {
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, n int, s set<int>, fs frozen<set<int>>, v text, a text, " +
                                          "u text, m map<text, int>, vec vector<float, 2>)"));
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX n_idx ON %s.t(n) USING 'StorageAttachedIndex'"));
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX v_idx ON %s.t(v) USING 'StorageAttachedIndex' " +
                                          "WITH OPTIONS = { 'index_analyzer': 'standard' }"));
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX a_idx ON %s.t(a) USING 'StorageAttachedIndex' " +
                                          "WITH OPTIONS = { 'case_sensitive': 'false' }"));
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX u_idx ON %s.t(u) USING 'StorageAttachedIndex' " +
                                          "WITH OPTIONS = { 'case_sensitive': 'false', 'equals_behaviour_when_analyzed': 'unsupported' }"));
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX m_idx ON %s.t(entries(m)) USING 'StorageAttachedIndex'"));
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX vec_idx ON %s.t(vec) USING 'StorageAttachedIndex' " +
                                          "WITH OPTIONS = { 'similarity_function': 'euclidean' }"));
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);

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
     * Checks the number of rows each query finds from every coordinator, at ALL, so that the node below DS 10 is a
     * replica of the query.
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
