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

package org.apache.cassandra.distributed.test.sai;

import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;

import org.assertj.core.api.Assertions;
import org.junit.Test;

import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.impl.Instance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.IndexMetadata;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

/**
 * Distributed tests for {@link org.apache.cassandra.db.filter.IndexHints}.
 */
public class IndexHintsDistributedTest extends TestBaseImpl
{
    private static final int NUM_REPLICAS = 2;

    /**
     * Index hints are accepted with every node on the current version, and reach the other node: with RF 1, each read
     * reads half of the rows from it, and node 2 decodes the hints of the reads of node 1. {@code QueryOptionsPeerGateTest}
     * checks their refusal for nodes on earlier versions.
     */
    @Test
    public void testIndexHintsWithCurrentVersion() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(NUM_REPLICAS)
                                           .withConfig(config -> config.with(GOSSIP).with(NETWORK))
                                           .start(), 1))
        {
            testSelectWithIndexHints(cluster);
        }
    }

    private static void testSelectWithIndexHints(Cluster cluster) throws Throwable
    {
        // create a schema with various indexes in the same column, so we can provide hints to select between them
        cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v text)"));
        cluster.schemaChange(withKeyspace("CREATE INDEX legacy_idx ON %s.t(v) USING 'legacy_local_table'"));
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX non_analyzed_sai_idx ON %s.t(v) USING 'StorageAttachedIndex'"));
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX analyzed_sai_idx ON %s.t(v) USING 'StorageAttachedIndex' WITH OPTIONS = { 'index_analyzer': 'standard' }"));
        // Wait for index to be queryable on all nodes since test queries from all coordinators
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);

        // insert some data
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (0, 'apple banana')"), ConsistencyLevel.ALL);
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (1, 'apple')"), ConsistencyLevel.ALL);
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (2, 'orange')"), ConsistencyLevel.ALL);

        // prepare a template query that will behave differently depending on index hints
        String select = withKeyspace("SELECT * FROM %s.t WHERE v = 'apple'");
        Object[][] eqRows = new Object[][]{ row(1, "apple") }; // without analyzer
        Object[][] matchRows = new Object[][]{ row(1, "apple"), row(0, "apple banana") }; // with analyzer

        Set<String> received = recordReceivedHints(cluster);
        beforeAndAfterFlush(cluster, KEYSPACE, () -> {
            // test included indexes
            assertSelect(cluster, received, select + " WITH included_indexes = {legacy_idx}",
                         "included [legacy_idx] excluded []", eqRows);
            assertSelect(cluster, received, select + " WITH included_indexes = {non_analyzed_sai_idx}",
                         "included [non_analyzed_sai_idx] excluded []", eqRows);
            assertSelect(cluster, received, select + " WITH included_indexes = {analyzed_sai_idx}",
                         "included [analyzed_sai_idx] excluded []", matchRows);

            // test excluded indexes
            assertSelect(cluster, received, select + " WITH excluded_indexes = {legacy_idx, non_analyzed_sai_idx}",
                         "included [] excluded [legacy_idx, non_analyzed_sai_idx]", matchRows);
            assertSelect(cluster, received, select + " ALLOW FILTERING WITH excluded_indexes = {*}",
                         "included [] excluded [analyzed_sai_idx, legacy_idx, non_analyzed_sai_idx]", eqRows);
        });
    }

    /**
     * Records the index hints that node 2 decodes from the range reads of node 1, as "included [...] excluded [...]".
     */
    private static Set<String> recordReceivedHints(Cluster cluster)
    {
        Set<String> received = ConcurrentHashMap.newKeySet();
        cluster.filters()
               .verbs(Verb.RANGE_REQ.id, Verb.MULTI_RANGE_REQ.id)
               .from(1)
               .to(2)
               .messagesMatching((from, to, message) -> {
                   received.add(cluster.get(to).callOnInstance(() -> {
                       IndexHints hints = ((ReadCommand) Instance.deserializeMessage(message).payload).rowFilter().indexHints;
                       return "included " + names(hints.included) + " excluded " + names(hints.excluded);
                   }));
                   return false;
               })
               .drop();
        return received;
    }

    private static Set<String> names(Set<IndexMetadata> indexes)
    {
        Set<String> names = new TreeSet<>();
        for (IndexMetadata index : indexes)
            names.add(index.name);
        return names;
    }

    private static void assertSelect(Cluster cluster, Set<String> received, String select, String expectedHints,
                                     Object[]... expectedRows)
    {
        received.clear();
        for (int i = 1; i <= cluster.size(); i++)
            assertRows(cluster.coordinator(i).execute(select, ConsistencyLevel.ONE), expectedRows);
        Assertions.assertThat(received).as(select).containsExactly(expectedHints);
    }
}
