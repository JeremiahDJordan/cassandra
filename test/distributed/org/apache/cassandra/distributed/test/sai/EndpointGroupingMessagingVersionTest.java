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

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.assertj.core.api.Assertions;

import static org.apache.cassandra.config.CassandraRelevantProperties.MAX_CONCURRENT_RANGE_REQUESTS;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;

/**
 * Tests that SAI range reads group their ranges by endpoint ({@link Verb#MULTI_RANGE_REQ}) only for the replicas on
 * DS 10 or later, as nodes on an earlier messaging version, such as Apache Cassandra 5.0 nodes, don't know that verb.
 * Unless said otherwise, each batch of the range reads of node 1 queries a single token range, and with one token per
 * node and RF 2 on 3 nodes, some ranges have nodes 1 and 2 as replicas, and the others have node 3.
 */
public class EndpointGroupingMessagingVersionTest extends TestBaseImpl
{
    private static final int ROWS = 30;
    private static final String QUERY = "SELECT k FROM %s.t WHERE v = 0";
    private static final String[] INDEXED_COLUMNS = { "v", "s", "u" };

    @Test
    public void testReplicaBelowDS10() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(MAX_CONCURRENT_RANGE_REQUESTS, 1);
             Cluster cluster = Cluster.build(3)
                                      .withTokenCount(1)
                                      .withInstanceInitializer(SAIUtil.pinMessagingVersion(MessagingService.VERSION_50, 3))
                                      .withConfig(config -> config.with(GOSSIP).with(NETWORK))
                                      .start())
        {
            createSchema(cluster);
            Set<String> requests = recordRangeRequests(cluster);

            assertQuery(cluster);

            Assertions.assertThat(requests).contains("RANGE_REQ to 3", "MULTI_RANGE_REQ to 1", "MULTI_RANGE_REQ to 2")
                      .doesNotContain("MULTI_RANGE_REQ to 3");
        }
    }

    @Test
    public void testReplicaOfUnknownVersion() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(MAX_CONCURRENT_RANGE_REQUESTS, 1);
             Cluster cluster = init(Cluster.build(3)
                                           .withTokenCount(1)
                                           .withConfig(config -> config.with(GOSSIP).with(NETWORK))
                                           .start(), 2))
        {
            createSchema(cluster);
            InetSocketAddress node2 = cluster.get(2).broadcastAddress();
            cluster.get(1).runOnInstance(() -> MessagingService.instance().versions.reset(InetAddressAndPort.getByAddress(node2)));
            Set<String> requests = recordRangeRequests(cluster);

            assertQuery(cluster);

            Assertions.assertThat(requests).contains("RANGE_REQ to 2", "MULTI_RANGE_REQ to 1", "MULTI_RANGE_REQ to 3")
                      .doesNotContain("MULTI_RANGE_REQ to 2");
        }
    }

    /**
     * A batch of several ranges, one of which has node 3 as a replica, isn't grouped, and limits and paging still work.
     */
    @Test
    public void testBatchOfSeveralRangesWithReplicaBelowDS10() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(MAX_CONCURRENT_RANGE_REQUESTS, 100);
             Cluster cluster = Cluster.build(3)
                                      .withTokenCount(1)
                                      .withInstanceInitializer(SAIUtil.pinMessagingVersion(MessagingService.VERSION_50, 3))
                                      .withConfig(config -> config.with(GOSSIP).with(NETWORK))
                                      .start())
        {
            createSchema(cluster);
            Set<String> requests = recordRangeRequests(cluster);

            assertQuery(cluster);
            Assertions.assertThat(cluster.coordinator(1).execute(withKeyspace(QUERY + " LIMIT 4"), ConsistencyLevel.ALL).length)
                      .isEqualTo(4);
            List<Integer> keys = new ArrayList<>();
            cluster.coordinator(1).executeWithPaging(withKeyspace(QUERY), ConsistencyLevel.ALL, 3)
                   .forEachRemaining(row -> keys.add((Integer) row[0]));
            Assertions.assertThat(keys).containsExactlyInAnyOrderElementsOf(expectedKeys());

            Assertions.assertThat(requests).contains("RANGE_REQ to 2", "RANGE_REQ to 3")
                      .noneMatch(request -> request.startsWith("MULTI_RANGE_REQ"));
        }
    }

    @Test
    public void testCoordinatorBelowDS10() throws Throwable
    {
        try (WithProperties properties = new WithProperties().set(MAX_CONCURRENT_RANGE_REQUESTS, 1);
             Cluster cluster = Cluster.build(3)
                                      .withTokenCount(1)
                                      .withInstanceInitializer(SAIUtil.pinMessagingVersion(MessagingService.VERSION_50, 1))
                                      .withConfig(config -> config.with(GOSSIP).with(NETWORK))
                                      .start())
        {
            createSchema(cluster);
            Set<String> requests = recordRangeRequests(cluster);

            assertQuery(cluster);

            Assertions.assertThat(requests).contains("RANGE_REQ to 2", "RANGE_REQ to 3")
                      .noneMatch(request -> request.startsWith("MULTI_RANGE_REQ"));
        }
    }

    /**
     * Creates the schema locally on each node, with a fixed table id, because schema isn't propagated between nodes on
     * different messaging versions, and inserts some data.
     */
    private static void createSchema(Cluster cluster)
    {
        String tableId = UUID.nameUUIDFromBytes(KEYSPACE.getBytes(StandardCharsets.UTF_8)).toString();
        for (int node = 1; node <= cluster.size(); node++)
        {
            IInvokableInstance instance = cluster.get(node);
            instance.schemaChangeInternal(withKeyspace("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            instance.schemaChangeInternal(withKeyspace("CREATE TABLE IF NOT EXISTS %s.t (k int PRIMARY KEY, v int, s text, u text, w text, w2 text) WITH ID = " + tableId));
            for (String column : INDEXED_COLUMNS)
                instance.schemaChangeInternal(withKeyspace("CREATE CUSTOM INDEX IF NOT EXISTS " + column + "_idx ON %s.t(" + column + ") USING 'StorageAttachedIndex'"));
        }
        // the local schema changes don't reach schema agreement, so wait for each index on each node without it
        for (int node = 1; node <= cluster.size(); node++)
            for (String column : INDEXED_COLUMNS)
                SAIUtil.waitForIndexQueryable(cluster, KEYSPACE, column + "_idx", node);

        for (int k = 0; k < ROWS; k++)
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, ?)"), ConsistencyLevel.ALL, k, k % 3);

        // a read of every range at ALL, so that node 1 has a connection to every node and knows its version
        cluster.coordinator(1).execute(withKeyspace("SELECT * FROM %s.t"), ConsistencyLevel.ALL);
    }

    /**
     * Records the range read requests of node 1, as "verb to node".
     */
    private static Set<String> recordRangeRequests(Cluster cluster)
    {
        Set<String> requests = ConcurrentHashMap.newKeySet();
        cluster.filters()
               .verbs(Verb.RANGE_REQ.id, Verb.MULTI_RANGE_REQ.id)
               .from(1)
               .messagesMatching((from, to, message) -> {
                   requests.add((message.verb() == Verb.RANGE_REQ.id ? "RANGE_REQ" : "MULTI_RANGE_REQ") + " to " + to);
                   return false;
               })
               .drop();
        return requests;
    }

    private static void assertQuery(Cluster cluster)
    {
        List<Integer> keys = new ArrayList<>();
        for (Object[] row : cluster.coordinator(1).execute(withKeyspace(QUERY), ConsistencyLevel.ALL))
            keys.add((Integer) row[0]);
        Assertions.assertThat(keys).containsExactlyInAnyOrderElementsOf(expectedKeys());
    }

    private static List<Integer> expectedKeys()
    {
        List<Integer> expected = new ArrayList<>();
        for (int k = 0; k < ROWS; k += 3)
            expected.add(k);
        return expected;
    }
}
