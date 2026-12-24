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
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.config.CassandraRelevantProperties.MAX_CONCURRENT_RANGE_REQUESTS;
import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_APACHE_DTEST_JAR_DIR;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * SAI range reads while nodes 1 and 2 have moved to this release and node 3 still runs Apache Cassandra 5.0, which
 * doesn't know {@link Verb#MULTI_RANGE_REQ}. The Apache node runs from the single dtest jar in the directory named by
 * {@code cassandra.test.apache_dtest_jar_dir}; without that property the test is skipped.
 */
public class Apache50RangeReadGroupingTest extends DataStax40UpgradeTestBase
{
    private static final int ROWS = 30;

    @Test
    public void testRangeReadWithApacheReplica() throws Throwable
    {
        // each batch of the range reads of node 1 queries a single token range
        try (WithProperties properties = new WithProperties().set(MAX_CONCURRENT_RANGE_REQUESTS, 1);
             UpgradeableCluster cluster = clusterBuilder(3, dtestJarVersion(TEST_APACHE_DTEST_JAR_DIR))
                                          .appendConfig(config -> config.set("storage_compatibility_mode", "NONE"))
                                          .start())
        {
            cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX v_idx ON %s.t(v) USING 'StorageAttachedIndex'"));
            for (int k = 0; k < ROWS; k++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, ?)"), ALL, k, k % 3);
            restart(cluster, 1, CURRENT_VERSION, "NONE");
            restart(cluster, 2, CURRENT_VERSION, "NONE");
            awaitIndexQueryable(cluster);

            // a read of every range at ALL, so that node 1 has a connection to every node and knows its version
            cluster.coordinator(1).execute(withKeyspace("SELECT * FROM %s.t"), ALL);

            Set<String> requests = ConcurrentHashMap.newKeySet();
            cluster.filters()
                   .verbs(Verb.RANGE_REQ.id, Verb.MULTI_RANGE_REQ.id)
                   .from(1)
                   .messagesMatching((from, to, message) -> {
                       requests.add((message.verb() == Verb.RANGE_REQ.id ? "RANGE_REQ" : "MULTI_RANGE_REQ") + " to " + to);
                       return false;
                   })
                   .drop();

            List<Integer> keys = new ArrayList<>();
            for (Object[] row : cluster.coordinator(1).execute(withKeyspace("SELECT k FROM %s.t WHERE v = 0"), ALL))
                keys.add((Integer) row[0]);
            List<Integer> expected = new ArrayList<>();
            for (int k = 0; k < ROWS; k += 3)
                expected.add(k);
            assertThat(keys).containsExactlyInAnyOrderElementsOf(expected);
            assertThat(requests).contains("RANGE_REQ to 3", "MULTI_RANGE_REQ to 2").doesNotContain("MULTI_RANGE_REQ to 3");
        }
    }

    /** Waits until node 1, the coordinator, sees the index queryable on every node. */
    private static void awaitIndexQueryable(UpgradeableCluster cluster)
    {
        List<InetSocketAddress> nodes = new ArrayList<>();
        cluster.forEach(node -> nodes.add(node.broadcastAddress()));
        await().atMost(1, TimeUnit.MINUTES).until(() -> ((IInvokableInstance) cluster.get(1)).callOnInstance(() -> {
            for (InetSocketAddress node : nodes)
            {
                InetAddressAndPort endpoint = InetAddressAndPort.getByAddressOverrideDefaults(node.getAddress(), node.getPort());
                if (IndexStatusManager.instance.getIndexStatus(endpoint, KEYSPACE, "v_idx") != Index.Status.BUILD_SUCCEEDED)
                    return false;
            }
            return true;
        }));
    }
}
