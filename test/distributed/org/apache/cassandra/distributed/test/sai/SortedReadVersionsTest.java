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

import java.util.Set;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

/**
 * ORDER BY a column while a node has an older messaging version, after it has the new one, and once it is back.
 */
public class SortedReadVersionsTest extends SortedReadTester
{
    private static final int NODES = 3;
    private static final int ROWS = 30;
    private static final String REFUSAL = "Sorted paging requires all participating nodes to support DS 23";

    /** The coordinators that have sent a sorted read. */
    private final Set<Integer> senders = new ConcurrentSkipListSet<>();

    @Test
    public void testDS20() throws Exception
    {
        testUpgradeAndBack(MessagingService.VERSION_DS_20, "messaging");
    }

    @Test
    public void testDS22() throws Exception
    {
        testUpgradeAndBack(MessagingService.VERSION_DS_22, "messaging");
    }

    /**
     * The nodes on the new version don't look at the others, which can read the messages as they have the same build.
     */
    @Test
    public void testPinnedWithoutPeerVersionCheck() throws Exception
    {
        testUpgradeAndBack(MessagingService.VERSION_DS_22, "none");
    }

    private void testUpgradeAndBack(int version, String peerVersionCheck) throws Exception
    {
        try (Cluster cluster = init(Cluster.build(NODES)
                                           .withInstanceInitializer((classLoader, threadGroup, node, generation) -> {
                                               if (generation != 1)
                                                   SAIUtil.pinMessagingVersion(version, NODES).accept(classLoader, node);
                                           })
                                           .withConfig(config -> config.with(Feature.GOSSIP, Feature.NETWORK)
                                                                       .set("dynamic_snitch", false)
                                                                       .set("new_feature_peer_version_check", peerVersionCheck))
                                           .start()))
        {
            createTable(cluster, "NONE");
            for (int i = 0; i < ROWS; i++)
                cluster.coordinator(1).execute("INSERT INTO " + table + " (k, c, v) VALUES (?, 0, ?)", org.apache.cassandra.distributed.api.ConsistencyLevel.ALL, i, ROWS - i);
            cluster.filters().outbound().verbs(Verb.SORTED_READ_REQ.id).messagesMatching((from, to, message) -> {
                senders.add(from);
                return false;
            }).drop();
            boolean checksPeers = peerVersionCheck.equals("messaging");

            assertOld(cluster, checksPeers ? new int[]{ 1, 2, 3 } : new int[]{ 3 });
            assertNew(cluster, checksPeers ? new int[]{} : new int[]{ 1, 2 });

            restart(cluster);
            assertNew(cluster, 1, 2, 3);
            byte[] state = (byte[]) fetchPage(cluster, 1, query(), ConsistencyLevel.QUORUM, 10, null)[1];

            restart(cluster);
            assertOld(cluster, checksPeers ? new int[]{ 1, 2, 3 } : new int[]{ 3 });
            assertNew(cluster, checksPeers ? new int[]{} : new int[]{ 1, 2 });
            for (int node : checksPeers ? new int[]{ 1, 2, 3 } : new int[]{ 3 })
                assertThatThrownBy(() -> fetchPage(cluster, node, query(), ConsistencyLevel.QUORUM, 10, state)).hasMessageContaining(REFUSAL);
        }
    }

    private void restart(Cluster cluster) throws Exception
    {
        DataStaxOnlyRowFilterDistributedTest.restartAndAwaitVersions(cluster, NODES);
        for (String column : new String[]{ "_v", "_x" })
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, table.substring(KEYSPACE.length() + 1) + column);
    }

    private String query()
    {
        return "SELECT k FROM " + table + " ORDER BY v";
    }

    /**
     * These have one page of up to 1,000 rows from one replica.
     */
    private void assertOld(Cluster cluster, int... coordinators)
    {
        senders.clear();
        for (int coordinator : coordinators)
        {
            await().atMost(1, TimeUnit.MINUTES).untilAsserted(() -> assertThatThrownBy(() -> fetchPage(cluster, coordinator, query(), ConsistencyLevel.QUORUM, 10, null)).hasMessageContaining(REFUSAL));
            senders.clear();
            Object[] page = fetchPage(cluster, coordinator, query() + " LIMIT 100", ConsistencyLevel.QUORUM, 10, null);
            assertRows((Integer[][]) page[0], 0, ROWS);
            assertThat(page[1]).isNull();
            assertThat(senders).isEmpty();
        }
    }

    /**
     * Each page comes from another one of the coordinators.
     */
    private void assertNew(Cluster cluster, int... coordinators)
    {
        for (int first = 0; first < coordinators.length; first++)
        {
            senders.clear();
            byte[] state = null;
            for (int start = 0; start < ROWS; start += 10)
            {
                int coordinator = coordinators[(first + start / 10) % coordinators.length];
                Object[] page = fetchPage(cluster, coordinator, query(), ConsistencyLevel.QUORUM, 10, state);
                assertRows((Integer[][]) page[0], start, 10);
                state = (byte[]) page[1];
                assertThat(senders).contains(coordinator);
            }
        }
    }

    private static void assertRows(Integer[][] rows, int start, int count)
    {
        assertThat(rows.length).isEqualTo(count);
        for (int i = 0; i < count; i++)
            assertThat(rows[i]).containsExactly(ROWS - 1 - start - i);
    }
}
