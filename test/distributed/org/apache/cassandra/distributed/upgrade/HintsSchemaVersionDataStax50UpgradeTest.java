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

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.net.Verb.MUTATION_REQ;
import static org.apache.cassandra.net.Verb.SCHEMA_PULL_REQ;
import static org.apache.cassandra.net.Verb.SCHEMA_PUSH_REQ;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Before the metadata service is initialized, a node of this release delivers hints to a DataStax 5.0 node only while
 * that node gossips the schema version of this node: a hint written while the versions match is delivered, one written
 * once the DataStax 5.0 node has another schema version waits.
 */
public class HintsSchemaVersionDataStax50UpgradeTest extends DataStaxUpgradeTestBase
{
    @Test
    public void testHintsWaitForSchemaVersion() throws Throwable
    {
        try (UpgradeableCluster cluster = builder(2, dataStax50Version(), config -> config.set("write_request_timeout", "1000ms")).start())
        {
            ClusterUtils.recordOwnMessagingVersions(cluster);
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));
            restart(cluster, 1, CURRENT_VERSION, "HCD_2");
            IInvokableInstance node1 = (IInvokableInstance) cluster.get(1);
            IUpgradeableInstance node2 = cluster.get(2);
            assertEquals(ClusterMetadataService.State.GOSSIP.name(), node1.callOnInstance(() -> ClusterMetadataService.state().name()));

            awaitSameSchemaVersion(node1, true);
            writeHint(cluster, 1);
            await().atMost(1, TimeUnit.MINUTES).until(() -> rows(node2, 1) == 1);

            // a table only the DataStax 5.0 node has gives it another schema version
            cluster.filters().verbs(SCHEMA_PUSH_REQ.id, SCHEMA_PULL_REQ.id).drop();
            cluster.coordinator(2).execute(withKeyspace("CREATE TABLE %s.other (pk int PRIMARY KEY)"), ONE);
            awaitSameSchemaVersion(node1, false);

            long mark = node1.logs().mark();
            writeHint(cluster, 2);
            node1.logs().watchFor(mark, Duration.ofMinutes(1), "Not delivering hints to endpoint");
            assertEquals(0, rows(node2, 2));
            // the held file stays queued for the next dispatch
            await().atMost(1, TimeUnit.MINUTES)
                   .until(() -> node1.callOnInstance(() -> HintsService.instance.getPendingHintsInfo().stream().mapToInt(info -> info.totalFiles).sum()) > 0);
        }
    }

    private static void writeHint(UpgradeableCluster cluster, int pk) throws InterruptedException
    {
        CountDownLatch dropped = new CountDownLatch(1);
        IMessageFilters.Filter noWrites = cluster.filters().verbs(MUTATION_REQ.id).from(1).to(2).messagesMatching((from, to, message) -> {
            dropped.countDown();
            return true;
        }).drop();
        cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, ?)"), ONE, pk, pk);
        assertTrue(dropped.await(1, TimeUnit.MINUTES));
        noWrites.off();
    }

    private static int rows(IUpgradeableInstance node, int pk)
    {
        return node.executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE pk = ?"), pk).length;
    }

    private static void awaitSameSchemaVersion(IInvokableInstance node1, boolean same)
    {
        await().atMost(1, TimeUnit.MINUTES).until(() -> node1.callOnInstance(() -> {
            InetAddressAndPort peer = Gossiper.instance.getLiveMembers().stream()
                                                       .filter(endpoint -> !endpoint.equals(FBUtilities.getBroadcastAddressAndPort()))
                                                       .findFirst()
                                                       .orElseThrow();
            return Schema.instance.getVersion().equals(Gossiper.instance.getGossipedSchemaVersion(peer));
        }) == same);
    }
}
