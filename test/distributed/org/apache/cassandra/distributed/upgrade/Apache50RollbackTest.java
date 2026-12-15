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

import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.hints.HintsService;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/** A drained CASSANDRA_5 node can restart on Apache with its data, indexes and pending hints in place. */
public class Apache50RollbackTest extends DataStaxUpgradeTestBase
{
    @Test
    public void testDrainAndRollBack() throws Throwable
    {
        Version apache = ApacheMixedClusterTestBase.apacheVersion();
        try (UpgradeableCluster cluster = builder(2, apache, config -> config.set("uuid_sstable_identifiers_enabled", true)).start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("CREATE INDEX v_idx ON %s.tbl (v) USING 'sai'"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (1, 10)"), ALL);
            cluster.forEach(node -> node.flush(KEYSPACE));

            IUpgradeableInstance node = cluster.get(2);
            UUID host = (UUID) node.executeInternal("SELECT host_id FROM system.local")[0][0];
            restart(cluster, 2, CURRENT_VERSION, "CASSANDRA_5");
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD extra text"), false, node);
            node.coordinator().execute(withKeyspace("INSERT INTO %s.tbl (k, v, extra) VALUES (2, 20, 'flushed')"), ALL);
            node.nodetoolResult("upgradesstables", "-a", KEYSPACE).asserts().success();
            node.flush(KEYSPACE);
            node.coordinator().execute(withKeyspace("INSERT INTO %s.tbl (k, v, extra) VALUES (3, 30, 'drained')"), ALL);

            IUpgradeableInstance peer = cluster.get(1);
            UUID peerId = (UUID) peer.executeInternal("SELECT host_id FROM system.local")[0][0];
            peer.shutdown().get();
            ClusterUtils.awaitRingStatus(node, peer, "Down");
            node.coordinator().execute(withKeyspace("INSERT INTO %s.tbl (k, v, extra) VALUES (4, 40, 'hinted')"), ONE);
            await().atMost(1, TimeUnit.MINUTES)
                   .until(() -> ((IInvokableInstance) node).callOnInstance(() -> HintsService.instance.getTotalHintsSize(peerId)) > 0);
            node.nodetoolResult("drain").asserts().success();
            long mark = node.logs().mark();
            node.shutdown().get();
            peer.startup();
            String hinted = withKeyspace("SELECT extra FROM %s.tbl WHERE k = 4");
            assertRows(peer.executeInternal(hinted));
            restart(cluster, 2, apache, "NONE");
            ClusterUtils.awaitGossipSchemaMatch(cluster);
            assertThat(node.executeInternal("SELECT host_id FROM system.local")[0][0]).isEqualTo(host);
            assertThat(node.logs().grep(mark, "initial index builds").getResult()).isEmpty();
            assertRows(node.executeInternal(withKeyspace("SELECT k FROM %s.tbl WHERE v = 10")), row(1));
            assertRows(node.executeInternal(withKeyspace("SELECT k, extra FROM %s.tbl WHERE v = 20")), row(2, "flushed"));
            assertRows(node.executeInternal(withKeyspace("SELECT k, extra FROM %s.tbl WHERE v = 30")), row(3, "drained"));
            await().atMost(2, TimeUnit.MINUTES).untilAsserted(() -> assertRows(peer.executeInternal(hinted), row("hinted")));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD after_rollback int"), false, node);
            ClusterUtils.awaitGossipSchemaMatch(cluster);
            peer.coordinator().execute(withKeyspace("UPDATE %s.tbl SET after_rollback = 5 WHERE k = 1"), ALL);
            assertRows(node.executeInternal(withKeyspace("SELECT after_rollback FROM %s.tbl WHERE k = 1")), row(5));
        }
    }
}
