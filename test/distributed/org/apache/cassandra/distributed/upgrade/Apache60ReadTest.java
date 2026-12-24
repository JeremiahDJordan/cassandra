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
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_APACHE_60_DTEST_JAR_DIR;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.upgrade.Apache60UpgradeTest.assertVersions;
import static org.apache.cassandra.distributed.upgrade.Apache60UpgradeTest.restart;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.bootstrapNode;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.startCluster;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

public class Apache60ReadTest extends UpgradeTestBase
{
    private static final String ANALYZED_READ = withKeyspace("SELECT k FROM %s.analyzed WHERE k = ? AND a = 'APPLE'");

    // the read planned on node 1, kept there until node 3 is back
    private static SinglePartitionReadCommand.Group planned;

    @Test
    public void testNegationsThroughoutUpgrade() throws Throwable
    {
        Version apache = dtestJarVersion(TEST_APACHE_60_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = startCluster(2, config -> {}, apache, apache))
        {
            // RF one makes each coordinator ask the other node for part of every range query.
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int, m map<int, int>, s set<int>, extra int)"));
            cluster.schemaChange(withKeyspace("CREATE INDEX v_idx ON %s.tbl (v) USING 'sai'"));
            for (int k = 0; k < 16; k++)
            {
                String map = new String[]{ "null", "{1:1}", "{2:2}", "{1:2}" }[k % 4];
                String set = new String[]{ "null", "{1}", "{2}", "{2}" }[k % 4];
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (k, v, m, s) VALUES (?, 0, " + map + ", " + set + ")"), ALL, k);
            }
            writeTTL(cluster, 1, 1);
            checkRows(cluster);

            // Leave the Apache CMS member until last.
            restart(cluster, 2, CURRENT_VERSION, "CASSANDRA_6");
            assertVersions(cluster, 10, 10);
            checkRows(cluster);
            writeTTL(cluster, 2, 2);
            restart(cluster, 1, CURRENT_VERSION, "CASSANDRA_6");
            assertVersions(cluster, 10, 10);
            checkRows(cluster);

            restart(cluster, 1, CURRENT_VERSION, "UPGRADING");
            assertVersions(cluster, 10, 1010);
            checkRows(cluster);
            writeTTL(cluster, 1, 3);
            restart(cluster, 2, CURRENT_VERSION, "UPGRADING");
            assertVersions(cluster, 1010, 1010);
            checkRows(cluster);
            for (int n = 1; n <= 2; n++)
            {
                restart(cluster, n, CURRENT_VERSION, "NONE");
                checkRows(cluster);
                for (int key = 1; key <= 3; key++)
                    checkTTL(cluster, n, key);
            }
        }
    }

    /**
     * A read of a full primary key with an analyzed restriction, planned by a node in UPGRADING while the replica of
     * the key, an Apache Cassandra 6.0 node that joined to roll back, is down and its messaging version unknown, and
     * sent once the replica is back.
     */
    @Test
    public void testAnalyzedFullKeyReadPlannedWhileApacheReplicaIsUnknown() throws Throwable
    {
        Version version = dtestJarVersion(TEST_APACHE_60_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = startCluster(3, config -> {}, version, version))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.analyzed (k int PRIMARY KEY, a text)"));
            cluster.schemaChange(withKeyspace("CREATE INDEX a_idx ON %s.analyzed (a) USING 'sai' WITH OPTIONS = {'case_sensitive': 'false'}"));
            restart(cluster, 1, CURRENT_VERSION, "CASSANDRA_6");
            restart(cluster, 2, CURRENT_VERSION, "CASSANDRA_6");
            restart(cluster, 1, CURRENT_VERSION, "UPGRADING");
            bootstrapNode(cluster, version);

            IInvokableInstance coordinator = (IInvokableInstance) cluster.get(1);
            InetSocketAddress apache = cluster.get(3).broadcastAddress();
            int key = coordinator.callOnInstance(BytePagingReads.keyWithReplicas(KEYSPACE, "analyzed", 0, List.of(apache.getAddress().getHostAddress() + ':')));
            cluster.coordinator(3).execute(withKeyspace("INSERT INTO %s.analyzed (k, a) VALUES (?, 'Apple')"), ONE, key);

            // node 2 stays down: a node known to be on version 14 is counted for the whole keyspace
            for (int n = 3; n >= 1; n--)
                cluster.get(n).shutdown().get();
            cluster.get(1).startup();

            coordinator.runOnInstance(() -> {
                InetAddressAndPort replica = InetAddressAndPort.getByAddress(apache);
                assertThat(MessagingService.instance().versions.getRawIfKnown(replica)).isNull();
                assertThat(FailureDetector.instance.isAlive(replica)).isFalse();
                SelectStatement select = (SelectStatement) QueryProcessor.parseStatement(ANALYZED_READ).prepare(ClientState.forInternalCalls());
                QueryOptions options = QueryOptions.forInternalCalls(ConsistencyLevel.ONE, Collections.singletonList(Int32Type.instance.decompose(key)));
                planned = (SinglePartitionReadCommand.Group) select.getQuery(options, FBUtilities.nowInSeconds());
            });

            cluster.get(3).startup();
            await().atMost(2, TimeUnit.MINUTES)
                   .until(() -> coordinator.callOnInstance(() -> FailureDetector.instance.isAlive(InetAddressAndPort.getByAddress(apache))));
            assertThat(coordinator.callOnInstance(() -> {
                int rows = 0;
                try (PartitionIterator partitions = StorageProxy.read(planned, ConsistencyLevel.ONE, ClientState.forInternalCalls(),
                                                                      Dispatcher.RequestTime.forImmediateExecution()))
                {
                    while (partitions.hasNext())
                    {
                        try (RowIterator partition = partitions.next())
                        {
                            while (partition.hasNext())
                            {
                                partition.next();
                                rows++;
                            }
                        }
                    }
                }
                return rows;
            })).isEqualTo(1);
        }
    }

    private static void writeTTL(UpgradeableCluster cluster, int coordinator, int key)
    {
        cluster.coordinator(coordinator).execute(withKeyspace("UPDATE %s.tbl USING TTL 630720000 SET extra = 42 WHERE k = ?"), ALL, key);
        cluster.forEach(node -> node.flush(KEYSPACE));
        checkTTL(cluster, coordinator, key);
    }

    private static void checkTTL(UpgradeableCluster cluster, int coordinator, int key)
    {
        Object[][] rows = cluster.coordinator(coordinator).execute(withKeyspace("SELECT extra, ttl(extra) FROM %s.tbl WHERE k = ?"), ALL, key);
        assertThat((int) rows[0][1]).isGreaterThan(600000000);
        assertThat(rows[0][0]).isEqualTo(42);
    }

    private static void checkRows(UpgradeableCluster cluster)
    {
        for (int n = 1; n <= 2; n++)
        {
            checkRows(cluster, n, "m[1] != 1", 3);
            checkRows(cluster, n, "s NOT CONTAINS 1", 2, 3);
            checkRows(cluster, n, "v = 0 AND s NOT CONTAINS 1", 2, 3);
            checkRows(cluster, n, "m NOT CONTAINS KEY 1", 2);
        }
    }

    private static void checkRows(UpgradeableCluster cluster, int node, String restriction, int... matches)
    {
        List<Integer> expected = new ArrayList<>();
        for (int k = 0; k < 16; k += 4)
            for (int match : matches)
                expected.add(k + match);
        String query = withKeyspace("SELECT k FROM %s.tbl WHERE " + restriction + " ALLOW FILTERING");
        // The coordinator may still see the other node's index build in progress through gossip.
        List<Integer> keys = await().atMost(1, TimeUnit.MINUTES)
                                    .ignoreExceptionsMatching(t -> t.getMessage() != null && t.getMessage().contains("INDEX_BUILD_IN_PROGRESS"))
                                    .until(() -> {
                                        List<Integer> read = new ArrayList<>();
                                        cluster.coordinator(node).executeWithPaging(query, ALL, 2).forEachRemaining(row -> read.add((Integer) row[0]));
                                        return read;
                                    }, Objects::nonNull);
        assertThat(keys).as("%s on node %s", query, node).containsExactlyInAnyOrderElementsOf(expected);
    }
}
