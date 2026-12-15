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

import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.Versions.Version;

import static org.apache.cassandra.config.CassandraRelevantProperties.TEST_APACHE_60_DTEST_JAR_DIR;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.upgrade.Apache60UpgradeTest.assertVersions;
import static org.apache.cassandra.distributed.upgrade.Apache60UpgradeTest.restart;
import static org.apache.cassandra.distributed.upgrade.ApacheMixedClusterTestBase.startCluster;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

public class Apache60CMSUpgradeTest extends UpgradeTestBase
{
    @Test
    public void testThreeMemberCMS() throws Throwable
    {
        Version apache = dtestJarVersion(TEST_APACHE_60_DTEST_JAR_DIR);
        try (UpgradeableCluster cluster = startCluster(3, config -> {}, apache, apache, apache))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (k int PRIMARY KEY, v int)"));
            cluster.get(1).nodetoolResult("cms", "reconfigure", "3").asserts().success();
            await().atMost(2, TimeUnit.MINUTES).untilAsserted(() ->
                assertThat(cluster.get(1).nodetoolResult("cms", "describe").getStdout()).contains("127.0.0.1", "127.0.0.2", "127.0.0.3"));

            // Commit from both releases with each in the majority.
            int column = 0;
            for (int n : new int[]{ 2, 1, 3 })
            {
                cluster.get(n).nodetoolResult("drain").asserts().success();
                restart(cluster, n, CURRENT_VERSION, "CASSANDRA_6");
                assertVersions(cluster, 10, 10, 10);
                for (IUpgradeableInstance member : cluster)
                    cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD c" + column++ + " int"), false, member);
                cluster.get(n).nodetoolResult("cms", "snapshot").asserts().success();
                cluster.coordinator(n).execute(withKeyspace("INSERT INTO %s.tbl (k, v) VALUES (?, ?)"), ALL, n, n);
            }
            for (int n : new int[]{ 3, 1, 2 })
            {
                cluster.get(n).nodetoolResult("drain").asserts().success();
                restart(cluster, n, apache, "NONE");
                cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl ADD r" + n + " int"), false, cluster.get(n));
                assertRows(cluster.coordinator(n).execute(withKeyspace("SELECT v FROM %s.tbl WHERE k = ?"), ALL, n), row(n));
            }
        }
    }
}
