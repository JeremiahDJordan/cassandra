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

import java.util.Collections;
import java.util.function.Consumer;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.shared.Versions.Version;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.QUORUM;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.junit.Assert.assertEquals;

/**
 * Lightweight transactions along the move to this release and back to the earlier build: after each node restarts,
 * every node coordinates a conditional update of every key that applies and one that doesn't, which read the paxos
 * state the replicas saved on either build. A replica that can't read it fails its part, which a quorum of the others
 * covers, so the nodes' logs are checked too.
 */
public abstract class PaxosRollbackUpgradeTestBase extends DataStaxUpgradeTestBase
{
    private static final int NODES = 3;
    private static final int KEYS = 10;

    private int value;

    /** Starts the cluster on the earlier build, moves it to this release in {@code mode} and back. */
    protected void upgradeAndRollBack(Version earlier, String mode, Consumer<IInstanceConfig> config) throws Throwable
    {
        try (UpgradeableCluster cluster = builder(NODES, earlier, config).start())
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + NODES + '}'));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));
            for (int pk = 0; pk < KEYS; pk++)
                assertApplied(cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, 0) IF NOT EXISTS"), QUORUM, pk));

            rollingRestart(cluster, CURRENT_VERSION, mode, this::updateEveryKey);
            rollBack(cluster, earlier, this::updateEveryKey);
        }
    }

    private void updateEveryKey(UpgradeableCluster cluster, int restarted)
    {
        for (int c = 1; c <= NODES; c++)
        {
            for (int pk = 0; pk < KEYS; pk++)
            {
                assertApplied(cluster.coordinator(c).execute(withKeyspace("UPDATE %s.tbl SET v = ? WHERE pk = ? IF v = ?"), QUORUM, value + 1, pk, value));
                assertNotApplied(cluster.coordinator(c).execute(withKeyspace("UPDATE %s.tbl SET v = ? WHERE pk = ? IF v = ?"), QUORUM, value + 2, pk, value));
            }
            value++;
        }
        for (int n = 1; n <= NODES; n++)
            assertEquals(Collections.emptyList(), cluster.get(n).logs().grep("Failed paxos").getResult());
    }

    private static void assertApplied(Object[][] rows)
    {
        assertEquals(Boolean.TRUE, rows[0][0]);
    }

    private static void assertNotApplied(Object[][] rows)
    {
        assertEquals(Boolean.FALSE, rows[0][0]);
    }
}
