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

import java.io.IOException;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.shared.NetworkTopology.dcAndRack;
import static org.apache.cassandra.distributed.shared.NetworkTopology.networkTopology;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Filtering reads that need reconciliation and restrict a static column and a regular column get, from each replica,
 * the partitions without matching rows whose static row satisfies a static restriction, as their static row alone,
 * counted in the replica's limits (see {@link ReadCommand#returnsStaticCandidates()}). Node 1 is in its own
 * datacenter, and nodes 2 and 3 in another.
 */
@RequiresClusterMetadataService
public class StaticCandidatesTest extends TestBaseImpl
{
    /** One replica per node */
    private static final String ALL_NODES = "all_nodes";

    private static Cluster CLUSTER;

    @BeforeClass
    public static void setUpCluster() throws IOException
    {
        CLUSTER = Cluster.build(3)
                         .withNodeIdTopology(networkTopology(3, node -> dcAndRack(node == 1 ? "dc1" : "dc2", "rack1")))
                         .withConfig(config -> config.set("hinted_handoff_enabled", false).set("paxos_variant", "v2").with(GOSSIP).with(NETWORK))
                         .start();
        CLUSTER.schemaChange("CREATE KEYSPACE " + ALL_NODES + " WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 1, 'dc2': 2}");
    }

    @AfterClass
    public static void shutDownCluster()
    {
        if (CLUSTER != null)
            CLUSTER.close();
    }

    @Test
    public void testStaticColumnsNewerOnDifferentReplicas()
    {
        String table = ALL_NODES + ".two_statics";
        CLUSTER.schemaChange("CREATE TABLE " + table + " (pk int, ck int, s int static, sx int static, v int, PRIMARY KEY (pk, ck)) WITH read_repair = 'NONE'");
        CLUSTER.get(1).executeInternal("INSERT INTO " + table + " (pk, s, sx) VALUES (0, 0, 5) USING TIMESTAMP 2");
        CLUSTER.get(2).executeInternal("INSERT INTO " + table + " (pk, ck, s, sx, v) VALUES (0, 1, 5, 0, 1) USING TIMESTAMP 1");
        CLUSTER.get(2).executeInternal("UPDATE " + table + " USING TIMESTAMP 3 SET s = 5 WHERE pk = 0");

        String select = "SELECT pk, ck FROM " + table + " WHERE s = 5 AND sx = 5 AND v = 1 ALLOW FILTERING";
        assertRows(CLUSTER.coordinator(1).execute(select, ALL), row(0, 1));
        assertRows(CLUSTER.coordinator(1).executeWithPaging(select, ALL, 1), row(0, 1));
    }

    @Test
    public void testShortReadProtectionGrowsItsRequests()
    {
        String table = ALL_NODES + ".grows";
        CLUSTER.schemaChange("CREATE TABLE " + table + " (pk int, ck int, s int static, v int, PRIMARY KEY (pk, ck)) WITH read_repair = 'NONE'");
        for (int pk = 0; pk < 1000; pk++)
            CLUSTER.coordinator(1).execute("INSERT INTO " + table + " (pk, ck, s, v) VALUES (?, 1, 5, 0)", ALL, pk);

        long before = shortReadProtectionRequestsOnNode1("grows");
        assertRows(CLUSTER.coordinator(1).execute("SELECT pk FROM " + table + " WHERE s = 5 AND v = 1 LIMIT 1 ALLOW FILTERING", ALL));
        long requests = shortReadProtectionRequestsOnNode1("grows") - before;
        assertTrue("short read protection requests: " + requests, requests < 100);
    }

    /**
     * Node 3 misses the updates after which all rows but the last one of each partition stop matching, and only it has
     * those last rows. Its responses, also those to further requests, stop at their row limits inside a partition,
     * before its last row.
     */
    @Test
    public void testShortReadProtectionDoesNotAskForTheRowsOfFinishedPartitions()
    {
        String table = ALL_NODES + ".finished";
        CLUSTER.schemaChange("CREATE TABLE " + table + " (pk int, ck int, s int static, v int, PRIMARY KEY (pk, ck)) WITH read_repair = 'NONE'");
        Set<Integer> expected = new HashSet<>();
        for (int pk = 0; pk < 300; pk++)
        {
            for (int ck = 0; ck < 7; ck++)
            {
                CLUSTER.get(3).executeInternal("INSERT INTO " + table + " (pk, ck, s, v) VALUES (?, ?, 5, 1) USING TIMESTAMP 1", pk, ck);
                for (int node = 1; node <= 2 && ck < 6; node++)
                    CLUSTER.get(node).executeInternal("INSERT INTO " + table + " (pk, ck, s, v) VALUES (?, ?, 5, 2) USING TIMESTAMP 2", pk, ck);
            }
            expected.add(pk);
        }

        long before = shortReadProtectionRequestsOnNode1("finished");
        Set<Integer> actual = new HashSet<>();
        for (Object[] row : CLUSTER.coordinator(1).execute("SELECT pk, ck FROM " + table + " WHERE s = 5 AND v = 1 LIMIT 310 ALLOW FILTERING", ALL))
        {
            assertEquals(6, row[1]);
            assertTrue("returned twice: " + row[0], actual.add((Integer) row[0]));
        }
        assertEquals(expected, actual);
        long requests = shortReadProtectionRequestsOnNode1("finished") - before;
        assertTrue("short read protection requests: " + requests, requests < 50);
    }

    private static long shortReadProtectionRequestsOnNode1(String table)
    {
        return CLUSTER.get(1).callOnInstance(() -> Keyspace.open(ALL_NODES).getColumnFamilyStore(table).metric.shortReadProtectionRequests.getCount());
    }

    @Test
    public void testAccordTables()
    {
        // Accord reads its tables in transactions, without the replicas' static candidates
        String accord = ALL_NODES + ".accord";
        CLUSTER.schemaChange("CREATE TABLE " + accord + " (pk int, ck int, s int static, v int, PRIMARY KEY (pk, ck)) WITH transactional_mode = 'full'");
        String plain = ALL_NODES + ".not_accord";
        CLUSTER.schemaChange("CREATE TABLE " + plain + " (pk int, ck int, s int static, v int, PRIMARY KEY (pk, ck))");
        // a table migrating from Accord until the migration completes
        String migrating = ALL_NODES + ".from_accord";
        CLUSTER.schemaChange("CREATE TABLE " + migrating + " (pk int, ck int, s int static, v int, PRIMARY KEY (pk, ck)) WITH transactional_mode = 'full'");
        CLUSTER.schemaChange("ALTER TABLE " + migrating + " WITH transactional_mode = 'off'");

        assertFalse(returnsStaticCandidatesOnNode1("SELECT pk, ck FROM " + accord + " WHERE s = 1 AND v = 1 ALLOW FILTERING"));
        assertFalse(returnsStaticCandidatesOnNode1("SELECT pk, ck FROM " + migrating + " WHERE s = 1 AND v = 1 ALLOW FILTERING"));
        assertTrue(returnsStaticCandidatesOnNode1("SELECT pk, ck FROM " + plain + " WHERE s = 1 AND v = 1 ALLOW FILTERING"));
    }

    private static boolean returnsStaticCandidatesOnNode1(String select)
    {
        return CLUSTER.get(1).callOnInstance(() -> {
            SelectStatement statement = (SelectStatement) QueryProcessor.getStatement(select, ClientState.forInternalCalls());
            QueryOptions options = QueryOptions.forInternalCalls(ConsistencyLevel.ALL, Collections.emptyList());
            return ((ReadCommand) statement.getQuery(options, FBUtilities.nowInSeconds())).returnsStaticCandidates();
        });
    }
}
