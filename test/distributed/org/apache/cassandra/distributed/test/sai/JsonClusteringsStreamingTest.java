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

import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.JsonTableModel;
import org.apache.cassandra.index.json.JsonTableModel.Row;
import org.apache.cassandra.index.json.RandomTenantTable;
import org.apache.cassandra.index.sai.json.JsonIndex;

/**
 * Partitions with many rows that a node gets from others during bootstrap and decommission, as entire sstables or parts of them.
 */
public class JsonClusteringsStreamingTest extends JsonIndexTestBase
{
    private static final int QUERIES = 12;

    private static WithProperties properties;

    @BeforeClass
    public static void allowClusterings()
    {
        properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_NAMED_PARTITIONS, true);
    }

    @AfterClass
    public static void restoreProperties()
    {
        properties.close();
    }

    private static Cluster.Builder nodes(int count, boolean isEntire)
    {
        return Cluster.build(count).withConfig(config -> config.with(Feature.GOSSIP, Feature.NETWORK)
                                                               .set("hinted_handoff_enabled", false)
                                                               .set("dynamic_snitch", false)
                                                               .set("stream_entire_sstables", isEntire));
    }

    private static void createTable(Cluster cluster, String name, int replicas)
    {
        cluster.schemaChange("CREATE KEYSPACE IF NOT EXISTS " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + replicas + '}');
        cluster.schemaChange(withKeyspace("CREATE TABLE %s." + name + ' ' + RandomTenantTable.COLUMNS + " WITH read_repair = 'NONE'"));
        cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX " + name + "_idx ON %s." + name + " (body) USING '" + JsonIndex.class.getName() + '\''));
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, name + "_idx");
    }

    private static void write(Cluster cluster, int coordinator, String name, RandomTenantTable tenants, int writes)
    {
        for (int i = 0; i < writes; i++)
            cluster.coordinator(coordinator).execute(String.format(tenants.write(), KEYSPACE + '.' + name), ConsistencyLevel.ONE);
    }

    /**
     * @param coordinator with a consistency level of ONE it reads its own rows if it has them
     */
    private static void assertRows(Cluster cluster, int coordinator, String name, RandomTenantTable tenants, String when)
    {
        for (int i = 0; i < QUERIES; i++)
        {
            RandomTenantTable.Query query = tenants.query();
            List<Row> rows = new ArrayList<>();
            cluster.coordinator(coordinator).executeWithPaging(String.format(query.cql(name + "_idx"), KEYSPACE + '.' + name), ConsistencyLevel.ONE, 1 + i)
                   .forEachRemaining(row -> rows.add(RandomTenantTable.row(row)));
            JsonTableModel.assertSameRows(when + ", node " + coordinator + ", " + query, tenants.select(query), rows);
        }
    }

    @Test
    public void testNodeThatJoinsAndLeavesWithEntireSSTables() throws Exception
    {
        assertRowsWithAnotherNode(true);
    }

    @Test
    public void testNodeThatJoinsAndLeavesWithPartsOfSSTables() throws Exception
    {
        assertRowsWithAnotherNode(false);
    }

    /**
     * Each row is on one node only.
     */
    private void assertRowsWithAnotherNode(boolean isEntire) throws Exception
    {
        String name = "tenants";
        try (Cluster cluster = nodes(2, isEntire).withTokenSupplier(TokenSupplier.evenlyDistributedTokens(3))
                                                 .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(3, "dc0", "rack0"))
                                                 .start())
        {
            createTable(cluster, name, 1);
            RandomTenantTable tenants = new RandomTenantTable(new Random(3));
            for (int i = 0; i < 3; i++)
            {
                write(cluster, 1 + i % 2, name, tenants, 80);
                if (i < 2)
                    cluster.forEach(node -> node.flush(KEYSPACE));
            }

            bootstrapAndJoinNode(cluster);
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE, name + "_idx");
            for (int node = 1; node <= 3; node++)
                assertRows(cluster, node, name, tenants, "joined");
            write(cluster, 3, name, tenants, 60);
            for (int node = 1; node <= 2; node++)
                cluster.get(node).nodetoolResult("cleanup", KEYSPACE).asserts().success();
            for (int node = 1; node <= 3; node++)
                assertRows(cluster, node, name, tenants, "cleaned up");

            cluster.get(3).nodetoolResult("decommission", "--force").asserts().success();
            for (int node = 1; node <= 2; node++)
                assertRows(cluster, node, name, tenants, "left");
        }
    }
}
