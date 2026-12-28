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

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.SimpleClient;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assert.assertEquals;

/**
 * Tests that facets count each row once, with its newest values, whatever replicas have it.
 */
public class FacetDistributedTest extends TestBaseImpl
{
    private static final String FACETS = "SELECT FACET(brand, tags, price RANGES (< 50, >= 50), QUERIES (brand = 'beta')) FROM %s.t WHERE category = 'a'";

    private static Cluster cluster;

    @BeforeClass
    public static void setUpCluster() throws Throwable
    {
        DatabaseDescriptor.clientInitialization();
        cluster = Cluster.build(3).withConfig(config -> config.with(GOSSIP, NETWORK, NATIVE_PROTOCOL)).start();
    }

    @AfterClass
    public static void closeCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    private static String createTable(int replicationFactor)
    {
        String keyspace = "facets_rf" + replicationFactor;
        cluster.schemaChange("CREATE KEYSPACE " + keyspace + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + replicationFactor + '}');
        cluster.schemaChange("CREATE TABLE " + keyspace + ".t (k int PRIMARY KEY, category text, brand text, price int, tags list<text>, v vector<float, 2>) WITH read_repair = 'NONE'");
        for (String column : new String[]{ "category", "brand", "price", "v" })
            cluster.schemaChange("CREATE CUSTOM INDEX ON " + keyspace + ".t(" + column + ") USING 'StorageAttachedIndex'");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, keyspace);
        return keyspace;
    }

    private static void insertRows(String keyspace)
    {
        for (int i = 0; i < 100; i++)
            cluster.coordinator(1 + i % 3).execute("INSERT INTO " + keyspace + ".t (k, category, brand, price, tags, v) VALUES (?, ?, 'acme', ?, ['x', 'x'], [1, 2])",
                                                   ConsistencyLevel.ALL, i, i < 90 ? "a" : "b", i);
    }

    private static void assertFacets(String keyspace, ConsistencyLevel consistency, Object[]... expected)
    {
        for (int node = 1; node <= 3; node++)
            assertRows(cluster.coordinator(node).execute(String.format(FACETS, keyspace), consistency), expected);
    }

    @Test
    public void testRowsOfSeveralNodes()
    {
        String keyspace = createTable(1);
        insertRows(keyspace);
        Object[][] expected = { row("brand", "acme", 90L), row("tags", "x", 90L), row("price", "< 50", 50L), row("price", ">= 50", 40L), row("queries", "brand = 'beta'", 0L) };
        assertFacets(keyspace, ConsistencyLevel.ONE, expected);
        cluster.forEach(instance -> instance.flush(keyspace));
        assertFacets(keyspace, ConsistencyLevel.ONE, expected);
    }

    @Test
    public void testReplicasWithDifferentRows() throws Throwable
    {
        String keyspace = createTable(3);
        insertRows(keyspace);
        cluster.forEach(instance -> instance.flush(keyspace));

        // each change is on a single replica
        for (int i = 0; i < 5; i++)
            cluster.get(1).executeInternal("UPDATE " + keyspace + ".t SET brand = 'beta', tags = tags + ['y'] WHERE k = ?", i);
        cluster.get(2).executeInternal("DELETE FROM " + keyspace + ".t WHERE k = 10");
        cluster.get(2).executeInternal("DELETE brand FROM " + keyspace + ".t WHERE k = 11");
        cluster.get(3).executeInternal("UPDATE " + keyspace + ".t SET category = 'b' WHERE k = 12");
        cluster.get(3).executeInternal("UPDATE " + keyspace + ".t SET category = 'a' WHERE k = 95");

        assertFacets(keyspace, ConsistencyLevel.ALL,
                     row("brand", "acme", 83L), row("brand", "beta", 5L), row("brand", null, 1L),
                     row("tags", "x", 89L), row("tags", "y", 5L),
                     row("price", "< 50", 48L), row("price", ">= 50", 41L),
                     row("queries", "brand = 'beta'", 5L));

        // the rows of an ANN ordering are read from one replica, with a warning, but their facets from all replicas
        String facets = "{\"brand\": [{\"value\": \"acme\", \"count\": 83}, {\"value\": \"beta\", \"count\": 5}, {\"value\": null, \"count\": 1}]}";
        for (int node = 1; node <= 3; node++)
        {
            try (SimpleClient client = SimpleClient.builder("127.0.0." + node, 9042).protocolVersion(ProtocolVersion.V5).build())
            {
                client.connect(false);
                String query = "SELECT k FROM " + keyspace + ".t WHERE category = 'a'%s LIMIT 7 FACET BY brand";
                ResultMessage<?> response = client.execute(String.format(query, ""), org.apache.cassandra.db.ConsistencyLevel.ALL);
                assertEquals(7, ((ResultMessage.Rows) response).result.size());
                assertEquals(facets, ByteBufferUtil.string(response.getCustomPayload().get("facets")));

                response = client.execute(String.format(query, " ORDER BY v ANN OF [1, 0]"), org.apache.cassandra.db.ConsistencyLevel.ALL);
                assertEquals(7, ((ResultMessage.Rows) response).result.size());
                assertThat(response.getWarnings()).anyMatch(w -> w.contains("Downgrading the consistency level to ONE"));
                assertEquals(facets, ByteBufferUtil.string(response.getCustomPayload().get("facets")));
            }
        }
    }
}
