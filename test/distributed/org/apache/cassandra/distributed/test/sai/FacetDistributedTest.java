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

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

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
        cluster = Cluster.build(3).withConfig(config -> config.with(GOSSIP).with(NETWORK)).start();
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
        cluster.schemaChange("CREATE TABLE " + keyspace + ".t (k int PRIMARY KEY, category text, brand text, price int, tags list<text>) WITH read_repair = 'NONE'");
        for (String column : new String[]{ "category", "brand", "price" })
            cluster.schemaChange("CREATE CUSTOM INDEX ON " + keyspace + ".t(" + column + ") USING 'StorageAttachedIndex'");
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, keyspace);
        return keyspace;
    }

    private static void insertRows(String keyspace)
    {
        for (int i = 0; i < 100; i++)
            cluster.coordinator(1 + i % 3).execute("INSERT INTO " + keyspace + ".t (k, category, brand, price, tags) VALUES (?, ?, 'acme', ?, ['x', 'x'])",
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
    public void testReplicasWithDifferentRows()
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
    }
}
