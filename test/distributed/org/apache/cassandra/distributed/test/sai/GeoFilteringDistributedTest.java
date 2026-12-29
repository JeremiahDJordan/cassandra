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

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.net.MessagingService;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests the geo functions on point columns in reads from several replicas.
 */
public class GeoFilteringDistributedTest extends TestBaseImpl
{
    private static final String AMSTERDAM = "POINT(4.8932 52.3731)";
    private static final String PARIS = "POINT(2.2945 48.8584)";
    private static final String NEAR_AMSTERDAM = "GEO_DISTANCE(loc, '" + AMSTERDAM + "') < 1000";

    @Test
    public void testReplicasWithDifferentData() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.set("hinted_handoff_enabled", false).set("storage_compatibility_mode", "NONE").with(GOSSIP).with(NETWORK))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, loc 'PointType', kind text) WITH read_repair = 'NONE'"));
            // the location and the kind that match are on different nodes
            cluster.get(1).executeInternal(withKeyspace("INSERT INTO %s.t (k, loc) VALUES (1, '" + AMSTERDAM + "') USING TIMESTAMP 1"));
            cluster.get(2).executeInternal(withKeyspace("INSERT INTO %s.t (k, kind) VALUES (1, 'city') USING TIMESTAMP 1"));
            // node 1 has a location that node 2 knows to be replaced, and one that it knows to be deleted
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, loc, kind) VALUES (2, '" + AMSTERDAM + "', 'city') USING TIMESTAMP 1"), ConsistencyLevel.ALL);
            cluster.get(2).executeInternal(withKeyspace("UPDATE %s.t USING TIMESTAMP 2 SET loc = '" + PARIS + "' WHERE k = 2"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, loc, kind) VALUES (3, '" + AMSTERDAM + "', 'city') USING TIMESTAMP 1"), ConsistencyLevel.ALL);
            cluster.get(2).executeInternal(withKeyspace("DELETE FROM %s.t USING TIMESTAMP 2 WHERE k = 3"));

            assertDifferentData(cluster);
            for (String column : new String[]{ "loc", "kind" })
            {
                cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX " + column + "_idx ON %s.t(" + column + ") USING 'StorageAttachedIndex'"));
                SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
                assertDifferentData(cluster);
            }

            // the replicas may return rows that match only a part of the conditions
            for (int node = 1; node <= 2; node++)
            {
                SAIUtil.setNonStrictReplicaFiltering(cluster.get(node), true);
                assertRows(select(cluster, node, NEAR_AMSTERDAM + " AND kind = 'city'"), row(1));
                assertRows(select(cluster, node, "NOT (" + NEAR_AMSTERDAM + ") AND kind = 'city'"), row(2));
            }
        }
    }

    /**
     * As {@link #testReplicasWithDifferentData}, for places in a text column that a replica knows to be replaced by another text.
     */
    @Test
    public void testReplicasWithDifferentTexts() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.set("hinted_handoff_enabled", false).set("storage_compatibility_mode", "NONE").with(GOSSIP).with(NETWORK))
                                           .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, loc text, kind text) WITH read_repair = 'NONE'"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX loc_idx ON %s.t(loc) USING 'StorageAttachedIndex' WITH OPTIONS = {'geo_format': 'lat_lon'}"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX kind_idx ON %s.t(kind) USING 'StorageAttachedIndex'"));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
            for (int k = 1; k <= 3; k++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, loc, kind) VALUES (?, ?, 'city') USING TIMESTAMP 1"), ConsistencyLevel.ALL, k, k == 3 ? "n/a" : "52.3731,4.8932");
            cluster.get(2).executeInternal(withKeyspace("UPDATE %s.t USING TIMESTAMP 2 SET loc = 'n/a' WHERE k = 2"));
            cluster.get(2).executeInternal(withKeyspace("UPDATE %s.t USING TIMESTAMP 2 SET loc = '52.3731,4.8932' WHERE k = 3"));

            for (boolean isStrict : new boolean[]{ true, false })
            {
                for (int node = 1; node <= 2; node++)
                    SAIUtil.setNonStrictReplicaFiltering(cluster.get(node), !isStrict);
                for (int node = 1; node <= 2; node++)
                {
                    for (String other : new String[]{ "", " AND kind = 'city'" })
                    {
                        assertRows(select(cluster, node, NEAR_AMSTERDAM + other), row(1), row(3));
                        assertRows(select(cluster, node, "NOT (" + NEAR_AMSTERDAM + ")" + other), row(2));
                    }
                }
            }
        }
    }

    private static void assertDifferentData(Cluster cluster)
    {
        for (int node = 1; node <= 2; node++)
        {
            assertRows(select(cluster, node, NEAR_AMSTERDAM), row(1));
            assertRows(select(cluster, node, "NOT (" + NEAR_AMSTERDAM + ")"), row(2));
            assertRows(select(cluster, node, "kind = 'city' AND NOT (" + NEAR_AMSTERDAM + ")"), row(2));
            assertRows(select(cluster, node, "kind = 'city' AND GEO_WITHIN(loc, 'POLYGON((2 48, 3 48, 3 49, 2 49, 2 48))')"), row(2));
            assertRows(select(cluster, node, "kind = 'city' AND (GEO_WITHIN_BOX(loc, '" + PARIS + "', '" + PARIS + "') OR " + NEAR_AMSTERDAM + ") AND k = 2"), row(2));
        }
    }

    /**
     * Rows come in the same order, and at one place the same ones make the limit, whichever replicas answer and however
     * their data is divided into sstables. Places whose distances differ by less than the index tells apart can take each
     * other's place at the limit.
     */
    @Test
    public void testNearestFromDifferentReplicas() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3)
                                           .withConfig(config -> config.set("storage_compatibility_mode", "NONE").with(GOSSIP).with(NETWORK))
                                           .start(), 2))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int, c int, loc 'PointType', PRIMARY KEY (k, c)) WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': 'false'}"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX loc_idx ON %s.t(loc) USING 'StorageAttachedIndex'"));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);
            // a grid, so that many places are equally far away, with several rows at each
            for (int i = 0; i < 600; i++)
            {
                cluster.coordinator(1).execute(withKeyspace(String.format("INSERT INTO %%s.t (k, c, loc) VALUES (%d, %d, 'POINT(%d %d)')", i * 7 % 60, i / 60, i % 11 - 5, i / 11 % 11 - 5)), ConsistencyLevel.ALL);
                if (i % 200 == 50)
                    cluster.get(1 + i / 200).flush(KEYSPACE);
            }

            for (String place : new String[]{ "POINT(0 0)", "POINT(0.5 0.5)", "POINT(5 0)", "POINT(180 0)" })
            {
                for (int limit : new int[]{ 1, 7, 100, 1000 })
                {
                    Object[][] expected = nearest(cluster, 1, place, limit);
                    assertThat(expected.length).isEqualTo(Math.min(limit, 600));
                    double last = (double) expected[expected.length - 1][2];
                    for (int node = 2; node <= 3; node++)
                    {
                        Object[][] rows = nearest(cluster, node, place, limit);
                        assertThat(rows.length).isEqualTo(expected.length);
                        for (int i = 0; i < rows.length; i++)
                        {
                            assertThat((double) rows[i][2]).isBetween((double) expected[i][2] - 0.04, (double) expected[i][2] + 0.04);
                            if (limit == 1000 || (double) expected[i][2] < last - 0.04)
                                assertThat(rows[i]).isEqualTo(expected[i]);
                        }
                    }
                }
            }
            // there are at least four rows at each place
            for (int longitude = -5; longitude <= 5; longitude++)
            {
                String place = "POINT(" + longitude + " 1)";
                Object[][] expected = nearest(cluster, 1, place, 3);
                assertThat((double) expected[2][2]).isZero();
                assertRows(nearest(cluster, 2, place, 3), expected);
                assertRows(nearest(cluster, 3, place, 3), expected);
            }
        }
    }

    private static Object[][] nearest(Cluster cluster, int node, String place, int limit)
    {
        String query = withKeyspace("SELECT k, c, geo_distance(loc, '" + place + "') FROM %s.t ORDER BY GEO_DISTANCE(loc, '" + place + "') LIMIT " + limit);
        return cluster.coordinator(node).execute(query, ConsistencyLevel.ONE);
    }

    @Test
    public void testNodeWithoutSupport() throws Throwable
    {
        try (Cluster cluster = Cluster.build(2)
                                      .withInstanceInitializer((classLoader, threadGroup, node, generation) ->
                                                               SAIUtil.pinMessagingVersion(MessagingService.VERSION_DS_22, 1).accept(classLoader, node))
                                      .withConfig(config -> config.set("storage_compatibility_mode", "NONE").with(GOSSIP).with(NETWORK))
                                      .start())
        {
            // nodes on versions that serialize the schema differently don't exchange it
            for (int node = 1; node <= 2; node++)
            {
                cluster.get(node).schemaChangeInternal(withKeyspace("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
                cluster.get(node).schemaChangeInternal(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, loc 'PointType') WITH id = 5e0f1d5a-6f4b-4c9e-8a3d-1b2c3d4e5f60"));
            }
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, loc) VALUES (1, '" + AMSTERDAM + "')"), ConsistencyLevel.ALL);
            for (int node = 1; node <= 2; node++)
            {
                int coordinator = node;
                assertThatThrownBy(() -> select(cluster, coordinator, NEAR_AMSTERDAM))
                .hasMessageContaining("GEO_DISTANCE on a geometric column is not supported while the query can contact nodes on a messaging version without it");
            }
            assertThatThrownBy(() -> cluster.coordinator(2).execute(withKeyspace("CREATE CUSTOM INDEX ON %s.t(loc) USING 'StorageAttachedIndex'"), ConsistencyLevel.ALL))
            .hasMessageContaining("Cannot create a storage-attached index on the places or shapes of column loc while there are nodes on a messaging version without it");
            // the functions in the select list only run on the coordinator
            assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT geo_distance(loc, '" + AMSTERDAM + "') FROM %s.t"), ConsistencyLevel.ALL), row(0.0));
        }
    }

    private static Object[][] select(Cluster cluster, int node, String condition)
    {
        return cluster.coordinator(node).execute(withKeyspace("SELECT k FROM %s.t WHERE " + condition + " ALLOW FILTERING"), ConsistencyLevel.ALL);
    }
}
