/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.distributed.test.sai;

import java.io.IOException;
import java.util.Iterator;
import java.util.Map;
import java.util.Set;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

/**
 * This class contains a small set of hand-crafted tests that document corner cases around how SAI handles
 * resolving partial updates, unrepaired data, and post-index filtering.
 * 
 * @see <a href="https://issues.apache.org/jira/browse/CASSANDRA-19018">CASSANDRA-19018</a>
 */
public class StrictFilteringTest extends TestBaseImpl
{
    private static Cluster CLUSTER;

    @BeforeClass
    public static void setUpCluster() throws IOException
    {
        CLUSTER = init(Cluster.build(2).withConfig(config -> config.set("hinted_handoff_enabled", false).with(GOSSIP).with(NETWORK)).start());
    }

    @Test
    public void shouldDegradeToUnionOnSingleStatic()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.single_static (pk0 int, ck0 int, ck1 int, s0 int static, v0 int, PRIMARY KEY (pk0, ck0, ck1)) " +
                                          "WITH read_repair = 'NONE' AND CLUSTERING ORDER BY (ck0 ASC, ck1 DESC)"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.single_static(ck0) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.single_static(s0) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        // To present the coordinator with enough data to find a row match, both replicas must degrade to OR at query
        // time. The static column match from node 2 and the clustering key match from node 1 must be merged.
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.single_static (pk0, ck0, ck1, s0, v0) VALUES (0, 1, 2, 3, 4)"));
        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s.single_static SET v0 = 5 WHERE pk0 = 0 AND ck0 = 6 AND ck1 = 7"));

        // A static column predicate and ANY other predicate makes strict filtering impossible, as the static match
        // applies to the entire partition.
        String select = withKeyspace("SELECT * FROM %s.single_static WHERE s0 = 3 AND ck0 = 6");
        assertRows(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL), row(0, 6, 7, 3, 5));
    }

    @Test
    public void shouldPostFilterNonStrictIN()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.reject_in (k int PRIMARY KEY, a int, b int) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.reject_in(a) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        // insert an unrepaired row
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.reject_in(k, a) VALUES (0, 1)"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.reject_in(k, b) VALUES (0, 2)"));

        String select = withKeyspace("SELECT * FROM %s.reject_in WHERE a = 1 AND b IN (2, 3) ALLOW FILTERING");

        assertRows(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL), row(0,1,2));

        // Repair fixes the split row, although we still only allow the query when reconciliation is not required:
        CLUSTER.get(1).nodetoolResult("repair", KEYSPACE).asserts().success();
        assertRows(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ONE), row(0, 1, 2));
    }

    @Test
    public void testPartialUpdates()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.partial_updates (k int PRIMARY KEY, a int, b int) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partial_updates(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partial_updates(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        // insert a split row
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.partial_updates(k, a) VALUES (0, 1) USING TIMESTAMP 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.partial_updates(k, b) VALUES (0, 2) USING TIMESTAMP 2"));

        String select = withKeyspace("SELECT * FROM %s.partial_updates WHERE a = 1 AND b = 2");
        Object[][] initialRows = CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL);
        assertRows(initialRows, row(0, 1, 2));
    }

    @Test
    public void testPartialUpdatesOnNonIndexedColumnsAfterRepair()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.partial_updates_non_indexed_columns (k int PRIMARY KEY, a int, b int, c int) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partial_updates_non_indexed_columns(a) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.partial_updates_non_indexed_columns(k, a) VALUES (0, 1) USING TIMESTAMP 1"), ConsistencyLevel.ALL);
        CLUSTER.get(1).nodetoolResult("repair", KEYSPACE).asserts().success();
        
        // insert a split row
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.partial_updates_non_indexed_columns(k, b) VALUES (0, 2) USING TIMESTAMP 2"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.partial_updates_non_indexed_columns(k, c) VALUES (0, 3) USING TIMESTAMP 3"));

        String select = withKeyspace("SELECT * FROM %s.partial_updates_non_indexed_columns WHERE a = 1 AND b = 2 AND c = 3 ALLOW FILTERING");
        Object[][] initialRows = CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL);
        assertRows(initialRows, row(0, 1, 2, 3));
    }

    @Test
    public void testPartialUpdateOnNonIndexedColumnAfterRepair()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.partial_updates_non_indexed_column (k int PRIMARY KEY, a int, b int) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partial_updates_non_indexed_column(a) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.partial_updates_non_indexed_column(k, a) VALUES (0, 1) USING TIMESTAMP 1"), ConsistencyLevel.ALL);
        CLUSTER.get(1).nodetoolResult("repair", KEYSPACE).asserts().success();

        // insert a split row
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.partial_updates_non_indexed_column(k, b) VALUES (0, 2) USING TIMESTAMP 2"));

        String select = withKeyspace("SELECT * FROM %s.partial_updates_non_indexed_column WHERE a = 1 AND b = 2 ALLOW FILTERING");
        Object[][] initialRows = CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL);
        assertRows(initialRows, row(0, 1, 2));
    }

    @Test
    public void testPartialUpdatesWithDeleteBetween()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.partial_updates_delete_between (k int, c int, a int, b int, x int, y int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partial_updates_delete_between(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partial_updates_delete_between(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        // insert a split row w/ a range tombstone sandwiched in the middle 
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.partial_updates_delete_between(k, c, a, x) VALUES (0, 1, 1, 100) USING TIMESTAMP 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("DELETE FROM %s.partial_updates_delete_between USING TIMESTAMP 2 WHERE k = 0 AND c > 0"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.partial_updates_delete_between(k, c, b, y) VALUES (0, 1, 2, 200) USING TIMESTAMP 3"));

        String select = withKeyspace("SELECT * FROM %s.partial_updates_delete_between WHERE a = 1 AND b = 2");
        Object[][] initialRows = CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL);
        assertRows(initialRows);
    }

    @Test
    public void testDanglingUnfilteredColumnWithDeleteBetween()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.dangling_unfiltered_delete_between (k int, c int, a int, b int, x int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.dangling_unfiltered_delete_between(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.dangling_unfiltered_delete_between(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        // insert a split row w/ a range tombstone sandwiched in the middle 
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.dangling_unfiltered_delete_between(k, c, a, b, x) VALUES (0, 1, 1, 2, 100) USING TIMESTAMP 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("DELETE FROM %s.dangling_unfiltered_delete_between USING TIMESTAMP 2 WHERE k = 0 AND c > 0"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.dangling_unfiltered_delete_between(k, c, a, b) VALUES (0, 1, 1, 2) USING TIMESTAMP 3"));

        String select = withKeyspace("SELECT * FROM %s.dangling_unfiltered_delete_between WHERE a = 1 AND b = 2");
        Object[][] initialRows = CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL);
        assertRows(initialRows, row(0, 1, 1, 2, null));
    }

    @Test
    public void testPartialUpdatesStaticOnly()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.partial_updates_statics (k int, c int, s int static, b int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partial_updates_statics(s) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        // insert a split row
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.partial_updates_statics(k, s) VALUES (0, 2) USING TIMESTAMP 100"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.partial_updates_statics(k, c, s, b) VALUES (0, 0, 1, 2) USING TIMESTAMP 10"));

        String select = withKeyspace("SELECT * FROM %s.partial_updates_statics WHERE s = 2");
        Object[][] initialRows = CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL);
        assertRows(initialRows, row(0, 0, 2, 2));
    }

    @Test
    public void testShortReadWithRegularColumns()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.partial_updates_short_read (k int PRIMARY KEY, a int, b int) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partial_updates_short_read(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partial_updates_short_read(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        // insert a split row
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.partial_updates_short_read(k, a) VALUES (0, 1) USING TIMESTAMP 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.partial_updates_short_read(k, b) VALUES (0, 2) USING TIMESTAMP 2"));

        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.partial_updates_short_read(k, a, b) VALUES (1, 4, 2) USING TIMESTAMP 3"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.partial_updates_short_read(k, a, b) VALUES (1, 1, 4) USING TIMESTAMP 4"));

        String select = withKeyspace("SELECT * FROM %s.partial_updates_short_read WHERE a = 1 AND b = 2 LIMIT 1");
        Iterator<Object[]> initialRows = CLUSTER.coordinator(1).executeWithPaging(select, ConsistencyLevel.ALL, 2);
        assertRows(initialRows, row(0, 1, 2));
    }

    @Test
    public void testNoShortReadAtLimit()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.no_srp_at_limit (k int, c int, a int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.no_srp_at_limit(a) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.no_srp_at_limit(k, c, a) VALUES (0, 2, 1) USING TIMESTAMP 5"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.no_srp_at_limit(k, c, a) VALUES (0, 3, 1) USING TIMESTAMP 6"));

        Long srpRequestsBefore = CLUSTER.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("no_srp_at_limit").metric.shortReadProtectionRequests.getCount());

        String select = withKeyspace("SELECT * FROM %s.no_srp_at_limit WHERE k = 0 AND a = 1 LIMIT 1");
        Object[][] initialRows = CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL, 2);
        assertRows(initialRows, row(0, 2, 1));

        Long srpRequestsAfter = CLUSTER.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("no_srp_at_limit").metric.shortReadProtectionRequests.getCount());
        assertEquals(srpRequestsBefore, srpRequestsAfter);
    }

    @Test
    public void testNecessaryShortRead()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.necessary_short_read (k int, c int, a int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.necessary_short_read(a) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.necessary_short_read(k, c, a) VALUES (0, 2, 1) USING TIMESTAMP 5"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.necessary_short_read(k, c, a) VALUES (0, 2, 2) USING TIMESTAMP 6"));

        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.necessary_short_read(k, c, a) VALUES (0, 3, 1) USING TIMESTAMP 7"));
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.necessary_short_read(k, c, a) VALUES (0, 3, 2) USING TIMESTAMP 8"));

        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.necessary_short_read(k, c, a) VALUES (0, 4, 1) USING TIMESTAMP 9"));

        Long srpRequestsBefore = CLUSTER.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("necessary_short_read").metric.shortReadProtectionRequests.getCount());

        String select = withKeyspace("SELECT * FROM %s.necessary_short_read WHERE k = 0 AND a = 1 LIMIT 1");
        Object[][] initialRows = CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL);
        assertRows(initialRows, row(0, 4, 1));

        Long srpRequestsAfter = CLUSTER.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore("necessary_short_read").metric.shortReadProtectionRequests.getCount());
        assertEquals(srpRequestsBefore + 2L, srpRequestsAfter.longValue());
    }

    @Test
    public void testNoShortReadAtLimitOverPartitions()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.no_srp_over_partitions (k int, c int, a int, b int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.no_srp_over_partitions(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.no_srp_over_partitions(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        // The same rows on both replicas, all of them matches
        for (int k = 0; k < 4; k++)
            for (int c = 0; c < 10; c++)
                CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.no_srp_over_partitions(k, c, a, b) VALUES (?, ?, 1, 2)"), ConsistencyLevel.ALL, k, c);

        // The rows both replicas return fill the limit, so neither replica is asked for the rest of the partition,
        // with a strict filter (a = 1) or not (a = 1 AND b = 2).
        for (String filter : new String[]{ "a = 1", "a = 1 AND b = 2" })
        {
            String select = withKeyspace("SELECT k, c FROM %s.no_srp_over_partitions WHERE " + filter + " LIMIT 2");
            long srpRequestsBefore = shortReadProtectionRequests("no_srp_over_partitions");
            assertRows(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL), row(1, 0), row(1, 1));
            assertEquals(select, srpRequestsBefore, shortReadProtectionRequests("no_srp_over_partitions"));

            select = withKeyspace("SELECT k, c FROM %s.no_srp_over_partitions WHERE " + filter);
            srpRequestsBefore = shortReadProtectionRequests("no_srp_over_partitions");
            Iterator<Object[]> pagedRows = CLUSTER.coordinator(1).executeWithPaging(select, ConsistencyLevel.ALL, 3);
            int rowCount = 0;
            while (pagedRows.hasNext())
            {
                pagedRows.next();
                rowCount++;
            }
            assertEquals(select, 40, rowCount);
            assertEquals(select, srpRequestsBefore, shortReadProtectionRequests("no_srp_over_partitions"));
        }
    }

    @Test
    public void testNecessaryShortReadWithinPartition()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.necessary_short_read_within_partition (k int, c int, a int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.necessary_short_read_within_partition(a) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        // Node 2 has newer non-matching versions of c = 0 and c = 1
        for (int c = 0; c < 4; c++)
            CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.necessary_short_read_within_partition(k, c, a) VALUES (0, ?, 1) USING TIMESTAMP 1"), ConsistencyLevel.ALL, c);
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.necessary_short_read_within_partition(k, c, a) VALUES (0, 0, 2) USING TIMESTAMP 2"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.necessary_short_read_within_partition(k, c, a) VALUES (0, 1, 2) USING TIMESTAMP 2"));

        // Node 1 returns c = 0 and c = 1, which node 2 is silent about, so node 1 is asked for more rows once, and
        // returns c = 2 and c = 3, which both nodes returned, and which fill the limit.
        long srpRequestsBefore = shortReadProtectionRequests("necessary_short_read_within_partition");
        String select = withKeyspace("SELECT * FROM %s.necessary_short_read_within_partition WHERE a = 1 LIMIT 2");
        assertRows(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL), row(0, 2, 1), row(0, 3, 1));
        assertEquals(srpRequestsBefore + 1, shortReadProtectionRequests("necessary_short_read_within_partition"));
    }

    private static long shortReadProtectionRequests(String table)
    {
        return CLUSTER.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore(table).metric.shortReadProtectionRequests.getCount());
    }

    @Test
    public void testShortReadWithStaticColumn()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.partial_updates_short_read_static (k int, c int, a int, b int static, PRIMARY KEY(k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partial_updates_short_read_static(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partial_updates_short_read_static(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        // insert a split row
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.partial_updates_short_read_static(k, c, a) VALUES (0, 0, 1) USING TIMESTAMP 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.partial_updates_short_read_static(k, c, b) VALUES (0, 0, 2) USING TIMESTAMP 2"));

        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.partial_updates_short_read_static(k, c, a, b) VALUES (1, 1, 4, 2) USING TIMESTAMP 3"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.partial_updates_short_read_static(k, c, a, b) VALUES (1, 1, 1, 4) USING TIMESTAMP 4"));

        String select = withKeyspace("SELECT k, a, b FROM %s.partial_updates_short_read_static WHERE a = 1 AND b = 2 LIMIT 1");
        Object[][] rows = CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL);
        assertRows(rows, row(0, 1, 2));
    }

    @Test
    public void testTimestampCollision()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.timestamp_collision (k int PRIMARY KEY, a int, b int) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.timestamp_collision(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.timestamp_collision(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        // insert a split row
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.timestamp_collision(k, a, b) VALUES (0, 1, 2) USING TIMESTAMP 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.timestamp_collision(k, a, b) VALUES (0, 2, 1) USING TIMESTAMP 1"));
        
        String select = withKeyspace("SELECT * FROM %s.timestamp_collision WHERE a = 2 AND b = 2");
        Object[][] initialRows = CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL);
        assertRows(initialRows, row(0, 2, 2));
    }

    @Test
    public void testPartialUpdateOnOneColumn()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.one_column (k int PRIMARY KEY, a int) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.one_column(a) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.one_column(k, a) VALUES (0, 1) USING TIMESTAMP 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.one_column(k, a) VALUES (0, 100) USING TIMESTAMP 1"));
        
        // resolved via replica filtering protection
        Object[][] initialRows = CLUSTER.coordinator(1).execute(withKeyspace("SELECT * FROM %s.one_column WHERE a = 1"), ConsistencyLevel.ALL);
        assertRows(initialRows);
    }

    @Test
    public void shouldMatchCollectionElementsSplitAcrossReplicas()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.split_elements_sai (pk int PRIMARY KEY, m map<int, int>, km map<int, int>, s set<int>) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.split_elements_sai(ENTRIES(m)) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.split_elements_sai(KEYS(km)) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.split_elements_sai(VALUES(km)) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.split_elements_sai(s) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        // the elements of a non-frozen collection are separate cells, so each replica only holds part of the collection
        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s.split_elements_sai SET m = m + {1:10}, km = km + {1:10}, s = s + {1} WHERE pk = 0"));
        CLUSTER.get(2).executeInternal(withKeyspace("UPDATE %s.split_elements_sai SET m = m + {2:20}, km = km + {2:20}, s = s + {2} WHERE pk = 0"));

        // single element restrictions match on one replica and are resolved via replica filtering protection
        assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT pk FROM %s.split_elements_sai WHERE m[1] = 10"), ConsistencyLevel.ALL), row(0));
        assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT pk FROM %s.split_elements_sai WHERE s CONTAINS 2"), ConsistencyLevel.ALL), row(0));

        // several element restrictions on one column must be evaluated against the merged collection
        assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT pk FROM %s.split_elements_sai WHERE m[1] = 10 AND m[2] = 20"), ConsistencyLevel.ALL), row(0));
        assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT pk FROM %s.split_elements_sai WHERE s CONTAINS 1 AND s CONTAINS 2"), ConsistencyLevel.ALL), row(0));
        assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT pk FROM %s.split_elements_sai WHERE km CONTAINS KEY 1 AND km CONTAINS 20"), ConsistencyLevel.ALL), row(0));
    }

    @Test
    public void testPartialUpdatesOnUnindexedMapEntriesAfterRepair()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.probe_split_map_unindexed (k int PRIMARY KEY, a int, m map<int, int>) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.probe_split_map_unindexed(a) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.probe_split_map_unindexed(k, a) VALUES (0, 1) USING TIMESTAMP 1"), ConsistencyLevel.ALL);
        CLUSTER.get(1).nodetoolResult("repair", KEYSPACE).asserts().success();

        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s.probe_split_map_unindexed USING TIMESTAMP 2 SET m = m + {1:10} WHERE k = 0"));
        CLUSTER.get(2).executeInternal(withKeyspace("UPDATE %s.probe_split_map_unindexed USING TIMESTAMP 3 SET m = m + {2:20} WHERE k = 0"));

        String select = withKeyspace("SELECT k, a, m FROM %s.probe_split_map_unindexed WHERE a = 1 AND m[1] = 10 AND m[2] = 20 ALLOW FILTERING");
        assertRows(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL), row(0, 1, Map.of(1, 10, 2, 20)));
    }

    @Test
    public void testPartialUpdatesOnUnindexedSetElementsAfterRepair()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.unindexed_set (k int PRIMARY KEY, a int, s set<int>) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.unindexed_set(a) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.unindexed_set(k, a) VALUES (0, 1) USING TIMESTAMP 1"), ConsistencyLevel.ALL);
        CLUSTER.get(1).nodetoolResult("repair", KEYSPACE).asserts().success();

        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s.unindexed_set USING TIMESTAMP 2 SET s = s + {1} WHERE k = 0"));
        CLUSTER.get(2).executeInternal(withKeyspace("UPDATE %s.unindexed_set USING TIMESTAMP 3 SET s = s + {2} WHERE k = 0"));

        assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT k FROM %s.unindexed_set WHERE k = 0"), ConsistencyLevel.ALL), row(0));
        String select = withKeyspace("SELECT k, a, s FROM %s.unindexed_set WHERE a = 1 AND s CONTAINS 1 AND s CONTAINS 2 ALLOW FILTERING");
        assertRows(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL), row(0, 1, Set.of(1, 2)));
    }

    @Test
    public void testPagingPartitionRestrictedQueryWithoutClusteringColumns()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.paging_no_clustering (k int PRIMARY KEY, a int, b int) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.paging_no_clustering(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.paging_no_clustering(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        for (int k = 0; k < 4; k++)
            CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.paging_no_clustering(k, a, b) VALUES (?, 1, 2)"), ConsistencyLevel.ALL, k);

        // Without strict filtering, the partition-restricted query is a range read of the single partition k = 0.
        // Paging it must stop at the end of that partition rather than go on with the rest of the ring.
        String select = withKeyspace("SELECT * FROM %s.paging_no_clustering WHERE k = 0 AND a = 1 AND b = 2 LIMIT 10");
        assertRows(CLUSTER.coordinator(1).executeWithPaging(select, ConsistencyLevel.ALL, 1), row(0, 1, 2));
    }

    @Test
    public void testPagingPartitionRestrictedQueryWithPerPartitionLimit()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.paging_per_partition_limit (k int, c int, a int, b int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.paging_per_partition_limit(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.paging_per_partition_limit(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        for (int k = 0; k < 4; k++)
            for (int c = 0; c < 3; c++)
                CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.paging_per_partition_limit(k, c, a, b) VALUES (?, ?, 1, 2)"), ConsistencyLevel.ALL, k, c);

        // Without strict filtering, the partition-restricted query is a range read of the single partition k = 0.
        // Paging it must stop once the per-partition limit is reached rather than go on with the rest of the ring.
        String select = withKeyspace("SELECT * FROM %s.paging_per_partition_limit WHERE k = 0 AND a = 1 AND b = 2 PER PARTITION LIMIT 1 LIMIT 10");
        assertRows(CLUSTER.coordinator(1).executeWithPaging(select, ConsistencyLevel.ALL, 1), row(0, 0, 1, 2));

        select = withKeyspace("SELECT * FROM %s.paging_per_partition_limit WHERE k = 0 AND a = 1 AND b = 2 PER PARTITION LIMIT 2 LIMIT 10");
        assertRows(CLUSTER.coordinator(1).executeWithPaging(select, ConsistencyLevel.ALL, 1), row(0, 0, 1, 2), row(0, 1, 1, 2));
        assertRows(CLUSTER.coordinator(1).executeWithPaging(select, ConsistencyLevel.ALL, 2), row(0, 0, 1, 2), row(0, 1, 1, 2));

        // GROUP BY queries page the same range read through their own pager.
        select = withKeyspace("SELECT k, c, count(*) FROM %s.paging_per_partition_limit WHERE k = 0 AND a = 1 AND b = 2 GROUP BY k, c PER PARTITION LIMIT 1 LIMIT 10");
        assertRows(CLUSTER.coordinator(1).executeWithPaging(select, ConsistencyLevel.ALL, 1), row(0, 0, 1L));
    }

    @Test
    public void testPagingPartitionRestrictedQueryWithStaticColumn()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.paging_static (k int, c int, s int static, v int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.paging_static(s) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.paging_static(v) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.paging_static(k, s) VALUES (0, 5)"), ConsistencyLevel.ALL);
        for (int c = 0; c < 3; c++)
            CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.paging_static(k, c, v) VALUES (0, ?, 1)"), ConsistencyLevel.ALL, c);

        // An expression on a static column and another expression can't be strictly filtered, so the query is a range
        // read of the single partition k = 0. Paging it must stop once the per-partition limit is reached. As k = 0 is
        // the only partition, going on with the rest of the ring would return the same rows again.
        String select = withKeyspace("SELECT k, c FROM %s.paging_static WHERE k = 0 AND s = 5 AND v = 1 PER PARTITION LIMIT 1 LIMIT 10");
        assertRows(CLUSTER.coordinator(1).executeWithPaging(select, ConsistencyLevel.ALL, 1), row(0, 0));

        select = withKeyspace("SELECT k, c FROM %s.paging_static WHERE k = 0 AND s = 5 AND v = 1 PER PARTITION LIMIT 2 LIMIT 10");
        assertRows(CLUSTER.coordinator(1).executeWithPaging(select, ConsistencyLevel.ALL, 1), row(0, 0), row(0, 1));
        assertRows(CLUSTER.coordinator(1).executeWithPaging(select, ConsistencyLevel.ALL, 2), row(0, 0), row(0, 1));
    }

    @Test
    public void testPagingPartitionRestrictedQueryWithStaticColumnFilter()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.paging_static_filter (k int, c int, s int static, v int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.paging_static_filter(v) USING 'sai'"));
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        for (int k = 0; k < 3; k++)
        {
            CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.paging_static_filter(k, s) VALUES (?, 7)"), ConsistencyLevel.ALL, k);
            for (int c = 0; c < 3; c++)
                CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.paging_static_filter(k, c, v) VALUES (?, ?, 1)"), ConsistencyLevel.ALL, k, c);
        }

        // The same with a filter on the static column instead of an index on it, and other partitions that match.
        String select = withKeyspace("SELECT k, c, s FROM %s.paging_static_filter WHERE k = 0 AND s = 7 AND v = 1 PER PARTITION LIMIT 2 LIMIT 10 ALLOW FILTERING");
        assertRows(CLUSTER.coordinator(1).executeWithPaging(select, ConsistencyLevel.ALL, 1), row(0, 0, 7), row(0, 1, 7));
        assertRows(CLUSTER.coordinator(1).executeWithPaging(select, ConsistencyLevel.ALL, 2), row(0, 0, 7), row(0, 1, 7));
    }

    @AfterClass
    public static void shutDownCluster()
    {
        if (CLUSTER != null)
            CLUSTER.close();
    }

    @Test
    public void testTokenRestrictionWithFullPartitionKey()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.token_single (k int PRIMARY KEY, a int, b int)"));
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.token_composite (k1 int, k2 int, a int, b int, PRIMARY KEY ((k1, k2)))"));
        for (String table : new String[]{ "token_single", "token_composite" })
        {
            CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(a) USING 'sai'"));
            CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(b) USING 'sai'"));
        }
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.token_single(k, a, b) VALUES (0, 1, 2)"), ConsistencyLevel.ALL);
        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.token_composite(k1, k2, a, b) VALUES (0, 0, 1, 2)"), ConsistencyLevel.ALL);

        assertTokenRestrictions("SELECT a FROM %s.token_single WHERE k = 0 AND token(k) ", "token(0)", "token(1)");
        assertTokenRestrictions("SELECT a FROM %s.token_composite WHERE k1 = 0 AND k2 = 0 AND token(k1, k2) ", "token(0, 0)", "token(0, 1)");
    }

    @Test
    public void testEmptyPartitionKey()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.empty_single (k text PRIMARY KEY, a int, b int)"));
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.empty_composite (k1 text, k2 text, a int, b int, PRIMARY KEY ((k1, k2)))"));
        for (String table : new String[]{ "empty_single", "empty_composite" })
        {
            CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(a) USING 'sai'"));
            CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(b) USING 'sai'"));
        }
        SAIUtil.waitForIndexQueryable(CLUSTER, KEYSPACE);

        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.empty_single(k, a, b) VALUES ('key', 1, 2)"), ConsistencyLevel.ALL);
        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.empty_composite(k1, k2, a, b) VALUES ('', '', 1, 2)"), ConsistencyLevel.ALL);
        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.empty_composite(k1, k2, a, b) VALUES ('key', '', 1, 2)"), ConsistencyLevel.ALL);

        for (ConsistencyLevel cl : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.QUORUM })
        {
            assertThatThrownBy(() -> CLUSTER.coordinator(1).execute(withKeyspace("SELECT k FROM %s.empty_single WHERE k = '' AND a = 1 AND b = 2"), cl))
                .hasMessageContaining("Key may not be empty");

            // a composite key isn't empty if its components are
            assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT k1, k2 FROM %s.empty_composite WHERE k1 = '' AND k2 = '' AND a = 1 AND b = 2"), cl), row("", ""));
        }
    }

    private static void assertTokenRestrictions(String select, String token, String otherToken)
    {
        for (ConsistencyLevel cl : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.QUORUM })
        {
            for (String filter : new String[]{ " AND a = 1", " AND a = 1 AND b = 2" })
            {
                for (String matching : new String[]{ "= " + token, ">= " + token, "<= " + token })
                    assertRows(CLUSTER.coordinator(1).execute(withKeyspace(select + matching + filter), cl), row(1));

                for (String notMatching : new String[]{ "> " + token, "< " + token, "= " + otherToken })
                    assertRows(CLUSTER.coordinator(1).execute(withKeyspace(select + notMatching + filter), cl));
            }
        }
    }
}
