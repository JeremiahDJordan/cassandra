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

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.service.StorageProxy;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;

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
        CLUSTER = init(Cluster.build(2).withConfig(config -> config.set("hinted_handoff_enabled", false)
                                                                   .set("sai_non_strict_filtering_enabled", true)
                                                                   .set("partition_denylist_enabled", true)
                                                                   .with(GOSSIP).with(NETWORK)).start());
    }

    @Test
    public void shouldDegradeToUnionOnSingleStatic()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.single_static (pk0 int, ck0 int, ck1 int, s0 int static, v0 int, PRIMARY KEY (pk0, ck0, ck1)) " +
                                          "WITH read_repair = 'NONE' AND CLUSTERING ORDER BY (ck0 ASC, ck1 DESC)"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.single_static(ck0) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.single_static(s0) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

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
    public void testPartialUpdatesWithIN()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.partial_updates_in (k int PRIMARY KEY, a int, b int) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partial_updates_in(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partial_updates_in(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

        // insert a split row
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.partial_updates_in(k, a) VALUES (0, 1)"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.partial_updates_in(k, b) VALUES (0, 2)"));

        String select = withKeyspace("SELECT * FROM %s.partial_updates_in WHERE a = 1 AND b IN (2, 3) ALLOW FILTERING");
        assertRows(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL), row(0, 1, 2));
    }

    @Test
    public void testPartialUpdates()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.partial_updates (k int PRIMARY KEY, a int, b int) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partial_updates(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partial_updates(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

        // insert a split row
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.partial_updates(k, a) VALUES (0, 1) USING TIMESTAMP 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.partial_updates(k, b) VALUES (0, 2) USING TIMESTAMP 2"));

        String select = withKeyspace("SELECT * FROM %s.partial_updates WHERE a = 1 AND b = 2");
        Object[][] initialRows = CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL);
        assertRows(initialRows, row(0, 1, 2));
    }

    @Test
    public void testPartialUpdatesWithINOnNonIndexedColumn()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.partial_updates_in_non_indexed (k int PRIMARY KEY, a int, b int) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partial_updates_in_non_indexed(a) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

        // insert a split row
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.partial_updates_in_non_indexed(k, a) VALUES (0, 1)"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.partial_updates_in_non_indexed(k, b) VALUES (0, 2)"));

        String select = withKeyspace("SELECT * FROM %s.partial_updates_in_non_indexed WHERE a = 1 AND b IN (2, 3) ALLOW FILTERING");
        assertRows(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL), row(0, 1, 2));
    }

    @Test
    public void testShortReadWithinPartition()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.short_read_within_partition (k int, c int, a int, b int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.short_read_within_partition(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.short_read_within_partition(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

        // a row that each replica may match but that doesn't match once reconciled
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.short_read_within_partition(k, c, a, b) VALUES (0, 0, 1, 3) USING TIMESTAMP 3"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.short_read_within_partition(k, c, b) VALUES (0, 0, 2) USING TIMESTAMP 2"));

        // a split row that matches once reconciled
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.short_read_within_partition(k, c, a) VALUES (0, 1, 1) USING TIMESTAMP 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.short_read_within_partition(k, c, b) VALUES (0, 1, 2) USING TIMESTAMP 2"));

        String select = withKeyspace("SELECT * FROM %s.short_read_within_partition WHERE a = 1 AND b = 2 LIMIT 1");
        assertRows(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL), row(0, 1, 1, 2));
        select = withKeyspace("SELECT * FROM %s.short_read_within_partition WHERE k = 0 AND a = 1 AND b = 2 LIMIT 1");
        assertRows(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL), row(0, 1, 1, 2));
    }

    @Test
    public void testPagingWithPartitionKey()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.paging_pk (k int, c int, a int, b int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.paging_pk(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.paging_pk(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

        // split rows
        for (int k = 0; k < 3; k++)
        {
            for (int c = 0; c < 2; c++)
            {
                CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.paging_pk(k, c, a) VALUES (?, ?, 1)"), k, c);
                CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.paging_pk(k, c, b) VALUES (?, ?, 2)"), k, c);
            }
        }

        String select = withKeyspace("SELECT k, c FROM %s.paging_pk WHERE k = 1 AND a = 1 AND b = 2");
        assertRows(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL), row(1, 0), row(1, 1));
        select = withKeyspace("SELECT k, c FROM %s.paging_pk WHERE k = 1 AND a = 1 AND b = 2 PER PARTITION LIMIT 1");
        assertRows(CLUSTER.coordinator(1).executeWithPaging(select, ConsistencyLevel.ALL, 1), row(1, 0));
        select = withKeyspace("SELECT k, c FROM %s.paging_pk WHERE k = 1 AND a = 1 AND b = 2");
        assertRows(CLUSTER.coordinator(1).executeWithPaging(select, ConsistencyLevel.ALL, 1), row(1, 0), row(1, 1));
    }

    @Test
    public void testPartialUpdatesOnNonIndexedColumns()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.partial_updates_non_indexed_columns (k int PRIMARY KEY, a int, b int, c int) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partial_updates_non_indexed_columns(a) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.partial_updates_non_indexed_columns(k, a) VALUES (0, 1) USING TIMESTAMP 1"), ConsistencyLevel.ALL);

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
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);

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
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);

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
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);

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
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);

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
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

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
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);

        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.no_srp_at_limit(k, c, a) VALUES (0, 2, 1) USING TIMESTAMP 5"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.no_srp_at_limit(k, c, a) VALUES (0, 3, 1) USING TIMESTAMP 6"));

        long srpRequestsBefore = shortReadProtectionRequests("no_srp_at_limit");

        String select = withKeyspace("SELECT * FROM %s.no_srp_at_limit WHERE k = 0 AND a = 1 LIMIT 1");
        Object[][] initialRows = CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL);
        assertRows(initialRows, row(0, 2, 1));

        long srpRequestsAfter = shortReadProtectionRequests("no_srp_at_limit");
        assertEquals(srpRequestsBefore, srpRequestsAfter);
    }

    @Test
    public void testNecessaryShortRead()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.necessary_short_read (k int, c int, a int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.necessary_short_read(a) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);

        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.necessary_short_read(k, c, a) VALUES (0, 2, 1) USING TIMESTAMP 5"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.necessary_short_read(k, c, a) VALUES (0, 2, 2) USING TIMESTAMP 6"));

        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.necessary_short_read(k, c, a) VALUES (0, 3, 1) USING TIMESTAMP 7"));
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.necessary_short_read(k, c, a) VALUES (0, 3, 2) USING TIMESTAMP 8"));

        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.necessary_short_read(k, c, a) VALUES (0, 4, 1) USING TIMESTAMP 9"));

        long srpRequestsBefore = shortReadProtectionRequests("necessary_short_read");

        String select = withKeyspace("SELECT * FROM %s.necessary_short_read WHERE k = 0 AND a = 1 LIMIT 1");
        Object[][] initialRows = CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL);
        assertRows(initialRows, row(0, 4, 1));

        long srpRequestsAfter = shortReadProtectionRequests("necessary_short_read");
        assertEquals(srpRequestsBefore + 2L, srpRequestsAfter);
    }

    @Test
    public void testNoShortReadAtLimitOverPartitions()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.no_srp_over_partitions (k int, c int, a int, b int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.no_srp_over_partitions(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.no_srp_over_partitions(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

        // The same rows on both replicas, all of them match
        for (int k = 0; k < 4; k++)
            for (int c = 0; c < 10; c++)
                CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.no_srp_over_partitions(k, c, a, b) VALUES (?, ?, 1, 2)"), ConsistencyLevel.ALL, k, c);

        // The rows both replicas return fill the limit, so neither replica is asked for the rest of the partition,
        // with a filter on one column (a = 1) or two (a = 1 AND b = 2).
        for (String filter : new String[]{ "a = 1", "a = 1 AND b = 2" })
        {
            String select = withKeyspace("SELECT k, c FROM %s.no_srp_over_partitions WHERE " + filter + " LIMIT 2");
            long srpRequestsBefore = shortReadProtectionRequests("no_srp_over_partitions");
            assertRows(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL), row(1, 0), row(1, 1));
            assertEquals(select, srpRequestsBefore, shortReadProtectionRequests("no_srp_over_partitions"));

            select = withKeyspace("SELECT k, c FROM %s.no_srp_over_partitions WHERE " + filter);
            for (int pageSize = 1; pageSize <= 10; pageSize++)
            {
                srpRequestsBefore = shortReadProtectionRequests("no_srp_over_partitions");
                Iterator<Object[]> pagedRows = CLUSTER.coordinator(1).executeWithPaging(select, ConsistencyLevel.ALL, pageSize);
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
    }

    @Test
    public void testNecessaryShortReadWithinPartition()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.necessary_short_read_within_partition (k int, c int, a int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.necessary_short_read_within_partition(a) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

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
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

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
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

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
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);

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
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

        // the elements of a non-frozen collection are separate cells, so each replica only holds part of the collection
        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s.split_elements_sai SET m = m + {1:10}, km = km + {1:10}, s = s + {1} WHERE pk = 0"));
        CLUSTER.get(2).executeInternal(withKeyspace("UPDATE %s.split_elements_sai SET m = m + {2:20}, km = km + {2:20}, s = s + {2} WHERE pk = 0"));

        // several element restrictions on one column must be evaluated against the merged collection
        assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT pk FROM %s.split_elements_sai WHERE m[1] = 10 AND m[2] = 20"), ConsistencyLevel.ALL), row(0));
        assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT pk FROM %s.split_elements_sai WHERE s CONTAINS 1 AND s CONTAINS 2"), ConsistencyLevel.ALL), row(0));
        assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT pk FROM %s.split_elements_sai WHERE km CONTAINS KEY 1 AND km CONTAINS 20"), ConsistencyLevel.ALL), row(0));
    }

    @Test
    public void testPartialUpdatesWithNonStrictFilteringDisabled()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.strict_filtering (k int, c int, a int, b int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.strict_filtering(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.strict_filtering(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

        // insert a split row
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s.strict_filtering(k, c, a) VALUES (0, 0, 1) USING TIMESTAMP 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.strict_filtering(k, c, b) VALUES (0, 0, 2) USING TIMESTAMP 2"));

        String select = withKeyspace("SELECT * FROM %s.strict_filtering WHERE a = 1 AND b = 2");
        String selectInPartition = withKeyspace("SELECT * FROM %s.strict_filtering WHERE k = 0 AND a = 1 AND b = 2");

        // each replica intersects the restrictions on its own data
        setNonStrictFilteringEnabled(false);
        try
        {
            assertRows(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL));
            assertRows(CLUSTER.coordinator(1).execute(selectInPartition, ConsistencyLevel.ALL));
        }
        finally
        {
            setNonStrictFilteringEnabled(true);
        }

        assertRows(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL), row(0, 0, 1, 2));
        assertRows(CLUSTER.coordinator(1).execute(selectInPartition, ConsistencyLevel.ALL), row(0, 0, 1, 2));
    }

    @Test
    public void testPagingStateOfSinglePartitionRead()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.single_partition_paging (k int, c int, a int, b int, PRIMARY KEY (k, c))"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.single_partition_paging(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.single_partition_paging(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

        for (int c = 0; c < 3; c++)
            CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.single_partition_paging(k, c, a, b) VALUES (0, ?, 1, 2)"), ConsistencyLevel.ALL, c);

        // the first page is a single-partition read, the next ones are range reads of the partition
        String select = withKeyspace("SELECT c FROM %s.single_partition_paging WHERE k = 0 AND a = 1 AND b = 2");
        Iterator<Object[]> rows;
        CLUSTER.get(1).runOnInstance(() -> DatabaseDescriptor.setSaiNonStrictFilteringEnabled(false));
        try
        {
            rows = CLUSTER.coordinator(1).executeWithPaging(select, ConsistencyLevel.ALL, 1);
            assertEquals(0, rows.next()[0]);
        }
        finally
        {
            CLUSTER.get(1).runOnInstance(() -> DatabaseDescriptor.setSaiNonStrictFilteringEnabled(true));
        }
        assertRows(rows, row(1), row(2));
    }

    @Test
    public void testLegacyIndexQueryWithPartitionKey()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.legacy_index (k int, c int, a int, b int, PRIMARY KEY (k, c))"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.legacy_index(a) USING 'legacy_local_table'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.legacy_index(b) USING 'legacy_local_table'"));

        for (int c = 0; c < 2; c++)
            CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.legacy_index(k, c, a, b) VALUES (0, ?, 1, 2)"), ConsistencyLevel.ALL, c);

        // queries of other indexes than SAI keep single-partition reads
        long rangeReadsBefore = rangeReads("legacy_index");
        String select = withKeyspace("SELECT c FROM %s.legacy_index WHERE k = 0 AND a = 1 AND b = 2 ALLOW FILTERING");
        assertRows(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL), row(0), row(1));
        assertRows(CLUSTER.coordinator(1).executeWithPaging(select, ConsistencyLevel.ALL, 1), row(0), row(1));
        assertEquals(rangeReadsBefore, rangeReads("legacy_index"));
    }

    @Test
    public void testSinglePartitionReadsWithPartitionKey()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.single_partition_reads (k int, c int, st int static, a int, b int, s set<int>, PRIMARY KEY (k, c))"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.single_partition_reads(st) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.single_partition_reads(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.single_partition_reads(b) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.single_partition_reads(s) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.single_partition_reads(k, c, st, a, b, s) VALUES (0, 0, 1, 1, 2, {1, 2})"), ConsistencyLevel.ALL);

        // disjunctions, which each replica that has the latest value of a cell matches, disjunctions with a static
        // column, and serial reads keep single-partition reads
        long rangeReadsBefore = rangeReads("single_partition_reads");
        assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT c FROM %s.single_partition_reads WHERE k = 0 AND (a = 1 OR b = 5)"), ConsistencyLevel.ALL), row(0));
        assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT c FROM %s.single_partition_reads WHERE k = 0 AND (s CONTAINS 1 OR s CONTAINS 5)"), ConsistencyLevel.ALL), row(0));
        assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT c FROM %s.single_partition_reads WHERE k = 0 AND (st = 1 OR a = 5)"), ConsistencyLevel.ALL), row(0));
        String intersection = withKeyspace("SELECT c FROM %s.single_partition_reads WHERE k = 0 AND a = 1 AND b = 2");
        assertRows(CLUSTER.coordinator(1).execute(intersection, ConsistencyLevel.SERIAL), row(0));
        assertRows(CLUSTER.coordinator(1).execute(intersection, ConsistencyLevel.LOCAL_SERIAL), row(0));
        assertEquals(rangeReadsBefore, rangeReads("single_partition_reads"));

        assertRows(CLUSTER.coordinator(1).execute(intersection, ConsistencyLevel.ALL), row(0));
        assertEquals(rangeReadsBefore + 1, rangeReads("single_partition_reads"));
    }

    @Test
    public void testDenylistedPartition()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.denylisted (k int, c int, a int, b int, PRIMARY KEY (k, c))"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.denylisted(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.denylisted(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

        for (int k = 0; k < 2; k++)
            CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.denylisted(k, c, a, b) VALUES (?, 0, 1, 2)"), ConsistencyLevel.ALL, k);
        assertTrue(CLUSTER.get(1).callOnInstance(() -> StorageProxy.instance.denylistKey(KEYSPACE, "denylisted", "0")));

        String select = withKeyspace("SELECT k FROM %s.denylisted WHERE k = ? AND a = 1 AND b = 2");
        assertThatThrownBy(() -> CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL, 0))
        .hasMessageContaining("Unable to read denylisted partition");
        assertRows(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL, 1), row(1));
    }

    @Test
    public void testReadRepairWithPartitionKey()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.read_repair_pk (k int, c int, a int, b int, v int, PRIMARY KEY (k, c)) WITH read_repair = 'BLOCKING'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.read_repair_pk(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.read_repair_pk(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.read_repair_pk(k, c, a, b, v) VALUES (0, 0, 1, 2, 1) USING TIMESTAMP 1"), ConsistencyLevel.ALL);
        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s.read_repair_pk USING TIMESTAMP 2 SET v = 2 WHERE k = 0 AND c = 0"));

        String select = withKeyspace("SELECT v FROM %s.read_repair_pk WHERE k = 0 AND a = 1 AND b = 2");
        assertRows(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL), row(2));
        assertRows(CLUSTER.get(2).executeInternal(withKeyspace("SELECT v FROM %s.read_repair_pk WHERE k = 0 AND c = 0")), row(2));
    }

    @Test
    public void testAnalyzedMatchWithoutTerms()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.analyzed_no_terms (k int PRIMARY KEY, a int, v text)"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.analyzed_no_terms(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.analyzed_no_terms(v) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.analyzed_no_terms(k, a, v) VALUES (0, 1, 'hello')"), ConsistencyLevel.ALL);

        assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT k FROM %s.analyzed_no_terms WHERE a = 1 AND v : ''"), ConsistencyLevel.ALL));
        assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT k FROM %s.analyzed_no_terms WHERE a = 1 AND v : 'hello'"), ConsistencyLevel.ALL), row(0));
    }

    @Test
    public void testRangeTombstoneWithStaticMatch()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.static_range_tombstone (k int, c int, s int static, b int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.static_range_tombstone(s) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

        // node 2 has a row that node 1 deletes with a range tombstone, node 1 has the matching static value
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s.static_range_tombstone(k, c, b) VALUES (0, 1, 2) USING TIMESTAMP 1"));
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s.static_range_tombstone USING TIMESTAMP 2 WHERE k = 0 AND c >= 1"));
        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s.static_range_tombstone USING TIMESTAMP 3 SET s = 1 WHERE k = 0"));

        assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT * FROM %s.static_range_tombstone WHERE s = 1 AND b = 2 ALLOW FILTERING"), ConsistencyLevel.ALL));
        assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT * FROM %s.static_range_tombstone WHERE k = 0 AND s = 1 AND b = 2 ALLOW FILTERING"), ConsistencyLevel.ALL));
    }

    private static void setNonStrictFilteringEnabled(boolean enabled)
    {
        CLUSTER.forEach(instance -> instance.runOnInstance(() -> DatabaseDescriptor.setSaiNonStrictFilteringEnabled(enabled)));
    }

    private static long rangeReads(String table)
    {
        return CLUSTER.get(1).callOnInstance(() -> Keyspace.open(KEYSPACE).getColumnFamilyStore(table).metric.coordinatorScanLatency.tableOrKeyspaceTimer().getCount());
    }

    @AfterClass
    public static void shutDownCluster()
    {
        if (CLUSTER != null)
            CLUSTER.close();
    }
}
