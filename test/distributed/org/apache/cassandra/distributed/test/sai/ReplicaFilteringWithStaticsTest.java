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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Set;

import com.google.common.collect.Iterators;

import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.distributed.test.cql3.MultiNodeTableWalkWithoutReadRepairTest;

import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.Assume.assumeTrue;

@RunWith(Parameterized.class)
public class ReplicaFilteringWithStaticsTest extends TestBaseImpl
{
    private static Cluster CLUSTER;

    @Parameterized.Parameter
    public boolean nonStrict;

    @Parameterized.Parameters(name = "nonStrict={0}")
    public static Collection<Object[]> parameters()
    {
        return SAIUtil.nonStrictReplicaFilteringModes();
    }

    @BeforeClass
    public static void setUpCluster() throws IOException
    {
        CLUSTER = init(Cluster.build(3).withConfig(config -> config.set("hinted_handoff_enabled", false).with(GOSSIP).with(NETWORK)).start());
    }

    @Test
    public void testRowFilterDeletePurging()
    {
        testRowFilterDeletePurging(false);
    }

    @Test
    public void testRowFilterDeletePurgingSAI()
    {
        testRowFilterDeletePurging(true);
    }

    /**
     * Originally discovered by {@link MultiNodeTableWalkWithoutReadRepairTest} with seed 6640281155419111674
     */
    public void testRowFilterDeletePurging(boolean sai)
    {
        String table = "row_filtering_delete_purging" + (sai ? "_sai" : "");

        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk0 double, ck0 boolean, s0 ascii static, v0 ascii, " +
                                          "PRIMARY KEY (pk0, ck0)) WITH CLUSTERING ORDER BY (ck0 DESC) AND read_repair = 'NONE'"));
        disableCompaction(CLUSTER, KEYSPACE, table);

        if (sai)
        {
            CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(s0) USING 'sai'"));
            SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);
        }

        CLUSTER.get(3).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 1 SET s0='foo', v0='c' WHERE  pk0 = 2.9 AND  ck0 IN (false, true)"));
        
        // This delete must be resolved by RFP to eliminate the row with ck0 = true from node 3:
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE  pk0 = 2.9 AND  ck0 = true"));
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, ck0, s0, v0) VALUES (2.9, false, 'bar', 'xyz') USING TIMESTAMP 3"));

        String select = withKeyspace("SELECT ck0 FROM %s." + table + " WHERE s0 = 'bar' ALLOW FILTERING");
        assertRows(CLUSTER.coordinator(1).executeWithPaging(select, ALL, 100), row(false));
    }

    @Test
    public void testStaticMatchWithPartitionDelete()
    {
        testStaticMatchWithPartitionDelete(false);
    }

    @Test
    public void testStaticMatchWithPartitionDeleteSAI()
    {
        testStaticMatchWithPartitionDelete(true);
    }

    public void testStaticMatchWithPartitionDelete(boolean sai)
    {
        String table = "static_and_delete" + (sai ? "_sai" : "");
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk0 boolean, ck0 ascii, s1 tinyint static, v0 boolean, PRIMARY KEY (pk0, ck0)) " +
                                          "WITH CLUSTERING ORDER BY (ck0 ASC) AND read_repair = 'NONE'"));

        if (sai)
        {
            CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(s1) USING 'sai'"));
            SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);
        }

        CLUSTER.get(3).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 1 SET v0 = false WHERE pk0 = true AND ck0 = 'D'"));
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk0 = true"));

        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, ck0, s1, v0) VALUES (true, 'G', -114, true) USING TIMESTAMP 3"));
        CLUSTER.get(3).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, ck0) VALUES (true, 'F') USING TIMESTAMP 4"));
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, ck0, s1, v0) VALUES (true, 'C', 17, true) USING TIMESTAMP 5"));

        // This update to the static column creates matches across all previously written live rows in the partition.
        // When RFP sees the unresolved static row, it must read enough data from the silent replicas at nodes 1 and 3
        // to find all potential matches. With a page size of 1, reading only 1 row from node 3 will return the row at
        // ck = 'D', as the partition delete never made it to node 3. This means we'll ignore the live result node 3 has
        // at ck = 'F', because node 1 will produce a result at ck = 'G', and that determines the next paging cursor.
        CLUSTER.get(2).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 6 SET s1 = 1, v0 = false WHERE pk0 = true AND ck0 = 'A'"));

        String select = withKeyspace("SELECT ck0 FROM %s." + table + " WHERE s1 = 1" + (sai ? "" : " ALLOW FILTERING" ));
        assertRows(CLUSTER.coordinator(1).executeWithPaging(select, ALL, 1), row("A"), row("C"), row("F"), row("G"));
    }

    @Test
    public void testDisjunctionAcrossStaticAndRegularColumns()
    {
        testDisjunctionAcrossStaticAndRegularColumns(false);
    }

    @Test
    public void testDisjunctionAcrossStaticAndRegularColumnsSAI()
    {
        testDisjunctionAcrossStaticAndRegularColumns(true);
    }

    public void testDisjunctionAcrossStaticAndRegularColumns(boolean sai)
    {
        String table = "static_or_regular" + (sai ? "_sai" : "");
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk int, ck int, s int static, v int, PRIMARY KEY (pk, ck)) WITH read_repair = 'NONE'"));
        disableCompaction(CLUSTER, KEYSPACE, table);

        if (sai)
        {
            CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(s) USING 'sai'"));
            CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(v) USING 'sai'"));
            SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);
        }

        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s." + table + " (pk, ck, s, v) VALUES (1, 1, 1, 10)"), ALL);
        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s." + table + " (pk, ck, s, v) VALUES (2, 1, 2, 20)"), ALL);
        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s." + table + " (pk, ck, v) VALUES (2, 2, 10)"), ALL);
        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s." + table + " (pk, ck, s, v) VALUES (3, 1, 3, 30)"), ALL);

        // Only one replica knows that this row now matches, and only another one that its partition doesn't match anymore
        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP " + (Long.MAX_VALUE / 2) + " SET v = 40 WHERE pk = 3 AND ck = 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP " + (Long.MAX_VALUE / 2) + " SET s = 9 WHERE pk = 1"));

        String filtering = sai ? "" : " ALLOW FILTERING";

        // A row matches with no match of its static row, so the filter at the coordinator must not drop its partition.
        assertRows(CLUSTER.coordinator(1).executeWithPaging(withKeyspace("SELECT pk, ck FROM %s." + table + " WHERE s = 8 OR v = 20" + filtering), ALL, 1),
                   row(2, 1));
        assertRows(CLUSTER.coordinator(1).executeWithPaging(withKeyspace("SELECT pk, ck FROM %s." + table + " WHERE s = 2 OR v = 40" + filtering), ALL, 1),
                   row(2, 1), row(2, 2), row(3, 1));
        // Both conditions of a branch must match.
        assertRows(CLUSTER.coordinator(1).executeWithPaging(withKeyspace("SELECT pk, ck FROM %s." + table + " WHERE (s = 1 AND v = 10) OR v = 20" + filtering), ALL, 1),
                   row(2, 1));
        // A row can't match taking a condition from each branch: (2, 2) has s = 2 and v = 10.
        assertRows(CLUSTER.coordinator(1).executeWithPaging(withKeyspace("SELECT pk, ck FROM %s." + table + " WHERE (s = 1 AND v = 10) OR (s = 2 AND v = 20)" + filtering), ALL, 1),
                   row(2, 1));
    }

    @Test
    public void testDisjunctionMatchedByEachReplicaButNotMerged()
    {
        testDisjunctionMatchedByEachReplicaButNotMerged(false);
    }

    @Test
    public void testDisjunctionMatchedByEachReplicaButNotMergedSAI()
    {
        testDisjunctionMatchedByEachReplicaButNotMerged(true);
    }

    /**
     * Rows that match a different branch in each replica and neither once merged, among rows that match everywhere.
     */
    public void testDisjunctionMatchedByEachReplicaButNotMerged(boolean sai)
    {
        String table = "static_or_merged_mismatch" + (sai ? "_sai" : "");
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk int, ck int, s int static, v int, PRIMARY KEY (pk, ck)) WITH read_repair = 'NONE'"));
        disableCompaction(CLUSTER, KEYSPACE, table);

        if (sai)
        {
            CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(s) USING 'sai'"));
            CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(v) USING 'sai'"));
            SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);
        }

        for (int pk = 0; pk < 20; pk++)
        {
            if (pk % 2 == 0)
            {
                // s = 2 and v = 2 in a replica, s = 1 and v = 1 in the others, s = 1 and v = 2 merged
                CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk, ck, s, v) VALUES (?, 1, 2, 2) USING TIMESTAMP 2"), pk);
                for (int node = 2; node <= 3; node++)
                {
                    CLUSTER.get(node).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 3 SET s = 1 WHERE pk = ?"), pk);
                    CLUSTER.get(node).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk, ck, v) VALUES (?, 1, 1) USING TIMESTAMP 1"), pk);
                }
            }
            else
            {
                CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s." + table + " (pk, ck, s, v) VALUES (?, 1, 1, 1)"), ALL, pk);
            }
        }

        String filtering = sai ? "" : " ALLOW FILTERING";
        String select = withKeyspace("SELECT pk FROM %s." + table + " WHERE (s = 1 AND v = 1) OR (s = 2 AND v = 2)");
        assertThat(CLUSTER.coordinator(1).execute(select + filtering, ALL).length).isEqualTo(10);
        assertThat(CLUSTER.coordinator(1).execute(select + " LIMIT 10" + filtering, ALL).length).isEqualTo(10);
        for (int pageSize : new int[]{ 1, 3 })
            assertThat(Iterators.size(CLUSTER.coordinator(1).executeWithPaging(select + filtering, ALL, pageSize))).isEqualTo(10);
    }

    @Test
    public void testDisjunctionWithStaticMatchAndDeadRows()
    {
        testDisjunctionWithStaticMatchAndDeadRows(false);
    }

    @Test
    public void testDisjunctionWithStaticMatchAndDeadRowsSAI()
    {
        testDisjunctionWithStaticMatchAndDeadRows(true);
    }

    /**
     * A static row that matches in a replica, whose rows are dead or shadowed in other replicas.
     */
    public void testDisjunctionWithStaticMatchAndDeadRows(boolean sai)
    {
        String table = "static_or_dead_rows" + (sai ? "_sai" : "");
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk int, ck int, s int static, v int, PRIMARY KEY (pk, ck)) WITH read_repair = 'NONE'"));
        disableCompaction(CLUSTER, KEYSPACE, table);

        if (sai)
        {
            CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(s) USING 'sai'"));
            CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(v) USING 'sai'"));
            SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);
        }

        // the static row matches and the only row is dead
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk, ck, s, v) VALUES (1, 1, 1, 10) USING TIMESTAMP 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk = 1 AND ck = 1"));
        // the same with a range tombstone, and a live row that only another replica has
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk, ck, s, v) VALUES (2, 1, 1, 10) USING TIMESTAMP 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk = 2 AND ck > 0"));
        CLUSTER.get(3).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk, ck, v) VALUES (2, 2, 30) USING TIMESTAMP 3"));
        // neither the static row nor the row match anymore
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk, ck, s, v) VALUES (3, 1, 1, 10) USING TIMESTAMP 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk = 3"));
        CLUSTER.get(3).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk, s) VALUES (3, 2) USING TIMESTAMP 3"));

        String select = withKeyspace("SELECT pk, ck, s FROM %s." + table + " WHERE s = 1 OR v = 10" + (sai ? "" : " ALLOW FILTERING"));
        for (int pageSize : new int[]{ 1, 100 })
            assertRows(CLUSTER.coordinator(1).executeWithPaging(select, ALL, pageSize), row(1, null, 1), row(2, 2, 1));

        // all the branches need a row
        select = withKeyspace("SELECT pk, ck, s FROM %s." + table + " WHERE (s = 1 AND v = 10) OR v = 99" + (sai ? "" : " ALLOW FILTERING"));
        assertRows(CLUSTER.coordinator(1).executeWithPaging(select, ALL, 100));
    }

    @Test
    public void testDisjunctionWithoutStaticMatchAndDeadRows()
    {
        testDisjunctionWithoutStaticMatchAndDeadRows(false);
    }

    @Test
    public void testDisjunctionWithoutStaticMatchAndDeadRowsSAI()
    {
        testDisjunctionWithoutStaticMatchAndDeadRows(true);
    }

    /**
     * Static rows that don't match, in partitions whose only row is dead but has the clustering that the query looks for.
     */
    public void testDisjunctionWithoutStaticMatchAndDeadRows(boolean sai)
    {
        String table = "no_static_or_dead_rows" + (sai ? "_sai" : "");
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk int, ck int, s int static, v int, PRIMARY KEY (pk, ck)) WITH read_repair = 'NONE'"));
        disableCompaction(CLUSTER, KEYSPACE, table);

        if (sai)
        {
            CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(s) USING 'sai'"));
            CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(ck) USING 'sai'"));
            SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);
        }

        for (int pk = 0; pk < 10; pk++)
        {
            // only a replica has the live row
            CLUSTER.get(3).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk, ck, s, v) VALUES (?, 1, 6, 1) USING TIMESTAMP 1"), pk);
            for (int node = 1; node <= 2; node++)
            {
                CLUSTER.get(node).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk, s) VALUES (?, 6) USING TIMESTAMP 1"), pk);
                CLUSTER.get(node).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk = ? AND ck = 1"), pk);
            }
        }
        for (int pk = 10; pk < 15; pk++)
            CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s." + table + " (pk, ck, v) VALUES (?, 1, 1)"), ALL, pk);

        String select = withKeyspace("SELECT pk FROM %s." + table + " WHERE ck = 1 OR s = 5" + (sai ? "" : " ALLOW FILTERING"));
        for (int pageSize : new int[]{ 1, 3, 100 })
            assertThat(Iterators.size(CLUSTER.coordinator(1).executeWithPaging(select, ALL, pageSize))).isEqualTo(5);
        assertThat(CLUSTER.coordinator(1).execute(select.replace(" ALLOW FILTERING", "") + " LIMIT 3" + (sai ? "" : " ALLOW FILTERING"), ALL).length).isEqualTo(3);
    }

    @Test
    public void testMissingStaticRowWithNonStaticExpression()
    {
        testMissingStaticRowWithNonStaticExpression(false);
    }

    @Test
    public void testMissingStaticRowWithNonStaticExpressionSAI()
    {
        testMissingStaticRowWithNonStaticExpression(true);
    }
    
    public void testMissingStaticRowWithNonStaticExpression(boolean sai)
    {
        String table = "single_predicate" + (sai ? "_sai" : "");
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk0 int, ck0 int, ck1 int, s0 int static, s1 int static, v0 int, PRIMARY KEY (pk0, ck0, ck1)) " +
                                          "WITH CLUSTERING ORDER BY (ck0 ASC, ck1 DESC) AND read_repair = 'NONE'"));

        if (sai)
        {
            CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(ck1) USING 'sai'"));
            SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);
        }

        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, ck0, ck1, s0, s1, v0) " +
                                                    "VALUES (0, 1, 2, 3, 4, 5) USING TIMESTAMP 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("UPDATE %s." + table + "  USING TIMESTAMP 2 SET s0 = 6, s1 = 7, v0 = 8 " +
                                                    "WHERE  pk0 = 0 AND ck0 = 9 AND ck1 = 10"));

        // Node 2 will not produce a match for the static row. Make sure that replica filtering protection does not
        // fetch the entire partition, which could let non-matching rows slip through combined with the fact that we 
        // don't post-filter at the coordinator with no regular column predicates in the query.
        String select = withKeyspace("SELECT pk0, ck0, ck1, s0, s1 FROM %s." + table + " WHERE ck1 = 2" + (sai ? "" : " ALLOW FILTERING"));
        assertRows(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL), row(0, 1, 2, 6, 7));
    }

    @Test
    public void testRangeTombstoneWithStaticSAI()
    {
        testRangeTombstoneWithStatic(true, false);
    }

    @Test
    public void testRangeTombstoneWithStatic()
    {
        testRangeTombstoneWithStatic(false, false);
    }

    @Test
    public void testRangeTombstoneWithStaticDisjunctionSAI()
    {
        testRangeTombstoneWithStatic(true, true);
    }

    @Test
    public void testRangeTombstoneWithStaticDisjunction()
    {
        testRangeTombstoneWithStatic(false, true);
    }

    private void testRangeTombstoneWithStatic(boolean sai, boolean disjunction)
    {
        String table = "range_tombstone_with_static" + (sai ? "_sai" : "") + (disjunction ? "_or" : "");
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk0 int, ck0 boolean, ck1 double, s1 int static, v0 boolean," + " PRIMARY KEY (pk0, ck0, ck1)) WITH read_repair = 'NONE'"));
        disableCompaction(CLUSTER, KEYSPACE, table);

        if (sai)
        {
            CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(s1) USING 'sai'"));
            CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(v0) USING 'sai'"));
            SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);
        }

        // Node 3 gets a row at ck0=false with an old s1 value. This will be locally live but globally dead once the range tombstone on node 2 is considered.
        CLUSTER.get(3).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, ck0, ck1, s1, v0) VALUES (1, false, 1.0, 99, false) USING TIMESTAMP 1"));

        // Node 2 gets a range tombstone covering all rows (ck0 is boolean, <= true covers everything). Nodes 1 and 3 never receive this.
        CLUSTER.get(2).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk0 = 1 AND ck0 <= true"));

        // Node 2 also gets a new surviving row at ck0=true with a new s1 value. This is the only row that should be visible after reconciliation.
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, ck0, ck1, s1, v0) VALUES (1, true, 5.0, 42, true) USING TIMESTAMP 3"));

        // The query on s1=42 should return only the single surviving row, and the first pass input to RFP get exactly that.
        // However, since there is an unresolved static, RFP completion reads for nodes 1 and 3 must read the entire partition.
        // This returns the rows written before the deletion, which never arrived there. If the range tombstone from
        // node 2 is not included in the first pass query, it will not be available to shadow the logically deleted rows.
        String where = disjunction ? "s1 = 42 OR v0 = true" : "s1 = 42";
        String select = withKeyspace("SELECT ck0, ck1 FROM %s." + table + " WHERE " + where + (sai ? "" : " ALLOW FILTERING"));
        assertRows(CLUSTER.coordinator(1).executeWithPaging(select, ALL, 1), row(true, 5.0));
    }

    /**
     * The range tombstones of a partition before, between and after its matching rows, and those of a partition whose
     * matching rows were all deleted, shadow the rows of a replica that missed them when a small limit or page size has
     * SAI read the partition in several batches of keys.
     */
    @Test
    public void testRangeTombstonesAroundMatchesWithSmallLimitSAI()
    {
        String table = "range_tombstones_around_matches_sai";
        createTableWithStaticAndRegularIndexes(table);

        // Every node gets the rows and an old static value. Node 3 misses the range deletions and the new static value,
        // so it doesn't match, and RFP completion reads its whole partition. The other partitions match st = 5 but not
        // v = 1, so that the query reads the keys of the rows of partition 1.
        List<Integer> clusterings = new ArrayList<>();
        for (int ck = 1; ck <= 150; ck++)
            clusterings.add(ck);
        clusterings.addAll(Arrays.asList(200, 201, 202, 203, 204, 210, 211, 212, 213, 214));
        for (int node = 1; node <= 3; node++)
        {
            CLUSTER.get(node).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 1 SET st = 4 WHERE pk = 1"));
            for (int pk = 100; pk < 600; pk++)
                CLUSTER.get(node).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk, ck, st, v) VALUES (?, 1, 5, 2) USING TIMESTAMP 1"), pk);
            for (int ck : clusterings)
                CLUSTER.get(node).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk, ck, v) VALUES (1, ?, 1) USING TIMESTAMP 1"), ck);
        }
        for (int node = 1; node <= 2; node++)
        {
            CLUSTER.get(node).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk = 1 AND ck <= 150"));
            CLUSTER.get(node).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk = 1 AND ck > 200 AND ck < 210"));
            CLUSTER.get(node).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk = 1 AND ck > 210"));
            CLUSTER.get(node).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 3 SET st = 5 WHERE pk = 1"));
        }

        String select = withKeyspace("SELECT ck FROM %s." + table + " WHERE st = 5 AND v = 1");
        for (int coordinator = 1; coordinator <= 3; coordinator++)
        {
            for (ConsistencyLevel cl : new ConsistencyLevel[]{ ConsistencyLevel.QUORUM, ALL })
            {
                for (int pageSize : new int[]{ 1, 2, 100 })
                {
                    assertRows(CLUSTER.coordinator(coordinator).executeWithPaging(select + " LIMIT 1", cl, pageSize), row(200));
                    assertRows(CLUSTER.coordinator(coordinator).executeWithPaging(select + " LIMIT 2", cl, pageSize), row(200), row(210));
                    assertRows(CLUSTER.coordinator(coordinator).executeWithPaging(select, cl, pageSize), row(200), row(210));
                }
            }
        }

        // A partition whose rows matching v = 1 were all deleted on nodes 1 and 2, among rows that don't match.
        String deleted = "range_tombstones_without_matches_sai";
        createTableWithStaticAndRegularIndexes(deleted);
        for (int node = 1; node <= 3; node++)
        {
            CLUSTER.get(node).executeInternal(withKeyspace("UPDATE %s." + deleted + " USING TIMESTAMP 1 SET st = 4 WHERE pk = 1"));
            for (int ck = 1; ck <= 4; ck++)
                CLUSTER.get(node).executeInternal(withKeyspace("INSERT INTO %s." + deleted + " (pk, ck, v) VALUES (1, ?, 1) USING TIMESTAMP 1"), ck);
            for (int ck = 100; ck < 120; ck++)
                CLUSTER.get(node).executeInternal(withKeyspace("INSERT INTO %s." + deleted + " (pk, ck, v) VALUES (1, ?, 2) USING TIMESTAMP 1"), ck);
        }
        for (int node = 1; node <= 2; node++)
        {
            CLUSTER.get(node).executeInternal(withKeyspace("DELETE FROM %s." + deleted + " USING TIMESTAMP 2 WHERE pk = 1 AND ck <= 4"));
            CLUSTER.get(node).executeInternal(withKeyspace("UPDATE %s." + deleted + " USING TIMESTAMP 3 SET st = 5 WHERE pk = 1"));
        }

        select = withKeyspace("SELECT ck FROM %s." + deleted + " WHERE st = 5 AND v = 1");
        for (int coordinator = 1; coordinator <= 3; coordinator++)
        {
            for (int pageSize : new int[]{ 1, 2, 100 })
            {
                assertRows(CLUSTER.coordinator(coordinator).executeWithPaging(select + " LIMIT 2", ALL, pageSize));
                assertRows(CLUSTER.coordinator(coordinator).executeWithPaging(select, ALL, pageSize));
            }
        }
    }

    /**
     * The range tombstone of rows that a compaction removed from the indexes of the replicas that have it shadows those
     * rows on a replica that missed it.
     */
    @Test
    public void testRangeTombstoneOfCompactedRowsSAI()
    {
        String table = "range_tombstone_of_compacted_rows_sai";
        createTableWithStaticAndRegularIndexes(table);
        for (int node = 1; node <= 3; node++)
        {
            CLUSTER.get(node).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 1 SET st = 4 WHERE pk = 1"));
            // rows and partitions that match st = 5 but not v = 1, so that the query reads the keys of the rows of
            // partition 1
            for (int pk = 100; pk < 200; pk++)
                CLUSTER.get(node).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk, ck, st, v) VALUES (?, 1, 5, 2) USING TIMESTAMP 1"), pk);
            for (int ck = 100; ck < 200; ck++)
                CLUSTER.get(node).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk, ck, v) VALUES (1, ?, 2) USING TIMESTAMP 1"), ck);
            for (int ck : new int[]{ 1, 2, 3, 4, 10 })
                CLUSTER.get(node).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk, ck, v) VALUES (1, ?, 1) USING TIMESTAMP 1"), ck);
        }
        // nodes 1 and 2 delete rows 1 to 4 and compact them away; node 3 misses the deletion and the new static value
        for (int node = 1; node <= 2; node++)
        {
            CLUSTER.get(node).flush(KEYSPACE);
            CLUSTER.get(node).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk = 1 AND ck <= 4"));
            CLUSTER.get(node).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 3 SET st = 5 WHERE pk = 1"));
            CLUSTER.get(node).flush(KEYSPACE);
            CLUSTER.get(node).forceCompact(KEYSPACE, table);
        }

        assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT ck FROM %s." + table + " WHERE st = 5 AND v = 1"), ALL), row(10));
    }

    /**
     * A row that the replicas with a range deletion return within their limit, and that doesn't match once reconciled,
     * doesn't let a deleted row after it come back from a replica that missed the deletion.
     */
    @Test
    public void testRangeTombstoneBeyondReplicaLimitSAI()
    {
        String table = "range_tombstone_beyond_limit_sai";
        createTableWithStaticAndRegularIndexes(table);
        for (int node = 1; node <= 3; node++)
        {
            CLUSTER.get(node).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 1 SET st = 4 WHERE pk = 1"));
            CLUSTER.get(node).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk, ck, v) VALUES (1, 10, 1) USING TIMESTAMP 1"));
            CLUSTER.get(node).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk, ck, v) VALUES (1, 11, 1) USING TIMESTAMP 1"));
        }
        for (int node = 1; node <= 2; node++)
        {
            CLUSTER.get(node).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk = 1 AND ck > 10"));
            CLUSTER.get(node).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 3 SET st = 5 WHERE pk = 1"));
        }
        // node 3 has a newer value of row 10 that doesn't match
        CLUSTER.get(3).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 4 SET v = 2 WHERE pk = 1 AND ck = 10"));

        String select = withKeyspace("SELECT ck FROM %s." + table + " WHERE st = 5 AND v = 1");
        for (int coordinator = 1; coordinator <= 3; coordinator++)
        {
            for (int pageSize : new int[]{ 1, 100 })
            {
                assertRows(CLUSTER.coordinator(coordinator).executeWithPaging(select + " LIMIT 1", ALL, pageSize));
                assertRows(CLUSTER.coordinator(coordinator).executeWithPaging(select + " LIMIT 2", ALL, pageSize));
                assertRows(CLUSTER.coordinator(coordinator).executeWithPaging(select, ALL, pageSize));
            }
        }
    }

    private static void createTableWithStaticAndRegularIndexes(String table)
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk int, ck int, st int static, v int, PRIMARY KEY (pk, ck)) WITH read_repair = 'NONE'"));
        disableCompaction(CLUSTER, KEYSPACE, table);
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(st) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(v) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);
    }

    @Test
    public void testPagedStaticAndRegularMatchOnDifferentReplicas()
    {
        String table = "paged_static_and_regular";
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk0 int, ck0 int, s0 int static, v0 int, PRIMARY KEY (pk0, ck0)) WITH read_repair = 'NONE'"));

        // Only node 1 has the static value. Row 2 is only on node 2 and matches with node 1's static row, but the
        // page after row 1 has no match on either replica's own data.
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, ck0, s0, v0) VALUES (0, 1, 1, 1) USING TIMESTAMP 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, ck0, v0) VALUES (0, 2, 1) USING TIMESTAMP 1"));

        // The static value is on node 1 alone and the row on node 2 alone.
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, s0) VALUES (1, 2) USING TIMESTAMP 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, ck0, v0) VALUES (1, 1, 1) USING TIMESTAMP 1"));

        String select = withKeyspace("SELECT pk0, ck0 FROM %s." + table + " WHERE s0 = 1 AND v0 = 1 ALLOW FILTERING");
        assertRows(CLUSTER.coordinator(1).execute(select, ALL), row(0, 1), row(0, 2));
        assertRows(CLUSTER.coordinator(1).executeWithPaging(select, ALL, 1), row(0, 1), row(0, 2));

        select = withKeyspace("SELECT pk0, ck0 FROM %s." + table + " WHERE pk0 = 0 AND s0 = 1 AND v0 = 1 ALLOW FILTERING");
        assertRows(CLUSTER.coordinator(1).executeWithPaging(select, ALL, 1), row(0, 1), row(0, 2));

        select = withKeyspace("SELECT pk0, ck0 FROM %s." + table + " WHERE s0 = 2 AND v0 = 1 ALLOW FILTERING");
        assertRows(CLUSTER.coordinator(1).execute(select, ALL), row(1, 1));
        assertRows(CLUSTER.coordinator(1).executeWithPaging(select, ALL, 1), row(1, 1));
    }

    @Test
    public void testRangeTombstoneFromOtherReplica()
    {
        String table = "index_query_range_tombstone";
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk0 int, pk1 int, ck0 boolean, v1 set<int>, PRIMARY KEY ((pk0, pk1), ck0)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(pk1) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);
        disableCompaction(CLUSTER, KEYSPACE, table);

        // node 2 has the stale element, node 1 has the range tombstone and the new row
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, pk1, ck0, v1) VALUES (1, 2, false, {1}) USING TIMESTAMP 1"));
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk0 = 1 AND pk1 = 2 AND ck0 >= false AND ck0 <= false"));
        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 3 SET v1 = v1 + {2, 3, 4} WHERE pk0 = 1 AND pk1 = 2 AND ck0 = false"));

        String select = withKeyspace("SELECT ck0, v1 FROM %s." + table + " WHERE pk1 = 2 ALLOW FILTERING");
        assertRows(CLUSTER.coordinator(1).execute(select, ALL), row(false, Set.of(2, 3, 4)));

        CLUSTER.get(1).flush(KEYSPACE);
        CLUSTER.get(2).flush(KEYSPACE);

        assertRows(CLUSTER.coordinator(1).execute(select, ALL), row(false, Set.of(2, 3, 4)));
    }

    @Test
    public void testRangeTombstoneFromOtherReplicaWithIntersection()
    {
        // strict replicas don't return the row whatever its deletion, as neither holds both matching values
        assumeTrue(nonStrict);
        String table = "index_query_range_tombstone_intersection";
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk0 int, ck0 int, x int, y set<int>, PRIMARY KEY (pk0, ck0)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(x) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(y) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);

        // both replicas have both columns; the range tombstone on node 1 deletes the element 1 of node 2
        CLUSTER.get(2).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 1 SET x = 2, y = y + {1} WHERE pk0 = 0 AND ck0 = 1"));
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk0 = 0 AND ck0 >= 0 AND ck0 <= 2"));
        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 3 SET x = 1, y = y + {2} WHERE pk0 = 0 AND ck0 = 1"));

        assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT ck0 FROM %s." + table + " WHERE x = 1 AND y CONTAINS 1"), ALL));
    }

    @Test
    public void testRangeTombstoneWithinSinglePartition()
    {
        String table = "index_query_single_partition_range_tombstone";
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk0 int, pk1 int, ck0 boolean, v1 set<int>, x int, PRIMARY KEY ((pk0, pk1), ck0)) WITH read_repair = 'NONE'"));
        // x, not pk1, is indexed here, so a fully specified partition key can still use the index for
        // row filtering within that one partition, without turning the read into a multi-partition scan.
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(x) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);
        disableCompaction(CLUSTER, KEYSPACE, table);

        // node 2 has the stale element, node 1 has the range tombstone and the new row
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, pk1, ck0, v1, x) VALUES (1, 2, false, {1}, 5) USING TIMESTAMP 1"));
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk0 = 1 AND pk1 = 2 AND ck0 >= false AND ck0 <= false"));
        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 3 SET v1 = v1 + {2, 3, 4}, x = 5 WHERE pk0 = 1 AND pk1 = 2 AND ck0 = false"));

        CLUSTER.get(1).flush(KEYSPACE);
        CLUSTER.get(2).flush(KEYSPACE);

        // v1 is only selected, and both replicas return the row
        String select = withKeyspace("SELECT ck0, v1 FROM %s." + table + " WHERE pk0 = 1 AND pk1 = 2 AND x = 5 LIMIT 10");
        assertRows(CLUSTER.coordinator(1).execute(select, ALL), row(false, Set.of(2, 3, 4)));
    }

    @Test
    public void testRangeTombstoneWithClusteringRangeAndNonKeyColumn()
    {
        String table = "index_query_clustering_range_non_key";
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk0 int, pk1 int, ck0 int, v1 set<int>, x int, PRIMARY KEY ((pk0, pk1), ck0)) WITH read_repair = 'NONE'"));
        // x, not pk1, is indexed here, so the fully specified partition key plus clustering range can
        // still use the index for row filtering within that one partition and clustering slice.
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(x) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);
        disableCompaction(CLUSTER, KEYSPACE, table);

        // node 2 has the stale element, node 1 has the range tombstone and the new row
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, pk1, ck0, v1, x) VALUES (1, 2, 3, {1}, 5) USING TIMESTAMP 1"));
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk0 = 1 AND pk1 = 2 AND ck0 >= 3 AND ck0 <= 3"));
        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 3 SET v1 = v1 + {2, 3, 4}, x = 5 WHERE pk0 = 1 AND pk1 = 2 AND ck0 = 3"));

        CLUSTER.get(1).flush(KEYSPACE);
        CLUSTER.get(2).flush(KEYSPACE);

        String select = withKeyspace("SELECT ck0, v1 FROM %s." + table + " WHERE pk0 = 1 AND pk1 = 2 AND ck0 >= 0 AND ck0 <= 10 AND x = 5 LIMIT 10");
        assertRows(CLUSTER.coordinator(1).execute(select, ALL), row(3, Set.of(2, 3, 4)));
    }

    @Test
    public void testAdjoiningRangeTombstonesAcrossABoundary()
    {
        String table = "index_query_boundary_markers";
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk0 int, pk1 int, ck0 int, v1 set<int>, x int, PRIMARY KEY ((pk0, pk1), ck0)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(x) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);
        disableCompaction(CLUSTER, KEYSPACE, table);

        // node 2 has a stale element in each of two adjoining ranges deleted on node 1
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, pk1, ck0, v1, x) VALUES (1, 2, 2, {1}, 5) USING TIMESTAMP 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, pk1, ck0, v1, x) VALUES (1, 2, 4, {9}, 5) USING TIMESTAMP 1"));

        // the two ranges meet at ck0 = 3
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk0 = 1 AND pk1 = 2 AND ck0 >= 1 AND ck0 < 3"));
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 3 WHERE pk0 = 1 AND pk1 = 2 AND ck0 >= 3 AND ck0 < 6"));

        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 4 SET v1 = v1 + {2, 3, 4}, x = 5 WHERE pk0 = 1 AND pk1 = 2 AND ck0 = 2"));
        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 5 SET v1 = v1 + {5, 6, 7}, x = 5 WHERE pk0 = 1 AND pk1 = 2 AND ck0 = 4"));

        CLUSTER.get(1).flush(KEYSPACE);
        CLUSTER.get(2).flush(KEYSPACE);

        // control: no index involved
        String control = withKeyspace("SELECT ck0, v1 FROM %s." + table + " WHERE pk0 = 1 AND pk1 = 2");
        assertRows(CLUSTER.coordinator(1).execute(control, ALL), row(2, Set.of(2, 3, 4)), row(4, Set.of(5, 6, 7)));

        String select = withKeyspace("SELECT ck0, v1 FROM %s." + table + " WHERE pk0 = 1 AND pk1 = 2 AND x = 5 LIMIT 10");
        assertRows(CLUSTER.coordinator(1).execute(select, ALL), row(2, Set.of(2, 3, 4)), row(4, Set.of(5, 6, 7)));
    }

    @Test
    public void testAdjoiningRangeTombstonesInPartitionRead()
    {
        String table = "index_query_partition_boundary_markers";
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk0 int, pk1 int, ck0 int, s int static, v1 set<int>, PRIMARY KEY ((pk0, pk1), ck0)) WITH read_repair = 'NONE'"));
        // the key of the static row on node 1 reads the whole partition, with the boundary marker at ck0 = 3
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(pk1) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);
        disableCompaction(CLUSTER, KEYSPACE, table);

        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, pk1, ck0, v1) VALUES (1, 2, 2, {1}) USING TIMESTAMP 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, pk1, ck0, v1) VALUES (1, 2, 4, {9}) USING TIMESTAMP 1"));
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, pk1, ck0, v1) VALUES (1, 2, 7, {8}) USING TIMESTAMP 1"));

        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 4 SET s = 1 WHERE pk0 = 1 AND pk1 = 2"));
        // ck0 = 7 is after both ranges
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk0 = 1 AND pk1 = 2 AND ck0 >= 1 AND ck0 < 3"));
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 3 WHERE pk0 = 1 AND pk1 = 2 AND ck0 >= 3 AND ck0 < 6"));
        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 4 SET v1 = v1 + {2, 3, 4} WHERE pk0 = 1 AND pk1 = 2 AND ck0 = 2"));
        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 4 SET v1 = v1 + {5, 6, 7} WHERE pk0 = 1 AND pk1 = 2 AND ck0 = 4"));
        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 4 SET v1 = v1 + {10} WHERE pk0 = 1 AND pk1 = 2 AND ck0 = 7"));

        CLUSTER.get(1).flush(KEYSPACE);
        CLUSTER.get(2).flush(KEYSPACE);

        String select = withKeyspace("SELECT ck0, v1 FROM %s." + table + " WHERE pk1 = 2 ALLOW FILTERING");
        assertRows(CLUSTER.coordinator(1).execute(select, ALL), row(2, Set.of(2, 3, 4)), row(4, Set.of(5, 6, 7)), row(7, Set.of(8, 10)));
    }

    @Test
    public void testOverlappingRangeTombstonesAcrossABoundary()
    {
        String table = "index_query_overlapping_boundary_markers";
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk0 int, pk1 int, ck0 int, v1 set<int>, x int, PRIMARY KEY ((pk0, pk1), ck0)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(x) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);
        disableCompaction(CLUSTER, KEYSPACE, table);

        // node 2 has a stale element inside the overlap of two ranges deleted on node 1
        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, pk1, ck0, v1, x) VALUES (1, 2, 4, {1}, 5) USING TIMESTAMP 2"));

        // the two ranges overlap at ck0 in [3, 5)
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 1 WHERE pk0 = 1 AND pk1 = 2 AND ck0 >= 1 AND ck0 < 5"));
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 3 WHERE pk0 = 1 AND pk1 = 2 AND ck0 >= 3 AND ck0 < 8"));

        CLUSTER.get(1).executeInternal(withKeyspace("UPDATE %s." + table + " USING TIMESTAMP 4 SET v1 = v1 + {2, 3, 4}, x = 5 WHERE pk0 = 1 AND pk1 = 2 AND ck0 = 4"));

        CLUSTER.get(1).flush(KEYSPACE);
        CLUSTER.get(2).flush(KEYSPACE);

        // node 2's element is newer than the first deletion (1) and older than the second (3)
        String select = withKeyspace("SELECT ck0, v1 FROM %s." + table + " WHERE pk0 = 1 AND pk1 = 2 AND x = 5 LIMIT 10");
        assertRows(CLUSTER.coordinator(1).execute(select, ALL), row(4, Set.of(2, 3, 4)));
    }

    @Before
    public void setUp()
    {
        SAIUtil.setNonStrictReplicaFiltering(CLUSTER, nonStrict);
        CLUSTER.schemaChange("DROP KEYSPACE IF EXISTS " + KEYSPACE);
        init(CLUSTER, 3);
    }

    @Test
    public void testRangeTombstoneCoveringInsertInSeparateSSTables()
    {
        testRangeTombstoneCoveringInsert("index_query_rt_insert_sstables", true);
    }

    @Test
    public void testRangeTombstoneCoveringInsertInMemtable()
    {
        testRangeTombstoneCoveringInsert("index_query_rt_insert_memtable", false);
    }

    private void testRangeTombstoneCoveringInsert(String table, boolean flushInsert)
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (pk0 int, pk1 int, ck0 boolean, v1 set<int>, PRIMARY KEY ((pk0, pk1), ck0)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + "(pk1) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);
        disableCompaction(CLUSTER, KEYSPACE, table);

        CLUSTER.get(2).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, pk1, ck0, v1) VALUES (1, 2, false, {1}) USING TIMESTAMP 1"));
        CLUSTER.get(2).flush(KEYSPACE);
        CLUSTER.get(1).executeInternal(withKeyspace("DELETE FROM %s." + table + " USING TIMESTAMP 2 WHERE pk0 = 1 AND pk1 = 2 AND ck0 >= false AND ck0 <= false"));
        CLUSTER.get(1).flush(KEYSPACE);
        CLUSTER.get(1).executeInternal(withKeyspace("INSERT INTO %s." + table + " (pk0, pk1, ck0, v1) VALUES (1, 2, false, {2, 3, 4}) USING TIMESTAMP 3"));
        if (flushInsert)
            CLUSTER.get(1).flush(KEYSPACE);

        String control = withKeyspace("SELECT ck0, v1 FROM %s." + table + " WHERE pk0 = 1 AND pk1 = 2");
        assertRows(CLUSTER.coordinator(1).execute(control, ALL), row(false, Set.of(2, 3, 4)));

        String select = withKeyspace("SELECT ck0, v1 FROM %s." + table + " WHERE pk1 = 2 ALLOW FILTERING");
        assertRows(CLUSTER.coordinator(1).execute(select, ALL), row(false, Set.of(2, 3, 4)));
    }

    @AfterClass
    public static void shutDownCluster()
    {
        if (CLUSTER != null)
            CLUSTER.close();
    }
}
