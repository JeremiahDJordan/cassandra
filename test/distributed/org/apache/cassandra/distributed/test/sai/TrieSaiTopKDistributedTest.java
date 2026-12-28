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
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.impl.RowUtil;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.reads.trie.TrieCoordinatorExecutor;
import org.apache.cassandra.service.reads.trie.TrieReadResult;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;

/// Multi-replica distributed tests for SAI Top-K reads (`ORDER BY` ANN, BM25, and scalar column) on the trie read path
/// over flushed [TrieTableFormat] SSTables, exercising `TrieTopKResolver.mergeAndSelect` across two nodes on both
/// RF=2 out-of-sync reconciliation (deleted sort cells, deleted rows, updated sort values) and RF=1 multi-node CQL.
public class TrieSaiTopKDistributedTest extends TestBaseImpl
{
    private Cluster buildCluster(int rf) throws Exception
    {
        return init(Cluster.build(2)
                           .withDataDirCount(1) // vector memtable flush requires a single data directory
                           .withConfig(cfg -> cfg.with(Feature.NETWORK, Feature.GOSSIP)
                                                 .set("memtable", Map.of("configurations",
                                                                         Map.of("default",
                                                                                Map.of("class_name", "TrieMemtable"))))
                                                 .set("storage_compatibility_mode", StorageCompatibilityMode.NONE.name())
                                                 .set("sstable.selected_format", TrieTableFormat.NAME)
                                                 .set("trie_read_path_enabled", true))
                           .start(),
                    rf);
    }

    @Test
    public void testAnnMultiReplicaReconciliationWithDeletedSortCellAndRow() throws Throwable
    {
        try (Cluster cluster = buildCluster(2))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_ann (pk int, ck int, v vector<float, 2>, meta text, PRIMARY KEY (pk, ck))"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s.t_ann(v) USING 'StorageAttachedIndex'"));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);

            for (int i = 0; i < 6; i++)
            {
                double angle = Math.toRadians(6 * i);
                String insert = String.format("INSERT INTO %s.t_ann (pk, ck, v, meta) VALUES (%d, %d, [%f, %f], 'm%d') USING TIMESTAMP 100",
                                              KEYSPACE, i % 3, i, (float) Math.cos(angle), (float) Math.sin(angle), i);
                cluster.coordinator(1).execute(insert, ConsistencyLevel.ALL);
            }
            cluster.forEach(node -> node.flush(KEYSPACE));

            // Diverge node 2 with newer mutations:
            // - row (0, 0): delete only vector column v at ts=200 (row remains alive via liveness + meta).
            // - row (1, 1): delete entire row at ts=200.
            // - row (2, 2): move vector far away [0.0, 1.0] at ts=200 (stays inside node 2's top-4 so its newer
            //   timestamp reconciles against node 1's stale high-scoring vector and re-ranks last).
            cluster.get(2).executeInternal(withKeyspace("DELETE v FROM %s.t_ann USING TIMESTAMP 200 WHERE pk = 0 AND ck = 0"));
            cluster.get(2).executeInternal(withKeyspace("DELETE FROM %s.t_ann USING TIMESTAMP 200 WHERE pk = 1 AND ck = 1"));
            cluster.get(2).executeInternal(withKeyspace("UPDATE %s.t_ann USING TIMESTAMP 200 SET v = [0.0, 1.0] WHERE pk = 2 AND ck = 2"));
            cluster.get(2).flush(KEYSPACE);

            // Execute directly at CL=ALL (bypassing CQL's Top-K CL downgrade) so both replicas contribute to
            // TrieTopKResolver.mergeAndSelect; (0,0) and (1,1) must be excluded and (2,2) re-ranked last.
            List<List<Integer>> expected = Arrays.asList(
                Arrays.asList(0, 3), Arrays.asList(1, 4), Arrays.asList(2, 5), Arrays.asList(2, 2));

            String qNoVec = withKeyspace("SELECT pk, ck, meta FROM %s.t_ann ORDER BY v ANN OF [1.0, 0.0] LIMIT 4");
            String qWithVec = withKeyspace("SELECT pk, ck, v, meta FROM %s.t_ann ORDER BY v ANN OF [1.0, 0.0] LIMIT 4");
            assertEquals(expected, executeTopKAtAll(cluster, qNoVec));
            assertEquals(expected, executeTopKAtAll(cluster, qWithVec));

            // the cosine similarities of the reconciled vectors, at 18, 24, 30 and 90 degrees
            Object[][] scores = selectTopKAtAll(cluster, withKeyspace("SELECT score() FROM %s.t_ann ORDER BY v ANN OF [1.0, 0.0] LIMIT 4"));
            double[] degrees = { 18, 24, 30, 90 };
            assertEquals(degrees.length, scores.length);
            for (int i = 0; i < degrees.length; i++)
                assertEquals((1 + Math.cos(Math.toRadians(degrees[i]))) / 2, (float) scores[i][0], 1e-5);
        }
    }

    @Test
    public void testOrderByColumnAndBm25MultiReplicaReconciliation() throws Throwable
    {
        try (Cluster cluster = buildCluster(2))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_ord (pk int, ck int, n int, doc text, meta text, PRIMARY KEY (pk, ck))"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s.t_ord(n) USING 'StorageAttachedIndex'"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s.t_ord(doc) USING 'StorageAttachedIndex' WITH OPTIONS = { 'index_analyzer': 'standard' }"));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);

            String[] docs = {
                "apple apple apple",
                "apple apple banana",
                "apple banana cherry",
                "apple cherry date elderberry",
                "banana cherry",
                "apple date"
            };
            for (int i = 0; i < docs.length; i++)
            {
                cluster.coordinator(1).execute(
                    withKeyspace("INSERT INTO %s.t_ord (pk, ck, n, doc, meta) VALUES (?, ?, ?, ?, ?) USING TIMESTAMP 100"),
                    ConsistencyLevel.ALL, i % 3, i, i * 10, docs[i], "m" + i);
            }
            cluster.forEach(node -> node.flush(KEYSPACE));

            // Diverge node 2 with newer column/row deletions and sort-column update.
            cluster.get(2).executeInternal(withKeyspace("DELETE n FROM %s.t_ord USING TIMESTAMP 200 WHERE pk = 0 AND ck = 0"));
            cluster.get(2).executeInternal(withKeyspace("DELETE doc FROM %s.t_ord USING TIMESTAMP 200 WHERE pk = 0 AND ck = 0"));
            cluster.get(2).executeInternal(withKeyspace("DELETE FROM %s.t_ord USING TIMESTAMP 200 WHERE pk = 1 AND ck = 1"));
            cluster.get(2).executeInternal(withKeyspace("UPDATE %s.t_ord USING TIMESTAMP 200 SET n = 999 WHERE pk = 2 AND ck = 2"));
            cluster.get(2).flush(KEYSPACE);

            assertEquals(Arrays.asList(Arrays.asList(0, 3), Arrays.asList(1, 4), Arrays.asList(2, 5), Arrays.asList(2, 2)),
                         executeTopKAtAll(cluster, withKeyspace("SELECT pk, ck, n, meta FROM %s.t_ord ORDER BY n ASC LIMIT 4")));
            assertEquals(Arrays.asList(Arrays.asList(2, 2), Arrays.asList(2, 5), Arrays.asList(1, 4), Arrays.asList(0, 3)),
                         executeTopKAtAll(cluster, withKeyspace("SELECT pk, ck, n, meta FROM %s.t_ord ORDER BY n DESC LIMIT 4")));

            // BM25: (0,0) had doc deleted at ts=200 and (1,1) was deleted at ts=200; both must be excluded.
            List<List<Integer>> bm25 = executeTopKAtAll(cluster, withKeyspace("SELECT pk, ck, meta FROM %s.t_ord ORDER BY doc BM25 OF 'apple' LIMIT 4"));
            assertEquals(3, bm25.size());
            for (List<Integer> pair : bm25)
            {
                assertFalse(pair.equals(Arrays.asList(0, 0)));
                assertFalse(pair.equals(Arrays.asList(1, 1)));
            }

            // the other four rows have one of the terms
            List<List<Integer>> disjunctive = executeTopKAtAll(cluster, withKeyspace("SELECT pk, ck, meta FROM %s.t_ord ORDER BY doc BM25 OF 'apple banana' LIMIT 4 WITH bm25_options = {'operator': 'OR'}"));
            assertEquals(Set.of(Arrays.asList(2, 2), Arrays.asList(0, 3), Arrays.asList(1, 4), Arrays.asList(2, 5)), new HashSet<>(disjunctive));
            assertEquals(4, disjunctive.size());
        }
    }

    @Test
    public void testMultiNodeRf1CqlTopKParity() throws Throwable
    {
        try (Cluster cluster = buildCluster(1))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t_rf1 (pk int, ck int, v vector<float, 2>, n int, meta text, PRIMARY KEY (pk, ck))"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s.t_rf1(v) USING 'StorageAttachedIndex'"));
            cluster.schemaChange(withKeyspace("CREATE CUSTOM INDEX ON %s.t_rf1(n) USING 'StorageAttachedIndex'"));
            SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KEYSPACE);

            for (int i = 0; i < 20; i++)
            {
                double angle = Math.toRadians(4 * i);
                String insert = String.format("INSERT INTO %s.t_rf1 (pk, ck, v, n, meta) VALUES (%d, %d, [%f, %f], %d, 'm%d')",
                                              KEYSPACE, i, i, (float) Math.cos(angle), (float) Math.sin(angle), (i * 11) % 20, i);
                cluster.coordinator(1).execute(insert, ConsistencyLevel.ONE);
            }
            cluster.forEach(node -> node.flush(KEYSPACE));

            for (String q : Arrays.asList(
                withKeyspace("SELECT pk, ck, meta FROM %s.t_rf1 ORDER BY v ANN OF [1.0, 0.0] LIMIT 5"),
                withKeyspace("SELECT pk, ck, n, meta FROM %s.t_rf1 ORDER BY n ASC LIMIT 5"),
                withKeyspace("SELECT pk, ck, n, meta FROM %s.t_rf1 ORDER BY n DESC LIMIT 5")))
            {
                cluster.forEach(node -> node.runOnInstance(() -> DatabaseDescriptor.setTrieReadPathEnabled(false)));
                Object[][] legacy = cluster.coordinator(1).execute(q, ConsistencyLevel.ONE);

                cluster.forEach(node -> node.runOnInstance(() -> DatabaseDescriptor.setTrieReadPathEnabled(true)));
                Object[][] trie = cluster.coordinator(1).execute(q, ConsistencyLevel.ONE);

                assertRows(trie, legacy);
            }
        }
    }

    /// Returns the selection of the rows that node 1 merges from the responses of all replicas on the trie read path.
    private static Object[][] selectTopKAtAll(Cluster cluster, String cql)
    {
        return cluster.get(1).callOnInstance(() -> {
            SelectStatement stmt = (SelectStatement) QueryProcessor.parseStatement(cql, ClientState.forInternalCalls());
            PartitionRangeReadCommand cmd = (PartitionRangeReadCommand) stmt.getQuery(QueryOptions.DEFAULT, FBUtilities.nowInSeconds());
            TrieReadResult result = TrieCoordinatorExecutor.tryExecuteTopKRange(
                cmd,
                org.apache.cassandra.db.ConsistencyLevel.ALL,
                Dispatcher.RequestTime.forImmediateExecution());
            assertNotNull("Expected trie top-k execution for " + cql, result);
            try (PartitionIterator parts = result.toPartitionIterator())
            {
                return RowUtil.toObjects(new ResultMessage.Rows(stmt.process(parts, cmd.nowInSec(), true, ClientState.forInternalCalls())));
            }
        });
    }

    private static List<List<Integer>> executeTopKAtAll(Cluster cluster, String cql)
    {
        return cluster.get(1).callOnInstance(() -> {
            SelectStatement stmt = (SelectStatement) QueryProcessor.parseStatement(cql, ClientState.forInternalCalls());
            PartitionRangeReadCommand cmd = (PartitionRangeReadCommand) stmt.getQuery(QueryOptions.DEFAULT, FBUtilities.nowInSeconds());
            TrieReadResult result = TrieCoordinatorExecutor.tryExecuteTopKRange(
                cmd,
                org.apache.cassandra.db.ConsistencyLevel.ALL,
                Dispatcher.RequestTime.forImmediateExecution());
            assertNotNull("Expected trie top-k execution for " + cql, result);
            List<List<Integer>> keys = new ArrayList<>();
            try (PartitionIterator parts = result.toPartitionIterator())
            {
                while (parts.hasNext())
                {
                    try (RowIterator rows = parts.next())
                    {
                        int pk = Int32Type.instance.compose(rows.partitionKey().getKey());
                        while (rows.hasNext())
                        {
                            Row row = rows.next();
                            keys.add(Arrays.asList(pk, Int32Type.instance.compose(row.clustering().bufferAt(0))));
                        }
                    }
                }
            }
            return keys;
        });
    }
}
