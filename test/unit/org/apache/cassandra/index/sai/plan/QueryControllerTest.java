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

package org.apache.cassandra.index.sai.plan;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.function.DoubleSupplier;
import java.util.stream.Collectors;

import com.google.common.collect.Iterables;
import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.MultiRangeReadCommand;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.db.SortedReadCommand;
import org.apache.cassandra.db.filter.IndexHints;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.IndexFeatureSet;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryReader;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.metrics.TableQueryMetrics;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class QueryControllerTest extends SAITester
{
    private static final long GIB = 1L << 30;

    @After
    public void resetDefaults()
    {
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.reset();
        CassandraRelevantProperties.SAI_QUERY_PLAN_METRICS_ENABLED.reset();
        SAIUtil.resetCurrentVersion();
    }

    @Test
    public void testMaxFilterThenSortKeysFromHeap()
    {
        // an eighth of the heap at 1 KiB per key, shared by concurrent_reads
        assertEquals(32768, QueryController.maxFilterThenSortKeys(8 * GIB, 32));
        assertEquals(98304, QueryController.maxFilterThenSortKeys(24 * GIB, 32));
    }

    @Test
    public void testSSTablesOutsideOfTheRangesAreLeftOut()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");

        // three SSTables whose tokens don't overlap
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        List<Integer> keys = keysInTokenOrder(30);
        for (int i = 0; i < keys.size(); i++)
        {
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", keys.get(i), i);
            if (i % 10 == 9)
                flush();
        }
        List<SSTableReader> sstables = new ArrayList<>(cfs.getLiveSSTables());
        sstables.sort(Comparator.comparing(sstable -> sstable.first));
        SSTableReader second = sstables.get(1);

        // a top-K read of the whole ring, on a node that only replicates the range of the second one
        PartitionRangeReadCommand topK = (PartitionRangeReadCommand) parseReadCommand("SELECT pk FROM %s ORDER BY v LIMIT 5");
        assertSSTables(topK, sstables.toArray(new SSTableReader[0]));
        ReplicatedRanges replicated = new ReplicatedRanges();
        replicated.add(new Range<>(sstables.get(0).last.getToken().maxKeyBound(), second.last.getToken().maxKeyBound()));
        assertSSTables(withReplicatedRanges(topK, replicated), second);
        assertEquals(List.of(10, 11, 12, 13, 14), keysOf(withReplicatedRanges(topK, replicated), keys));
        assertSSTables(SortedReadCommand.hitsOfRanges(topK, topK.dataRange(), replicated, null, 5, null, 0, 0, 0), second);

        // the end of one SSTable is the start of the range, which isn't in it, and the start of the next one is its end
        replicated = new ReplicatedRanges();
        replicated.add(new Range<>(sstables.get(0).last.getToken().maxKeyBound(), second.first.getToken().maxKeyBound()));
        assertSSTables(withReplicatedRanges(topK, replicated), second);
        // the range around the start of the ring
        PartitionPosition minimum = cfs.getPartitioner().getMinimumToken().minKeyBound();
        replicated = new ReplicatedRanges();
        replicated.add(new Range<>(minimum, sstables.get(0).first.getToken().maxKeyBound()));
        replicated.add(new Range<>(second.last.getToken().maxKeyBound(), minimum));
        assertSSTables(withReplicatedRanges(topK, replicated), sstables.get(0), sstables.get(2));
        // all of it
        replicated = new ReplicatedRanges();
        replicated.add(new Range<>(minimum, minimum));
        assertSSTables(withReplicatedRanges(topK, replicated), sstables.toArray(new SSTableReader[0]));

        // a read of two ranges with the second one between them
        PartitionRangeReadCommand filter = (PartitionRangeReadCommand) parseReadCommand("SELECT pk FROM %s WHERE v >= 0");
        AbstractBounds<PartitionPosition> ring = filter.dataRange().keyRange();
        Pair<AbstractBounds<PartitionPosition>, AbstractBounds<PartitionPosition>> first = ring.split(sstables.get(0).last.getToken().maxKeyBound());
        Pair<AbstractBounds<PartitionPosition>, AbstractBounds<PartitionPosition>> rest = first.right.split(second.last.getToken().maxKeyBound());
        assertSSTables(MultiRangeReadCommand.create(filter, List.of(first.left, rest.right), true), sstables.get(0), sstables.get(2));
        // both ranges have rows of the second one
        Pair<AbstractBounds<PartitionPosition>, AbstractBounds<PartitionPosition>> halves = ring.split(second.first.getToken().maxKeyBound());
        assertSSTables(MultiRangeReadCommand.create(filter, List.of(halves.left, halves.right), true), sstables.toArray(new SSTableReader[0]));
    }

    @Test
    public void testBM25DoesNotCountSSTablesOutsideOfTheRanges()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

        // apple is the rarer word in the first SSTable, and the more frequent one in both together
        List<Integer> keys = keysInTokenOrder(40);
        execute("INSERT INTO %s (pk, v) VALUES (?, 'apple apple pear')", keys.get(0));
        execute("INSERT INTO %s (pk, v) VALUES (?, 'apple pear pear')", keys.get(1));
        for (int pk : keys.subList(2, 10))
            execute("INSERT INTO %s (pk, v) VALUES (?, 'pear')", pk);
        flush();
        for (int pk : keys.subList(10, 40))
            execute("INSERT INTO %s (pk, v) VALUES (?, 'apple')", pk);
        flush();

        String query = "SELECT pk FROM %s ORDER BY v BM25 OF 'apple pear' LIMIT 1";
        assertEquals(List.of(1), keysOf(parseReadCommand(query), keys));
        IPartitioner partitioner = getCurrentColumnFamilyStore().getPartitioner();
        ReplicatedRanges replicated = new ReplicatedRanges();
        replicated.add(new Range<>(partitioner.getMinimumToken().minKeyBound(), partitioner.getToken(Int32Type.instance.decompose(keys.get(9))).maxKeyBound()));
        assertEquals(List.of(0), keysOf(withReplicatedRanges((PartitionRangeReadCommand) parseReadCommand(query), replicated), keys));
    }

    @Test
    public void testMemtableWithoutMatchesIsNotMerged() throws Exception
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int, t text)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(t) USING 'StorageAttachedIndex'");

        // two SSTables whose tokens don't overlap, and a memtable with other values
        List<Integer> keys = keysInTokenOrder(40);
        for (int i = 0; i < 20; i++)
        {
            execute("INSERT INTO %s (pk, v, t) VALUES (?, 1, 'a')", keys.get(i));
            if (i % 10 == 9)
                flush();
        }
        for (int i = 0; i < 40; i += 3)
            execute("INSERT INTO %s (pk, v, t) VALUES (?, 2, 'b')", keys.get(i));

        for (String filter : new String[]{ "v = 1", "v < 2", "t = 'a'", "t LIKE 'a%%'", "v IN (0, 1)", "t IN ('a', 'c')" })
            assertEquals(filter, 1, mergedIterators(filter));
        for (String filter : new String[]{ "v >= 1", "v IN (1, 2)" })
            assertEquals(filter, 3, mergedIterators(filter));
    }

    private int mergedIterators(String filter) throws Exception
    {
        ReadCommand command = parseReadCommand("SELECT pk FROM %s WHERE " + filter);
        QueryController controller = new QueryController(getCurrentColumnFamilyStore(), command, null, Version.current(KEYSPACE).onDiskFormat().indexFeatureSet(), new QueryContext(), null);
        try (KeyRangeIterator iterator = (KeyRangeIterator) controller.buildIterator(controller.buildPlan()))
        {
            return iterator.mergedIterators();
        }
        finally
        {
            controller.finish();
        }
    }

    @Test
    public void testMergedKeySources()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int, t text)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(t) USING 'StorageAttachedIndex'");

        // two SSTables whose tokens don't overlap
        List<Integer> keys = keysInTokenOrder(40);
        for (int i = 0; i < 20; i++)
        {
            execute("INSERT INTO %s (pk, v, t) VALUES (?, 1, 'a')", keys.get(i));
            if (i % 10 == 9)
                flush();
        }
        assertMergedKeySources(1, "v = 1", "v >= 1", "t = 'a'", "t LIKE 'a%%'");

        // one that overlaps with both and has other values
        for (int i = 0; i < 40; i += 2)
            execute("INSERT INTO %s (pk, v, t) VALUES (?, 2, 'ab')", keys.get(i));
        flush();
        assertMergedKeySources(1, "v = 1", "v = 2", "v > 1", "t = 'a'", "t = 'ab'");
        assertMergedKeySources(3, "v >= 1", "t LIKE 'a%%'");

        // a memtable only counts if it has matches
        for (int pk : keys)
            execute("INSERT INTO %s (pk, v, t) VALUES (?, 3, 'b')", pk);
        assertMergedKeySources(1, "v = 1", "v = 2", "v = 3", "t = 'a'", "t = 'ab'", "t = 'b'");
        assertMergedKeySources(2, "v >= 2");
        assertMergedKeySources(3, "t LIKE 'a%%'");
        assertMergedKeySources(4, "v >= 1");
    }

    private void assertMergedKeySources(int expected, String... filters)
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        for (String filter : filters)
        {
            for (boolean useTermStatistics : new boolean[]{ false, true })
            {
                String query = "SELECT pk FROM %s WHERE " + filter + " WITH optimizer_options = {'use_term_statistics': '" + useTermStatistics + "'}";
                ReadCommand command = parseReadCommand(query);
                QueryController controller = new QueryController(cfs, command, null, Version.current(KEYSPACE).onDiskFormat().indexFeatureSet(), new QueryContext(), null);
                try
                {
                    Plan.IndexScan scan = controller.buildPlan().firstNodeOfType(Plan.IndexScan.class);
                    assertEquals(query, expected, controller.mergedKeySources(scan.predicate, scan.scope));
                }
                finally
                {
                    controller.finish();
                }
            }
        }
    }

    @Test
    public void testEstimatesOfInList() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        // 'b' is frequent in one SSTable and rare in the other one
        int pk = 0;
        for (int rows : new int[]{ 30, 2 })
        {
            for (int value = 0; value < 150; value++)
            {
                for (int i = 0; i < 4; i++)
                    execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk++, "a" + value);
            }
            for (int i = 0; i < rows; i++)
                execute("INSERT INTO %s (pk, v) VALUES (?, 'b')", pk++);
            for (int i = 0; i < 3; i++)
                execute("INSERT INTO %s (pk, v) VALUES (?, 'c')", pk++);
            flush();
        }

        Injections.Counter lookUps = lookUpCounter("exactCount");
        Injections.Counter batchedLookUps = lookUpCounter("exactCountMany");
        for (boolean useTermStatistics : new boolean[]{ false, true })
        {
            ReadCommand command = parseReadCommand("SELECT pk FROM %s WHERE v IN ('b', 'c', 'd') WITH optimizer_options = {'use_term_statistics': '" + useTermStatistics + "'}");
            QueryController controller = new QueryController(getCurrentColumnFamilyStore(), command, null, Version.JA.onDiskFormat().indexFeatureSet(), new QueryContext(), null);
            try
            {
                lookUps.reset();
                batchedLookUps.reset();
                List<Long> estimates = new ArrayList<>();
                for (Plan.IndexScan scan : controller.buildPlan().nodesOfType(Plan.IndexScan.class))
                    estimates.add(scan.matchingKeysCount);
                Collections.sort(estimates);
                assertEquals(List.of(0L, 6L, 32L), estimates);
                // one look-up for all values in each SSTable
                assertEquals(0, lookUps.get());
                assertEquals(2, batchedLookUps.get());
            }
            finally
            {
                controller.finish();
            }
        }
    }

    private static Injections.Counter lookUpCounter(String method) throws Throwable
    {
        Injections.Counter counter = Injections.newCounter(method)
                                               .add(InvokePointBuilder.newInvokePoint().onClass(V10DictionaryReader.class).onMethod(method))
                                               .build();
        Injections.inject(counter);
        return counter;
    }

    @Test
    public void testEstimatesOfInListInPartOfTheSegments()
    {
        SAIUtil.setCurrentVersion(Version.JA);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v text, body text)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        List<Integer> keys = keysInTokenOrder(400);
        for (int i = 0; i < keys.size(); i++)
            execute("INSERT INTO %s (pk, v, body) VALUES (?, ?, 'word')", keys.get(i), "v" + i % 4);
        long lastValidSegmentRowId = SegmentBuilder.updateLastValidSegmentRowId(99);
        try
        {
            flush();
            compact();
        }
        finally
        {
            SegmentBuilder.updateLastValidSegmentRowId(lastValidSegmentRowId);
        }

        // the first quarter of the rows, which are in a segment of their own
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        IPartitioner partitioner = cfs.getPartitioner();
        PartitionPosition end = partitioner.getToken(Int32Type.instance.decompose(keys.get(99))).maxKeyBound();
        String query = "SELECT pk FROM %s WHERE v IN ('v1', 'v2') ORDER BY body BM25 OF 'word' LIMIT 5 WITH optimizer_options = {'use_term_statistics': 'true'}";
        PartitionRangeReadCommand command = ((PartitionRangeReadCommand) parseReadCommand(query)).forSubRange(new Range<>(partitioner.getMinimumToken().minKeyBound(), end), true);
        QueryController controller = new QueryController(cfs, command, Orderer.from(cfs.indexManager, command.rowFilter()), Version.JA.onDiskFormat().indexFeatureSet(), new QueryContext(), null);
        try
        {
            StorageAttachedIndex index = (StorageAttachedIndex) cfs.indexManager.getIndexByName(currentTable() + "_v_idx");
            QueryView view = controller.getQueryView(index.getIndexContext());
            assertTrue(Iterables.getOnlyElement(view.sstableIndexes).getSegments().size() > 1);

            Plan.Builder union = controller.planFactory.unionBuilder();
            List<Expression> values = List.of(new Expression(index.getIndexContext()).add(Operator.EQ, UTF8Type.instance.decompose("v1")),
                                              new Expression(index.getIndexContext()).add(Operator.EQ, UTF8Type.instance.decompose("v2")));
            controller.addIndexScansUsingHistograms(union, values, Plan.DataScope.ALL);
            for (Plan.IndexScan scan : union.build().nodesOfType(Plan.IndexScan.class))
                assertEquals(25, scan.matchingKeysCount, 5);
        }
        finally
        {
            controller.finish();
        }
    }

    @Test
    public void testTermStatisticsByDefault()
    {
        CassandraRelevantProperties property = CassandraRelevantProperties.SAI_QUERY_OPTIMIZATION_USE_TERM_STATISTICS;
        property.reset();

        SAIUtil.setCurrentVersion(Version.GA);
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (pk, v) VALUES (1, 1)");
        assertTermStatistics(false);
        flush();
        assertTermStatistics(false);

        // an index of each format
        SAIUtil.setCurrentVersion(Version.JA);
        assertTermStatistics(false);
        execute("INSERT INTO %s (pk, v) VALUES (2, 2)");
        flush();
        assertTermStatistics(false);

        upgradeSSTables();
        assertTermStatistics(true);

        // the table writes the old format again
        SAIUtil.setCurrentVersion(Version.GA);
        assertTermStatistics(false);
    }

    private void assertTermStatistics(boolean expectedDefault)
    {
        CassandraRelevantProperties property = CassandraRelevantProperties.SAI_QUERY_OPTIMIZATION_USE_TERM_STATISTICS;
        assertEquals(expectedDefault, usesTermStatistics(""));
        try
        {
            for (boolean ofNode : new boolean[]{ false, true })
            {
                property.setBoolean(ofNode);
                assertEquals(ofNode, usesTermStatistics(""));
                for (boolean ofQuery : new boolean[]{ false, true })
                    assertEquals(ofQuery, usesTermStatistics(" WITH optimizer_options = {'use_term_statistics': '" + ofQuery + "'}"));
            }
        }
        finally
        {
            property.reset();
        }
        for (boolean ofQuery : new boolean[]{ false, true })
            assertEquals(ofQuery, usesTermStatistics(" WITH optimizer_options = {'use_term_statistics': '" + ofQuery + "'}"));
    }

    private boolean usesTermStatistics(String options)
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        StorageAttachedIndex index = (StorageAttachedIndex) Iterables.getOnlyElement(cfs.indexManager.listIndexes());
        QueryController controller = new QueryController(cfs, parseReadCommand("SELECT pk FROM %s WHERE v = 1" + options), null, index.getIndexContext().indexFeatureSet(), new QueryContext(), null);
        try
        {
            return controller.usesTermsHistograms();
        }
        finally
        {
            controller.finish();
        }
    }

    private List<Integer> keysInTokenOrder(int count)
    {
        IPartitioner partitioner = getCurrentColumnFamilyStore().getPartitioner();
        List<Integer> keys = new ArrayList<>();
        for (int pk = 0; pk < count; pk++)
            keys.add(pk);
        keys.sort(Comparator.comparing(pk -> partitioner.decorateKey(Int32Type.instance.decompose(pk))));
        return keys;
    }

    /**
     * Gives the ranges to a command as the node gets them with the message.
     */
    private static ReadCommand withReplicatedRanges(PartitionRangeReadCommand command, ReplicatedRanges ranges)
    {
        command.setReplicatedRanges(command.createMessage(Dispatcher.RequestTime.forImmediateExecution(), ranges).header.customParams());
        return command;
    }

    private void assertSSTables(ReadCommand command, SSTableReader... expected)
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Orderer orderer = Orderer.from(cfs.indexManager, command.rowFilter());
        QueryController controller = new QueryController(cfs, command, orderer, Version.current(KEYSPACE).onDiskFormat().indexFeatureSet(), new QueryContext(), null);
        try
        {
            StorageAttachedIndex index = (StorageAttachedIndex) Iterables.getOnlyElement(cfs.indexManager.listIndexes());
            Set<SSTableReader> searched = controller.getQueryView(index.getIndexContext()).sstableIndexes.stream().map(SSTableIndex::getSSTable).collect(Collectors.toSet());
            assertEquals(Set.of(expected), searched);
            assertEquals(Arrays.stream(expected).mapToLong(SSTableReader::getTotalRows).sum(), controller.planFactory.tableMetrics.rows);
            assertEquals(expected.length, controller.planFactory.tableMetrics.sstables);
            assertEquals(expected.length, controller.buildFilter().maxSSTableIndexesPerExpression(controller));
        }
        finally
        {
            controller.finish();
        }
    }

    /**
     * @return where the keys of the result are in the given list
     */
    private static List<Integer> keysOf(ReadCommand command, List<Integer> keys)
    {
        List<Integer> found = new ArrayList<>();
        for (int pk : executeLocalPks(command))
            found.add(keys.indexOf(pk));
        Collections.sort(found);
        return found;
    }

    @Test
    public void testMultiRangeCountsSSTableRowsOnce()
    {
        createTable("CREATE TABLE %s (pk int PRIMARY KEY, v int) " +
                    "WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': false}");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");

        for (int pk = 0; pk < 100; pk++)
            execute("INSERT INTO %s (pk, v) VALUES (?, ?)", pk, pk % 5);
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertEquals(1, cfs.getLiveSSTables().size());
        SSTableReader sstable = cfs.getLiveSSTables().iterator().next();

        SelectStatement stmt = (SelectStatement) QueryProcessor.parseStatement(formatQuery("SELECT * FROM %s WHERE v = 1"),
                                                                               ClientState.forInternalCalls());
        PartitionRangeReadCommand rangeCmd = (PartitionRangeReadCommand) stmt.getQuery(QueryOptions.DEFAULT, FBUtilities.nowInSeconds());

        // Split the full range into 4 consecutive ranges that all intersect the single SSTable.
        IPartitioner partitioner = cfs.getPartitioner();
        AbstractBounds<PartitionPosition> full = rangeCmd.dataRange().keyRange();
        Token mid = partitioner.midpoint(sstable.first.getToken(), sstable.last.getToken());
        Token q1 = partitioner.midpoint(sstable.first.getToken(), mid);
        Token q3 = partitioner.midpoint(mid, sstable.last.getToken());
        Pair<AbstractBounds<PartitionPosition>, AbstractBounds<PartitionPosition>> halves = full.split(mid.maxKeyBound());
        Pair<AbstractBounds<PartitionPosition>, AbstractBounds<PartitionPosition>> leftQuarters = halves.left.split(q1.maxKeyBound());
        Pair<AbstractBounds<PartitionPosition>, AbstractBounds<PartitionPosition>> rightQuarters = halves.right.split(q3.maxKeyBound());
        List<AbstractBounds<PartitionPosition>> fourRanges = Arrays.asList(leftQuarters.left, leftQuarters.right, rightQuarters.left, rightQuarters.right);

        MultiRangeReadCommand multiCmd = MultiRangeReadCommand.create(rangeCmd, fourRanges, true);

        IndexFeatureSet featureSet = Version.current(KEYSPACE).onDiskFormat().indexFeatureSet();
        QueryController singleController = new QueryController(cfs, rangeCmd, featureSet, new QueryContext(), null);
        QueryController multiController = new QueryController(cfs, multiCmd, featureSet, new QueryContext(), null);

        Plan.TableMetrics singleMetrics = singleController.planFactory.tableMetrics;
        Plan.TableMetrics multiMetrics = multiController.planFactory.tableMetrics;
        assertEquals(sstable.getTotalRows(), singleMetrics.rows);
        assertEquals(sstable.getTotalRows(), multiMetrics.rows);
        assertEquals(singleMetrics.avgCellsPerRow, multiMetrics.avgCellsPerRow, 0.0);
        assertEquals(singleMetrics.avgBytesPerRow, multiMetrics.avgBytesPerRow, 0.0);
        assertEquals(1, multiMetrics.sstables);
        assertTrue(multiMetrics.avgCellsPerRow > 0.0);
        assertTrue(multiMetrics.avgBytesPerRow > 0.0);
    }

    @Test
    public void testTokenRangeContainsAndBm25Estimates()
    {
        DoubleSupplier savedHitRate = Plan.hitRateSupplier;
        Plan.hitRateSupplier = () -> 1.0;
        StorageCompatibilityMode savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        SAIUtil.setCurrentVersion(Version.JA);
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(50);
        CassandraRelevantProperties.SAI_QUERY_PLAN_METRICS_ENABLED.setBoolean(true);
        try
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, tags set<text>, votes int, vec vector<float, 2>, body text) " +
                        "WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': false}");
            createIndex("CREATE INDEX ON %s(tags) USING 'sai'");
            createIndex("CREATE INDEX ON %s(votes) USING 'sai'");
            createIndex("CREATE INDEX ON %s(vec) USING 'sai' WITH OPTIONS = {'similarity_function': 'euclidean'}");
            createIndex("CREATE INDEX ON %s(body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");

            for (int pk = 0; pk < 800; pk++)
            {
                String tag = pk % 10 == 0 ? "target" : "other";
                String body = (pk % 4 == 0 ? "alpha beta" : "alpha gamma") + " filler".repeat(1 + (pk % 9));
                execute("INSERT INTO %s (pk, tags, votes, vec, body) VALUES (?, ?, ?, ?, ?)",
                        pk, Set.of(tag, "all"), pk, vector((float) (pk % 20), 1f), body);
            }
            flush();

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            assertEquals(1, cfs.getLiveSSTables().size());
            SSTableReader sstable = cfs.getLiveSSTables().iterator().next();

            String cql = "SELECT pk FROM %s WHERE tags CONTAINS 'target' ORDER BY body BM25 OF 'alpha beta' LIMIT 10 WITH bm25_options = {'operator': 'OR'}";
            PartitionRangeReadCommand fullCmd = (PartitionRangeReadCommand) parseReadCommand(cql);

            IPartitioner partitioner = cfs.getPartitioner();
            AbstractBounds<PartitionPosition> full = fullCmd.dataRange().keyRange();
            Token mid = partitioner.midpoint(sstable.first.getToken(), sstable.last.getToken());
            Token q1 = partitioner.midpoint(sstable.first.getToken(), mid);
            Token q3 = partitioner.midpoint(mid, sstable.last.getToken());
            Pair<AbstractBounds<PartitionPosition>, AbstractBounds<PartitionPosition>> halves = full.split(mid.maxKeyBound());
            Pair<AbstractBounds<PartitionPosition>, AbstractBounds<PartitionPosition>> leftQuarters = halves.left.split(q1.maxKeyBound());
            Pair<AbstractBounds<PartitionPosition>, AbstractBounds<PartitionPosition>> rightQuarters = halves.right.split(q3.maxKeyBound());

            PartitionRangeReadCommand quarterCmd = fullCmd.forSubRange(leftQuarters.right, true);
            List<AbstractBounds<PartitionPosition>> fourRanges = Arrays.asList(leftQuarters.left, leftQuarters.right, rightQuarters.left, rightQuarters.right);
            MultiRangeReadCommand multiCmd = MultiRangeReadCommand.create(fullCmd, fourRanges, true);

            IndexFeatureSet featureSet = Version.JA.onDiskFormat().indexFeatureSet();
            Orderer fullOrderer = Orderer.from(cfs.indexManager, fullCmd.rowFilter());
            Orderer quarterOrderer = Orderer.from(cfs.indexManager, quarterCmd.rowFilter());
            Orderer multiOrderer = Orderer.from(cfs.indexManager, multiCmd.rowFilter());

            QueryController fullController = new QueryController(cfs, fullCmd, fullOrderer, featureSet, new QueryContext(), null);
            QueryController quarterController = new QueryController(cfs, quarterCmd, quarterOrderer, featureSet, new QueryContext(), null);
            QueryController multiController = new QueryController(cfs, multiCmd, multiOrderer, featureSet, new QueryContext(), null);
            try
            {
                assertEquals(50, fullController.maxFilterThenSortKeys());
                assertEquals(50, quarterController.maxFilterThenSortKeys());
                assertEquals(50, multiController.maxFilterThenSortKeys());

                assertEquals(1.0, fullController.queryRangeFraction(), 1e-6);
                assertEquals(1.0, multiController.queryRangeFraction(), 1e-6);
                assertTrue("Expected quarter range fraction < 1.0, got " + quarterController.queryRangeFraction(),
                           quarterController.queryRangeFraction() > 0.0 && quarterController.queryRangeFraction() < 0.75);

                assertEquals(sstable.getTotalRows(), fullController.planFactory.tableMetrics.rows);
                assertEquals(sstable.getTotalRows(), multiController.planFactory.tableMetrics.rows);
                assertTrue(quarterController.planFactory.tableMetrics.rows < fullController.planFactory.tableMetrics.rows);

                Plan fullPlan = fullController.buildPlan();
                Plan multiPlan = multiController.buildPlan();
                Plan quarterPlan = quarterController.buildPlan();

                // Full-ring and full multi-range CONTAINS (~80 keys > cap 50) pick Bm25IndexScan.
                assertTrue(fullPlan.contains(p -> p instanceof Plan.Bm25IndexScan));
                assertTrue(multiPlan.contains(p -> p instanceof Plan.Bm25IndexScan));
                assertFalse(fullPlan.contains(p -> p instanceof Plan.KeysSort));
                assertFalse(multiPlan.contains(p -> p instanceof Plan.KeysSort));

                // Quarter-ring CONTAINS (~20 in-range keys <= cap 50) stays under cap and picks KeysSort.
                assertTrue(Double.isFinite(quarterPlan.fullCost()));
                assertTrue(quarterPlan.contains(p -> p instanceof Plan.KeysSort));
            }
            finally
            {
                fullController.finish();
                quarterController.finish();
                multiController.finish();
            }

            // Single-token equality token(pk) = token(?) must not be treated as a full-ring wrap-around range.
            PartitionRangeReadCommand tokenEqCmd = (PartitionRangeReadCommand) parseReadCommand("SELECT pk FROM %s WHERE token(pk) = token(10) AND tags CONTAINS 'target' ORDER BY body BM25 OF 'alpha beta' LIMIT 10 WITH bm25_options = {'operator': 'OR'}");
            Orderer tokenEqOrderer = Orderer.from(cfs.indexManager, tokenEqCmd.rowFilter());
            QueryController tokenEqController = new QueryController(cfs, tokenEqCmd, tokenEqOrderer, featureSet, new QueryContext(), null);
            try
            {
                assertTrue(tokenEqController.queryRangeFraction() < 0.05);
                assertTrue(tokenEqController.planFactory.tableMetrics.rows < sstable.getTotalRows());
                Plan tokenEqPlan = tokenEqController.buildPlan();
                assertTrue(tokenEqPlan.contains(p -> p instanceof Plan.KeysSort));
            }
            finally
            {
                tokenEqController.finish();
            }

            // Non-contiguous vnode MultiRangeReadCommand skips out-of-range gap keys in materializeKeys and matches SORT_THEN_FILTER parity.
            List<AbstractBounds<PartitionPosition>> gappedVnodes = Arrays.asList(leftQuarters.left, rightQuarters.right);
            String baseVnodeCql = "SELECT pk FROM %s WHERE tags CONTAINS 'target' ORDER BY body BM25 OF 'alpha beta' LIMIT 10";
            MultiRangeReadCommand defVnode = MultiRangeReadCommand.create((PartitionRangeReadCommand) parseReadCommand(baseVnodeCql + " WITH bm25_options = {'operator': 'OR'}"), gappedVnodes, true);
            MultiRangeReadCommand ftsVnode = MultiRangeReadCommand.create((PartitionRangeReadCommand) parseReadCommand(baseVnodeCql + FILTER_THEN_SORT + " AND bm25_options = {'operator': 'OR'}"), gappedVnodes, true);
            MultiRangeReadCommand stfVnode = MultiRangeReadCommand.create((PartitionRangeReadCommand) parseReadCommand(baseVnodeCql + SORT_THEN_FILTER + " AND bm25_options = {'operator': 'OR'}"), gappedVnodes, true);

            // Cap 60 exceeds the ~40 in-range 'target' keys across the two quarters, but is below the ~80 total keys spanning mergeRange.
            CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(60);
            TableQueryMetrics.PerTable.QueryPlanMetrics metrics = StorageAttachedIndexGroup.getIndexGroup(cfs)
                                                                                           .queryMetrics()
                                                                                           .perTableMetrics.get(TableQueryMetrics.QueryKind.ALL)
                                                                                           .queryPlanMetrics;
            long ftsBefore = metrics.filterThenSortQueriesCompleted.getCount();
            long stfBefore = metrics.sortThenFilterQueriesCompleted.getCount();
            List<Integer> ftsPks = executeLocalPks(ftsVnode);
            assertEquals(1L, metrics.filterThenSortQueriesCompleted.getCount() - ftsBefore);
            assertEquals(0L, metrics.sortThenFilterQueriesCompleted.getCount() - stfBefore);

            List<Integer> defPks = executeLocalPks(defVnode);
            List<Integer> stfPks = executeLocalPks(stfVnode);
            assertFalse(stfPks.isEmpty());
            assertEquals(stfPks, defPks);
            assertEquals(stfPks, ftsPks);

            // Lowering the cap below the in-range count switches vnode FILTER_THEN_SORT to sort-then-filter with identical results.
            CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(5);
            ftsBefore = metrics.filterThenSortQueriesCompleted.getCount();
            stfBefore = metrics.sortThenFilterQueriesCompleted.getCount();
            List<Integer> switchedPks = executeLocalPks(ftsVnode);
            assertEquals(0L, metrics.filterThenSortQueriesCompleted.getCount() - ftsBefore);
            assertEquals(1L, metrics.sortThenFilterQueriesCompleted.getCount() - stfBefore);
            assertEquals(stfPks, switchedPks);

            // Single-partition BM25, restricted scalar ORDER BY, and restricted ANN remain unaffected by format JA BM25 range scaling.
            CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(50);
            ReadCommand spBm25Cmd = parseReadCommand("SELECT pk FROM %s WHERE pk = 0 AND tags CONTAINS 'target' ORDER BY body BM25 OF 'alpha' LIMIT 10");
            Orderer spOrderer = Orderer.from(cfs.indexManager, spBm25Cmd.rowFilter());
            QueryController spController = new QueryController(cfs, spBm25Cmd, spOrderer, featureSet, new QueryContext(), null);
            try
            {
                assertEquals(1.0, spController.queryRangeFraction(), 1e-6);
                assertEquals(sstable.getTotalRows(), spController.planFactory.tableMetrics.rows);
                assertEquals(0, spController.v10Bm25SSTables(spOrderer).v10Filtered);
                assertEquals(Integer.MAX_VALUE, spController.maxFilterThenSortKeys());
            }
            finally
            {
                spController.finish();
            }

            PartitionRangeReadCommand scalarQuarterCmd = ((PartitionRangeReadCommand) parseReadCommand("SELECT pk FROM %s WHERE tags CONTAINS 'target' ORDER BY votes DESC LIMIT 10")).forSubRange(leftQuarters.right, true);
            QueryController scalarController = new QueryController(cfs, scalarQuarterCmd, Orderer.from(cfs.indexManager, scalarQuarterCmd.rowFilter()), featureSet, new QueryContext(), null);
            try
            {
                assertEquals(1.0, scalarController.queryRangeFraction(), 1e-6);
                assertEquals(sstable.getTotalRows(), scalarController.planFactory.tableMetrics.rows);
                assertEquals(Integer.MAX_VALUE, scalarController.maxFilterThenSortKeys());
            }
            finally
            {
                scalarController.finish();
            }

            PartitionRangeReadCommand annQuarterCmd = ((PartitionRangeReadCommand) parseReadCommand("SELECT pk FROM %s WHERE tags CONTAINS 'target' ORDER BY vec ANN OF [1, 0] LIMIT 10")).forSubRange(leftQuarters.right, true);
            QueryController annController = new QueryController(cfs, annQuarterCmd, Orderer.from(cfs.indexManager, annQuarterCmd.rowFilter()), featureSet, new QueryContext(), null);
            try
            {
                assertEquals(1.0, annController.queryRangeFraction(), 1e-6);
                assertEquals(sstable.getTotalRows(), annController.planFactory.tableMetrics.rows);
                assertEquals(50, annController.maxFilterThenSortKeys());
            }
            finally
            {
                annController.finish();
            }

            // Non-JA (GA) restricted BM25 keeps full-SSTable row estimates while still enforcing maxFilterThenSortKeys.
            SAIUtil.setCurrentVersion(Version.GA);
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, tags set<text>, body text) " +
                        "WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': false}");
            createIndex("CREATE INDEX ON %s(tags) USING 'sai'");
            createIndex("CREATE INDEX ON %s(body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");
            for (int pk = 0; pk < 200; pk++)
                execute("INSERT INTO %s (pk, tags, body) VALUES (?, ?, 'alpha beta')", pk, Set.of(pk % 10 == 0 ? "target" : "other"));
            flush();
            ColumnFamilyStore gaCfs = getCurrentColumnFamilyStore();
            SSTableReader gaSstable = gaCfs.getLiveSSTables().iterator().next();
            PartitionRangeReadCommand gaFullCmd = (PartitionRangeReadCommand) parseReadCommand(cql);
            Token gaMid = partitioner.midpoint(gaSstable.first.getToken(), gaSstable.last.getToken());
            PartitionRangeReadCommand gaHalfCmd = gaFullCmd.forSubRange(gaFullCmd.dataRange().keyRange().split(gaMid.maxKeyBound()).left, true);
            Orderer gaOrderer = Orderer.from(gaCfs.indexManager, gaHalfCmd.rowFilter());
            QueryController gaController = new QueryController(gaCfs, gaHalfCmd, gaOrderer, Version.GA.onDiskFormat().indexFeatureSet(), new QueryContext(), null);
            try
            {
                assertEquals(1.0, gaController.queryRangeFraction(), 1e-6);
                assertEquals(gaSstable.getTotalRows(), gaController.planFactory.tableMetrics.rows);
                assertEquals(0, gaController.v10Bm25SSTables(gaOrderer).v10Filtered);
                assertEquals(50, gaController.maxFilterThenSortKeys());
            }
            finally
            {
                gaController.finish();
            }
        }
        finally
        {
            Plan.hitRateSupplier = savedHitRate;
            DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        }
    }

    @Test
    public void testFormatJAConjunctiveBm25SkipsLessSelectiveTermIntersections()
    {
        DoubleSupplier savedHitRate = Plan.hitRateSupplier;
        Plan.hitRateSupplier = () -> 1.0;
        StorageCompatibilityMode savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        SAIUtil.setCurrentVersion(Version.JA);
        CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(10_000);
        try
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, tag text, body text) " +
                        "WITH compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': false}");
            createIndex("CREATE INDEX ON %s(tag) USING 'sai'");
            createIndex("CREATE INDEX ON %s(body) USING 'sai' WITH OPTIONS = {'index_analyzer': 'standard'}");

            for (int s = 0; s < 4; s++)
            {
                int base = s * 500;
                for (int pk = base; pk < base + 500; pk++)
                {
                    String tag = pk % 10 == 0 ? "t10" : (pk % 2 == 0 ? "t50" : "other");
                    StringBuilder body = new StringBuilder();
                    if (pk % 3 == 0)
                        body.append("alpha ");
                    if (pk % 2 == 0)
                        body.append("beta ");
                    if (pk % 100 == 2)
                        body.append("rareword rarefilter ");
                    body.append("doc").append(pk % 17);
                    execute("INSERT INTO %s (pk, tag, body) VALUES (?, ?, ?)", pk, tag, body.toString());
                }
                flush();
            }

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            assertEquals(4, cfs.getLiveSSTables().size());
            IndexFeatureSet featureSet = Version.JA.onDiskFormat().indexFeatureSet();

            // When BM25 terms ('alpha' ~33%, 'beta' ~50%) are less selective than the WHERE filter ('t10' ~10%),
            // format JA skips adding cross-SSTable BM25 term intersections and keeps exact non-empty result parity.
            String medCql = "SELECT pk FROM %s WHERE tag = 't10' ORDER BY body BM25 OF 'alpha beta' LIMIT 100";
            ReadCommand medCmd = parseReadCommand(medCql);
            Orderer medOrderer = Orderer.from(cfs.indexManager, medCmd.rowFilter());
            QueryController medController = new QueryController(cfs, medCmd, medOrderer, featureSet, new QueryContext(), null);
            try
            {
                Plan plan = medController.buildPlan();
                assertTrue(plan.contains(p -> p instanceof Plan.KeysSort));
                assertFalse("Should not intersect less selective BM25 terms on format JA:\n" + plan.toStringRecursive(Redaction.NONE),
                            plan.contains(p -> p instanceof Plan.Intersection));
            }
            finally
            {
                medController.finish();
            }
            Object[][] medRows = getRows(execute(medCql));
            assertTrue(medRows.length > 0);
            assertRowsIgnoringOrder(execute(medCql + SORT_THEN_FILTER), medRows);
            assertRowsIgnoringOrder(execute(medCql + FILTER_THEN_SORT), medRows);

            // With query_optimization_level = 0, heuristic BM25 term pruning is disabled.
            String opt0Cql = medCql + " WITH optimizer_options = {'query_optimization_level': 0}";
            ReadCommand opt0Cmd = parseReadCommand(opt0Cql);
            Orderer opt0Orderer = Orderer.from(cfs.indexManager, opt0Cmd.rowFilter());
            QueryController opt0Controller = new QueryController(cfs, opt0Cmd, opt0Orderer, featureSet, new QueryContext(), null);
            try
            {
                Plan plan = opt0Controller.buildPlan();
                assertTrue(plan.contains(p -> p instanceof Plan.Intersection));
            }
            finally
            {
                opt0Controller.finish();
            }

            // A rare BM25 term (~1%, on pk % 100 == 2 with tag='t50') more selective than a broad WHERE filter ('t50' ~40%)
            // is still intersected into whereKeysPlan and returns non-empty matching rows.
            String rareCql = "SELECT pk FROM %s WHERE tag = 't50' ORDER BY body BM25 OF 'rareword beta' LIMIT 100";
            ReadCommand rareCmd = parseReadCommand(rareCql + FILTER_THEN_SORT);
            Orderer rareOrderer = Orderer.from(cfs.indexManager, rareCmd.rowFilter());
            QueryController rareController = new QueryController(cfs, rareCmd, rareOrderer, featureSet, new QueryContext(), null);
            try
            {
                Plan plan = rareController.buildPlan();
                assertTrue(plan.contains(p -> p instanceof Plan.KeysSort));
                assertTrue(plan.contains(p -> p instanceof Plan.Intersection));
                assertEquals(20.0, plan.firstNodeOfType(Plan.LiteralIndexScan.class).expectedKeys(), 5.0);
            }
            finally
            {
                rareController.finish();
            }
            Object[][] rareRows = getRows(execute(rareCql));
            assertEquals(20, rareRows.length);
            assertRowsIgnoringOrder(execute(rareCql + FILTER_THEN_SORT), rareRows);
            assertRowsIgnoringOrder(execute(rareCql + SORT_THEN_FILTER), rareRows);

            // When the WHERE source exceeds maxFilterThenSortKeys, less selective BM25 terms are still intersected
            // so the narrowed intersection can remain under the cap.
            CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(150);
            String capCql = "SELECT pk FROM %s WHERE tag = 't10' ORDER BY body BM25 OF 'alpha' LIMIT 100";
            ReadCommand capCmd = parseReadCommand(capCql);
            Orderer capOrderer = Orderer.from(cfs.indexManager, capCmd.rowFilter());
            QueryController capController = new QueryController(cfs, capCmd, capOrderer, featureSet, new QueryContext(), null);
            try
            {
                Plan plan = capController.buildPlan();
                assertTrue(plan.contains(p -> p instanceof Plan.KeysSort));
                assertTrue(plan.contains(p -> p instanceof Plan.Intersection));
            }
            finally
            {
                capController.finish();
            }
            Object[][] capRows = getRows(execute(capCql));
            assertTrue(capRows.length > 0);
            assertRowsIgnoringOrder(execute(capCql + SORT_THEN_FILTER), capRows);

            // A selective filter on the same BM25 column ('rarefilter' ~1%) is kept under KeysSort rather than
            // collapsing directly into Bm25IndexScan for a broader BM25 query term ('beta' ~50%).
            CassandraRelevantProperties.SAI_MAX_FILTER_THEN_SORT_KEYS.setInt(10_000);
            String sameColCql = "SELECT pk FROM %s WHERE body : 'rarefilter' ORDER BY body BM25 OF 'beta' LIMIT 100";
            ReadCommand sameColCmd = parseReadCommand(sameColCql);
            Orderer sameColOrderer = Orderer.from(cfs.indexManager, sameColCmd.rowFilter());
            QueryController sameColController = new QueryController(cfs, sameColCmd, sameColOrderer, featureSet, new QueryContext(), null);
            try
            {
                Plan plan = sameColController.buildPlan();
                assertTrue(plan.contains(p -> p instanceof Plan.KeysSort));
                assertFalse(plan.contains(p -> p instanceof Plan.Bm25IndexScan));
                assertEquals(20.0, plan.firstNodeOfType(Plan.LiteralIndexScan.class).expectedKeys(), 5.0);
            }
            finally
            {
                sameColController.finish();
            }
            Object[][] sameColRows = getRows(execute(sameColCql));
            assertEquals(20, sameColRows.length);
            assertRowsIgnoringOrder(execute(sameColCql + SORT_THEN_FILTER), sameColRows);

            // A missing conjunctive BM25 term still short-circuits to an empty result.
            String missingCql = "SELECT pk FROM %s WHERE tag = 't10' ORDER BY body BM25 OF 'nonexistent alpha' LIMIT 10";
            assertEmpty(execute(missingCql));
        }
        finally
        {
            Plan.hitRateSupplier = savedHitRate;
            DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        }
    }

    @Test
    public void testMultiColumnBm25SelectivityCachedAfterFinishAndKeysSortSelectivity()
    {
        StorageCompatibilityMode savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        SAIUtil.setCurrentVersion(Version.JA);
        try
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, tag int, code text, body text) " +
                        "WITH allow_multi_column_bm25 = true " +
                        "AND compaction = {'class': 'SizeTieredCompactionStrategy', 'enabled': false}");
            createIndex("CREATE CUSTOM INDEX ON %s(tag) USING 'StorageAttachedIndex'");
            createIndex("CREATE CUSTOM INDEX ON %s(code) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'keyword'}");
            createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");

            // 100 rows share tag = 1, while only 10 rows match the BM25 words across code/body.
            for (int pk = 0; pk < 100; pk++)
            {
                String code = pk < 5 ? "alpha beta" : "other";
                String body = pk < 10 ? "alpha beta" : "unrelated words";
                execute("INSERT INTO %s (pk, tag, code, body) VALUES (?, 1, ?, ?)", pk, code, body);
            }
            flush();

            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            SSTableReader sstable = cfs.getLiveSSTables().iterator().next();
            IndexFeatureSet featureSet = Version.JA.onDiskFormat().indexFeatureSet();

            IndexContext tagCtx = cfs.indexManager.getBestIndexFor(cfs.metadata().getColumn(ColumnIdentifier.getInterned("tag", false)),
                                                                   Operator.EQ,
                                                                   IndexHints.NONE)
                                                  .map(idx -> ((StorageAttachedIndex) idx).getIndexContext())
                                                  .get();
            Expression tagExpr = new Expression(tagCtx).add(Operator.EQ, Int32Type.instance.decompose(1));

            // Conjunctive multi-column BM25 skips WHERE-term intersection, so KeysSort must apply bm25Selectivity,
            // and estimateBM25Selectivity must return its cached value after finish() without reopening views.
            String andCql = "SELECT pk FROM %s WHERE tag = 1 ORDER BY (code ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 5";
            PartitionRangeReadCommand andCmd = (PartitionRangeReadCommand) parseReadCommand(andCql);
            Orderer andOrderer = Orderer.from(cfs.indexManager, andCmd.rowFilter());
            QueryController andController = new QueryController(cfs, andCmd, andOrderer, featureSet, new QueryContext(), null);
            double expectedAndSelectivity;
            try
            {
                assertEquals(2, andOrderer.queryTermCount());
                assertEquals(2, andOrderer.getMultiColumnBM25Query().minimumShouldMatch());
                andController.buildPlan();
                expectedAndSelectivity = andController.estimateBM25Selectivity(andOrderer);
                assertTrue("Expected selective multi-column BM25 estimate, got " + expectedAndSelectivity,
                           expectedAndSelectivity > 0.0 && expectedAndSelectivity < 0.25);

                Plan.KeysIteration source = andController.planFactory.indexScan(tagExpr, 100L);
                Plan.KeysIteration keysSort = andController.planFactory.sort(source, andOrderer);
                assertTrue(keysSort instanceof Plan.KeysSort);
                assertEquals(expectedAndSelectivity, keysSort.selectivity(), 1e-6);
            }
            finally
            {
                andController.finish();
            }

            int refsAfterFinish = sstable.selfRef().globalCount();
            assertEquals(expectedAndSelectivity, andController.estimateBM25Selectivity(andOrderer), 0.0);
            assertEquals(refsAfterFinish, sstable.selfRef().globalCount());

            // Mixed-analyzer OR multi-column BM25 where column 0 (keyword) produces 1 term while aligned query has 2 words.
            String orCql = "SELECT pk FROM %s WHERE tag = 1 ORDER BY (code ^ 2.0, body ^ 1.0) BM25 OF 'alpha beta' LIMIT 5 WITH bm25_options = {'operator': 'OR'}";
            PartitionRangeReadCommand orCmd = (PartitionRangeReadCommand) parseReadCommand(orCql);
            Orderer orOrderer = Orderer.from(cfs.indexManager, orCmd.rowFilter());
            QueryController orController = new QueryController(cfs, orCmd, orOrderer, featureSet, new QueryContext(), null);
            double expectedOrSelectivity;
            try
            {
                assertEquals(2, orOrderer.queryTermCount());
                assertEquals(1, orOrderer.getMultiColumnBM25Query().minimumShouldMatch());
                orController.buildPlan();
                expectedOrSelectivity = orController.estimateBM25Selectivity(orOrderer);
                assertTrue("Expected selective OR multi-column BM25 estimate, got " + expectedOrSelectivity,
                           expectedOrSelectivity > 0.0 && expectedOrSelectivity < 0.5);

                Plan.KeysIteration source = orController.planFactory.indexScan(tagExpr, 100L);
                Plan.KeysIteration keysSort = orController.planFactory.sort(source, orOrderer);
                assertTrue(keysSort instanceof Plan.KeysSort);
                assertEquals(expectedOrSelectivity, keysSort.selectivity(), 1e-6);

                // A selective predicate on a secondary participating column (body) must not be multiplied twice.
                IndexContext bodyCtx = cfs.indexManager.getBestIndexFor(cfs.metadata().getColumn(ColumnIdentifier.getInterned("body", false)),
                                                                        Operator.ANALYZER_MATCHES,
                                                                        IndexHints.NONE)
                                                       .map(idx -> ((StorageAttachedIndex) idx).getIndexContext())
                                                       .get();
                Expression bodyBetaExpr = new Expression(bodyCtx).add(Operator.ANALYZER_MATCHES, ByteBufferUtil.bytes("beta"));
                Plan.KeysIteration bodyBetaSource = orController.planFactory.indexScan(bodyBetaExpr, 10L);
                Plan.KeysIteration bodyBetaSort = orController.planFactory.sort(bodyBetaSource, orOrderer);
                assertEquals(Math.min(bodyBetaSource.selectivity(), expectedOrSelectivity), bodyBetaSort.selectivity(), 1e-6);
                assertTrue(bodyBetaSort.selectivity() > bodyBetaSource.selectivity() * expectedOrSelectivity);
            }
            finally
            {
                orController.finish();
            }

            int orRefsAfterFinish = sstable.selfRef().globalCount();
            assertEquals(expectedOrSelectivity, orController.estimateBM25Selectivity(orOrderer), 0.0);
            assertEquals(orRefsAfterFinish, sstable.selfRef().globalCount());
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        }
    }

    @Test
    public void testBm25SelectivityOfPatterns() throws Throwable
    {
        StorageCompatibilityMode savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        SAIUtil.setCurrentVersion(Version.JA);
        try
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, body text)");
            createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
            for (int pk = 0; pk < 100; pk++)
                execute("INSERT INTO %s (pk, body) VALUES (?, ?)", pk, (pk < 10 ? "alpha" : pk < 30 ? "alpine" : "beta") + (pk % 20 == 0 ? " ab" : pk % 20 == 1 ? " abc" : ""));

            Injections.Counter searches = Injections.newCounter("dictionary_searches")
                                                    .add(InvokePointBuilder.newInvokePoint()
                                                                           .onClass(QueryController.class)
                                                                           .onMethod("estimateMatchingRowCountUsingIndex"))
                                                    .build();
            Injections.inject(searches);
            for (boolean isFlushed : new boolean[]{ false, true })
            {
                if (isFlushed)
                    flush();
                for (boolean usesStatistics : new boolean[]{ false, true })
                {
                    CassandraRelevantProperties.SAI_QUERY_OPTIMIZATION_USE_TERM_STATISTICS.setBoolean(usesStatistics);
                    searches.reset();
                    // all rows without a prefix, and those with a term that has it otherwise
                    assertEquals(1.0, bm25Selectivity("alpha", "'fuzziness': '1'"), 0.0);
                    assertEquals(0.3, bm25Selectivity("alpha", "'fuzziness': '1', 'prefix_length': '2'"), 0.01);
                    assertEquals(0.3, bm25Selectivity("alp", "'prefix': 'true'"), 0.01);
                    assertEquals(0.0, bm25Selectivity("gamma", "'fuzziness': '1', 'prefix_length': '2'"), 0.01);
                    // one word can't be two
                    assertEquals(0.0, bm25Selectivity("alpha", "'fuzziness': '1', 'minimum_should_match': '2'"), 0.0);
                    assertEquals("Patterns must not be searched in the dictionary", 0, searches.get());

                    assertEquals(0.1, bm25Selectivity("alpha", "'operator': 'OR'"), 0.01);
                    // words this short have no edits
                    assertEquals(0.05, bm25Selectivity("ab", "'fuzziness': 'AUTO'"), 0.01);
                    assertEquals(0.79, bm25Selectivity("beta alp", "'prefix': 'true', 'operator': 'OR'"), 0.02);
                    assertEquals(0.21, bm25Selectivity("beta alp", "'prefix': 'true'"), 0.02);
                }
            }
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        }
    }

    private double bm25Selectivity(String words, String options)
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        ReadCommand command = parseReadCommand("SELECT pk FROM %s ORDER BY body BM25 OF '" + words + "' LIMIT 5 WITH bm25_options = {" + options + '}');
        Orderer orderer = Orderer.from(cfs.indexManager, command.rowFilter());
        QueryController controller = new QueryController(cfs, command, orderer, Version.JA.onDiskFormat().indexFeatureSet(), new QueryContext(), null);
        try
        {
            return controller.estimateBM25Selectivity(orderer);
        }
        finally
        {
            controller.finish();
        }
    }

    private static List<Integer> executeLocalPks(ReadCommand command)
    {
        List<Integer> pks = new ArrayList<>();
        try (ReadExecutionController controller = command.executionController();
             UnfilteredPartitionIterator partitions = command.executeLocally(controller))
        {
            while (partitions.hasNext())
            {
                try (UnfilteredRowIterator rows = partitions.next())
                {
                    if (rows.hasNext())
                        pks.add(Int32Type.instance.compose(rows.partitionKey().getKey()));
                }
            }
        }
        Collections.sort(pks);
        return pks;
    }
}
