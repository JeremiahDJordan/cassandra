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
import java.util.stream.Collectors;

import com.google.common.collect.Iterables;

import org.junit.Test;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.MultiRangeReadCommand;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.Pair;

import static org.junit.Assert.assertEquals;

public class QueryControllerTest extends SAITester
{
    private static final long GIB = 1L << 30;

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
