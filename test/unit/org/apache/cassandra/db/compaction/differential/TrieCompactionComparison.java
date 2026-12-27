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

package org.apache.cassandra.db.compaction.differential;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import javax.annotation.Nullable;

import org.slf4j.LoggerFactory;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ClusteringPrefix;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.compaction.CompactionTask;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.differential.DifferentialCompactionTester.CapturedOutput;
import org.apache.cassandra.db.compaction.differential.DifferentialCompactionTester.CapturedSSTable;
import org.apache.cassandra.db.compaction.differential.DifferentialCompactionTester.TaskFactory;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.WrappingUnfilteredRowIterator;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.SSTableTxnWriter;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.io.sstable.format.trie.LiveSummary;
import org.apache.cassandra.io.sstable.format.trie.TrieTableFormat;
import org.apache.cassandra.io.sstable.format.trie.TrieTablePartitions;
import org.apache.cassandra.io.sstable.format.trie.TrieTableReader;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.schema.TableMetadata;

import static org.apache.cassandra.db.compaction.differential.DifferentialCompactionTester.descriptors;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

/**
 * Compacts the same data in BTI sstables with the iterators, and in trie sstables with the trie merger and with the
 * iterators, and asserts that the outputs have the same effective content. An output can differ in what it keeps of the
 * data that a deletion of the same sstable covers, see {@link SSTableRecords#effectiveRecords}.
 */
final class TrieCompactionComparison
{
    /** How the data is compacted. */
    enum Pipeline
    {
        BTI_ITERATOR, TRIE_MERGER, TRIE_ITERATOR;

        SSTableFormat<?, ?> format()
        {
            return this == BTI_ITERATOR ? BtiFormat.getInstance() : TrieTableFormat.getInstance();
        }

        /** Makes compactions of sstables in the format of this pipeline use it, until the result is closed. */
        WithProperties select()
        {
            return new WithProperties().set(CassandraRelevantProperties.ALLOW_CURSOR_COMPACTION, false)
                                       .set(CassandraRelevantProperties.ALLOW_TRIE_COMPACTION, this == TRIE_MERGER);
        }
    }

    private final DifferentialCompactionTester tester;

    TrieCompactionComparison(DifferentialCompactionTester tester)
    {
        this.tester = tester;
    }

    /** Returns the output of the BTI iterator pipeline. */
    CapturedOutput compare(ColumnFamilyStore cfs, Set<SSTableReader> inputs, TaskFactory taskFactory, long gcBefore) throws Exception
    {
        assertFalse("scenario produced no input sstables", inputs.isEmpty());
        TaskFactory task = DifferentialCompactionTester.withFixedNow(taskFactory.nowInSeconds(), taskFactory);
        Set<Descriptor> originals = descriptors(cfs.getLiveSSTables());
        Set<Descriptor> inputDescriptors = descriptors(inputs);
        assertTrue("input is not live", originals.containsAll(inputDescriptors));

        // reopened, as a reader opened before a schema change keeps the old one
        setLive(cfs, originals);
        Map<Descriptor, Descriptor> bti = inFormat(cfs, inputDescriptors, BtiFormat.getInstance());
        Map<Descriptor, Descriptor> trie = inFormat(cfs, inputDescriptors, TrieTableFormat.getInstance());
        Map<Descriptor, Descriptor> trieWithDroppedData = null;
        try
        {
            // An sstable with data of a dropped column doesn't expire when its copy, which leaves that out, does.
            if (!cfs.metadata().droppedColumns.isEmpty() && !expireAlike(inputDescriptors, bti, trie))
            {
                trieWithDroppedData = trie;
                deleteConverted(bti);
                bti = inFormat(cfs, Collections.emptySet(), BtiFormat.getInstance());
                trie = inFormat(cfs, Collections.emptySet(), TrieTableFormat.getInstance());
            }
            CapturedOutput captured = new CapturedOutput();
            List<String> expected = compact(cfs, bti, inputDescriptors, Pipeline.BTI_ITERATOR, gcBefore, task, captured);
            for (Pipeline pipeline : new Pipeline[]{ Pipeline.TRIE_ITERATOR, Pipeline.TRIE_MERGER })
                assertSameRecords(Pipeline.BTI_ITERATOR, pipeline, expected, compact(cfs, trie, inputDescriptors, pipeline, gcBefore, task, null));
            if (trieWithDroppedData != null)
                assertSameRecords(Pipeline.TRIE_ITERATOR, Pipeline.TRIE_MERGER,
                                  compact(cfs, trieWithDroppedData, inputDescriptors, Pipeline.TRIE_ITERATOR, gcBefore, task, null),
                                  compact(cfs, trieWithDroppedData, inputDescriptors, Pipeline.TRIE_MERGER, gcBefore, task, null));
            return captured;
        }
        finally
        {
            setLive(cfs, originals);
            deleteConverted(bti);
            deleteConverted(trie);
            if (trieWithDroppedData != null)
                deleteConverted(trieWithDroppedData);
        }
    }

    /** Whether the versions of each input have the times that decide what is purged and which sstables are dropped whole. */
    private static boolean expireAlike(Set<Descriptor> inputs, Map<Descriptor, Descriptor> bti, Map<Descriptor, Descriptor> trie) throws IOException
    {
        for (Descriptor input : inputs)
        {
            if (!bti.containsKey(input) || !trie.containsKey(input))
                return false;
            StatsMetadata first = stats(bti.get(input));
            StatsMetadata second = stats(trie.get(input));
            if (first.maxLocalDeletionTime != second.maxLocalDeletionTime || first.minTimestamp != second.minTimestamp || first.maxTimestamp != second.maxTimestamp)
                return false;
        }
        return true;
    }

    private static StatsMetadata stats(Descriptor descriptor) throws IOException
    {
        return (StatsMetadata) descriptor.getMetadataSerializer().deserialize(descriptor, MetadataType.STATS);
    }

    private static void assertSameRecords(Pipeline expectedPipeline, Pipeline pipeline, List<String> expected, List<String> actual)
    {
        if (!expected.equals(actual))
            fail("the output of " + pipeline + " differs from the output of " + expectedPipeline + ":\n" +
                 DifferentialCompactionTester.firstDiff(String.join("\n", expected), String.join("\n", actual), expectedPipeline.toString(), pipeline.toString()));
    }

    /**
     * Returns the effective content of all the sstables that the compaction writes, in key order.
     *
     * @param captured gets the sstables, if it is not null
     */
    private List<String> compact(ColumnFamilyStore cfs, Map<Descriptor, Descriptor> live, Set<Descriptor> inputs, Pipeline pipeline,
                                 long gcBefore, TaskFactory taskFactory, @Nullable CapturedOutput captured) throws Exception
    {
        List<String> records = new ArrayList<>();
        setLive(cfs, live.values());
        Set<Descriptor> toCompact = new HashSet<>();
        for (Descriptor input : inputs)
            if (live.containsKey(input))
                toCompact.add(live.get(input));
        if (toCompact.isEmpty())
            return records;
        Set<SSTableReader> readers = new HashSet<>();
        for (SSTableReader sstable : cfs.getLiveSSTables())
            if (toCompact.contains(sstable.descriptor))
                readers.add(sstable);

        SSTableFormat<?, ?> selected = DatabaseDescriptor.getSelectedSSTableFormat();
        List<SSTableReader> outputs = new ArrayList<>();
        try (WithProperties properties = pipeline.select())
        {
            DatabaseDescriptor.setSelectedSSTableFormat(pipeline.format());
            LifecycleTransaction txn = cfs.getTracker().tryModify(readers, OperationType.COMPACTION);
            assertNotNull("unable to mark inputs compacting", txn);
            boolean mergedTries = executeAndTellIfTriesAreMerged(taskFactory.create(cfs, txn, gcBefore));

            for (SSTableReader sstable : cfs.getLiveSSTables())
                if (!live.containsValue(sstable.descriptor))
                    outputs.add(sstable);
            outputs.sort(Comparator.comparing(SSTableReader::getFirst));
            // nothing is compacted if all the inputs are dropped as expired
            boolean canMergeTries = !cfs.metadata().enforceStrictLiveness() && !cfs.metadata().isCounter() && !cfs.indexManager.hasIndexes();
            if (!outputs.isEmpty())
                assertEquals("whether " + pipeline + " merges tries", pipeline == Pipeline.TRIE_MERGER && canMergeTries, mergedTries);
            for (SSTableReader output : outputs)
            {
                check(cfs, output, pipeline, records);
                if (captured != null)
                    captured.sstables.add(new CapturedSSTable(null, DifferentialCompactionTester.dump(output),
                                                              DifferentialCompactionTester.statsSummary(output), output.getSSTableMetadata().totalRows));
            }
            return records;
        }
        finally
        {
            DatabaseDescriptor.setSelectedSSTableFormat(selected);
            Set<Descriptor> written = descriptors(outputs);
            setLive(cfs, live.values());
            for (Descriptor descriptor : written)
                deleteFiles(descriptor);
        }
    }

    /** The task logs how it compacts. */
    private static boolean executeAndTellIfTriesAreMerged(CompactionTask task)
    {
        Logger logger = (Logger) LoggerFactory.getLogger(CompactionTask.class);
        Level level = logger.getLevel();
        ListAppender<ILoggingEvent> appender = new ListAppender<>();
        appender.start();
        logger.setLevel(Level.DEBUG);
        logger.addAppender(appender);
        try
        {
            task.execute();
        }
        finally
        {
            logger.detachAppender(appender);
            logger.setLevel(level);
        }
        for (ILoggingEvent event : appender.list)
        {
            if (event.getFormattedMessage().endsWith(" by trie merger"))
                return true;
        }
        return false;
    }

    /** Makes the sstables with the given descriptors, opened from disk, the live set of the table. */
    private static void setLive(ColumnFamilyStore cfs, Collection<Descriptor> descriptors)
    {
        Set<SSTableReader> live = new HashSet<>(cfs.getLiveSSTables());
        cfs.getTracker().removeUnsafe(live);
        for (SSTableReader sstable : live)
            sstable.selfRef().release();
        List<SSTableReader> opened = new ArrayList<>();
        for (Descriptor descriptor : descriptors)
            opened.add(SSTableReader.open(cfs, descriptor));
        cfs.getTracker().addInitialSSTables(opened);
        assertEquals("live sstable count", descriptors.size(), cfs.getLiveSSTables().size());
    }

    /**
     * Copies the live sstables that are in another format to the given one, without adding the copies to the live set. The
     * sstables that are not compacted are always copied, as a copy leaves out the partitions that only had dropped columns,
     * which decides what is purged.
     *
     * @return the descriptor in the format for each live sstable, except for ones left empty by a dropped column
     */
    private static Map<Descriptor, Descriptor> inFormat(ColumnFamilyStore cfs, Set<Descriptor> inputs, SSTableFormat<?, ?> format)
    {
        Map<Descriptor, Descriptor> converted = new HashMap<>();
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            boolean keep = inputs.contains(sstable.descriptor) && sstable.descriptor.getFormat() == format;
            Descriptor descriptor = keep ? sstable.descriptor : convert(cfs, sstable, format);
            if (descriptor != null)
                converted.put(sstable.descriptor, descriptor);
        }
        return converted;
    }

    private static Descriptor convert(ColumnFamilyStore cfs, SSTableReader sstable, SSTableFormat<?, ?> format)
    {
        StatsMetadata stats = sstable.getSSTableMetadata();
        Descriptor descriptor = cfs.newSSTableDescriptor(sstable.descriptor.directory, format);
        SerializationHeader header = SerializationHeader.make(cfs.metadata(), Collections.singleton(sstable));
        try (SSTableTxnWriter writer = SSTableTxnWriter.create(cfs, descriptor, sstable.estimatedKeys(), stats.repairedAt,
                                                               stats.pendingRepair, stats.isTransient, header);
             ISSTableScanner scanner = sstable.getScanner())
        {
            boolean empty = true;
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    if (partition.isEmpty())
                        continue;
                    writer.append(partition);
                    empty = false;
                }
            }
            if (empty)
                return null;
            for (SSTableReader written : writer.finish(true, null))
                written.selfRef().release();
        }
        return descriptor;
    }

    private static void deleteConverted(Map<Descriptor, Descriptor> converted)
    {
        for (Map.Entry<Descriptor, Descriptor> entry : converted.entrySet())
            if (!entry.getKey().equals(entry.getValue()))
                deleteFiles(entry.getValue());
    }

    private static void deleteFiles(Descriptor descriptor)
    {
        for (Component component : descriptor.discoverComponents())
            descriptor.fileFor(component).deleteIfExists();
    }

    /** Checks an output by itself, and adds its effective content to {@code records}. */
    private void check(ColumnFamilyStore cfs, SSTableReader sstable, Pipeline pipeline, List<String> records) throws IOException
    {
        DifferentialCompactionTester.assertOutputFormatIsSelected(sstable);
        if (tester.verifiesOutput())
            DifferentialCompactionTester.verify(cfs, sstable, true);

        ContentBounds bounds = new ContentBounds(sstable);
        try (ISSTableScanner scanner = sstable.getScanner(); DataOutputBuffer value = new DataOutputBuffer())
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    SSTableRecords.effectiveRecords(cfs.metadata(), bounds.collect(partition), value, records);
                }
            }
        }
        bounds.assertCoveredBy(sstable.getSSTableMetadata());
        assertEveryRowReadableThroughASlice(sstable);
        if (pipeline == Pipeline.TRIE_MERGER)
            assertSameStatsAsWrittenByRow(cfs, (TrieTableReader) sstable);
    }

    /** As {@link DifferentialCompactionTester#assertEveryRowReadableThroughASlice}, for sstables that can have no row index. */
    private static void assertEveryRowReadableThroughASlice(SSTableReader sstable)
    {
        TableMetadata metadata = sstable.metadata();
        ColumnFilter fetchAll = ColumnFilter.all(metadata);
        boolean cellsComparable = sstable.header.columns().equals(metadata.regularAndStaticColumns());
        try (ISSTableScanner scanner = sstable.getScanner())
        {
            while (scanner.hasNext())
            {
                List<Row> rowsToSlice = new ArrayList<>();
                DecoratedKey key;
                DeletionTime partitionDeletion;
                Row staticRow;
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    key = partition.partitionKey();
                    partitionDeletion = partition.partitionLevelDeletion();
                    staticRow = partition.staticRow();
                    DifferentialCompactionTester.collectRowsToSlice(partition, rowsToSlice);
                }
                try (UnfilteredRowIterator read = sstable.rowIterator(key, Slices.NONE, fetchAll, false, SSTableReadsListener.NOOP_LISTENER))
                {
                    assertEquals("partition deletion of " + key, partitionDeletion, read.partitionLevelDeletion());
                    if (cellsComparable)
                        assertEquals("static row of " + key, staticRow, read.staticRow());
                }
                DifferentialCompactionTester.assertEachRowReturnedBySlice(sstable, metadata, fetchAll, key, rowsToSlice, cellsComparable);
                List<Unfiltered> reversed = unfiltereds(sstable, key, fetchAll, true);
                Collections.reverse(reversed);
                assertEquals("reversed read of " + key, unfiltereds(sstable, key, fetchAll, false), reversed);
            }
        }
    }

    /** The rows and range tombstone markers of a partition. */
    private static List<Unfiltered> unfiltereds(SSTableReader sstable, DecoratedKey key, ColumnFilter columns, boolean isReversed)
    {
        List<Unfiltered> unfiltereds = new ArrayList<>();
        try (UnfilteredRowIterator partition = sstable.rowIterator(key, Slices.ALL, columns, isReversed, SSTableReadsListener.NOOP_LISTENER))
        {
            while (partition.hasNext())
                unfiltereds.add(partition.next());
        }
        return unfiltereds;
    }

    /**
     * The merger copies partitions and rows with their statistics, which must be what the writer collects when it's given
     * the same data row by row. The iterators count some deleted data as well, so this is for sstables without deletions.
     */
    private void assertSameStatsAsWrittenByRow(ColumnFamilyStore cfs, TrieTableReader sstable)
    {
        Map<DecoratedKey, LiveSummary> summaries = liveSummaries(sstable);
        if (summaries.containsValue(null))
            return;

        Descriptor rewrittenDescriptor = convert(cfs, sstable, TrieTableFormat.getInstance());
        assertNotNull("an sstable without content", rewrittenDescriptor);
        TrieTableReader rewritten = (TrieTableReader) SSTableReader.open(cfs, rewrittenDescriptor);
        try
        {
            StatsMetadata expected = rewritten.getSSTableMetadata();
            StatsMetadata actual = sstable.getSSTableMetadata();
            assertEquals("totalRows", expected.totalRows, actual.totalRows);
            assertEquals("totalColumnsSet", expected.totalColumnsSet, actual.totalColumnsSet);
            assertEquals("estimatedCellPerPartitionCount", expected.estimatedCellPerPartitionCount, actual.estimatedCellPerPartitionCount);
            assertEquals("estimatedTombstoneDropTime", expected.estimatedTombstoneDropTime, actual.estimatedTombstoneDropTime);

            for (Map.Entry<DecoratedKey, LiveSummary> entry : liveSummaries(rewritten).entrySet())
            {
                if (entry.getValue() == null)
                    continue;
                if (tester.packsSameElementsAlike())
                    assertEquals("summary of " + entry.getKey(), entry.getValue(), summaries.get(entry.getKey()));
                else
                    assertEquals("summary of " + entry.getKey(), withoutDataSizes(entry.getValue()), withoutDataSizes(summaries.get(entry.getKey())));
            }
        }
        finally
        {
            rewritten.selfRef().release();
            deleteFiles(rewrittenDescriptor);
        }
    }

    private static String withoutDataSizes(LiveSummary summary)
    {
        return String.valueOf(summary).replaceAll("[dD]ataSize=\\d+", "");
    }

    /** The summary of each partition, or null for one that has none. */
    static Map<DecoratedKey, LiveSummary> liveSummaries(TrieTableReader sstable)
    {
        Map<DecoratedKey, LiveSummary> summaries = new HashMap<>();
        try (TrieTableReader.Scan scan = sstable.openVerifyingScan();
             TrieTablePartitions partitions = scan.partitions(null))
        {
            while (partitions.advance())
            {
                summaries.put(partitions.key(), partitions.partitionData().liveSummary);
            }
        }
        return summaries;
    }

    /** What the statistics of an sstable must cover, as reads skip an sstable and compactions drop and purge by them. */
    private static final class ContentBounds
    {
        private final SSTableReader sstable;
        private long minTimestamp = Long.MAX_VALUE;
        private long maxTimestamp = Long.MIN_VALUE;
        private long minLocalDeletionTime = Long.MAX_VALUE;
        private long maxLocalDeletionTime = Long.MIN_VALUE;
        private int minTTL = Integer.MAX_VALUE;
        private int maxTTL = 0;
        private boolean hasPartitionDeletion;
        private final List<ClusteringPrefix<?>> uncovered = new ArrayList<>();

        ContentBounds(SSTableReader sstable)
        {
            this.sstable = sstable;
        }

        private void add(long timestamp, long localDeletionTime)
        {
            minTimestamp = Math.min(minTimestamp, timestamp);
            maxTimestamp = Math.max(maxTimestamp, timestamp);
            minLocalDeletionTime = Math.min(minLocalDeletionTime, localDeletionTime);
            maxLocalDeletionTime = Math.max(maxLocalDeletionTime, localDeletionTime);
        }

        private void add(DeletionTime deletion)
        {
            if (deletion.markedForDeleteAt() != Long.MIN_VALUE)
                add(deletion.markedForDeleteAt(), deletion.localDeletionTime());
        }

        private void addTTL(int ttl)
        {
            if (ttl == LivenessInfo.NO_TTL)
                return;
            minTTL = Math.min(minTTL, ttl);
            maxTTL = Math.max(maxTTL, ttl);
        }

        private void add(Cell<?> cell)
        {
            add(cell.timestamp(), cell.localDeletionTime());
            addTTL(cell.ttl());
        }

        private Row add(Row row)
        {
            LivenessInfo liveness = row.primaryKeyLivenessInfo();
            if (!liveness.isEmpty())
            {
                add(liveness.timestamp(), liveness.localExpirationTime());
                addTTL(liveness.ttl());
            }
            add(row.deletion().time());
            for (ColumnData cd : row)
            {
                if (cd.column().isComplex())
                {
                    add(((ComplexColumnData) cd).complexDeletion());
                    for (Cell<?> cell : (ComplexColumnData) cd)
                        add(cell);
                }
                else
                {
                    add((Cell<?>) cd);
                }
            }
            return row;
        }

        UnfilteredRowIterator collect(UnfilteredRowIterator partition)
        {
            hasPartitionDeletion |= !partition.partitionLevelDeletion().isLive();
            add(partition.partitionLevelDeletion());
            Slice covered = sstable.getSSTableMetadata().coveredClustering;
            if (!partition.staticRow().isEmpty())
                add(partition.staticRow());
            return new WrappingUnfilteredRowIterator()
            {
                @Override
                public UnfilteredRowIterator wrapped()
                {
                    return partition;
                }

                @Override
                public Unfiltered next()
                {
                    Unfiltered unfiltered = partition.next();
                    if (!covered.includes(sstable.metadata().comparator, unfiltered.clustering()))
                        uncovered.add(unfiltered.clustering());
                    if (unfiltered.isRow())
                    {
                        add((Row) unfiltered);
                    }
                    else
                    {
                        RangeTombstoneMarker marker = (RangeTombstoneMarker) unfiltered;
                        if (marker.isOpen(false))
                            add(marker.openDeletionTime(false));
                        if (marker.isClose(false))
                            add(marker.closeDeletionTime(false));
                    }
                    return unfiltered;
                }
            };
        }

        void assertCoveredBy(StatsMetadata stats)
        {
            String where = " of " + sstable.descriptor;
            assertTrue("minTimestamp" + where + ' ' + stats.minTimestamp + " > " + minTimestamp, stats.minTimestamp <= minTimestamp);
            assertTrue("maxTimestamp" + where + ' ' + stats.maxTimestamp + " < " + maxTimestamp, stats.maxTimestamp >= maxTimestamp);
            assertTrue("minLocalDeletionTime" + where + ' ' + stats.minLocalDeletionTime + " > " + minLocalDeletionTime,
                       stats.minLocalDeletionTime <= minLocalDeletionTime);
            assertTrue("maxLocalDeletionTime" + where + ' ' + stats.maxLocalDeletionTime + " < " + maxLocalDeletionTime,
                       stats.maxLocalDeletionTime >= maxLocalDeletionTime);
            assertTrue("minTTL" + where + ' ' + stats.minTTL + " > " + minTTL, stats.minTTL <= minTTL);
            assertTrue("maxTTL" + where + ' ' + stats.maxTTL + " < " + maxTTL, stats.maxTTL >= maxTTL);
            assertTrue("hasPartitionLevelDeletions" + where, stats.hasPartitionLevelDeletions || !hasPartitionDeletion);
            assertTrue("coveredClustering" + where + ' ' + stats.coveredClustering.toString(sstable.metadata().comparator) +
                       " does not include " + uncovered, uncovered.isEmpty());
        }
    }
}
