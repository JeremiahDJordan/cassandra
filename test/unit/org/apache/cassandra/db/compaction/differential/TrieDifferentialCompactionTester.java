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

package org.apache.cassandra.db.compaction.differential;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.LongSupplier;
import java.util.regex.Pattern;

import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.Config;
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
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.IVerifier;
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
import org.apache.cassandra.tools.JsonTransformer;
import org.apache.cassandra.tools.Util;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.OutputHandler;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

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
public abstract class TrieDifferentialCompactionTester extends DifferentialCorpusDriver
{
    /** How the data is compacted. */
    protected enum Pipeline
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

    /** The most rows of one partition that are read back by themselves. */
    private static final int SLICE_READBACK_MAX_ROWS_PER_PARTITION = 64;

    // Matches the "expired" flag in a JSON dump, which depends on the time of the dump.
    private static final Pattern EXPIRED_FLAG = Pattern.compile("\"expired\"\\s*:\\s*(true|false)");

    /** The rendered form of a cell tombstone, for absolute assertions over {@link #allJson}. */
    protected static final String CELL_TOMBSTONE = "\"deletion_info\":{\"local_delete_time\"";

    public static final class CapturedSSTable
    {
        final String json;
        final String statsSummary;
        final long totalRows;           // rows the output carries, for non-triviality guards (e.g. purge)

        CapturedSSTable(String json, String statsSummary, long totalRows)
        {
            this.json = json;
            this.statsSummary = statsSummary;
            this.totalRows = totalRows;
        }
    }

    public static final class CapturedOutput
    {
        final List<CapturedSSTable> sstables = new ArrayList<>();
        /** The effective content of all the sstables, in key order. */
        final List<String> records = new ArrayList<>();
    }

    /** Concatenates the logical dump (or digest string in scale mode) of every captured output sstable. */
    protected static String allJson(CapturedOutput out)
    {
        StringBuilder sb = new StringBuilder();
        for (CapturedSSTable s : out.sstables)
            sb.append(s.json);
        return sb.toString();
    }

    /** Sum of the per-sstable row counts across a captured output. */
    protected static long outputRows(CapturedOutput out)
    {
        long rows = 0;
        for (CapturedSSTable s : out.sstables)
            rows += s.totalRows;
        return rows;
    }

    /** The rendered form of a text-typed cell holding {@code text}, for absolute assertions over {@link #allJson}. */
    protected static String cellValue(String text)
    {
        return "\"value\":\"" + text + '"';
    }

    /** Counts non-overlapping occurrences of {@code needle} in {@code haystack}. */
    protected static int countOccurrences(String haystack, String needle)
    {
        int count = 0;
        for (int i = haystack.indexOf(needle); i >= 0; i = haystack.indexOf(needle, i + needle.length()))
            count++;
        return count;
    }

    /**
     * The latest local deletion time among the given sstables, for placing a {@code gcBefore} relative
     * to their tombstones. Fails if the scenario produced no deletion.  CQL writes the deletion time from the
     * clock, so it is never 0 or {@code Cell.MAX_DELETION_TIME}; {@link TrieInvalidDeletionDifferentialCompactionTest} covers
     * those values.
     */
    protected static long maxTombstoneLocalDeletionTime(Iterable<SSTableReader> sstables)
    {
        long max = latestLocalDeletionTime(sstables);
        assertTrue("scenario produced no tombstone deletion times", max > 0 && max < Long.MAX_VALUE);
        return max;
    }

    /** As {@link #maxTombstoneLocalDeletionTime}, but gives Long.MIN_VALUE when there is no deletion. */
    protected static long latestLocalDeletionTime(Iterable<SSTableReader> sstables)
    {
        long max = Long.MIN_VALUE;
        for (SSTableReader sstable : sstables)
        {
            long ldt = sstable.getSSTableMetadata().maxLocalDeletionTime;
            if (ldt != Cell.NO_DELETION_TIME)
                max = Math.max(max, ldt);
        }
        return max;
    }

    /** Creates the CompactionTask for one differential run. Must honor keepOriginals=true. */
    public interface TaskFactory
    {
        CompactionTask create(ColumnFamilyStore cfs, LifecycleTransaction txn, long gcBefore);
    }

    /** All the pipelines of a comparison run this task with the same nowInSec. */
    public static final TaskFactory DEFAULT_TASK = (cfs, txn, gcBefore) -> new CompactionTask(cfs, txn, gcBefore, true, null);

    /** A TaskFactory that uses a fixed nowInSec for TTL expiry instead of the wall clock. */
    public static TaskFactory taskWithFixedNow(long nowInSeconds)
    {
        return (cfs, txn, gcBefore) -> new CompactionTask(cfs, txn, gcBefore, true, null).setNowInSecondsSupplier(() -> nowInSeconds);
    }

    /** The earliest local deletion time across the live set: below this, gcBefore purges nothing. */
    protected static long minLocalDeletionTime(ColumnFamilyStore cfs)
    {
        long min = Long.MAX_VALUE;
        for (SSTableReader sstable : cfs.getLiveSSTables())
            min = Math.min(min, sstable.getSSTableMetadata().minLocalDeletionTime);
        return min;
    }

    /** Asserts at least one cell in the current live set has expired relative to nowInSeconds. */
    protected void assertSomethingExpiredAt(ColumnFamilyStore cfs, long nowInSeconds)
    {
        long minLocalDeletionTime = minLocalDeletionTime(cfs);
        assertTrue("no cell in the live set has expired relative to the fixed nowInSec " + nowInSeconds +
                   "; the earliest local deletion time on disk is " + minLocalDeletionTime,
                   minLocalDeletionTime <= nowInSeconds);
    }

    /**
     * How far ahead of the wall clock a purge shape's fixed nowInSec sits, so its short-TTL cells and
     * gc_grace=0 tombstones are past gc grace.
     */
    private static final long FIXED_NOW_OFFSET_SECONDS = 3600;

    /**
     * Runs the differential for one corpus shape. Most shapes run once at the default gcBefore.
     * <p>
     * A shape that {@link DifferentialSchema#expectsPurge() expects purge} runs twice with the same fixed
     * nowInSec after gc grace. Only gcBefore changes: the compaction without purging keeps every expired cell
     * and tombstone, and the compaction with purging drops them. The purged output must hold fewer rows.
     * Only gcBefore differs between the runs, so a shape that purges nothing fails here.
     */
    protected void assertTrieMatchesBtiForShape(ColumnFamilyStore cfs, DifferentialSchema schema) throws Exception
    {
        if (!schema.expectsPurge())
        {
            assertShapeLeftMergedOutput(schema, assertTrieMatchesBti(cfs));
            return;
        }

        long now = FBUtilities.nowInSeconds() + FIXED_NOW_OFFSET_SECONDS;
        // Anchor the compaction without purging to the data on disk, not the wall clock. One below the earliest
        // local deletion time is below every deletion time by construction, so that compaction purges nothing no
        // matter how long the writes and guards took. A wall-clock baseline drifts past short-TTL cells at burn
        // scale and makes it purge them too, which would falsely fail the guard below.
        long noPurgeGcBefore = minLocalDeletionTime(cfs) - 1;

        CapturedOutput retained = assertTrieMatchesBti(cfs, cfs.getLiveSSTables(), taskWithFixedNow(now), noPurgeGcBefore);
        CapturedOutput purged = assertTrieMatchesBti(cfs, cfs.getLiveSSTables(), taskWithFixedNow(now), now);
        assertShapeLeftMergedOutput(schema, retained);
        assertTrue("purge shape '" + schema.name() + "' dropped no rows: the merge kept " + outputRows(retained) +
                   " rows with purge disabled and " + outputRows(purged) + " with purge at now=" + now +
                   "; the scenario purged nothing, so it does not exercise purge",
                   outputRows(purged) < outputRows(retained));
    }

    /**
     * Fails unless the corpus shape left at least one merged sstable to compare.
     */
    private static void assertShapeLeftMergedOutput(DifferentialSchema schema, CapturedOutput output)
    {
        assertFalse("corpus shape '" + schema.name() + "' produced no output sstable: an equal-but-empty " +
                    "comparison proves nothing; every shape must leave at least one merged sstable",
                    output.sstables.isEmpty());
    }

    /** Compacts the current live sstables of the table with every pipeline and compares the outputs. */
    protected CapturedOutput assertTrieMatchesBti(ColumnFamilyStore cfs) throws Exception
    {
        return assertTrieMatchesBti(cfs, cfs.getLiveSSTables(), DEFAULT_TASK);
    }

    /** Variant for partial-set compactions (inputs is a subset of the live sstables) and for custom CompactionTask shapes. */
    protected CapturedOutput assertTrieMatchesBti(ColumnFamilyStore cfs, Set<SSTableReader> inputs, TaskFactory taskFactory) throws Exception
    {
        return assertTrieMatchesBti(cfs, inputs, taskFactory, cfs.gcBefore(FBUtilities.nowInSeconds()));
    }

    /** Whether the pipelines are compared under corrupted_tombstone_strategy {@code exception} and again under {@code disabled}. */
    protected boolean compareUnderExceptionAndDisabled()
    {
        return false;
    }

    /** Whether the outputs are checked with an extended verification. */
    protected boolean verifiesOutputs()
    {
        return true;
    }

    /**
     * Variant with an explicit gcBefore, so scenarios can place purge decisions exactly at the boundary.
     *
     * @return the output of the BTI iterator pipeline
     */
    protected CapturedOutput assertTrieMatchesBti(ColumnFamilyStore cfs, Set<SSTableReader> inputs, TaskFactory taskFactory, long gcBefore) throws Exception
    {
        if (!compareUnderExceptionAndDisabled())
            return compareOnce(cfs, inputs, taskFactory, gcBefore);

        Config.CorruptedTombstoneStrategy saved = DatabaseDescriptor.getCorruptedTombstoneStrategy();
        try
        {
            DatabaseDescriptor.setCorruptedTombstoneStrategy(Config.CorruptedTombstoneStrategy.exception);
            CapturedOutput output = compareOnce(cfs, inputs, taskFactory, gcBefore);
            DatabaseDescriptor.setCorruptedTombstoneStrategy(Config.CorruptedTombstoneStrategy.disabled);
            compareOnce(cfs, inputs, taskFactory, gcBefore);
            return output;
        }
        finally
        {
            DatabaseDescriptor.setCorruptedTombstoneStrategy(saved);
        }
    }

    private CapturedOutput compareOnce(ColumnFamilyStore cfs, Set<SSTableReader> inputs, TaskFactory taskFactory, long gcBefore) throws Exception
    {
        assertFalse("scenario produced no input sstables", inputs.isEmpty());
        TaskFactory task = taskFactory == DEFAULT_TASK ? taskWithFixedNow(FBUtilities.nowInSeconds()) : taskFactory;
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
            CapturedOutput expected = compactPath(cfs, bti, inputDescriptors, Pipeline.BTI_ITERATOR, gcBefore, task);
            for (Pipeline pipeline : new Pipeline[]{ Pipeline.TRIE_ITERATOR, Pipeline.TRIE_MERGER })
                assertSameRecords(pipeline, Pipeline.BTI_ITERATOR, expected, compactPath(cfs, trie, inputDescriptors, pipeline, gcBefore, task));
            if (trieWithDroppedData != null)
                assertSameRecords(Pipeline.TRIE_MERGER, Pipeline.TRIE_ITERATOR,
                                  compactPath(cfs, trieWithDroppedData, inputDescriptors, Pipeline.TRIE_ITERATOR, gcBefore, task),
                                  compactPath(cfs, trieWithDroppedData, inputDescriptors, Pipeline.TRIE_MERGER, gcBefore, task));
            return expected;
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

    private static void assertSameRecords(Pipeline pipeline, Pipeline expectedPipeline, CapturedOutput expected, CapturedOutput actual)
    {
        String a = String.join("\n", expected.records);
        String b = String.join("\n", actual.records);
        if (!a.equals(b))
            fail("the output of " + pipeline + " differs from the output of " + expectedPipeline + ":\n" + firstDiff(a, b));
    }

    /** Runs the comparison over the flushed inputs, and again over the output of a compaction of them. */
    protected CapturedOutput assertTrieMatchesBtiAcrossGenerations(ColumnFamilyStore cfs) throws Exception
    {
        return assertTrieMatchesBtiAcrossGenerations(cfs, FBUtilities::nowInSeconds);
    }

    /** As above, but uses nowInSecondsSupplier as the TTL-expiry nowInSec for both generations. */
    protected CapturedOutput assertTrieMatchesBtiAcrossGenerations(ColumnFamilyStore cfs, LongSupplier nowInSecondsSupplier) throws Exception
    {
        TaskFactory task = taskWithFixedNow(nowInSecondsSupplier.getAsLong());
        CapturedOutput gen1 = assertTrieMatchesBti(cfs, cfs.getLiveSSTables(), task);

        commitCompaction(cfs, cfs.getLiveSSTables(), cfs.gcBefore(FBUtilities.nowInSeconds()), nowInSecondsSupplier);
        if (cfs.getLiveSSTables().isEmpty())
            return gen1; // gen 1 purged everything; there are no gen-2 inputs

        assertTrieMatchesBti(cfs, cfs.getLiveSSTables(), task);
        return gen1;
    }

    /** Compacts the given sstables in the selected format, and keeps the result: the live set becomes the outputs. */
    protected void commitCompaction(ColumnFamilyStore cfs, Set<SSTableReader> inputs, long gcBefore, LongSupplier nowInSecondsSupplier)
    {
        LifecycleTransaction txn = cfs.getTracker().tryModify(inputs, OperationType.COMPACTION);
        assertNotNull("unable to mark inputs compacting for commit", txn);
        new CompactionTask(cfs, txn, gcBefore, false, null).setNowInSecondsSupplier(nowInSecondsSupplier).execute();
    }

    private CapturedOutput compactPath(ColumnFamilyStore cfs,
                                       Map<Descriptor, Descriptor> live,
                                       Set<Descriptor> inputs,
                                       Pipeline pipeline,
                                       long gcBefore,
                                       TaskFactory taskFactory) throws Exception
    {
        setLive(cfs, live.values());
        Set<Descriptor> toCompact = new HashSet<>();
        for (Descriptor input : inputs)
            if (live.containsKey(input))
                toCompact.add(live.get(input));
        if (toCompact.isEmpty())
            return new CapturedOutput();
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
            CapturedOutput captured = new CapturedOutput();
            for (SSTableReader output : outputs)
                capture(cfs, output, pipeline, captured);
            return captured;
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

    protected static Set<Descriptor> descriptors(Iterable<SSTableReader> sstables)
    {
        Set<Descriptor> descriptors = new HashSet<>();
        for (SSTableReader sstable : sstables)
            descriptors.add(sstable.descriptor);
        return descriptors;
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
     * sstables that are not compacted are always copied: a copy leaves out the partitions that only had dropped columns,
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

    private void capture(ColumnFamilyStore cfs, SSTableReader sstable, Pipeline pipeline, CapturedOutput captured) throws IOException
    {
        assertEquals("format of " + sstable.descriptor, pipeline.format().name(), sstable.descriptor.getFormat().name());

        if (verifiesOutputs())
        {
            // the debug stream is silenced to avoid OOMing the fork
            OutputHandler verifyOutput = new OutputHandler.LogOutput() { @Override public void debug(String msg) {} };
            try (IVerifier verifier = sstable.getVerifier(cfs, verifyOutput, false,
                                                          IVerifier.options().invokeDiskFailurePolicy(true)
                                                                             .extendedVerification(true)
                                                                             .validateAllRows(true).build()))
            {
                verifier.verify();
            }
        }

        StatsMetadata stats = sstable.getSSTableMetadata();
        ContentBounds bounds = new ContentBounds(sstable);
        try (ISSTableScanner scanner = sstable.getScanner(); DataOutputBuffer value = new DataOutputBuffer())
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    SSTableRecords.effectiveRecords(cfs.metadata(), bounds.collect(partition), value, captured.records);
                }
            }
        }
        bounds.assertCoveredBy(stats);
        assertEveryRowReadableThroughASlice(sstable);
        if (pipeline == Pipeline.TRIE_MERGER)
            assertSameStatsAsWrittenByRow(cfs, (TrieTableReader) sstable);

        String json = null;
        if (pipeline == Pipeline.BTI_ITERATOR)
        {
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            try (ISSTableScanner scanner = sstable.getScanner())
            {
                JsonTransformer.toJsonLines(scanner, Util.iterToStream(scanner), true, sstable.metadata(), out);
            }
            json = EXPIRED_FLAG.matcher(out.toString(StandardCharsets.UTF_8)).replaceAll("\"expired\":\"normalized\"");
        }

        String statsSummary = "minTimestamp=" + stats.minTimestamp +
                              " maxTimestamp=" + stats.maxTimestamp +
                              " minLocalDeletionTime=" + stats.minLocalDeletionTime +
                              " maxLocalDeletionTime=" + stats.maxLocalDeletionTime +
                              " estimatedKeys=" + sstable.estimatedKeys() +
                              " totalRows=" + stats.totalRows +
                              " totalColumnsSet=" + stats.totalColumnsSet +
                              " coveredClustering=" + stats.coveredClustering.toString(sstable.metadata().comparator) +
                              " minTTL=" + stats.minTTL + " maxTTL=" + stats.maxTTL +
                              " hasPartitionLevelDeletions=" + stats.hasPartitionLevelDeletions;
        captured.sstables.add(new CapturedSSTable(json, statsSummary, stats.totalRows));
    }

    /**
     * The merger copies partitions and rows with their statistics: they must be what the writer collects when it's given the
     * same data row by row. The iterators count some deleted data as well, so this is for sstables without deletions.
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
                if (packsSameElementsAlike())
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

    /**
     * Whether collections with the same live elements are all packed, or all not. A summary counts the paths of elements as
     * they are written, and a copied collection stays packed or not as it was in its sstable. That can have been written
     * with another size limit, or with deleted elements that were purged since.
     */
    protected boolean packsSameElementsAlike()
    {
        return true;
    }

    private static String withoutDataSizes(LiveSummary summary)
    {
        return String.valueOf(summary).replaceAll("[dD]ataSize=\\d+", "");
    }

    /** The summary of each partition, or null for one that has none. */
    protected static Map<DecoratedKey, LiveSummary> liveSummaries(TrieTableReader sstable)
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
            return new org.apache.cassandra.db.rows.WrappingUnfilteredRowIterator()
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

    /** Reads rows of every partition back by themselves, in both directions, and compares them with the scanned ones. */
    protected static void assertEveryRowReadableThroughASlice(SSTableReader sstable)
    {
        TableMetadata metadata = sstable.metadata();
        ColumnFilter fetchAll = ColumnFilter.all(metadata);
        // cells are only comparable when the slice's filter fetches exactly what the scanner deserializes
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
                    collectRowsToSlice(partition, rowsToSlice, SLICE_READBACK_MAX_ROWS_PER_PARTITION / 2, SLICE_READBACK_MAX_ROWS_PER_PARTITION / 2);
                }
                try (UnfilteredRowIterator read = sstable.rowIterator(key, Slices.NONE, fetchAll, false, SSTableReadsListener.NOOP_LISTENER))
                {
                    assertEquals("partition deletion of " + key, partitionDeletion, read.partitionLevelDeletion());
                    if (cellsComparable)
                        assertEquals("static row of " + key, staticRow, read.staticRow());
                }
                assertEachRowReturnedBySlice(sstable, metadata, fetchAll, key, rowsToSlice, cellsComparable);
            }
        }
    }

    /** Reads each of {@code rowsToSlice} back through a single-row slice, in both directions. */
    private static void assertEachRowReturnedBySlice(SSTableReader sstable, TableMetadata metadata,
                                                     ColumnFilter fetchAll, DecoratedKey key,
                                                     List<Row> rowsToSlice, boolean cellsComparable)
    {
        for (Row expected : rowsToSlice)
        {
            assertSliceReturnsExactly(sstable, metadata, fetchAll, key, expected, false, cellsComparable);
            assertSliceReturnsExactly(sstable, metadata, fetchAll, key, expected, true, cellsComparable);
        }
    }

    /**
     * Collects the rows of one partition to read back through a slice: the first {@code headCap}, then the
     * last {@code tailCap}.
     *
     * @return how many unfiltereds the partition held, markers included
     */
    private static int collectRowsToSlice(UnfilteredRowIterator partition, List<Row> rowsToSlice,
                                          int headCap, int tailCap)
    {
        ArrayDeque<Row> tail = new ArrayDeque<>();
        int unfiltereds = 0;
        while (partition.hasNext())
        {
            Unfiltered unfiltered = partition.next();
            unfiltereds++;
            if (!unfiltered.isRow())
                continue;
            Row row = (Row) unfiltered;
            if (rowsToSlice.size() < headCap)
                rowsToSlice.add(row);
            else if (tailCap > 0)
            {
                tail.addLast(row);
                if (tail.size() > tailCap)
                    tail.removeFirst();
            }
        }
        rowsToSlice.addAll(tail);
        return unfiltereds;
    }

    /** Asserts one single-row slice, in one direction, returns exactly one row and that it is {@code expected}. */
    private static void assertSliceReturnsExactly(SSTableReader sstable,
                                                  TableMetadata metadata,
                                                  ColumnFilter fetchAll,
                                                  DecoratedKey key,
                                                  Row expected,
                                                  boolean reversed,
                                                  boolean cellsComparable)
    {
        Slices slices = Slices.with(metadata.comparator, Slice.make(expected.clustering()));
        try (UnfilteredRowIterator sliced = sstable.rowIterator(key, slices, fetchAll, reversed, SSTableReadsListener.NOOP_LISTENER))
        {
            Row found = null;
            int rows = 0;
            while (sliced.hasNext())
            {
                Unfiltered unfiltered = sliced.next();
                if (!unfiltered.isRow())
                    continue;
                rows++;
                found = (Row) unfiltered;
            }

            if (rows == 1 && (cellsComparable ? expected.equals(found) : sameRowIdentity(expected, found)))
                return;
            // a row with only the content of a dropped column can be left out when its columns are filtered
            if (rows == 0 && !cellsComparable)
            {
                Row readable = expected.filter(fetchAll, metadata);
                if (readable == null || readable.isEmpty())
                    return;
            }
            fail((reversed ? "reverse" : "forward") + " slice of " + expected.clustering().toString(metadata) +
                 " in partition " + key + " of " + sstable.descriptor + " returned " + rows + " rows" +
                 "\n  scanned: " + expected.toString(metadata, true) +
                 "\n  sliced:  " + (found == null ? null : found.toString(metadata, true)));
        }
    }

    /** Clustering, primary key liveness and row deletion. */
    private static boolean sameRowIdentity(Row expected, Row found)
    {
        return expected.clustering().equals(found.clustering())
               && expected.primaryKeyLivenessInfo().equals(found.primaryKeyLivenessInfo())
               && expected.deletion().equals(found.deletion());
    }

    private static String firstDiff(String a, String b)
    {
        String[] linesA = a.split("\n", -1);
        String[] linesB = b.split("\n", -1);
        int max = Math.max(linesA.length, linesB.length);
        for (int i = 0; i < max; i++)
        {
            if (!lineAt(linesA, i).equals(lineAt(linesB, i)))
                return renderDiffContext(linesA, linesB, i, max);
        }
        return "(no line diff found despite string inequality — check line endings)";
    }

    /** Line {@code i} of one dump, or a placeholder where that dump is the shorter one. */
    private static String lineAt(String[] lines, int i)
    {
        return i < lines.length ? lines[i] : "<missing>";
    }

    /** The differing line marked, with two lines either side, both dumps interleaved. */
    private static String renderDiffContext(String[] linesA, String[] linesB, int i, int max)
    {
        StringBuilder sb = new StringBuilder();
        sb.append("first differing line ").append(i + 1).append(" of ").append(max).append(":\n");
        for (int j = Math.max(0, i - 6); j < Math.min(max, i + 5); j++)
        {
            sb.append(j == i ? ">>" : "  ").append(" expected: ").append(lineAt(linesA, j)).append('\n');
            sb.append(j == i ? ">>" : "  ").append(" actual:   ").append(lineAt(linesB, j)).append('\n');
        }
        return sb.toString();
    }
}
