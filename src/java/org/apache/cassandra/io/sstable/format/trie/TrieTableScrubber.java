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

package org.apache.cassandra.io.sstable.format.trie;

import java.io.IOError;
import java.io.IOException;
import java.util.Collections;
import java.util.List;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.compaction.AbstractTableOperation;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.TableOperation;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.sstable.AdaptiveChunkLength;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.SSTableRewriter;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.format.SortedTableScrubber;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.util.ChunkWindow;
import org.apache.cassandra.io.util.DataIntegrityMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.concurrent.Ref;

/// Scrubber for [TrieTableFormat] SSTables: finds the partitions from the frames of `Data.db` (see
/// [TrieTableFrameScanner]) and rewrites the ones that read correctly into a fresh SSTable via [SSTableRewriter].
/// Partitions in damaged frames are skipped; a failure to write the new SSTable aborts the scrub and keeps the original.
public class TrieTableScrubber implements IScrubber
{
    private final ColumnFamilyStore cfs;
    private final LifecycleTransaction transaction;
    private final TrieTableReader sstable;
    private final OutputHandler outputHandler;
    private final Options options;
    private final TableOperation scrubInfo;
    private final boolean isCommutative;

    private volatile long progressBytes;

    public TrieTableScrubber(ColumnFamilyStore cfs,
                             LifecycleTransaction transaction,
                             OutputHandler outputHandler,
                             Options options)
    {
        this.cfs = cfs;
        this.transaction = transaction;
        this.sstable = (TrieTableReader) transaction.onlyOne();
        this.outputHandler = outputHandler;
        this.options = options;
        this.isCommutative = cfs.metadata().isCounter();
        this.scrubInfo = new AbstractTableOperation()
        {
            private final TimeUUID opId = TimeUUID.Generator.nextTimeUUID();

            @Override
            public Progress getProgress()
            {
                return new AbstractTableOperation.OperationProgress(cfs.metadata(),
                                                                    OperationType.SCRUB,
                                                                    progressBytes,
                                                                    sstable.uncompressedLength(),
                                                                    opId,
                                                                    Collections.singleton(sstable));
            }

            @Override
            public boolean isGlobal()
            {
                return false;
            }
        };
    }

    @Override
    public List<SSTableReader> scrub()
    {
        return scrubWithResult().scrubbed;
    }

    @Override
    public ScrubResult scrubWithResult()
    {
        int goodPartitions = 0;
        int badPartitions = 0;
        int emptyPartitions = 0;
        SortedTableScrubber.NegativeLocalDeletionInfoMetrics negativeMetrics = new SortedTableScrubber.NegativeLocalDeletionInfoMetrics();
        SortedTableScrubber.OverwrittenTTLInfoMetrics ttlMetrics = new SortedTableScrubber.OverwrittenTTLInfoMetrics();
        boolean failOnCorruption = (isCommutative || cfs.isIndex()) && !options.skipCorrupted;

        // Check file-level corruption on counter tables or index tables before scanning when not skipping corrupted data.
        if (failOnCorruption)
        {
            try
            {
                if (sstable.unreadableIndexCause() != null)
                    throw sstable.unreadableIndexCause();
                TrieTableFooter.read(sstable.partitionsFileHandle());
                DataIntegrityMetadata.FileDigestValidator validator = sstable.maybeGetDigestValidator();
                if (validator != null)
                    validator.validate();
            }
            catch (Throwable t)
            {
                throwIfFatal(t);
                throw new IOError(sstable.corrupt(t));
            }
        }

        Ref<SSTableReader> sstableRef = sstable.ref();
        // Without early opening, which looks up the original sstable's index to move its start.
        try (SSTableRewriter writer = SSTableRewriter.constructWithoutEarlyOpening(transaction, false, sstable.maxDataAge))
        {
            if (cfs.getDirectories().getWriteableLocationAsFile(sstable.onDiskLength()) == null)
                throw new IOException("No writable directory available to scrub " + sstable.descriptor);

            // The partitions are written with the current columns of the table, and the dropped ones of the sstable.
            TableMetadata metadata = TrieBackedPartition.withDroppedColumns(cfs.metadata(), sstable.header.columns());
            SerializationHeader header = new SerializationHeader(true,
                                                                 metadata,
                                                                 metadata.regularAndStaticColumns(),
                                                                 SerializationHeader.make(metadata, Collections.singleton(sstable)).stats());
            SSTableFormat<?, ?> format = sstable.descriptor.getFormat();
            Descriptor outDesc = cfs.newSSTableDescriptor(sstable.descriptor.directory, format);
            SSTableWriter sstableWriter = format.getWriterFactory()
                                                .builder(outDesc)
                                                .setKeyCount(sstable.estimatedKeys())
                                                .setRepairedAt(ActiveRepairService.UNREPAIRED_SSTABLE)
                                                .setPendingRepair(sstable.getPendingRepair())
                                                .setTransientSSTable(sstable.isTransient())
                                                .setTableMetadataRef(cfs.metadata)
                                                .setMetadataCollector(new MetadataCollector(sstable.metadata().comparator)
                                                                      .commitLogIntervals(sstable.getSSTableMetadata().commitLogIntervals)
                                                                      .sstableLevel(sstable.getSSTableLevel()))
                                                .setSerializationHeader(header)
                                                .setCompressionParams(AdaptiveChunkLength.forCompaction(cfs.metadata.getLocal(), Collections.singleton(sstable)))
                                                .addDefaultComponents(cfs.indexManager.listIndexGroups())
                                                .setSecondaryIndexGroups(cfs.indexManager.listIndexGroups())
                                                .build(transaction, cfs);

            writer.switchWriter(sstableWriter);

            // The partitions are found from the frames of Data.db, so that a damaged index loses nothing.
            try (TrieTableFrameScanner frames = new TrieTableFrameScanner(sstable.dataFileHandle());
                 ChunkWindow data = TrieTableFrameScanner.open(sstable.dataFileHandle()))
            {
                if (data.getCrcCheckChance() < 1)
                    outputHandler.warn("Damaged values of " + sstable.getFilename() + " can be kept, as its checksums are missing or incomplete");
                DecoratedKey lastKey = null;
                for (TrieTableFrameScanner.Frame frame = frames.next(); frame != null; frame = frames.next())
                {
                    progressBytes = frames.position();
                    TrieBackedPartition partition = null;
                    Throwable failure = null;
                    if (!frame.isValid())
                    {
                        failure = new IOException("Damaged TrieTable partition " + frame);
                    }
                    else
                    {
                        try
                        {
                            DecoratedKey key = sstable.decorateKey(frame.key);
                            if (lastKey != null && key.compareTo(lastKey) <= 0)
                                throw new IOException("TrieTable partition " + key + " of " + frame + " is not after " + lastKey);
                            if (sstable.filterFirst() && key.compareTo(sstable.getFirst()) < 0)
                                continue;
                            sstable.validatePartition(data, frame.start, frame.root, null);
                            DeletionAwareTrie<Object, TrieTombstoneMarker> trie = sstable.partitionTrieAt(data, frame.root);
                            partition = sstable.wrapPartitionTrie(key, trie.get(ByteComparable.EMPTY), trie, metadata);
                            readFully(partition, metadata);
                            lastKey = key;
                        }
                        catch (FSReadError e)
                        {
                            throw e;
                        }
                        catch (Throwable t)
                        {
                            throwIfFatal(t);
                            failure = t;
                        }
                    }

                    if (failure != null)
                    {
                        ++badPartitions;
                        outputHandler.warn("Error scrubbing partition in " + sstable.descriptor, failure);
                        if (failOnCorruption)
                            throw new IOError(sstable.corrupt(failure));
                        continue;
                    }

                    // A failure to write aborts the scrub, which keeps the original sstable.
                    try (UnfilteredRowIterator iter = partition.unfilteredIterator(ColumnFilter.all(metadata), Slices.ALL, false))
                    {
                        if (iter.isEmpty())
                            ++emptyPartitions;
                        else if (writer.append(wrapForScrub(iter, negativeMetrics, ttlMetrics)) != null)
                            ++goodPartitions;
                        else
                            ++emptyPartitions;
                    }
                    catch (IOError e)
                    {
                        throw e;
                    }
                    catch (Throwable t)
                    {
                        JVMStabilityInspector.inspectThrowable(t);
                        throw new IOError(t);
                    }
                }
            }

            if (badPartitions == 0 && sstable.isRepaired())
                writer.setRepairedAt(sstable.getRepairedAt());
            List<SSTableReader> finished = writer.finish();
            return new ScrubResult(goodPartitions, badPartitions, emptyPartitions, ttlMetrics.getNoTTLOverwrittenRows(), finished);
        }
        catch (IOError err)
        {
            throw err;
        }
        catch (Error fatal)
        {
            JVMStabilityInspector.inspectThrowable(fatal);
            throw fatal;
        }
        catch (Throwable t)
        {
            throw new IOError(t instanceof CorruptSSTableException ? t : sstable.corrupt(t));
        }
        finally
        {
            sstableRef.release();
        }
    }

    /// Reads all of `partition`, so that a partition that cannot be read is found before any of it is written.
    private void readFully(TrieBackedPartition partition, TableMetadata metadata)
    {
        try (UnfilteredRowIterator iter = partition.unfilteredIterator(ColumnFilter.all(metadata), Slices.ALL, false))
        {
            UnfilteredRowIterator checked = options.checkData
                                            ? UnfilteredRowIterators.withValidation(iter, sstable.descriptor.fileFor(TrieTableFormat.Components.DATA))
                                            : iter;
            if (!checked.partitionLevelDeletion().validate())
                throw new IllegalStateException("Invalid partition deletion " + checked.partitionLevelDeletion());
            readRow(checked.staticRow());
            while (checked.hasNext())
            {
                Unfiltered unfiltered = checked.next();
                if (unfiltered.isRow())
                    readRow((Row) unfiltered);
            }
        }
    }

    private static void readRow(Row row)
    {
        for (ColumnData data : row)
        {
            if (data instanceof ComplexColumnData)
            {
                for (Cell<?> cell : (ComplexColumnData) data)
                    cell.buffer();
            }
            else
            {
                ((Cell<?>) data).buffer();
            }
        }
    }

    private UnfilteredRowIterator wrapForScrub(UnfilteredRowIterator partition,
                                               SortedTableScrubber.NegativeLocalDeletionInfoMetrics negativeMetrics,
                                               SortedTableScrubber.OverwrittenTTLInfoMetrics ttlMetrics)
    {
        UnfilteredRowIterator iter = partition;
        if (options.overwriteTTLMode == OverwriteTTLMode.NO_TTL)
        {
            iter = Transformation.apply(iter, new SortedTableScrubber.NoTTLTransformer(outputHandler,
                                                                                       cfs.metadata(),
                                                                                       ttlMetrics,
                                                                                       options.bumpTTLTimestamp));
        }
        else if (options.overwriteTTLMode == OverwriteTTLMode.REINSERT_OVERFLOWED_TTL || options.reinsertOverflowedTTLRows)
        {
            iter = new SortedTableScrubber.FixNegativeLocalDeletionTimeIterator(iter, outputHandler, negativeMetrics);
        }
        return iter;
    }

    private static void throwIfFatal(Throwable th)
    {
        if (th instanceof FSWriteError)
        {
            JVMStabilityInspector.inspectThrowable(th);
            throw (FSWriteError) th;
        }
        if (th instanceof IOError && !(th instanceof FSReadError) && !(th.getCause() instanceof CorruptSSTableException))
        {
            JVMStabilityInspector.inspectThrowable(th);
            throw (IOError) th;
        }
        if (th instanceof Error && !(th instanceof AssertionError || th instanceof IOError))
        {
            JVMStabilityInspector.inspectThrowable(th);
            throw (Error) th;
        }
    }

    @Override
    public TableOperation getScrubInfo()
    {
        return scrubInfo;
    }

    @Override
    public void close()
    {
        // All resources are closed within scrubWithResult().
    }
}
