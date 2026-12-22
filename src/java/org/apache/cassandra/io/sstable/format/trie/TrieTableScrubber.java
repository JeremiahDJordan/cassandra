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
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.compaction.AbstractTableOperation;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.TableOperation;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.db.transform.Transformation;
import org.apache.cassandra.db.tries.BasicCursor;
import org.apache.cassandra.db.tries.Cursor;
import org.apache.cassandra.db.tries.DeletionAwareCursor;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.TriePathReconstructor;
import org.apache.cassandra.io.FSReadError;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.SSTableRewriter;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.SSTableWriter;
import org.apache.cassandra.io.sstable.format.SortedTableScrubber;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.util.DataIntegrityMetadata;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.concurrent.Ref;

/// Scrubber for [TrieTableFormat] SSTables: scans all readable partitions via [TrieTableScanner] and rewrites them
/// into a fresh SSTable via [SSTableRewriter].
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

        // Check file-level corruption on counter tables or index tables before scanning when not skipping corrupted data.
        if ((isCommutative || cfs.isIndex()) && !options.skipCorrupted)
        {
            try
            {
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
        try (SSTableRewriter writer = SSTableRewriter.construct(cfs, transaction, false, sstable.maxDataAge))
        {
            if (cfs.getDirectories().getWriteableLocationAsFile(sstable.onDiskLength()) == null)
                throw new IOException("No writable directory available to scrub " + sstable.descriptor);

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
                                                .setSerializationHeader(sstable.header)
                                                .addDefaultComponents(cfs.indexManager.listIndexGroups())
                                                .setSecondaryIndexGroups(cfs.indexManager.listIndexGroups())
                                                .build(transaction, cfs);

            writer.switchWriter(sstableWriter);

            DeletionAwareTrie<Object, TrieTombstoneMarker> rawTrie = sstable.rawTrie();
            ByteComparable resumeFrom = sstable.filterFirst() && sstable.getFirst() != null
                                        ? sstable.getFirst().asComparableBound(true)
                                        : null;
            byte[] lastSkippedPrefix = null;
            long estBytesPerPartition = Math.max(1L, sstable.uncompressedLength() / Math.max(1L, sstable.estimatedKeys()));

            while (rawTrie != null)
            {
                DeletionAwareTrie<Object, TrieTombstoneMarker> sub =
                    resumeFrom == null ? rawTrie : rawTrie.subtrie(resumeFrom, null);
                TriePathReconstructor path = new TriePathReconstructor();
                boolean completedNormally = false;
                try (DeletionAwareCursor<Object, TrieTombstoneMarker> cursor = sub.cursor(Direction.FORWARD))
                {
                    try
                    {
                        long pos = cursor.getPositionAndAssertFresh();
                        while (true)
                        {
                            Object content = BasicCursor.content(cursor, pos);
                            if (content != null && !Cursor.isOnReturnPath(pos) && TrieBackedPartition.IS_PARTITION_BOUNDARY.test(content))
                            {
                                byte[] pkBytes = Arrays.copyOf(path.keyBytes, path.keyPos);
                                DecoratedKey key = BufferDecoratedKey.fromByteComparable(
                                    ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, pkBytes, 0, pkBytes.length),
                                    TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                                    sstable.metadata().partitioner);
                                DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie = cursor.snapshotTailTrie();
                                sstableWriter.mark();
                                boolean partitionAppended = false;
                                try
                                {
                                    TrieBackedPartition partition = sstable.wrapPartitionTrie(key, content, tailTrie, cfs.metadata());
                                    try (UnfilteredRowIterator iter = partition.unfilteredIterator(ColumnFilter.all(cfs.metadata()), Slices.ALL, false))
                                    {
                                        if (iter.isEmpty())
                                        {
                                            ++emptyPartitions;
                                        }
                                        else
                                        {
                                            UnfilteredRowIterator toWrite = wrapForScrub(iter, negativeMetrics, ttlMetrics);
                                            if (writer.append(toWrite) != null)
                                                ++goodPartitions;
                                            else
                                                ++emptyPartitions;
                                        }
                                        partitionAppended = true;
                                    }
                                }
                                catch (Throwable t)
                                {
                                    throwIfFatal(t);
                                    // The indexes of the output can no longer be completed; abort it.
                                    if (sstableWriter instanceof TrieTableWriter && ((TrieTableWriter) sstableWriter).observerFailed())
                                        throw new IOError(t);
                                    if (!partitionAppended)
                                        sstableWriter.resetAndTruncate();
                                    ++badPartitions;
                                    outputHandler.warn("Error scrubbing partition in " + sstable.descriptor, t);
                                    if ((isCommutative || cfs.isIndex()) && !options.skipCorrupted)
                                        throw new IOError(sstable.corrupt(t));
                                }
                                progressBytes = Math.min(sstable.uncompressedLength(),
                                                         (long) (goodPartitions + badPartitions + emptyPartitions) * estBytesPerPartition);

                                long next = cursor.skipTo(Cursor.positionForSkippingBranch(pos));
                                if (Cursor.isExhausted(next))
                                {
                                    completedNormally = true;
                                    break;
                                }
                                updatePath(path, next);
                                pos = next;
                                continue;
                            }

                            long next = cursor.advance();
                            if (Cursor.isExhausted(next))
                            {
                                completedNormally = true;
                                break;
                            }
                            updatePath(path, next);
                            pos = next;
                        }
                    }
                    catch (Throwable t)
                    {
                        if (!(t instanceof IOError))
                        {
                            long failPos = cursor.encodedPosition();
                            if (!Cursor.isExhausted(failPos))
                            {
                                int depth = Cursor.depth(failPos);
                                if (depth > 0 && depth <= path.keyPos + 1)
                                {
                                    path.resetPathLength(depth - 1);
                                    path.addPathByte(Cursor.incomingTransition(failPos));
                                }
                            }
                        }
                        throw t;
                    }
                }
                catch (IOError err)
                {
                    throw err;
                }
                catch (Throwable t)
                {
                    throwIfFatal(t);
                    ++badPartitions;
                    outputHandler.warn("Error scrubbing partition in " + sstable.descriptor, t);
                    if ((isCommutative || cfs.isIndex()) && !options.skipCorrupted)
                        throw new IOError(sstable.corrupt(t));
                    byte[] nextPrefix = path.keyPos > 0 ? incrementPrefix(path.keyBytes, path.keyPos) : null;
                    if (nextPrefix == null || (lastSkippedPrefix != null && Arrays.compareUnsigned(nextPrefix, lastSkippedPrefix) <= 0))
                        break;
                    lastSkippedPrefix = nextPrefix;
                    resumeFrom = ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, nextPrefix, 0, nextPrefix.length);
                }
                if (completedNormally)
                    break;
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
        if (options.checkData)
            iter = UnfilteredRowIterators.withValidation(iter, sstable.descriptor.fileFor(TrieTableFormat.Components.DATA));
        return iter;
    }

    private static void updatePath(TriePathReconstructor path, long nextPos)
    {
        int depth = Cursor.depth(nextPos);
        if (depth > 0)
        {
            path.resetPathLength(depth - 1);
            path.addPathByte(Cursor.incomingTransition(nextPos));
        }
        else
        {
            path.resetPathLength(0);
        }
    }

    @Nullable
    private static byte[] incrementPrefix(byte[] bytes, int len)
    {
        for (int i = len - 1; i >= 0; i--)
        {
            int b = bytes[i] & 0xFF;
            if (b < 0xFF)
            {
                byte[] next = Arrays.copyOf(bytes, i + 1);
                next[i] = (byte) (b + 1);
                return next;
            }
        }
        return null;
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
