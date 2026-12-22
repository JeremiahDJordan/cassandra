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

import java.io.UncheckedIOException;
import java.util.Collections;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.UnfilteredValidation;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.partitions.AbstractUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.TrieTombstoneMarker;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.WrappingUnfilteredRowIterator;
import org.apache.cassandra.db.tries.DeletionAwareTrie;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.db.tries.TrieTailsIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.ExcludingBounds;
import org.apache.cassandra.dht.IncludingExcludingBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.concurrent.Ref;

/// Partition scanner over a [TrieTableReader], retaining a [Ref] to the SSTable until closed so the backing
/// `Data.db` [org.apache.cassandra.io.util.FileHandle] cannot be released mid-scan.
public class TrieTableScanner extends AbstractUnfilteredPartitionIterator implements ISSTableScanner
{
    private final TrieTableReader sstable;
    @Nullable
    private final Ref<SSTableReader> sstableRef;
    private final TableMetadata metadata;
    private final ColumnFilter columnFilter;
    @Nullable
    private final DataRange dataRange;
    private final Iterator<AbstractBounds<PartitionPosition>> rangeIterator;
    @Nullable
    private final SSTableReadsListener listener;
    private final long totalLength;
    private final long compressedLength;
    private final boolean isSimpleScanner;

    private PartitionTailsIterator currentPartitionIterator;
    @Nullable
    private TrieTableReader.ScanTrieSession scanSession;
    private TrieBackedPartition nextPartition;
    private ScannerRowIterator activeRowIterator;
    private long partitionsScanned;
    private boolean started;
    private boolean exhausted;
    private boolean closed;

    public TrieTableScanner(TrieTableReader sstable,
                            ColumnFilter columnFilter,
                            @Nullable DataRange dataRange,
                            Iterator<AbstractBounds<PartitionPosition>> rangeIterator,
                            @Nullable SSTableReadsListener listener)
    {
        this(sstable, columnFilter, dataRange, rangeIterator, listener, sstable.uncompressedLength(), true);
    }

    TrieTableScanner(TrieTableReader sstable,
                     ColumnFilter columnFilter,
                     @Nullable DataRange dataRange,
                     Iterator<AbstractBounds<PartitionPosition>> rangeIterator,
                     @Nullable SSTableReadsListener listener,
                     long totalLength,
                     boolean isSimpleScanner)
    {
        this(sstable, sstable.metadata(), columnFilter, dataRange, rangeIterator, listener, totalLength, isSimpleScanner);
    }

    /// A scanner that presents the partitions with `metadata`, which is kept for the whole scan.
    TrieTableScanner(TrieTableReader sstable,
                     TableMetadata metadata,
                     ColumnFilter columnFilter,
                     @Nullable DataRange dataRange,
                     Iterator<AbstractBounds<PartitionPosition>> rangeIterator,
                     @Nullable SSTableReadsListener listener,
                     long totalLength,
                     boolean isSimpleScanner)
    {
        Ref<SSTableReader> ref = sstable.refForRead();
        try
        {
            this.sstable = sstable;
            this.sstableRef = ref;
            this.metadata = metadata;
            this.listener = listener;
            this.columnFilter = columnFilter;
            this.dataRange = dataRange;
            this.rangeIterator = rangeIterator;
            this.totalLength = totalLength;
            this.compressedLength = sstable.onDiskLength();
            this.isSimpleScanner = isSimpleScanner;
        }
        catch (Throwable t)
        {
            if (ref != null)
                ref.release();
            throw t;
        }
    }

    @Override
    public TableMetadata metadata()
    {
        return metadata;
    }

    private void handleActiveRowIterator()
    {
        if (activeRowIterator != null && !activeRowIterator.closed)
        {
            if (isSimpleScanner)
            {
                activeRowIterator.close();
            }
            else if (activeRowIterator.initialized && activeRowIterator.hasNext())
            {
                throw new IllegalStateException("The UnfilteredRowIterator returned by the last call to next() was initialized: " +
                                                "it must be closed before calling hasNext() or next() again.");
            }
            else
            {
                activeRowIterator.close();
            }
        }
    }

    @Override
    public boolean hasNext()
    {
        handleActiveRowIterator();
        if (nextPartition != null)
            return true;
        if (closed || exhausted)
            return false;

        if (!started)
        {
            started = true;
            if (listener != null)
                listener.onScanningStarted(sstable);
        }

        try
        {
            while (true)
            {
                if (currentPartitionIterator != null && currentPartitionIterator.hasNext())
                {
                    nextPartition = currentPartitionIterator.next();
                    return true;
                }
                if (currentPartitionIterator != null)
                {
                    currentPartitionIterator.close();
                    currentPartitionIterator = null;
                }
                if (!rangeIterator.hasNext())
                {
                    exhausted = true;
                    return false;
                }
                AbstractBounds<PartitionPosition> bounds = rangeIterator.next();
                currentPartitionIterator = openBoundsIterator(bounds);
            }
        }
        catch (UncheckedIOException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
        {
            throw sstable.corrupt(e);
        }
    }

    @Override
    public UnfilteredRowIterator next()
    {
        if (!hasNext())
            throw new NoSuchElementException();
        TrieBackedPartition partition = nextPartition;
        nextPartition = null;
        ++partitionsScanned;

        try
        {
            UnfilteredRowIterator delegate;
            if (dataRange != null)
            {
                ClusteringIndexFilter filter = dataRange.clusteringIndexFilter(partition.partitionKey());
                delegate = filter.getUnfilteredRowIterator(columnFilter, partition);
            }
            else
            {
                delegate = partition.unfilteredIterator(columnFilter, Slices.ALL, false);
            }
            ScannerRowIterator wrapped = new ScannerRowIterator(delegate);
            activeRowIterator = wrapped;
            return wrapped;
        }
        catch (UncheckedIOException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
        {
            throw sstable.corrupt(e);
        }
    }

    private final class ScannerRowIterator implements WrappingUnfilteredRowIterator
    {
        private final UnfilteredRowIterator wrapped;
        private boolean initialized;
        private boolean closed;

        ScannerRowIterator(UnfilteredRowIterator wrapped)
        {
            this.wrapped = wrapped;
        }

        private void maybeInit()
        {
            if (closed)
                throw new IllegalStateException("Iterator used after closing.");
            if (!initialized)
            {
                initialized = true;
                try
                {
                    DeletionTime pdel = wrapped.partitionLevelDeletion();
                    if (pdel != null && !pdel.validate())
                        UnfilteredValidation.handleInvalid(metadata, wrapped.partitionKey(), sstable, pdel.toString());
                    Row staticRow = wrapped.staticRow();
                    if (staticRow != null && !staticRow.isEmpty())
                        UnfilteredValidation.maybeValidateUnfiltered(staticRow, metadata, wrapped.partitionKey(), sstable);
                }
                catch (Throwable t)
                {
                    close();
                    if (t instanceof UncheckedIOException || t instanceof IllegalArgumentException || t instanceof IndexOutOfBoundsException || t instanceof AssertionError)
                        throw sstable.corrupt(t);
                    throw t;
                }
            }
        }

        @Override
        public UnfilteredRowIterator wrapped()
        {
            return wrapped;
        }

        @Override
        public RegularAndStaticColumns columns()
        {
            maybeInit();
            return wrapped.columns();
        }

        @Override
        public Row staticRow()
        {
            maybeInit();
            return wrapped.staticRow();
        }

        @Override
        public DeletionTime partitionLevelDeletion()
        {
            maybeInit();
            return wrapped.partitionLevelDeletion();
        }

        @Override
        public EncodingStats stats()
        {
            maybeInit();
            return wrapped.stats();
        }

        @Override
        public boolean isEmpty()
        {
            maybeInit();
            return wrapped.isEmpty();
        }

        @Override
        public boolean hasNext()
        {
            maybeInit();
            try
            {
                return wrapped.hasNext();
            }
            catch (UncheckedIOException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
            {
                throw sstable.corrupt(e);
            }
        }

        @Override
        public Unfiltered next()
        {
            maybeInit();
            try
            {
                Unfiltered u = wrapped.next();
                UnfilteredValidation.maybeValidateUnfiltered(u, metadata, wrapped.partitionKey(), sstable);
                return u;
            }
            catch (UncheckedIOException | IllegalArgumentException | IndexOutOfBoundsException | AssertionError e)
            {
                throw sstable.corrupt(e);
            }
        }

        @Override
        public void close()
        {
            if (!closed)
            {
                closed = true;
                if (activeRowIterator == this)
                    activeRowIterator = null;
                wrapped.close();
            }
        }
    }

    private PartitionTailsIterator openBoundsIterator(AbstractBounds<PartitionPosition> bounds)
    {
        DeletionAwareTrie<Object, TrieTombstoneMarker> trie;
        if (isSimpleScanner)
        {
            if (scanSession == null)
                scanSession = sstable.openScanRawTrie();
            trie = scanSession.trie();
        }
        else
        {
            trie = sstable.rawTrie();
        }
        if (trie == null)
            return null;

        PartitionPosition left = bounds.left;
        PartitionPosition right = bounds.right;
        boolean includeLeft = bounds instanceof Bounds || bounds instanceof IncludingExcludingBounds;
        boolean includeRight = bounds instanceof Bounds || bounds instanceof Range;
        if (bounds instanceof ExcludingBounds)
        {
            includeLeft = false;
            includeRight = false;
        }
        if (sstable.filterFirst() && sstable.getFirst() != null)
        {
            int cmp = left.compareTo(sstable.getFirst());
            if (cmp < 0)
            {
                left = sstable.getFirst();
                includeLeft = true;
            }
        }
        if (left != null && !left.isMinimum() && right != null && !right.isMinimum())
        {
            int cmp = left.compareTo(right);
            if (cmp > 0 || (cmp == 0 && !(includeLeft && includeRight)))
                return null;
        }

        ByteComparable leftBound = toComparableBound(left, includeLeft);
        ByteComparable rightBound = toComparableBound(right, !includeRight);

        DeletionAwareTrie<Object, TrieTombstoneMarker> sub = trie.subtrie(leftBound, rightBound);
        return new PartitionTailsIterator(sub);
    }

    private static ByteComparable toComparableBound(@Nullable PartitionPosition pos, boolean before)
    {
        return pos == null || pos.isMinimum() ? null : pos.asComparableBound(before);
    }

    private final class PartitionTailsIterator extends TrieTailsIterator.DeletionAwareWithoutCoveringDeletions<Object, TrieTombstoneMarker, TrieBackedPartition>
    {
        PartitionTailsIterator(DeletionAwareTrie<Object, TrieTombstoneMarker> source)
        {
            super(source, Direction.FORWARD, TrieBackedPartition.IS_PARTITION_BOUNDARY);
        }

        @Override
        protected TrieBackedPartition mapContent(Object content,
                                                 DeletionAwareTrie<Object, TrieTombstoneMarker> tailTrie,
                                                 byte[] bytes,
                                                 int byteLength)
        {
            DecoratedKey key = BufferDecoratedKey.fromByteComparable(
                ByteComparable.preencoded(TrieBackedPartition.BYTE_COMPARABLE_VERSION, bytes, 0, byteLength),
                TrieBackedPartition.BYTE_COMPARABLE_VERSION,
                metadata.partitioner);
            return sstable.wrapPartitionTrie(key, content, tailTrie, metadata);
        }
    }

    @Override
    public long getLengthInBytes()
    {
        return totalLength;
    }

    @Override
    public long getCompressedLengthInBytes()
    {
        return compressedLength;
    }

    @Override
    public long getCurrentPosition()
    {
        if (exhausted)
            return totalLength;
        long est = sstable.estimatedKeys();
        if (est <= 0 || partitionsScanned <= 0)
            return 0L;
        return Math.min(totalLength, (long) (((double) totalLength * partitionsScanned) / Math.max(est, partitionsScanned)));
    }

    @Override
    public long getBytesScanned()
    {
        return getCurrentPosition();
    }

    @Override
    public Set<SSTableReader> getBackingSSTables()
    {
        return Collections.singleton(sstable);
    }

    @Override
    public int level()
    {
        return sstable.getSSTableLevel();
    }

    @Override
    public void close()
    {
        if (!closed)
        {
            closed = true;
            ScannerRowIterator rowIterator = activeRowIterator;
            PartitionTailsIterator partitionIterator = currentPartitionIterator;
            TrieTableReader.ScanTrieSession session = scanSession;
            activeRowIterator = null;
            currentPartitionIterator = null;
            scanSession = null;
            nextPartition = null;
            Throwable err = null;
            if (rowIterator != null)
                err = Throwables.close(err, rowIterator);
            if (partitionIterator != null)
                err = Throwables.close(err, partitionIterator);
            if (session != null)
                err = Throwables.perform(err, session::close);
            if (sstableRef != null)
                err = Throwables.perform(err, sstableRef::release);
            Throwables.maybeFail(err);
        }
    }
}
