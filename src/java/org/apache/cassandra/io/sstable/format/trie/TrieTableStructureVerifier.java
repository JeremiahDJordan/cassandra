/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.io.sstable.format.trie;

import java.io.IOException;
import java.nio.ByteBuffer;
import javax.annotation.Nullable;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ClusteringPrefix;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Slice;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.partitions.TrieBackedPartition;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.format.FilterComponent;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.IFilter;

import static org.apache.cassandra.config.CassandraRelevantProperties.SSTABLE_TRIE_VERIFY_EXTERNAL_PATHS;

/// Checks that the index and the partitions of a [TrieTableFormat] sstable are what a writer writes.
public final class TrieTableStructureVerifier
{
    private static final Logger logger = LoggerFactory.getLogger(TrieTableStructureVerifier.class);

    private final TrieTableReader sstable;
    private volatile long progressBytes;

    TrieTableStructureVerifier(TrieTableReader sstable)
    {
        this.sstable = sstable;
    }

    /// Checks an sstable of a bulk load, which no node of the cluster wrote, unless it is of another format or
    /// `cassandra.sstable.trie.verify_external_paths` is false.
    ///
    /// Throws an [IllegalStateException] if it is malformed. That has no [CorruptSSTableException] in it, so that
    /// `disk_failure_policy` does not apply to an sstable that is not from the node's disks.
    public static void verifyExternal(SSTableReader sstable)
    {
        if (!(sstable instanceof TrieTableReader) || !SSTABLE_TRIE_VERIFY_EXTERNAL_PATHS.getBoolean())
            return;
        try
        {
            TrieTableStructureVerifier verifier = new TrieTableStructureVerifier((TrieTableReader) sstable);
            verifier.verifyIndexAndFrames();
            verifier.verifyPartitions();
        }
        catch (IOException | RuntimeException | AssertionError e)
        {
            logger.error("Malformed trie sstable {}", sstable.getFilename(), e);
            Throwable reason = e instanceof CorruptSSTableException && e.getCause() != null ? e.getCause() : e;
            throw new IllegalStateException("Malformed trie sstable " + sstable.getFilename() + ": " + reason.getMessage());
        }
    }

    /// The position in `Data.db` that the current check has reached.
    long progressBytes()
    {
        return progressBytes;
    }

    /// Checks the whole structure of the partitions, and reads and validates all their content.
    void verifyPartitions() throws IOException
    {
        TableMetadata metadata = sstable.storedMetadata();
        StatsMetadata stats = sstable.getSSTableMetadata();
        FrameTrailer trailer = FrameTrailer.of(sstable.dataFileHandle());
        try (TrieTableReader.Scan scan = sstable.openVerifyingScan();
             RandomAccessReader trailers = scan.data().createReader();
             TrieTablePartitions partitions = scan.partitions(null))
        {
            while (partitions.advance())
            {
                long root = partitions.root();
                trailers.seek(root);
                sstable.validatePartition(scan.data(), trailer.readStart(trailers, root), root, stats);
                TrieBackedPartition partition = sstable.wrapPartitionTrie(partitions.key(), partitions.partitionData(), partitions.trie(), metadata);
                try (UnfilteredRowIterator rows = UnfilteredRowIterators.withValidation(partition.unfilteredIterator(ColumnFilter.all(metadata), Slices.ALL, false),
                                                                                        sstable.descriptor.fileFor(TrieTableFormat.Components.DATA)))
                {
                    if (!rows.partitionLevelDeletion().validate())
                        throw corrupt("Invalid partition deletion in " + partitions.key());
                    validateRow(rows.staticRow());
                    while (rows.hasNext())
                    {
                        Unfiltered unfiltered = rows.next();
                        checkIsCovered(unfiltered.clustering(), stats.coveredClustering, metadata.comparator);
                        if (unfiltered.isRow())
                            validateRow((Row) unfiltered);
                        else
                            validateRangeTombstoneMarker((RangeTombstoneMarker) unfiltered);
                    }
                }
                progressBytes = root;
            }
        }
    }

    /// Checks that `clustering` is in `covered`, by which reads leave out sstables.
    private void checkIsCovered(ClusteringPrefix<?> clustering, Slice covered, ClusteringComparator comparator)
    {
        if (comparator.compare(covered.start(), clustering) > 0 || comparator.compare(clustering, covered.end()) > 0)
            throw corrupt("Clustering " + clustering.toString(sstable.metadata()) + " outside of " + covered.toString(comparator) + " of the statistics");
    }

    /// Walks the whole index, whatever the first and last keys of the sstable say, and checks that its partitions are
    /// framed in `Data.db` in order, each undamaged and found by its key, that the frames take up the whole
    /// file, and that the number of partitions, the first and last keys and the Bloom filter agree with the index.
    void verifyIndexAndFrames() throws IOException
    {
        TrieTableFooter footer = TrieTableFooter.read(sstable.partitionsFileHandle());
        StatsMetadata stats = sstable.getSSTableMetadata();
        IFilter filter = sstable.descriptor.fileFor(TrieTableFormat.Components.FILTER).exists() ? FilterComponent.load(sstable.descriptor) : null;
        try
        {
            long end = 0;
            long count = 0;
            DecoratedKey first = null;
            DecoratedKey last = null;
            try (TrieTableReader.Scan scan = sstable.openScan();
                 CloseableIterator<TrieTablePartitionIndex.Entry> entries = scan.indexTrie().valueIterator(Direction.FORWARD))
            {
                while (entries.hasNext())
                {
                    long root = entries.next().root;
                    long start = sstable.verifyFrame(root);
                    DecoratedKey key = sstable.decorateKey(TrieTableReader.partitionKeyAt(scan.data(), root));
                    if (start != end)
                        throw corrupt("TrieTable partition frame of " + key + " starts at " + start + ", expected " + end);
                    if (last != null && last.compareTo(key) >= 0)
                        throw corrupt("Out-of-order partition key in TrieTable: " + last + " >= " + key);
                    if (TrieTablePartitionIndex.find(scan.indexTrie(), key) != root)
                        throw corrupt("TrieTable partition " + key + " is not indexed by its key");
                    if (filter != null && !filter.isPresent(key))
                        throw corrupt("TrieTable partition " + key + " is not in the Bloom filter");
                    end = sstable.frameEnd(start, root);
                    progressBytes = end;
                    if (count++ == 0)
                        first = key;
                    last = key;
                }
            }
            if (end != sstable.uncompressedLength())
                throw corrupt("TrieTable partition frames end at " + end + ", Data.db at " + sstable.uncompressedLength());
            if (count != footer.partitionCount)
                throw corrupt("TrieTable index holds " + count + " partitions, its footer " + footer.partitionCount);
            checkKey("first", first, footer.firstKey, "footer");
            checkKey("last", last, footer.lastKey, "footer");
            checkKey("first", first, stats.firstKey, "Statistics.db");
            checkKey("last", last, stats.lastKey, "Statistics.db");
        }
        finally
        {
            if (filter != null)
                filter.close();
        }
    }

    private void checkKey(String which, @Nullable DecoratedKey indexed, @Nullable ByteBuffer recorded, String where)
    {
        if (recorded == null)
            return;
        if (indexed == null || !indexed.getKey().equals(recorded))
            throw corrupt("The " + which + " key of the TrieTable index is " + indexed + ", " + where + " records " + sstable.getPartitioner().decorateKey(recorded));
    }

    private CorruptSSTableException corrupt(String message)
    {
        return new CorruptSSTableException(new IOException(message), sstable.getFilename());
    }

    private void validateRow(Row row)
    {
        if (row == null || row.isEmpty())
            return;
        row.primaryKeyLivenessInfo().validate();
        if (!row.deletion().time().validate())
            throw new CorruptSSTableException(new IllegalStateException("Invalid row deletion: " + row.deletion()), sstable.getFilename());
        for (ColumnData cd : row)
        {
            if (cd.column().isComplex())
            {
                ComplexColumnData ccd = (ComplexColumnData) cd;
                if (!ccd.complexDeletion().validate())
                    throw new CorruptSSTableException(new IllegalStateException("Invalid complex deletion: " + ccd.complexDeletion()), sstable.getFilename());
                for (Cell<?> cell : ccd)
                    cell.validate();
            }
            else
            {
                ((Cell<?>) cd).validate();
            }
        }
    }

    private void validateRangeTombstoneMarker(RangeTombstoneMarker marker)
    {
        if (marker.isOpen(false) && !marker.openDeletionTime(false).validate())
            throw new CorruptSSTableException(new IllegalStateException("Invalid range tombstone open deletion"), sstable.getFilename());
        if (marker.isClose(false) && !marker.closeDeletionTime(false).validate())
            throw new CorruptSSTableException(new IllegalStateException("Invalid range tombstone close deletion"), sstable.getFilename());
    }
}
