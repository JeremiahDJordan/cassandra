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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.Collection;
import java.util.Collections;
import javax.annotation.Nullable;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.compaction.AbstractTableOperation;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.RangeTombstoneMarker;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.tries.Direction;
import org.apache.cassandra.dht.LocalPartitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.SecondaryIndexManager;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.IVerifier;
import org.apache.cassandra.io.sstable.KeyReader;
import org.apache.cassandra.io.sstable.format.FilterComponent;
import org.apache.cassandra.io.sstable.format.StatsComponent;
import org.apache.cassandra.io.sstable.metadata.MetadataType;
import org.apache.cassandra.io.sstable.metadata.StatsMetadata;
import org.apache.cassandra.io.util.DataIntegrityMetadata;
import org.apache.cassandra.service.ActiveRepairService;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.IFilter;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.TimeUUID;

/// Verifier for [TrieTableFormat] SSTables.
///
/// Validates `Data.db` integrity checksum/digest, verifies [TrieTableFooter] magic & CRC32C, honors token-ownership
/// checks (including in quick mode), and in extended mode walks the on-disk deletion-aware trie verifying strict key
/// ordering and optionally validating every static and regular row, cell, and tombstone.
public class TrieTableVerifier implements IVerifier
{
    private final ColumnFamilyStore cfs;
    private final TrieTableReader sstable;
    private final OutputHandler outputHandler;
    private final boolean isOffline;
    private final Options options;
    private final VerifyInfo verifyInfo;
    private volatile long progressBytes;

    public TrieTableVerifier(ColumnFamilyStore cfs,
                             TrieTableReader sstable,
                             OutputHandler outputHandler,
                             boolean isOffline,
                             Options options)
    {
        if (cfs == null && options.mutateRepairStatus)
            throw new IllegalArgumentException("Cannot mutate repair status without a ColumnFamilyStore");
        this.cfs = cfs;
        this.sstable = sstable;
        this.outputHandler = outputHandler;
        this.isOffline = isOffline;
        this.options = options;
        this.verifyInfo = new VerifyInfo();
    }

    @Override
    public void verify()
    {
        outputHandler.output(String.format("Verifying %s (%s)", sstable, sstable.getFilename()));
        if (options.checkVersion && !sstable.descriptor.version.isLatestVersion())
            throw new RuntimeException("SSTable " + sstable + " is not the latest version");

        try
        {
            if (sstable.unreadableIndexCause() != null)
                throw sstable.unreadableIndexCause();

            // Validate Stats.db metadata components
            StatsComponent.load(sstable.descriptor, MetadataType.values());

            // Validate Filter.db when present
            if (sstable.descriptor.fileFor(TrieTableFormat.Components.FILTER).exists())
            {
                try (IFilter loaded = FilterComponent.load(sstable.descriptor))
                {
                    if (loaded == null)
                        throw new IOException("Failed to deserialize bloom filter for " + sstable.descriptor);
                }
            }

            // Validate footer magic + CRC32C on Partitions.db
            TrieTableFooter.read(sstable.partitionsFileHandle());

            verifyStorageAttachedIndexes();

            boolean needExtended = options.extendedVerification;
            if (!options.quick)
            {
                DataIntegrityMetadata.FileDigestValidator validator = sstable.maybeGetDigestValidator();
                if (validator != null)
                {
                    validator.validate();
                }
                else
                {
                    outputHandler.output("Data digest missing, assuming extended verification of disk values");
                    needExtended = true;
                }
            }

            Collection<Range<Token>> ownedRanges = null;
            if (options.checkOwnsTokens && !isOffline && !(sstable.getPartitioner() instanceof LocalPartitioner))
            {
                Collection<Range<Token>> ranges = Range.normalize(options.tokenLookup.apply(sstable.descriptor.ksname));
                if (!ranges.isEmpty())
                    ownedRanges = ranges;
            }

            if (needExtended && !options.quick)
            {
                verifyExtended(ownedRanges);
            }
            else if (ownedRanges != null)
            {
                verifyOwnedTokensQuick(ownedRanges);
            }
        }
        catch (Throwable t)
        {
            markAndThrow(t);
        }
    }

    private void verifyStorageAttachedIndexes() throws IOException
    {
        if (cfs == null || isOffline)
            return;

        SecondaryIndexManager indexManager = cfs.getIndexManager();
        if (indexManager == null)
            return;

        outputHandler.debug("Validating storage attached indexes for %s", sstable);
        boolean complete;
        try
        {
            // Quick verification skips checksum validation
            complete = indexManager.validateSSTableAttachedIndexes(Collections.singleton(sstable), true, !options.quick);
        }
        catch (IllegalStateException e)
        {
            throw new CorruptSSTableException(e, sstable.getFilename());
        }
        catch (UncheckedIOException e)
        {
            throw new CorruptSSTableException(e.getCause(), sstable.getFilename());
        }
        if (!complete)
            throw new IOException("SAI validation failed for " + sstable.getFilename());
    }

    private void verifyOwnedTokensQuick(Collection<Range<Token>> ownedRanges) throws IOException
    {
        DecoratedKey prevKey = null;
        try (KeyReader reader = sstable.keyReader())
        {
            while (!reader.isExhausted())
            {
                DecoratedKey key = sstable.decorateKey(reader.key());
                if (prevKey != null && prevKey.compareTo(key) >= 0)
                    throw new CorruptSSTableException(new IllegalStateException("Out-of-order partition key in TrieTable: " + prevKey + " >= " + key),
                                                      sstable.getFilename());
                if (!Range.isInRanges(key.getToken(), ownedRanges))
                    throw new CorruptSSTableException(new IllegalStateException("Key " + key + " outside owned ranges"),
                                                      sstable.getFilename());
                prevKey = key;
                reader.advance();
            }
        }
    }

    private void verifyExtended(Collection<Range<Token>> ownedRanges) throws IOException
    {
        verifyIndexAndFrames();
        DecoratedKey prevKey = null;
        try (ISSTableScanner scanner = sstable.getScanner())
        {
            while (scanner.hasNext())
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    DecoratedKey key = partition.partitionKey();
                    if (prevKey != null && prevKey.compareTo(key) >= 0)
                        throw new CorruptSSTableException(new IllegalStateException("Out-of-order partition key in TrieTable: " + prevKey + " >= " + key),
                                                          sstable.getFilename());
                    if (ownedRanges != null && !Range.isInRanges(key.getToken(), ownedRanges))
                        throw new CorruptSSTableException(new IllegalStateException("Key " + key + " outside owned ranges"),
                                                          sstable.getFilename());
                    prevKey = key;

                    if (!partition.partitionLevelDeletion().validate())
                        throw new CorruptSSTableException(new IllegalStateException("Invalid partition deletion in " + key), sstable.getFilename());
                    if (options.validateAllRows)
                    {
                        validateRow(partition.staticRow());
                        while (partition.hasNext())
                        {
                            Unfiltered u = partition.next();
                            if (u.isRow())
                                validateRow((Row) u);
                            else
                                validateRangeTombstoneMarker((RangeTombstoneMarker) u);
                        }
                    }
                    progressBytes = scanner.getBytesScanned();
                }
            }
        }
    }

    /// Walks the whole index, whatever the first and last keys of the sstable say, and checks that its partitions are
    /// framed in `Data.db` in order, each undamaged and found by its key, that the frames take up the whole
    /// file, and that the number of partitions, the first and last keys and the Bloom filter agree with the index.
    private void verifyIndexAndFrames() throws IOException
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
                    end = root + sstable.frameTrailerSize();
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

    private void markAndThrow(Throwable cause)
    {
        sstable.markSuspect();
        if (options.mutateRepairStatus && cfs != null && !isOffline)
        {
            try
            {
                cfs.mutateRepairedWithLock(Collections.singleton(sstable),
                                           ActiveRepairService.UNREPAIRED_SSTABLE,
                                           sstable.getPendingRepair(),
                                           sstable.isTransient());
            }
            catch (IOException ioe)
            {
                outputHandler.output("Error mutating repairedAt for SSTable %s, as part of markAndThrow", sstable.getFilename());
            }
        }
        Exception e = new Exception(String.format("Invalid TrieTable SSTable %s, please force %srepair",
                                                  sstable.getFilename(),
                                                  options.mutateRepairStatus ? "" : "a full "),
                                    cause);
        if (options.invokeDiskFailurePolicy)
            throw new CorruptSSTableException(e, sstable.getFilename());
        throw new RuntimeException(e);
    }

    @Override
    public AbstractTableOperation getVerifyInfo()
    {
        return verifyInfo;
    }

    @Override
    public void close()
    {
        // All resources are closed within verify().
    }

    private final class VerifyInfo extends AbstractTableOperation
    {
        private final TimeUUID id = TimeUUID.Generator.nextTimeUUID();

        @Override
        public Progress getProgress()
        {
            return new OperationProgress(sstable.metadata(),
                                         OperationType.VERIFY,
                                         progressBytes,
                                         sstable.uncompressedLength(),
                                         id,
                                         Collections.singleton(sstable));
        }

        @Override
        public boolean isGlobal()
        {
            return false;
        }
    }
}
