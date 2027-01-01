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

package org.apache.cassandra.index.sai.disk.v10;

import java.nio.ByteBuffer;
import java.util.Arrays;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;
import javax.annotation.concurrent.ThreadSafe;

import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.marshal.ByteBufferAccessor;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.v1.LongArray;
import org.apache.cassandra.index.sai.disk.v1.MetadataSource;
import org.apache.cassandra.index.sai.disk.v1.bitpack.BlockPackedReader;
import org.apache.cassandra.index.sai.disk.v1.bitpack.MonotonicBlockPackedReader;
import org.apache.cassandra.index.sai.disk.v1.bitpack.NumericValuesMeta;
import org.apache.cassandra.index.sai.disk.v2.PrimaryKeyWithSource;
import org.apache.cassandra.index.sai.disk.v9.V9RowAwarePrimaryKeyFactory;
import org.apache.cassandra.index.sai.disk.v9.keystore.KeyLookup;
import org.apache.cassandra.index.sai.disk.v9.keystore.KeyLookupMeta;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.io.sstable.SSTableId;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

/**
 * Compact {@link PrimaryKeyMap} for wide tables in format JA.
 * <p>
 * Stores tokens per partition in {@link IndexComponentType#PARTITION_TO_TOKEN} and cumulative
 * starting row IDs per partition in {@link IndexComponentType#PARTITION_TO_START_ROW}, alongside
 * {@link IndexComponentType#ROW_TO_PARTITION} and raw partition keys in
 * {@link IndexComponentType#PARTITION_KEY_BLOCKS}.
 */
@NotThreadSafe
public class V10WidePrimaryKeyMap implements PrimaryKeyMap
{
    @ThreadSafe
    public static class Factory implements PrimaryKeyMap.Factory
    {
        @SuppressWarnings("unused")
        private final IndexComponents.ForRead perSSTableComponents;
        private final SSTableId<?> sstableId;
        private final boolean hasStaticColumns;
        private final IPartitioner partitioner;
        private final V9RowAwarePrimaryKeyFactory primaryKeyFactory;
        private final ClusteringComparator clusteringComparator;
        private final ByteComparable.Version byteComparableVersion;
        private final long count;
        private final boolean noCoveringDeletions;

        private final LongArray.Factory partitionToTokenReaderFactory;
        private final LongArray.Factory rowToPartitionReaderFactory;
        private final LongArray.Factory partitionToStartRowReaderFactory;
        private final KeyLookup partitionKeyReader;
        private final KeyLookup clusteringKeyReader;

        private final FileHandle partitionToTokenFile;
        private final FileHandle rowToPartitionFile;
        private final FileHandle partitionToStartRowFile;
        private final FileHandle partitionKeyBlocksFile;
        private final FileHandle partitionKeyBlockOffsetsFile;
        private final FileHandle clusteringKeyBlocksFile;
        private final FileHandle clusteringKeyBlockOffsetsFile;

        public Factory(IndexComponents.ForRead perSSTableComponents,
                       V9RowAwarePrimaryKeyFactory primaryKeyFactory,
                       SSTableReader sstable)
        {
            FileHandle partitionToTokenFileLocal = null;
            FileHandle rowToPartitionFileLocal = null;
            FileHandle partitionToStartRowFileLocal = null;
            FileHandle partitionKeyBlocksFileLocal = null;
            FileHandle partitionKeyBlockOffsetsFileLocal = null;
            FileHandle clusteringKeyBlocksFileLocal = null;
            FileHandle clusteringKeyBlockOffsetsFileLocal = null;
            try
            {
                MetadataSource metadataSource = MetadataSource.loadMetadata(perSSTableComponents);
                this.noCoveringDeletions = metadataSource.has(V10OnDiskFormat.NO_COVERING_DELETIONS);
                V10KeyChecksums checksums = V10KeyChecksums.load(perSSTableComponents, metadataSource);

                NumericValuesMeta partitionTokensMeta = new NumericValuesMeta(metadataSource.get(perSSTableComponents.get(IndexComponentType.PARTITION_TO_TOKEN)));
                partitionToTokenFileLocal = checksums.open(IndexComponentType.PARTITION_TO_TOKEN);
                this.partitionToTokenReaderFactory = new BlockPackedReader(partitionToTokenFileLocal, partitionTokensMeta);

                NumericValuesMeta rowToPartitionMeta = new NumericValuesMeta(metadataSource.get(perSSTableComponents.get(IndexComponentType.ROW_TO_PARTITION)));
                rowToPartitionFileLocal = checksums.open(IndexComponentType.ROW_TO_PARTITION);
                this.rowToPartitionReaderFactory = new MonotonicBlockPackedReader(rowToPartitionFileLocal, rowToPartitionMeta);
                this.count = rowToPartitionMeta.valueCount;

                NumericValuesMeta partitionStartRowMeta = new NumericValuesMeta(metadataSource.get(perSSTableComponents.get(IndexComponentType.PARTITION_TO_START_ROW)));
                partitionToStartRowFileLocal = checksums.open(IndexComponentType.PARTITION_TO_START_ROW);
                this.partitionToStartRowReaderFactory = new MonotonicBlockPackedReader(partitionToStartRowFileLocal, partitionStartRowMeta);

                NumericValuesMeta partitionKeyBlockOffsetsMeta = new NumericValuesMeta(metadataSource.get(perSSTableComponents.get(IndexComponentType.PARTITION_KEY_BLOCK_OFFSETS)));
                KeyLookupMeta partitionKeysMeta = new KeyLookupMeta(metadataSource.get(perSSTableComponents.get(IndexComponentType.PARTITION_KEY_BLOCKS)));
                partitionKeyBlocksFileLocal = checksums.open(IndexComponentType.PARTITION_KEY_BLOCKS);
                partitionKeyBlockOffsetsFileLocal = checksums.open(IndexComponentType.PARTITION_KEY_BLOCK_OFFSETS);
                ByteComparable.Version bcVersion = perSSTableComponents.byteComparableVersionFor(IndexComponentType.CLUSTERING_KEY_BLOCKS);
                this.partitionKeyReader = new KeyLookup(partitionKeyBlocksFileLocal,
                                                        partitionKeyBlockOffsetsFileLocal,
                                                        partitionKeysMeta,
                                                        partitionKeyBlockOffsetsMeta,
                                                        bcVersion);

                NumericValuesMeta clusteringKeyBlockOffsetsMeta = new NumericValuesMeta(metadataSource.get(perSSTableComponents.get(IndexComponentType.CLUSTERING_KEY_BLOCK_OFFSETS)));
                KeyLookupMeta clusteringKeysMeta = new KeyLookupMeta(metadataSource.get(perSSTableComponents.get(IndexComponentType.CLUSTERING_KEY_BLOCKS)));
                clusteringKeyBlocksFileLocal = checksums.open(IndexComponentType.CLUSTERING_KEY_BLOCKS);
                clusteringKeyBlockOffsetsFileLocal = checksums.open(IndexComponentType.CLUSTERING_KEY_BLOCK_OFFSETS);
                this.clusteringKeyReader = new KeyLookup(clusteringKeyBlocksFileLocal,
                                                         clusteringKeyBlockOffsetsFileLocal,
                                                         clusteringKeysMeta,
                                                         clusteringKeyBlockOffsetsMeta,
                                                         bcVersion);
                this.byteComparableVersion = bcVersion;
            }
            catch (Throwable t)
            {
                throw Throwables.unchecked(Throwables.close(t,
                                                            partitionToTokenFileLocal,
                                                            rowToPartitionFileLocal,
                                                            partitionToStartRowFileLocal,
                                                            partitionKeyBlocksFileLocal,
                                                            partitionKeyBlockOffsetsFileLocal,
                                                            clusteringKeyBlocksFileLocal,
                                                            clusteringKeyBlockOffsetsFileLocal));
            }

            this.perSSTableComponents = perSSTableComponents;
            this.partitionToTokenFile = partitionToTokenFileLocal;
            this.rowToPartitionFile = rowToPartitionFileLocal;
            this.partitionToStartRowFile = partitionToStartRowFileLocal;
            this.partitionKeyBlocksFile = partitionKeyBlocksFileLocal;
            this.partitionKeyBlockOffsetsFile = partitionKeyBlockOffsetsFileLocal;
            this.clusteringKeyBlocksFile = clusteringKeyBlocksFileLocal;
            this.clusteringKeyBlockOffsetsFile = clusteringKeyBlockOffsetsFileLocal;

            this.partitioner = sstable.metadata().partitioner;
            this.primaryKeyFactory = primaryKeyFactory;
            this.clusteringComparator = sstable.metadata().comparator;
            this.sstableId = sstable.getId();
            this.hasStaticColumns = sstable.metadata().hasStaticColumns();
        }

        @Override
        public PrimaryKeyMap newPerSSTablePrimaryKeyMap()
        {
            return newPerSSTablePrimaryKeyMap(null);
        }

        @Override
        public PrimaryKeyMap newPerSSTablePrimaryKeyMap(@Nullable QueryContext context)
        {
            return newPrimaryKeyMap(context, null, null);
        }

        @Override
        public PrimaryKeyMap newPerSSTablePrimaryKeyMapForRanking(QueryContext context, PrimaryKey minKey, PrimaryKey maxKey)
        {
            // a key that doesn't read its token can't be told from that of the static row
            return hasStaticColumns ? newPerSSTablePrimaryKeyMap(context) : newPrimaryKeyMap(context, minKey, maxKey);
        }

        @SuppressWarnings({ "resource", "RedundantSuppression" })
        private PrimaryKeyMap newPrimaryKeyMap(@Nullable QueryContext context, @Nullable PrimaryKey minKeyOfRanking, @Nullable PrimaryKey maxKeyOfRanking)
        {
            LongArray partitionIdToToken = new LongArray.DeferredLongArray(partitionToTokenReaderFactory::open);
            LongArray rowIdToPartitionId = new LongArray.DeferredLongArray(rowToPartitionReaderFactory::open);
            LongArray partitionToStartRow = new LongArray.DeferredLongArray(partitionToStartRowReaderFactory::open);

            return new V10WidePrimaryKeyMap(partitionIdToToken,
                                            rowIdToPartitionId,
                                            partitionToStartRow,
                                            partitionKeyReader.openCursor(),
                                            clusteringKeyReader.openCursor(),
                                            partitioner,
                                            primaryKeyFactory,
                                            clusteringComparator,
                                            sstableId,
                                            hasStaticColumns,
                                            byteComparableVersion,
                                            V10KeyPages.of(context, rowToPartitionFile),
                                            this,
                                            minKeyOfRanking,
                                            maxKeyOfRanking);
        }

        @Override
        public Object rowIdSpace()
        {
            return sstableId;
        }

        @Override
        public long count()
        {
            return count;
        }

        @Override
        public boolean hasNoCoveringDeletions()
        {
            return noCoveringDeletions;
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(Arrays.asList(partitionToTokenFile,
                                                 rowToPartitionFile,
                                                 partitionToStartRowFile,
                                                 partitionKeyBlocksFile,
                                                 partitionKeyBlockOffsetsFile,
                                                 clusteringKeyBlocksFile,
                                                 clusteringKeyBlockOffsetsFile));
        }
    }

    private final LongArray partitionIdToTokenArray;
    private final LongArray rowIdToPartitionIdArray;
    private final LongArray partitionToStartRowArray;
    private final KeyLookup.Cursor partitionKeyCursor;
    private final KeyLookup.Cursor clusteringKeyCursor;
    private final IPartitioner partitioner;
    private final V9RowAwarePrimaryKeyFactory primaryKeyFactory;
    private final ClusteringComparator clusteringComparator;
    private final SSTableId<?> sstableId;
    private final boolean hasStaticColumns;
    private final ByteComparable.Version byteComparableVersion;
    /** {@code null}, as the next ones, if each page is loaded when it is read. */
    @Nullable
    private final V10KeyPages pages;
    private final V10KeyPages.OfFile partitionOffsetPages;
    private final V10KeyPages.OfFile clusteringOffsetPages;
    private final V10KeyPages.OfFile clusteringPages;
    private final Factory files;
    /** Of the segment of the rows if this is for ranking, otherwise {@code null}. */
    @Nullable
    private final PrimaryKey minKeyOfRanking;
    private final PrimaryKey maxKeyOfRanking;

    private V10WidePrimaryKeyMap(LongArray partitionIdToTokenArray,
                                 LongArray rowIdToPartitionIdArray,
                                 LongArray partitionToStartRowArray,
                                 KeyLookup.Cursor partitionKeyCursor,
                                 KeyLookup.Cursor clusteringKeyCursor,
                                 IPartitioner partitioner,
                                 V9RowAwarePrimaryKeyFactory primaryKeyFactory,
                                 ClusteringComparator clusteringComparator,
                                 SSTableId<?> sstableId,
                                 boolean hasStaticColumns,
                                 ByteComparable.Version byteComparableVersion,
                                 @Nullable V10KeyPages pages,
                                 Factory files,
                                 @Nullable PrimaryKey minKeyOfRanking,
                                 @Nullable PrimaryKey maxKeyOfRanking)
    {
        this.partitionIdToTokenArray = partitionIdToTokenArray;
        this.rowIdToPartitionIdArray = rowIdToPartitionIdArray;
        this.partitionToStartRowArray = partitionToStartRowArray;
        this.partitionKeyCursor = partitionKeyCursor;
        this.clusteringKeyCursor = clusteringKeyCursor;
        this.partitioner = partitioner;
        this.primaryKeyFactory = primaryKeyFactory;
        this.clusteringComparator = clusteringComparator;
        this.sstableId = sstableId;
        this.hasStaticColumns = hasStaticColumns;
        this.byteComparableVersion = byteComparableVersion;
        this.pages = pages;
        this.files = files;
        this.minKeyOfRanking = pages == null ? null : minKeyOfRanking;
        this.maxKeyOfRanking = maxKeyOfRanking;
        this.partitionOffsetPages = pages == null ? null : pages.new OfFile(files.partitionKeyBlockOffsetsFile);
        this.clusteringOffsetPages = pages == null ? null : pages.new OfFile(files.clusteringKeyBlockOffsetsFile);
        this.clusteringPages = pages == null ? null : pages.new OfFile(files.clusteringKeyBlocksFile);
    }

    @Override
    public SSTableId<?> getSSTableId()
    {
        return sstableId;
    }

    @Override
    public Object rowIdSpace()
    {
        return sstableId;
    }

    @Override
    public long count()
    {
        return rowIdToPartitionIdArray.length();
    }

    @Override
    public PrimaryKey primaryKeyFromRowId(long sstableRowId)
    {
        return minKeyOfRanking == null ? primaryKeyWithTokenFromRowId(sstableRowId)
                                       : primaryKeyFactory.createWithSource(this, sstableRowId, minKeyOfRanking, maxKeyOfRanking);
    }

    @Override
    public PrimaryKey primaryKeyWithTokenFromRowId(long sstableRowId)
    {
        long partitionId = rowIdToPartitionIdArray.get(sstableRowId);
        Token token = partitioner.getTokenFactory().fromLongValue(partitionIdToTokenArray.get(partitionId));
        return primaryKeyFactory.createDeferred(token, () -> supplier(token, partitionId, sstableRowId));
    }

    /**
     * Loads the pages in three steps: that with the partition of the row and that with the place of the clustering, then
     * those of the token, of the place of the partition key and of the clustering, and at last that of the partition key.
     */
    @Override
    public PrimaryKey loadedPrimaryKeyFromRowId(long sstableRowId)
    {
        if (pages == null)
            return primaryKeyFromRowId(sstableRowId).loadDeferred();

        clusteringOffsetPages.ask(clusteringKeyCursor.positionOfBlockOffset(sstableRowId));
        pages.start();
        long partitionId = rowIdToPartitionIdArray.get(sstableRowId);
        partitionOffsetPages.ask(partitionKeyCursor.positionOfBlockOffset(partitionId));
        clusteringPages.ask(clusteringKeyCursor.positionOfBlock(sstableRowId));
        pages.start();
        Token token = partitioner.getTokenFactory().fromLongValue(partitionIdToTokenArray.get(partitionId));
        return readKey(token, partitionId, sstableRowId);
    }

    @Override
    public PrimaryKey primaryKeyFromRowId(long sstableRowId, PrimaryKey lowerBound, PrimaryKey upperBound)
    {
        return hasStaticColumns ? primaryKeyFromRowId(sstableRowId)
                                : primaryKeyFactory.createWithSource(this, sstableRowId, lowerBound, upperBound);
    }

    @Override
    public long exactRowIdOrInvertedCeiling(PrimaryKey key)
    {
        return exactRowIdOrInvertedCeiling(key, true);
    }

    private long exactRowIdOrInvertedCeiling(PrimaryKey key, boolean checkExact)
    {
        if (key instanceof PrimaryKeyWithSource)
        {
            PrimaryKeyWithSource pkws = (PrimaryKeyWithSource) key;
            if (pkws.hasRowIdsOf(this))
                return pkws.getSourceRowId();
        }

        long token = key.token().getLongValue();
        long partitionId = partitionIdToTokenArray.indexOf(token);
        if (partitionId == Long.MIN_VALUE)
            return Long.MIN_VALUE;
        if (partitionId < 0)
            return ~firstRow(~partitionId);
        if (key.isTokenOnly())
            return firstRow(partitionId);

        partitionId = partitionOfKey(key, partitionId);
        if (partitionId == Long.MIN_VALUE)
            return Long.MIN_VALUE;
        if (partitionId < 0)
            return ~firstRow(~partitionId);

        long partitionStart = firstRow(partitionId);
        if (isPartitionKey(key))
            return partitionStart;

        long nextPartitionStart = jumpToNextPartitionStart(partitionId);
        long clusteringRowId = clusteringKeyCursor.clusteredSeekToKey(
            clusteringComparator.asByteComparable(key.clustering()), partitionStart, nextPartitionStart);

        if (clusteringRowId < 0)
            return Long.MIN_VALUE;
        assert clusteringRowId < rowIdToPartitionIdArray.length() : "Row ID should not be after the last row";

        if (clusteringRowId >= nextPartitionStart || !checkExact)
            return ~clusteringRowId;

        Clustering<?> foundClustering = readClusteringKey(clusteringRowId);
        if (foundClustering.isEmpty())
            return ~clusteringRowId;

        int cmp = clusteringComparator.compare(foundClustering, key.clustering());
        if (cmp == 0)
            return clusteringRowId;
        else
            return ~clusteringRowId;
    }

    @Override
    public long ceiling(PrimaryKey key)
    {
        long rowId = exactRowIdOrInvertedCeiling(key, false);
        if (rowId >= 0)
            return rowId;
        else if (rowId == Long.MIN_VALUE)
            return -1;
        else
            return ~rowId;
    }

    @Override
    public long ceilingOfToken(PrimaryKey key)
    {
        return ceiling(key);
    }

    @Override
    public boolean isBefore(long sstableRowId, PrimaryKey key)
    {
        return false;
    }

    @Override
    public long floor(PrimaryKey key)
    {
        if (key instanceof PrimaryKeyWithSource)
        {
            PrimaryKeyWithSource pkws = (PrimaryKeyWithSource) key;
            if (pkws.hasRowIdsOf(this))
                return pkws.getSourceRowId();
        }

        long rowId = exactRowIdOrInvertedCeiling(key, true);

        if (rowId >= 0)
        {
            if (key.isTokenOnly())
                return lastRowOfToken(rowIdToPartitionIdArray.get(rowId));
            if (isPartitionKey(key))
                return jumpToNextPartitionStart(rowIdToPartitionIdArray.get(rowId)) - 1;
            return rowId;
        }

        if (rowId == Long.MIN_VALUE)
            return rowIdToPartitionIdArray.length() - 1;

        return -rowId - 2;
    }

    @Override
    public void close()
    {
        FileUtils.closeQuietly(Arrays.asList(pages,
                                             partitionKeyCursor,
                                             clusteringKeyCursor,
                                             partitionIdToTokenArray,
                                             rowIdToPartitionIdArray,
                                             partitionToStartRowArray));
    }

    private PrimaryKey supplier(Token token, long partitionId, long sstableRowId)
    {
        if (pages != null)
        {
            partitionOffsetPages.ask(partitionKeyCursor.positionOfBlockOffset(partitionId));
            pages.start();
            clusteringPages.ask(clusteringKeyCursor.positionOfBlock(sstableRowId));
            pages.start();
        }
        return readKey(token, partitionId, sstableRowId);
    }

    private PrimaryKey readKey(Token token, long partitionId, long sstableRowId)
    {
        ByteBuffer keyBytes = partitionKeyCursor.seekToRawPointId(partitionId);
        DecoratedKey partitionKey = new BufferDecoratedKey(token, keyBytes);
        return primaryKeyFactory.create(partitionKey, readClusteringKey(sstableRowId));
    }

    private Clustering<?> readClusteringKey(long sstableRowId)
    {
        ByteSource.Peekable peekable = ByteSource.peekable(clusteringKeyCursor.seekToPointId(sstableRowId)
                                                                              .asComparableBytes(byteComparableVersion));
        Clustering<?> clustering = clusteringComparator.clusteringFromByteComparable(ByteBufferAccessor.instance, v -> peekable, byteComparableVersion);
        if (clustering == null)
            clustering = Clustering.EMPTY;
        return clustering;
    }

    @Override
    public int rowsAtOnce()
    {
        return pages == null ? 1 : pages.rowsAtOnce(files.rowToPartitionFile, 3);
    }

    @Override
    public PrimaryKeyMap.KeysOfRows keysOfRows(long[] sstableRowIds)
    {
        return new KeysOfRows(sstableRowIds);
    }

    /**
     * Loads the same pages in the same three steps as {@link #loadedPrimaryKeyFromRowId}, each for all rows.
     */
    private final class KeysOfRows implements PrimaryKeyMap.KeysOfRows
    {
        private final long[] rows;
        private final long[] partitions;
        private final V10KeyPages.OfFile rowPages = pages.new OfFile(files.rowToPartitionFile);
        private final V10KeyPages.OfFile tokenPages = pages.new OfFile(files.partitionToTokenFile);
        private final V10KeyPages.OfFile partitionPages = pages.new OfFile(files.partitionKeyBlocksFile);
        private int step;

        private KeysOfRows(long[] rows)
        {
            this.rows = rows;
            this.partitions = new long[rows.length];
        }

        @Override
        public boolean askForNext()
        {
            if (step == 3)
                return false;
            for (int i = 0; i < rows.length; i++)
            {
                pages.checkpoint();
                if (step == 0)
                {
                    rowPages.ask(rowIdToPartitionIdArray.positionOf(rows[i]));
                    clusteringOffsetPages.ask(clusteringKeyCursor.positionOfBlockOffset(rows[i]));
                }
                else if (step == 1)
                {
                    partitions[i] = rowIdToPartitionIdArray.get(rows[i]);
                    tokenPages.ask(partitionIdToTokenArray.positionOf(partitions[i]));
                    partitionOffsetPages.ask(partitionKeyCursor.positionOfBlockOffset(partitions[i]));
                    clusteringPages.ask(clusteringKeyCursor.positionOfBlock(rows[i]));
                }
                else
                {
                    partitionPages.ask(partitionKeyCursor.positionOfBlock(partitions[i]));
                }
            }
            pages.start();
            step++;
            return true;
        }

        @Override
        public PrimaryKey key(int index)
        {
            Token token = partitioner.getTokenFactory().fromLongValue(partitionIdToTokenArray.get(partitions[index]));
            return readKey(token, partitions[index], rows[index]);
        }
    }

    private static boolean isPartitionKey(PrimaryKey key)
    {
        Clustering<?> clustering = key.clustering();
        return clustering == null || clustering.isEmpty();
    }

    private long firstRow(long partitionId)
    {
        return partitionToStartRowArray.get(partitionId);
    }

    private long jumpToNextPartitionStart(long partitionId)
    {
        long nextPartitionId = partitionId + 1;
        return nextPartitionId < partitionIdToTokenArray.length()
               ? partitionToStartRowArray.get(nextPartitionId)
               : rowIdToPartitionIdArray.length();
    }

    private int comparePartitionKey(long partitionId, PrimaryKey key)
    {
        return partitionKeyCursor.compareRawPointId(partitionId, key.partitionKey().getKey());
    }

    private long partitionOfKey(PrimaryKey key, long partitionId)
    {
        long token = key.token().getLongValue();
        long numPartitions = partitionIdToTokenArray.length();
        int partitionCmp;
        while ((partitionCmp = comparePartitionKey(partitionId, key)) < 0)
        {
            partitionId++;
            if (partitionId >= numPartitions)
                return Long.MIN_VALUE;
            if (partitionIdToTokenArray.get(partitionId) != token)
                return ~partitionId;
        }
        return partitionCmp == 0 ? partitionId : ~partitionId;
    }

    private long lastRowOfToken(long partitionId)
    {
        long token = partitionIdToTokenArray.get(partitionId);
        long numPartitions = partitionIdToTokenArray.length();
        long nextPartitionId = partitionId + 1;
        while (nextPartitionId < numPartitions && partitionIdToTokenArray.get(nextPartitionId) == token)
            nextPartitionId++;
        return nextPartitionId < numPartitions
               ? partitionToStartRowArray.get(nextPartitionId) - 1
               : rowIdToPartitionIdArray.length() - 1;
    }
}
