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
import java.util.function.LongUnaryOperator;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;
import javax.annotation.concurrent.ThreadSafe;

import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.v1.LongArray;
import org.apache.cassandra.index.sai.disk.v1.MetadataSource;
import org.apache.cassandra.index.sai.disk.v1.bitpack.BlockPackedReader;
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

/**
 * Compact {@link PrimaryKeyMap} for skinny tables in format JA.
 * <p>
 * Because partition registration is deferred to the first row and each skinny partition has at most one row,
 * {@code partitionId == rowId} holds for every row. Only {@link IndexComponentType#ROW_TO_TOKEN},
 * {@link IndexComponentType#PARTITION_KEY_BLOCKS}, and {@link IndexComponentType#PARTITION_KEY_BLOCK_OFFSETS}
 * are opened. Partition keys are stored as raw unescaped bytes.
 */
@NotThreadSafe
public class V10SkinnyPrimaryKeyMap implements PrimaryKeyMap
{
    @ThreadSafe
    public static class Factory implements PrimaryKeyMap.Factory
    {
        @SuppressWarnings("unused")
        private final IndexComponents.ForRead perSSTableComponents;
        private final SSTableId<?> sstableId;
        private final boolean hasStaticColumns;

        private final LongArray.Factory rowToTokenReaderFactory;
        private final KeyLookup partitionKeyReader;
        private final IPartitioner partitioner;
        private final V9RowAwarePrimaryKeyFactory primaryKeyFactory;
        private final long count;
        private final boolean noCoveringDeletions;

        private final FileHandle rowToTokenFile;
        private final FileHandle partitionKeyBlocksFile;
        private final FileHandle partitionKeyBlockOffsetsFile;

        public Factory(IndexComponents.ForRead perSSTableComponents,
                       V9RowAwarePrimaryKeyFactory primaryKeyFactory,
                       SSTableReader sstable)
        {
            FileHandle rowToTokenFileLocal = null;
            FileHandle partitionKeyBlocksFileLocal = null;
            FileHandle partitionKeyBlockOffsetsFileLocal = null;
            try
            {
                MetadataSource metadataSource = MetadataSource.loadMetadata(perSSTableComponents);
                this.noCoveringDeletions = metadataSource.has(V10OnDiskFormat.NO_COVERING_DELETIONS);
                V10KeyChecksums checksums = V10KeyChecksums.load(perSSTableComponents, metadataSource);

                NumericValuesMeta tokensMeta = new NumericValuesMeta(metadataSource.get(perSSTableComponents.get(IndexComponentType.ROW_TO_TOKEN)));
                rowToTokenFileLocal = checksums.open(IndexComponentType.ROW_TO_TOKEN);
                this.rowToTokenReaderFactory = new BlockPackedReader(rowToTokenFileLocal, tokensMeta);
                this.count = tokensMeta.valueCount;

                NumericValuesMeta partitionKeyBlockOffsetsMeta = new NumericValuesMeta(metadataSource.get(perSSTableComponents.get(IndexComponentType.PARTITION_KEY_BLOCK_OFFSETS)));
                KeyLookupMeta partitionKeysMeta = new KeyLookupMeta(metadataSource.get(perSSTableComponents.get(IndexComponentType.PARTITION_KEY_BLOCKS)));
                partitionKeyBlocksFileLocal = checksums.open(IndexComponentType.PARTITION_KEY_BLOCKS);
                partitionKeyBlockOffsetsFileLocal = checksums.open(IndexComponentType.PARTITION_KEY_BLOCK_OFFSETS);
                this.partitionKeyReader = new KeyLookup(partitionKeyBlocksFileLocal,
                                                        partitionKeyBlockOffsetsFileLocal,
                                                        partitionKeysMeta,
                                                        partitionKeyBlockOffsetsMeta,
                                                        perSSTableComponents.byteComparableVersionFor(IndexComponentType.PARTITION_KEY_BLOCKS));
            }
            catch (Throwable t)
            {
                throw Throwables.unchecked(Throwables.close(t, rowToTokenFileLocal, partitionKeyBlocksFileLocal, partitionKeyBlockOffsetsFileLocal));
            }

            this.perSSTableComponents = perSSTableComponents;
            this.rowToTokenFile = rowToTokenFileLocal;
            this.partitionKeyBlocksFile = partitionKeyBlocksFileLocal;
            this.partitionKeyBlockOffsetsFile = partitionKeyBlockOffsetsFileLocal;
            this.partitioner = sstable.metadata().partitioner;
            this.primaryKeyFactory = primaryKeyFactory;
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
            LongArray rowIdToToken = new LongArray.DeferredLongArray(rowToTokenReaderFactory::open);
            return new V10SkinnyPrimaryKeyMap(rowIdToToken,
                                              partitionKeyReader.openCursor(),
                                              partitioner,
                                              primaryKeyFactory,
                                              sstableId,
                                              hasStaticColumns,
                                              V10KeyPages.of(context, rowToTokenFile),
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
            FileUtils.closeQuietly(Arrays.asList(rowToTokenFile, partitionKeyBlocksFile, partitionKeyBlockOffsetsFile));
        }
    }

    private final LongArray rowIdToTokenArray;
    private final KeyLookup.Cursor partitionKeyCursor;
    private final IPartitioner partitioner;
    private final V9RowAwarePrimaryKeyFactory primaryKeyFactory;
    private final SSTableId<?> sstableId;
    private final boolean hasStaticColumns;
    /** {@code null}, as the next one, if each page is loaded when it is read. */
    @Nullable
    private final V10KeyPages pages;
    private final V10KeyPages.OfFile offsetPages;
    private final Factory files;
    /** Of the segment of the rows if this is for ranking, otherwise {@code null}. */
    @Nullable
    private final PrimaryKey minKeyOfRanking;
    private final PrimaryKey maxKeyOfRanking;

    private V10SkinnyPrimaryKeyMap(LongArray rowIdToTokenArray,
                                   KeyLookup.Cursor partitionKeyCursor,
                                   IPartitioner partitioner,
                                   V9RowAwarePrimaryKeyFactory primaryKeyFactory,
                                   SSTableId<?> sstableId,
                                   boolean hasStaticColumns,
                                   @Nullable V10KeyPages pages,
                                   Factory files,
                                   @Nullable PrimaryKey minKeyOfRanking,
                                   @Nullable PrimaryKey maxKeyOfRanking)
    {
        this.rowIdToTokenArray = rowIdToTokenArray;
        this.partitionKeyCursor = partitionKeyCursor;
        this.partitioner = partitioner;
        this.primaryKeyFactory = primaryKeyFactory;
        this.sstableId = sstableId;
        this.hasStaticColumns = hasStaticColumns;
        this.pages = pages;
        this.files = files;
        this.minKeyOfRanking = pages == null ? null : minKeyOfRanking;
        this.maxKeyOfRanking = maxKeyOfRanking;
        this.offsetPages = pages == null ? null : pages.new OfFile(files.partitionKeyBlockOffsetsFile);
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
        return rowIdToTokenArray.length();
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
        Token token = partitioner.getTokenFactory().fromLongValue(rowIdToTokenArray.get(sstableRowId));
        return primaryKeyFactory.createDeferred(token, () -> supplier(token, sstableRowId));
    }

    /**
     * Loads the pages of the token and of the place of the partition key at the same time.
     */
    @Override
    public PrimaryKey loadedPrimaryKeyFromRowId(long sstableRowId)
    {
        if (pages != null)
        {
            offsetPages.ask(partitionKeyCursor.positionOfBlockOffset(sstableRowId));
            pages.start();
        }
        return supplier(partitioner.getTokenFactory().fromLongValue(rowIdToTokenArray.get(sstableRowId)), sstableRowId);
    }

    @Override
    public PrimaryKey primaryKeyFromRowId(long sstableRowId, PrimaryKey lowerBound, PrimaryKey upperBound)
    {
        return hasStaticColumns ? primaryKeyFromRowId(sstableRowId)
                                : primaryKeyFactory.createWithSource(this, sstableRowId, lowerBound, upperBound);
    }

    private interface CollisionDetection
    {
        long rowId(PrimaryKey key, long tokenRowId);
    }

    private long lookupRowId(PrimaryKey key,
                             LongUnaryOperator tokenLookup,
                             CollisionDetection collisionDetection)
    {
        if (key instanceof PrimaryKeyWithSource)
        {
            PrimaryKeyWithSource pkws = (PrimaryKeyWithSource) key;
            if (pkws.hasRowIdsOf(this))
                return pkws.getSourceRowId();
        }
        long rowId = tokenLookup.applyAsLong(key.token().getLongValue());
        if (key.isTokenOnly() || rowId < 0)
            return rowId;
        return collisionDetection.rowId(key, rowId);
    }

    @Override
    public long exactRowIdOrInvertedCeiling(PrimaryKey key)
    {
        return lookupRowId(key, rowIdToTokenArray::indexOf, this::exactRowIdOrInvertedCeilingInToken);
    }

    @Override
    public long ceiling(PrimaryKey key)
    {
        return lookupRowId(key, rowIdToTokenArray::ceilingIndex, this::tokenCeilingCollisionDetection);
    }

    @Override
    public long floor(PrimaryKey key)
    {
        return lookupRowId(key, rowIdToTokenArray::floorIndex, this::tokenFloorCollisionDetection);
    }

    @Override
    public long ceilingOfToken(PrimaryKey key)
    {
        return lookupRowId(key, rowIdToTokenArray::ceilingIndex, (k, rowId) -> rowId);
    }

    @Override
    public boolean isBefore(long sstableRowId, PrimaryKey key)
    {
        if (key.isTokenOnly())
            return false;
        if (key instanceof PrimaryKeyWithSource && ((PrimaryKeyWithSource) key).hasRowIdsOf(this))
            return false;

        return rowIdToTokenArray.get(sstableRowId) == key.token().getLongValue()
               && comparePartitionKey(sstableRowId, key) < 0;
    }

    @Override
    public void close()
    {
        FileUtils.closeQuietly(Arrays.asList(pages, partitionKeyCursor, rowIdToTokenArray));
    }

    private long exactRowIdOrInvertedCeilingInToken(PrimaryKey key, long rowId)
    {
        long token = key.token().getLongValue();
        long rowCount = rowIdToTokenArray.length();
        while (rowId < rowCount && rowIdToTokenArray.get(rowId) == token)
        {
            int cmp = comparePartitionKey(rowId, key);
            if (cmp == 0)
                return rowId;
            if (cmp > 0)
                return ~rowId;
            rowId++;
        }
        return rowId < rowCount ? ~rowId : Long.MIN_VALUE;
    }

    private long tokenCeilingCollisionDetection(PrimaryKey key, long rowId)
    {
        long token = key.token().getLongValue();
        long rowCount = rowIdToTokenArray.length();
        while (rowId < rowCount && rowIdToTokenArray.get(rowId) == token)
        {
            if (comparePartitionKey(rowId, key) >= 0)
                return rowId;
            rowId++;
        }
        return rowId < rowCount ? rowId : -1;
    }

    private long tokenFloorCollisionDetection(PrimaryKey key, long rowId)
    {
        long token = key.token().getLongValue();
        while (rowId >= 0 && rowIdToTokenArray.get(rowId) == token)
        {
            if (comparePartitionKey(rowId, key) <= 0)
                return rowId;
            rowId--;
        }
        return rowId;
    }

    private int comparePartitionKey(long sstableRowId, PrimaryKey key)
    {
        return partitionKeyCursor.compareRawPointId(sstableRowId, key.partitionKey().getKey());
    }

    @Override
    public int rowsAtOnce()
    {
        return pages == null ? 1 : pages.rowsAtOnce(files.rowToTokenFile, 2);
    }

    @Override
    public PrimaryKeyMap.KeysOfRows keysOfRows(long[] sstableRowIds)
    {
        return new KeysOfRows(sstableRowIds);
    }

    /**
     * Loads the pages of the tokens and of the places of the partition keys, and then those of the partition keys.
     */
    private final class KeysOfRows implements PrimaryKeyMap.KeysOfRows
    {
        private final long[] rows;
        private final V10KeyPages.OfFile tokenPages = pages.new OfFile(files.rowToTokenFile);
        private final V10KeyPages.OfFile partitionPages = pages.new OfFile(files.partitionKeyBlocksFile);
        private int step;

        private KeysOfRows(long[] rows)
        {
            this.rows = rows;
        }

        @Override
        public boolean askForNext()
        {
            if (step == 2)
                return false;
            for (long row : rows)
            {
                pages.checkpoint();
                if (step == 0)
                {
                    tokenPages.ask(rowIdToTokenArray.positionOf(row));
                    offsetPages.ask(partitionKeyCursor.positionOfBlockOffset(row));
                }
                else
                {
                    partitionPages.ask(partitionKeyCursor.positionOfBlock(row));
                }
            }
            pages.start();
            step++;
            return true;
        }

        @Override
        public PrimaryKey key(int index)
        {
            return supplier(partitioner.getTokenFactory().fromLongValue(rowIdToTokenArray.get(rows[index])), rows[index]);
        }
    }

    private PrimaryKey supplier(Token token, long sstableRowId)
    {
        ByteBuffer keyBytes = partitionKeyCursor.seekToRawPointId(sstableRowId);
        DecoratedKey partitionKey = new BufferDecoratedKey(token, keyBytes);
        return primaryKeyFactory.create(partitionKey, Clustering.EMPTY);
    }
}
