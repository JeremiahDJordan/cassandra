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

import java.io.IOException;

import com.google.common.base.Stopwatch;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.PerSSTableWriter;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.io.IndexOutput;
import org.apache.cassandra.index.sai.disk.v1.MetadataWriter;
import org.apache.cassandra.index.sai.disk.v1.bitpack.NumericValuesWriter;
import org.apache.cassandra.index.sai.disk.v9.keystore.KeyStoreWriter;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.utils.Throwables;
import org.apache.lucene.util.IOUtils;

/**
 * Per-SSTable component writer for format JA.
 * <p>
 * Partition registration is deferred until the first row of each partition so 0-row partitions
 * consume no entries while ascending partition order is still validated across all partitions.
 * Skinny tables omit {@code ROW_TO_PARTITION} and {@code PARTITION_TO_SIZE} because partitionId
 * equals rowId; wide tables store per-partition {@code PARTITION_TO_TOKEN} and cumulative
 * {@code PARTITION_TO_START_ROW}. Partition keys are written as raw unescaped bytes.
 */
public class V10SSTableComponentsWriter implements PerSSTableWriter
{
    private static final Logger logger = LoggerFactory.getLogger(V10SSTableComponentsWriter.class);

    private static final int PARTITION_BLOCK_SHIFT = 4;
    private static final int CLUSTERING_BLOCK_SHIFT = 4;

    private final IndexComponents.ForWrite perSSTableComponents;
    private final boolean hasClustering;
    private final MetadataWriter metadataWriter;
    private final NumericValuesWriter tokenWriter;
    private final NumericValuesWriter partitionStartRowWriter;
    private final NumericValuesWriter rowToPartitionWriter;
    private final KeyStoreWriter partitionKeysWriter;
    private final KeyStoreWriter clusteringKeysWriter;

    private DecoratedKey lastSeenPartitionKey;
    private DecoratedKey currentPartitionKey;
    private boolean currentPartitionRegistered;
    private long partitionId = -1;
    private long rowCount;
    private PrimaryKey previousKey;
    private boolean hasCoveringDeletions;

    @SuppressWarnings("resource")
    public V10SSTableComponentsWriter(IndexComponents.ForWrite perSSTableComponents) throws IOException
    {
        this.perSSTableComponents = perSSTableComponents;
        this.hasClustering = perSSTableComponents.hasClustering();

        MetadataWriter meta = null;
        NumericValuesWriter tokens = null;
        NumericValuesWriter startRows = null;
        NumericValuesWriter rowToPart = null;
        NumericValuesWriter pkOffsets = null;
        KeyStoreWriter pkWriter = null;
        NumericValuesWriter ckOffsets = null;
        KeyStoreWriter ckWriter = null;
        try
        {
            meta = new MetadataWriter(perSSTableComponents);
            IndexComponentType tokenType = hasClustering ? IndexComponentType.PARTITION_TO_TOKEN
                                                         : IndexComponentType.ROW_TO_TOKEN;
            tokens = new NumericValuesWriter(perSSTableComponents.addOrGet(tokenType), meta, false);

            pkOffsets = new NumericValuesWriter(perSSTableComponents.addOrGet(IndexComponentType.PARTITION_KEY_BLOCK_OFFSETS),
                                                meta, true);
            pkWriter = new KeyStoreWriter(perSSTableComponents.addOrGet(IndexComponentType.PARTITION_KEY_BLOCKS),
                                          meta,
                                          pkOffsets,
                                          PARTITION_BLOCK_SHIFT,
                                          false);
            pkOffsets = null;

            if (hasClustering)
            {
                rowToPart = new NumericValuesWriter(perSSTableComponents.addOrGet(IndexComponentType.ROW_TO_PARTITION),
                                                    meta, true);
                startRows = new NumericValuesWriter(perSSTableComponents.addOrGet(IndexComponentType.PARTITION_TO_START_ROW),
                                                    meta, true);
                ckOffsets = new NumericValuesWriter(perSSTableComponents.addOrGet(IndexComponentType.CLUSTERING_KEY_BLOCK_OFFSETS),
                                                    meta, true);
                ckWriter = new KeyStoreWriter(perSSTableComponents.addOrGet(IndexComponentType.CLUSTERING_KEY_BLOCKS),
                                              meta,
                                              ckOffsets,
                                              CLUSTERING_BLOCK_SHIFT,
                                              true);
                ckOffsets = null;
            }
        }
        catch (Throwable t)
        {
            throw Throwables.unchecked(Throwables.close(t, tokens, startRows, rowToPart, pkOffsets, pkWriter, ckOffsets, ckWriter, meta));
        }

        this.metadataWriter = meta;
        this.tokenWriter = tokens;
        this.partitionStartRowWriter = startRows;
        this.rowToPartitionWriter = rowToPart;
        this.partitionKeysWriter = pkWriter;
        this.clusteringKeysWriter = ckWriter;
    }

    @Override
    public boolean supportsEncodedClusteringPath()
    {
        return true;
    }

    @Override
    public void startPartition(DecoratedKey partitionKey, long position) throws IOException
    {
        if (lastSeenPartitionKey != null && lastSeenPartitionKey.compareTo(partitionKey) >= 0)
            throw new IllegalArgumentException(String.format("Partition keys must be in ascending order, " +
                                                             "but %s follows %s", partitionKey, lastSeenPartitionKey));
        lastSeenPartitionKey = partitionKey;
        currentPartitionKey = partitionKey;
        currentPartitionRegistered = false;
    }

    @Override
    public void nextRow(PrimaryKey primaryKey) throws IOException
    {
        registerPartitionIfNeeded();
        if (hasClustering)
        {
            try
            {
                clusteringKeysWriter.add(perSSTableComponents.comparator().asByteComparable(primaryKey.clustering()));
            }
            catch (IllegalArgumentException e)
            {
                throw maybeEmptyClusteringFieldError(primaryKey, e);
            }
            rowToPartitionWriter.add(partitionId);
        }
        rowCount++;
        previousKey = primaryKey;
    }

    @Override
    public void nextRow(PrimaryKey primaryKey, byte[] clusteringPath, int offset, int length) throws IOException
    {
        registerPartitionIfNeeded();
        if (hasClustering)
        {
            try
            {
                clusteringKeysWriter.addRaw(clusteringPath, offset, length);
            }
            catch (IllegalArgumentException e)
            {
                throw maybeEmptyClusteringFieldError(primaryKey, e);
            }
            rowToPartitionWriter.add(partitionId);
        }
        rowCount++;
        previousKey = primaryKey;
    }

    @Override
    public void nextRow(DecoratedKey partitionKey, byte[] clusteringPath, int offset, int length) throws IOException
    {
        registerPartitionIfNeeded();
        if (hasClustering)
        {
            clusteringKeysWriter.addRaw(clusteringPath, offset, length);
            rowToPartitionWriter.add(partitionId);
        }
        rowCount++;
        previousKey = null;
    }

    private void registerPartitionIfNeeded() throws IOException
    {
        assert currentPartitionKey != null : "nextRow called before startPartition";
        if (currentPartitionRegistered)
        {
            assert hasClustering : "Skinny table cannot have more than one row per partition";
            return;
        }
        currentPartitionRegistered = true;
        partitionId++;
        tokenWriter.add(currentPartitionKey.getToken().getLongValue());
        partitionKeysWriter.addRaw(currentPartitionKey.getKey());
        if (hasClustering)
        {
            partitionStartRowWriter.add(rowCount);
            clusteringKeysWriter.startPartition();
        }
    }

    private IllegalArgumentException maybeEmptyClusteringFieldError(PrimaryKey primaryKey, IllegalArgumentException e)
    {
        ClusteringComparator comparator = perSSTableComponents.comparator();
        // The row with such a field is this one, or with a descending order the one before.
        PrimaryKey row = TypeUtil.hasEmptyFieldEncodedAsNull(comparator, primaryKey.clustering()) ? primaryKey : previousKey;
        if (row == null || !TypeUtil.hasEmptyFieldEncodedAsNull(comparator, row.clustering()))
            return e;
        String message = String.format(StorageAttachedIndex.EMPTY_CLUSTERING_FIELD_ROW_ERROR, row);
        return new IllegalArgumentException(perSSTableComponents.logMessage(message), e);
    }

    @Override
    public void recordCoveringDeletion()
    {
        hasCoveringDeletions = true;
    }

    @Override
    public void complete(Stopwatch stopwatch) throws IOException
    {
        if (!hasCoveringDeletions)
        {
            try (IndexOutput out = metadataWriter.builder(V10OnDiskFormat.NO_COVERING_DELETIONS))
            {
                out.writeByte((byte) 1);
            }
        }
        IOUtils.close(tokenWriter, partitionStartRowWriter, rowToPartitionWriter,
                      partitionKeysWriter, clusteringKeysWriter, metadataWriter);
        perSSTableComponents.markComplete();
    }

    @Override
    @SuppressWarnings("ThrowableNotThrown")
    public void abort(Throwable accumulator)
    {
        logger.debug(perSSTableComponents.logMessage("Aborting per-SSTable index component writer for {}..."), perSSTableComponents.descriptor());
        Throwables.close(accumulator, tokenWriter, partitionStartRowWriter, rowToPartitionWriter,
                         partitionKeysWriter, clusteringKeysWriter, metadataWriter);
        perSSTableComponents.forceDeleteAllComponents();
    }
}
