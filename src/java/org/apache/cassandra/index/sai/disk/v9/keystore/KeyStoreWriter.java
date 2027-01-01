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

package org.apache.cassandra.index.sai.disk.v9.keystore;

import java.io.Closeable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;

import javax.annotation.Nonnull;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.index.sai.disk.format.IndexComponent;
import org.apache.cassandra.index.sai.disk.io.IndexOutput;
import org.apache.cassandra.index.sai.disk.v1.MetadataWriter;
import org.apache.cassandra.index.sai.disk.v1.bitpack.NumericValuesWriter;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.lucene.util.BytesRef;
import org.apache.lucene.util.BytesRefBuilder;

/**
 * Writes a sequence of partition keys or clustering keys for use with {@link KeyLookup}.
 * <p>
 * Partition keys are written unordered and clustering keys are written in ordered partitions determined by calls to
 * {@link #startPartition()}. In either case keys can be of varying lengths.
 * <p>
 * The {@link #blockShift} field is used to quickly determine the id of the current block
 * based on a point id or to check if we are exactly at the beginning of the block.
 * <p>
 * Keys are organized in blocks of (2 ^ {@link #blockShift}) keys.
 * <p>
 * The blocks should not be too small because they allow prefix compression of the keys except the first key in a block.
 * <p>
 * The blocks should not be too large because we can't just randomly jump to the key inside the block, but we have to
 * iterate through all the keys from the start of the block.
 *
 * @see KeyLookup
 */
@NotThreadSafe
public class KeyStoreWriter implements Closeable
{
    private final int blockShift;
    private final int blockMask;
    private final boolean clustering;
    private final IndexOutput keysOutput;
    private final NumericValuesWriter offsetsWriter;
    private final String componentName;
    private final MetadataWriter metadataWriter;
    private final long bytesStartFP;
    private final ByteComparable.Version byteComparableVersion;
    private BytesRefBuilder prevKey = new BytesRefBuilder();
    private BytesRefBuilder tempKey = new BytesRefBuilder();
    private boolean inPartition = false;
    private int maxKeyLength = -1;
    private long pointId = 0;

    /**
     * Creates a new writer.
     * <p>
     * It does not own the components, so you must close the components by yourself
     * after you're done with the writer.
     *
     * @param keysDataComponent component builder for the prefix-compressed keys data
     * @param metadataWriter    the {@link MetadataWriter} for storing the {@link KeyLookupMeta}
     * @param keysBlockOffsets  where to write the offsets of each block of keys
     * @param blockShift        the block shift that is used to determine the block size
     * @param clustering        determines whether the keys will be written as ordered partitions
     */
    public KeyStoreWriter(@Nonnull IndexComponent.ForWrite keysDataComponent,
                          @Nonnull MetadataWriter metadataWriter,
                          @Nonnull NumericValuesWriter keysBlockOffsets,
                          int blockShift,
                          boolean clustering) throws IOException
    {
        this(keysDataComponent, keysDataComponent.openOutput(), metadataWriter, keysBlockOffsets, blockShift, clustering);
    }

    /**
     * @param keysOutput writes the file of {@code keysDataComponent}, and is closed with this
     */
    public KeyStoreWriter(@Nonnull IndexComponent.ForWrite keysDataComponent,
                          @Nonnull IndexOutput keysOutput,
                          @Nonnull MetadataWriter metadataWriter,
                          @Nonnull NumericValuesWriter keysBlockOffsets,
                          int blockShift,
                          boolean clustering) throws IOException
    {
        this.componentName = keysDataComponent.fileNamePart();
        this.metadataWriter = metadataWriter;
        this.blockShift = blockShift;
        this.blockMask = (1 << this.blockShift) - 1;
        this.clustering = clustering;
        this.keysOutput = keysOutput;
        SAICodecUtils.writeHeader(this.keysOutput);
        this.keysOutput.writeVInt(blockShift);
        this.keysOutput.writeByte((byte) (clustering ? 1 : 0));
        this.bytesStartFP = keysOutput.getFilePointer();
        this.offsetsWriter = keysBlockOffsets;
        this.byteComparableVersion = keysDataComponent.parent().byteComparableVersionFor(keysDataComponent.componentType());
    }

    /**
     * Identifies new partition for clustering keys, so clustering keys are written 
     * in order within a partition.
     * It is not used for partition keys.
     */
    public void startPartition()
    {
        assert clustering : "Cannot start a partition on a non-clustering key store";

        inPartition = false;
    }

    /**
     * Appends a key at the end of the sequence.
     *
     * @throws IOException              if write to disk fails
     * @throws IllegalArgumentException if the key is empty or not greater than the previous added key
     */
    public void add(final @Nonnull ByteComparable key) throws IOException
    {
        tempKey.clear();
        copyBytes(key, tempKey);
        writePreparedKey(tempKey.get());
    }

    /**
     * Appends raw bytes at the end of the sequence without byte-comparable escaping.
     *
     * @throws IOException              if write to disk fails
     * @throws IllegalArgumentException if the key is empty or not greater than the previous added key
     */
    public void addRaw(final @Nonnull ByteBuffer key) throws IOException
    {
        int length = key.remaining();
        if (length == 0)
            throw new IllegalArgumentException("Keys must not be empty");
        if (key.hasArray())
        {
            tempKey.copyBytes(key.array(), key.arrayOffset() + key.position(), length);
        }
        else
        {
            tempKey.clear();
            tempKey.grow(length);
            ByteBufferUtil.copyBytes(key, key.position(), tempKey.bytes(), 0, length);
            tempKey.setLength(length);
        }
        writePreparedKey(tempKey.get());
    }

    /**
     * Appends raw bytes from a slice of an array at the end of the sequence without byte-comparable escaping.
     *
     * @throws IOException              if write to disk fails
     * @throws IllegalArgumentException if the key is empty or not greater than the previous added key
     */
    public void addRaw(final @Nonnull byte[] bytes, int offset, int length) throws IOException
    {
        if (length == 0)
            throw new IllegalArgumentException("Keys must not be empty");
        tempKey.copyBytes(bytes, offset, length);
        writePreparedKey(tempKey.get());
    }

    private void writePreparedKey(BytesRef keyRef) throws IOException
    {
        // An empty key would be written as a repeat of the previous key
        if (keyRef.length == 0)
            throw new IllegalArgumentException("Keys must not be empty");

        boolean isBlockStart = (pointId & blockMask) == 0;
        boolean needOrderCheck = clustering && inPartition;
        int mismatch = -1;

        if (needOrderCheck || !isBlockStart)
        {
            BytesRef prev = prevKey.get();
            mismatch = Arrays.mismatch(prev.bytes, prev.offset, prev.offset + prev.length,
                                       keyRef.bytes, keyRef.offset, keyRef.offset + keyRef.length);
            if (needOrderCheck)
            {
                boolean greater;
                if (mismatch < 0 || mismatch == keyRef.length)
                    greater = false;
                else if (mismatch == prev.length)
                    greater = true;
                else
                    greater = Byte.toUnsignedInt(keyRef.bytes[keyRef.offset + mismatch]) > Byte.toUnsignedInt(prev.bytes[prev.offset + mismatch]);

                if (!greater)
                    throw new IllegalArgumentException("Clustering keys must be in ascending lexicographical order");
            }
        }

        inPartition = true;

        if (isBlockStart)
        {
            offsetsWriter.add(keysOutput.getFilePointer() - bytesStartFP);

            keysOutput.writeVInt(keyRef.length);
            keysOutput.writeBytes(keyRef.bytes, keyRef.offset, keyRef.length);
        }
        else
        {
            int prefixLength;
            int suffixLength;

            // If the key is the same as the previous key, then we use prefix and suffix lengths of 0.
            // This means that we store a byte of 0 and don't write any data for the key.
            if (mismatch < 0)
            {
                prefixLength = 0;
                suffixLength = 0;
            }
            else
            {
                prefixLength = mismatch;
                suffixLength = keyRef.length - prefixLength;
            }
            // The prefix and suffix lengths are written as a byte followed by up to 2 vints. An attempt is
            // made to compress the lengths into the byte (if prefix length < 15 and/or suffix length < 15).
            // If either length exceeds the compressed byte maximum, it is written as a vint following the byte.
            keysOutput.writeByte((byte) (Math.min(prefixLength, 15) | (Math.min(15, suffixLength) << 4)));

            if (prefixLength + suffixLength > 0)
            {
                if (prefixLength >= 15)
                    keysOutput.writeVInt(prefixLength - 15);
                if (suffixLength >= 15)
                    keysOutput.writeVInt(suffixLength - 15);

                keysOutput.writeBytes(keyRef.bytes, keyRef.offset + prefixLength, suffixLength);
            }
        }

        swapTempWithPrevious();
        maxKeyLength = Math.max(maxKeyLength, keyRef.length);
        pointId++;
    }

    /**
     * Flushes any in-memory buffers to the output streams.
     * Does not close the output streams.
     * No more writes are allowed.
     */
    @Override
    public void close() throws IOException
    {
        try (IndexOutput output = metadataWriter.builder(componentName))
        {
            SAICodecUtils.writeFooter(keysOutput);
            KeyLookupMeta.write(output, pointId, maxKeyLength);
        }
        finally
        {
            FileUtils.close(offsetsWriter, keysOutput);
        }
    }

    /**
     * Copies bytes from source to dest.
     */
    private void copyBytes(ByteComparable source, BytesRefBuilder dest)
    {
        ByteSource byteSource = source.asComparableBytes(byteComparableVersion);
        int val;
        while ((val = byteSource.next()) != ByteSource.END_OF_STREAM)
            dest.append((byte) val);
    }

    /**
     * Swaps <code>this.temp</code> with <code>this.previous</code>.
     * It is faster to swap the pointers instead of copying the data.
     */
    private void swapTempWithPrevious()
    {
        BytesRefBuilder temp = this.tempKey;
        this.tempKey = this.prevKey;
        this.prevKey = temp;
    }
}
