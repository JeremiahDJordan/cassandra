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

import java.io.Closeable;
import java.io.IOException;
import java.util.BitSet;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.v1.IndexWriterConfig;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryWriter;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

/**
 * Writes a SAI format JA 1D numeric index segment directly from sorted terms (memtable flush)
 * or sorted numeric arrays (compaction build) via {@link V10DictionaryWriter}.
 */
@NotThreadSafe
public final class V10NumericIndexWriter implements Closeable
{
    private final V10DictionaryWriter dictionaryWriter;
    private final int fixedValueLength;
    private final ByteComparable.Version encodingVersion;
    private long pointCount;

    public V10NumericIndexWriter(V10IndexOutputs outputs,
                                 int fixedValueLength,
                                 IndexWriterConfig writerConfig,
                                 @Nullable CompressionParams compression,
                                 long expectedDistinctCount) throws IOException
    {
        this(outputs, fixedValueLength, writerConfig, compression, expectedDistinctCount, V10DictionaryWriter.DEFAULT_MAX_AUX_MEMORY_BYTES);
    }

    public V10NumericIndexWriter(V10IndexOutputs outputs,
                                 int fixedValueLength,
                                 IndexWriterConfig writerConfig,
                                 @Nullable CompressionParams compression,
                                 long expectedDistinctCount,
                                 long maxAuxMemoryBytes) throws IOException
    {
        IndexComponents.ForWrite components = outputs.components();
        this.fixedValueLength = fixedValueLength;
        this.encodingVersion = components.byteComparableVersionFor(IndexComponentType.TERMS_DATA);
        int minLeaves = writerConfig.getBkdPostingsMinLeaves();
        // The posting lists of groups of blocks make a search of a wide area no faster
        int auxMinBlocks = (expectedDistinctCount >= 0L && expectedDistinctCount < minLeaves) || TypeUtil.isPoint(components.context().getValidator())
                           ? Integer.MAX_VALUE
                           : minLeaves;
        this.dictionaryWriter = new V10DictionaryWriter(outputs,
                                                        true,
                                                        false,
                                                        fixedValueLength,
                                                        compression,
                                                        auxMinBlocks,
                                                        0L,
                                                        maxAuxMemoryBytes);
    }

    public void setPresentRows(BitSet rows)
    {
        dictionaryWriter.setPresentRows(rows);
    }

    /**
     * Streams a pre-sorted {@link TermsIterator} (e.g., from memtable flush) into {@link V10DictionaryWriter}.
     */
    public SegmentMetadata.ComponentMetadataMap writeAll(TermsIterator terms) throws IOException
    {
        byte[] scratch = new byte[fixedValueLength];
        while (terms.hasNext())
        {
            ByteComparable term = terms.next();
            if (term instanceof ByteComparable.Preencoded)
                ByteSourceInverse.readBytesMustFit(((ByteComparable.Preencoded) term).getPreencodedBytes(), scratch);
            else
                ByteSourceInverse.readBytesMustFit(term.asComparableBytes(encodingVersion), scratch);

            try (PostingList postings = terms.postings())
            {
                dictionaryWriter.add(scratch, 0, fixedValueLength, postings);
            }
        }
        pointCount = dictionaryWriter.getPostingCount();
        return dictionaryWriter.complete();
    }

    public void addSortedInt4(int unsignedKey, int[] rowIds, int count) throws IOException
    {
        dictionaryWriter.addRawInt4(unsignedKey, rowIds, count);
    }

    public void addSortedInt8(long unsignedKey, int[] rowIds, int count) throws IOException
    {
        dictionaryWriter.addRawInt8(unsignedKey, rowIds, count);
    }

    public void addSortedValue(byte[] comparableBytes, int[] rowIds, int count) throws IOException
    {
        dictionaryWriter.addRaw(comparableBytes, 0, fixedValueLength, rowIds, null, count);
    }

    public SegmentMetadata.ComponentMetadataMap complete() throws IOException
    {
        pointCount = dictionaryWriter.getPostingCount();
        return dictionaryWriter.complete();
    }

    public long getPointCount()
    {
        return pointCount;
    }

    @Override
    public void close() throws IOException
    {
        dictionaryWriter.close();
    }
}
