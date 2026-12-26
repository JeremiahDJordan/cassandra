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
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.v1.IndexWriterConfig;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryWriter;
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

    public V10NumericIndexWriter(IndexComponents.ForWrite components,
                                 int fixedValueLength,
                                 IndexWriterConfig writerConfig,
                                 @Nullable CompressionParams compression) throws IOException
    {
        this(components, fixedValueLength, writerConfig, compression, -1L);
    }

    public V10NumericIndexWriter(IndexComponents.ForWrite components,
                                 int fixedValueLength,
                                 IndexWriterConfig writerConfig,
                                 @Nullable CompressionParams compression,
                                 long expectedPointCount) throws IOException
    {
        this.fixedValueLength = fixedValueLength;
        this.encodingVersion = components.byteComparableVersionFor(IndexComponentType.TERMS_DATA);
        int minLeaves = writerConfig.getBkdPostingsMinLeaves();
        int auxMinBlocks = (expectedPointCount >= 0L && (expectedPointCount + 127L) / 128L < minLeaves)
                           ? Integer.MAX_VALUE
                           : minLeaves;
        this.dictionaryWriter = new V10DictionaryWriter(components,
                                                        true,
                                                        false,
                                                        fixedValueLength,
                                                        compression,
                                                        auxMinBlocks);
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
                dictionaryWriter.add(scratch, fixedValueLength, postings);
            }
        }
        pointCount = dictionaryWriter.getPostingCount();
        return dictionaryWriter.complete();
    }

    public void addSortedValue(byte[] comparableBytes, int[] rowIds, int count) throws IOException
    {
        dictionaryWriter.addRaw(comparableBytes, fixedValueLength, rowIds, null, count);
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
