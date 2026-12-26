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

import org.agrona.collections.Int2IntHashMap;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.TermsIterator;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v1.trie.DocLengthsWriter;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryWriter;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.Throwables;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;

/**
 * Writes a SAI format JA literal (string, bytes, composite, frozen) index segment using
 * {@link V10DictionaryWriter} and {@link DocLengthsWriter}.
 */
@NotThreadSafe
public final class V10LiteralIndexWriter implements Closeable
{
    private final V10DictionaryWriter dictionaryWriter;
    private final DocLengthsWriter docLengthsWriter;
    private final ByteComparable.Version encodingVersion;
    private long postingsAdded;

    public V10LiteralIndexWriter(IndexComponents.ForWrite components,
                                 boolean writeFrequencies,
                                 @Nullable CompressionParams compression) throws IOException
    {
        this.encodingVersion = components.byteComparableVersionFor(IndexComponentType.TERMS_DATA);
        this.dictionaryWriter = new V10DictionaryWriter(components, false, writeFrequencies, 0, compression, 0);
        DocLengthsWriter dlWriter = null;
        try
        {
            dlWriter = new DocLengthsWriter(components);
        }
        catch (Throwable t)
        {
            Throwables.closeNonNullAndAddSuppressed(t, dlWriter, dictionaryWriter);
            throw t;
        }
        this.docLengthsWriter = dlWriter;
    }

    public SegmentMetadata.ComponentMetadataMap writeAll(TermsIterator terms, Int2IntHashMap docLengths) throws IOException
    {
        while (terms.hasNext())
        {
            ByteComparable term = terms.next();
            byte[] termBytes = ByteSourceInverse.readBytes(term.asComparableBytes(encodingVersion));
            try (PostingList postings = terms.postings())
            {
                dictionaryWriter.add(termBytes, termBytes.length, postings);
            }
        }

        postingsAdded = dictionaryWriter.getPostingCount();
        SegmentMetadata.ComponentMetadataMap metadataMap = dictionaryWriter.complete();

        long docLengthsOffset = docLengthsWriter.getStartOffset();
        docLengthsWriter.writeDocLengths(docLengths);
        long docLengthsLength = docLengthsWriter.getFilePointer() - docLengthsOffset;
        metadataMap.put(IndexComponentType.DOC_LENGTHS, -1L, docLengthsOffset, docLengthsLength);
        return metadataMap;
    }

    public long getPostingsCount()
    {
        return postingsAdded;
    }

    @Override
    public void close() throws IOException
    {
        Throwables.maybeFail(Throwables.close(null, dictionaryWriter, docLengthsWriter), IOException.class);
    }
}
