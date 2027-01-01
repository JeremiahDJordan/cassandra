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
package org.apache.cassandra.index.sai.disk.v1.trie;

import java.io.Closeable;
import java.io.IOException;

import org.agrona.collections.Int2IntHashMap;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.io.IndexOutputWriter;
import org.apache.cassandra.index.sai.disk.v10.postings.V10Bm25Impacts;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;

/**
 * Writes document length information to disk for use in text scoring
 */
public class DocLengthsWriter implements Closeable
{
    private final IndexOutputWriter output;
    private final boolean smallFloatLengths;

    private final long startOffset;

    public DocLengthsWriter(IndexComponents.ForWrite components) throws IOException
    {
        this(components.addOrGet(IndexComponentType.DOC_LENGTHS).openOutput(true), components.version());
    }

    /**
     * @param output at the end of the segments that it has written before
     */
    public DocLengthsWriter(IndexOutputWriter output, Version version) throws IOException
    {
        this.output = output;
        this.smallFloatLengths = version.onOrAfter(Version.JA);

        // Version EC skipped the header in the doc lengths component metadata.
        if (Version.EC.equals(version))
        {
            SAICodecUtils.writeHeader(output);
            startOffset = output.getFilePointer();
        }
        else
        {
            startOffset = output.getFilePointer();
            SAICodecUtils.writeHeader(output);
        }
    }

    public void writeDocLengths(Int2IntHashMap lengths) throws IOException
    {
        // Calculate max row ID from doc lengths map
        int maxRowId = -1;
        for (Int2IntHashMap.KeyIterator keyIterator = lengths.keySet().iterator(); keyIterator.hasNext(); )
        {
            int key = keyIterator.nextValue();
            if (key > maxRowId)
                maxRowId = key;
        }

        // write out the doc lengths in row order
        if (smallFloatLengths)
        {
            for (int rowId = 0; rowId <= maxRowId; rowId++)
            {
                final int length = lengths.get(rowId);
                output.writeByte(length == lengths.missingValue() ? 0 : V10Bm25Impacts.encodeNorm(length));
            }
        }
        else
        {
            for (int rowId = 0; rowId <= maxRowId; rowId++)
            {
                final int length = lengths.get(rowId);
                output.writeInt(length == lengths.missingValue() ? 0 : length);
            }
        }

        SAICodecUtils.writeFooter(output);
    }

    /**
     * Writes pre-encoded 1-byte {@link org.apache.lucene.util.SmallFloat} document lengths directly
     * for format JA and later segments.
     */
    public void writeEncodedDocLengths(byte[] encodedNorms, int count) throws IOException
    {
        if (!smallFloatLengths)
            throw new IllegalStateException("Encoded 1-byte document lengths require format JA or later");
        if (count < 0 || count > encodedNorms.length)
            throw new IllegalArgumentException("Invalid encoded document length count " + count + " for array length " + encodedNorms.length);
        if (count > 0)
            output.writeBytes(encodedNorms, 0, count);
        SAICodecUtils.writeFooter(output);
    }

    public long getFilePointer()
    {
        return output.getFilePointer();
    }

    /**
     * @return file pointer where index structure begins (before header)
     */
    public long getStartOffset()
    {
        return startOffset;
    }

    @Override
    public void close() throws IOException
    {
        output.close();
    }
}
