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
package org.apache.cassandra.index.sai.disk.v1;

import java.io.Closeable;
import java.io.IOException;

import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.io.IndexFileUtils;
import org.apache.cassandra.index.sai.disk.io.IndexInputReader;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;

/**
 * Reads the component written by {@link org.apache.cassandra.index.sai.disk.v1.trie.DocLengthsWriter}.
 */
@NotThreadSafe
public class DocLengthsReader implements Closeable
{
    /** How many document lengths {@link #sum} reads at a time. It checks the query timeout once per block. */
    private static final int ROWS_PER_BLOCK = 1024;

    private final IndexInputReader input;
    private final long offset;
    private final long upperBound;

    public DocLengthsReader(FileHandle fileHandle, SegmentMetadata.ComponentMetadata componentMetadata, Version version)
    {
        this.input = IndexFileUtils.instance().openInput(fileHandle);
        // Version EC skipped the header in the doc lengths component metadata.
        int headerAdjustment = Version.EC.equals(version) ? 0 : SAICodecUtils.headerSize();
        this.offset = componentMetadata.offset + headerAdjustment;
        // The offset + length get you the end of the file for all relevant versions.
        this.upperBound = componentMetadata.offset + componentMetadata.length;
    }

    public int get(int rowID) throws IOException
    {
        // Account for header size in offset calculation
        long position = offset + (long) rowID * Integer.BYTES;
        if (position >= upperBound)
            return 0;
        input.seek(position);
        return input.readInt();
    }

    /**
     * @return the sum of the lengths of the documents from row 0 to the given row, inclusive
     */
    public long sum(int maxRowID, QueryContext context) throws IOException
    {
        long rows = Math.min(maxRowID + 1L, (upperBound - offset + Integer.BYTES - 1) / Integer.BYTES);
        int[] block = new int[(int) Math.max(0, Math.min(ROWS_PER_BLOCK, rows))];
        long sum = 0;
        input.seek(offset);
        for (long read = 0; read < rows; read += block.length)
        {
            context.checkpoint();
            int count = (int) Math.min(block.length, rows - read);
            input.readInts(block, 0, count);
            for (int i = 0; i < count; i++)
                sum += block[i];
        }
        return sum;
    }

    @Override
    public void close() throws IOException
    {
        FileUtils.close(input);
    }
}

