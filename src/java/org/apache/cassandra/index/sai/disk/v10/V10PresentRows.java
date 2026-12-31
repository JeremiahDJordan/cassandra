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
import java.io.UncheckedIOException;
import java.util.BitSet;
import java.util.List;

import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentMetadata;
import org.apache.cassandra.index.sai.disk.v10.dict.V10PageCursor;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageChecksums;

/**
 * The unused root of the JA postings component holds the position of the segment's present bits.
 * A dense segment needs no payload. Older segments have root -1 and use the primary key scan.
 */
public final class V10PresentRows implements Closeable
{
    public static final long UNKNOWN = -1;
    private static final long ALL_PRESENT = -2;

    private final List<SegmentMetadata> segments;
    private final FileHandle file;
    private final V10RebuffererPageSource source;
    private final V10PageCursor cursor;
    private final boolean present;
    private final QueryContext context;
    private int segment;

    public V10PresentRows(List<SegmentMetadata> segments, FileHandle file, boolean present, QueryContext context)
    {
        this(segments, file, present, false, context);
    }

    public V10PresentRows(List<SegmentMetadata> segments, FileHandle file, boolean present, boolean forScan, QueryContext context)
    {
        this.segments = segments;
        this.file = file;
        try
        {
            this.source = forScan ? V10RebuffererPageSource.forScan(file, V10RebuffererPageSource.SMALL_SCAN_BUFFER_BYTES)
                                  : new V10RebuffererPageSource(file);
            this.cursor = new V10PageCursor(source);
        }
        catch (Throwable t)
        {
            file.close();
            throw t;
        }
        this.present = present;
        this.context = context;
    }

    public static BitSet builder(IndexComponents.ForWrite components)
    {
        return supports(components) ? new BitSet() : null;
    }

    public static boolean supports(IndexComponents.ForWrite components)
    {
        return components.version() == Version.JA && components.context().getDefinition().isRegular()
               && !components.context().isVector() && !components.context().isNonFrozenCollection()
               && !TypeUtil.isGeo(components.context().getValidator());
    }

    public static void discard(SegmentMetadata.ComponentMetadataMap components)
    {
        SegmentMetadata.ComponentMetadata postings = components.get(IndexComponentType.POSTING_LISTS);
        components.put(IndexComponentType.POSTING_LISTS, UNKNOWN, postings.offset, postings.length, postings.attributes);
    }

    public static long write(PageChecksums.Output out, BitSet rows) throws IOException
    {
        if (rows == null || rows.isEmpty())
            return UNKNOWN;
        if (rows.nextClearBit(0) == rows.length())
            return ALL_PRESENT;
        long offset = out.position();
        out.write(rows.toByteArray());
        return offset;
    }

    /**
     * Returns the first row id at or after the given id whose presence is the one this looks for, or whose presence isn't
     * known. After the last segment, there are no more present rows and this returns -1, while every row is absent and
     * this returns the given id, so the caller has to stop at the number of rows of the sstable.
     */
    public long next(long rowId)
    {
        try
        {
            while (segment < segments.size())
            {
                SegmentMetadata metadata = segments.get(segment);
                if (rowId < metadata.segmentRowIdOffset)
                {
                    if (!present)
                        return rowId;
                    rowId = metadata.segmentRowIdOffset;
                }
                if (rowId <= metadata.maxSSTableRowId)
                {
                    long root = metadata.componentMetadatas.get(IndexComponentType.POSTING_LISTS).root;
                    if (root == UNKNOWN || (root == ALL_PRESENT && present))
                        return rowId;
                    if (root != ALL_PRESENT)
                    {
                        long match = nextBit(root, metadata, rowId);
                        if (match <= metadata.maxSSTableRowId)
                            return match;
                    }
                    rowId = metadata.maxSSTableRowId + 1;
                }
                segment++;
            }
            return present ? -1 : rowId;
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    private long nextBit(long root, SegmentMetadata metadata, long rowId) throws IOException
    {
        long base = metadata.segmentRowIdOffset;
        long index = (rowId - base) >>> 3;
        cursor.seek(root + index);
        long first = base + (index << 3);
        int mask = 0xff << (int) (rowId - first);
        while (first <= metadata.maxSSTableRowId)
        {
            if ((cursor.position() & PageChecksums.PAGE_MASK) == 0L)
                context.checkpoint();
            int bits = cursor.readUnsignedByte() ^ (present ? 0 : 0xff);
            if ((bits & mask) != 0)
                return first + Integer.numberOfTrailingZeros(bits & mask);
            first += 8;
            mask = 0xff;
        }
        return first;
    }

    @Override
    public void close()
    {
        try
        {
            source.close();
        }
        finally
        {
            file.close();
        }
    }
}
