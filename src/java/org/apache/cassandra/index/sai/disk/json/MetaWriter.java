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
package org.apache.cassandra.index.sai.disk.json;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.EnumMap;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.Iterables;

import org.apache.cassandra.index.json.text.TextFiles;
import org.apache.cassandra.index.sai.disk.io.IndexOutputWriter;
import org.apache.cassandra.index.sai.disk.io.PageChecksumsOutput;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.PageChecksums;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.lucene.codecs.CodecUtil;

/**
 * Packs the parts of a segment that have no file of their own into its last file, behind the {@link SegmentHead head}. They are written to files on the local disk first, as they end at different times.
 */
final class MetaWriter
{
    /** The {@link PageChecksums} of all files. */
    static final String CHECKSUMS = "Checksums";
    /** A trie from the first key of each block to its place. */
    static final String BLOCKS = "Blocks";
    /** For each page of the keys of the rows its first row, its place and its first token. */
    static final String PAGES_OF_ROW_KEYS = "PagesOfRowKeys";
    /** A trie from the start of the first key of each page of the keys of the rows to its place, in a table with clustering columns. */
    static final String WHOLE_KEYS = "WholeKeys";
    /** The bounds of the deletions of ranges, in pages like those of the keys of the rows. Only if there are some, as the next two. */
    static final String DELETIONS = "Deletions";
    static final String PAGES_OF_DELETIONS = "PagesOfDeletions";
    static final String KEYS_OF_DELETIONS = "KeysOfDeletions";
    /** In their order. */
    private static final List<String> PARTS = List.of(TextFiles.META, PAGES_OF_ROW_KEYS, WHOLE_KEYS, PAGES_OF_DELETIONS, KEYS_OF_DELETIONS, DELETIONS, TextFiles.TREE, BLOCKS);

    private static final byte[] ZEROS = new byte[PageAware.PAGE_SIZE];

    /** How many checksums of each file are kept in memory. */
    @VisibleForTesting
    static volatile int maxChecksumsInMemory = PageChecksums.DEFAULT_MAX_IN_MEMORY_CHECKSUMS;

    private final SegmentFiles files;
    private final Map<String, File> parts = new HashMap<>();
    /** Those of the other files, which have the checksums of their pages. */
    private final Map<SegmentFiles.Component, PageChecksumsOutput> outputs = new EnumMap<>(SegmentFiles.Component.class);
    @Nullable
    private SegmentHead.RowKeys rowKeys;
    private SegmentHead.Deletions deletions = SegmentHead.Deletions.NONE;

    MetaWriter(SegmentFiles files)
    {
        this.files = files;
    }

    /**
     * @return the file to write the part to
     */
    File create(String part)
    {
        assert PARTS.contains(part) : part;
        File file = files.temporary(part);
        parts.put(part, file);
        return file;
    }

    /**
     * @return for writing one of the other files
     */
    PageChecksumsOutput create(SegmentFiles.Component component) throws IOException
    {
        PageChecksumsOutput output = new PageChecksumsOutput(SegmentFiles.create(files.file(component)), () -> files.temporary(CHECKSUMS + '_' + component.name),
                                                             maxChecksumsInMemory);
        outputs.put(component, output);
        return output;
    }

    /**
     * @return the file that the part was written to
     */
    File file(String part)
    {
        return parts.get(part);
    }

    void setRowKeys(SegmentHead.RowKeys rowKeys)
    {
        this.rowKeys = rowKeys;
    }

    void setDeletions(SegmentHead.Deletions deletions)
    {
        this.deletions = deletions;
    }

    /**
     * Makes the segment complete, when all of its other files are on the disk.
     */
    void finish(SegmentHead head) throws IOException
    {
        try
        {
            write(head);
        }
        finally
        {
            for (PageChecksumsOutput output : outputs.values())
                output.discardChecksums();
            outputs.clear();
        }
        files.finish();
        for (File file : parts.values())
            file.deleteIfExists();
        parts.clear();
    }

    private void write(SegmentHead head) throws IOException
    {
        head.rowKeys = rowKeys == null ? null : rowKeys.with(deletions);
        head.deletions = deletions;
        if (files.textPaths != null)
            head.textPaths = files.textPaths.hash();
        for (SegmentFiles.Component component : files.components())
        {
            if (component == SegmentFiles.Component.META || (component == SegmentFiles.Component.ROW_KEYS && rowKeys == null))
                continue;
            long length = files.file(component).length();
            // the places of the checksums come from the lengths
            files.compareLength(component, outputs.get(component).getFilePointer(), length);
            head.entries.put(component.name, new SegmentHead.Entry(-1, length));
        }
        head.entries.put(CHECKSUMS, new SegmentHead.Entry(0, 0));
        long count = PageChecksums.pageCount(place(head, 0));
        for (Map.Entry<String, SegmentHead.Entry> file : head.entries.entrySet())
        {
            if (SegmentChecksums.hasChecksums(file.getKey(), file.getValue()))
                count += PageChecksums.pageCount(file.getValue().length);
        }
        // the places don't change the size of the head
        long start = SegmentWriter.roundUp(head.write(0).remaining(), PageAware.PAGE_SIZE);
        long bytesOfChecksums = PageChecksums.Writer.bytes(count);
        head.entries.put(CHECKSUMS, new SegmentHead.Entry(start, bytesOfChecksums));
        long end = place(head, start + bytesOfChecksums);
        ByteBuffer bytes = head.write(end + CodecUtil.footerLength());
        try (IndexOutputWriter output = SegmentFiles.create(files.file(SegmentFiles.Component.META)))
        {
            output.writeBytes(bytes.array(), 0, bytes.remaining());
            pad(output, start);
            writeChecksums(head, output);
            for (String part : head.parts())
            {
                if (part.equals(CHECKSUMS))
                    continue;
                pad(output, head.entry(part).place);
                read(parts.get(part), output::writeBytes);
            }
            SAICodecUtils.writeFooter(output);
        }
    }

    /**
     * @return the end of the last part
     */
    private long place(SegmentHead head, long start)
    {
        long end = start;
        for (String part : PARTS)
        {
            File file = parts.get(part);
            if (file == null)
                continue;
            long place = SegmentWriter.roundUp(end, PageAware.PAGE_SIZE);
            head.entries.put(part, new SegmentHead.Entry(place, file.length()));
            end = place + file.length();
        }
        return end;
    }

    private static void pad(IndexOutputWriter output, long end) throws IOException
    {
        output.writeBytes(ZEROS, 0, (int) (end - output.getFilePointer()));
    }

    private void writeChecksums(SegmentHead head, IndexOutputWriter output) throws IOException
    {
        PageChecksums.Writer writer = new PageChecksums.Writer(output.asSequentialWriter());
        String last = Iterables.getLast(head.parts());
        for (String part : head.parts())
        {
            if (part.equals(CHECKSUMS))
                continue;
            long[] page = { head.entry(part).place / PageChecksums.PAGE_BYTES };
            read(parts.get(part), (bytes, offset, length) -> {
                for (int from = 0; from < length; from += PageChecksums.PAGE_BYTES)
                {
                    int size = Math.min(PageChecksums.PAGE_BYTES, length - from);
                    // as in the file, up to the next part
                    if (!part.equals(last) && size < PageChecksums.PAGE_BYTES)
                    {
                        Arrays.fill(bytes, from + size, from + PageChecksums.PAGE_BYTES, (byte) 0);
                        size = PageChecksums.PAGE_BYTES;
                    }
                    writer.add(PageChecksums.pageChecksum(bytes, from, size, page[0]++));
                }
            });
        }
        for (Map.Entry<String, SegmentHead.Entry> file : head.entries.entrySet())
        {
            if (SegmentChecksums.hasChecksums(file.getKey(), file.getValue()))
                outputs.get(SegmentFiles.Component.of(file.getKey())).copyChecksumsTo(writer);
        }
        writer.finish();
    }

    private interface Target
    {
        void write(byte[] bytes, int offset, int length) throws IOException;
    }

    /**
     * @param target gets whole pages, but for the last one
     */
    private static void read(File part, Target target) throws IOException
    {
        byte[] buffer = new byte[1 << 16];
        try (FileHandle file = new FileHandle.Builder(part).bufferSize(buffer.length).complete(); RandomAccessReader reader = file.createReader())
        {
            for (long left = file.dataLength(); left > 0; )
            {
                int bytes = (int) Math.min(buffer.length, left);
                reader.readFully(buffer, 0, bytes);
                target.write(buffer, 0, bytes);
                left -= bytes;
            }
        }
    }
}
