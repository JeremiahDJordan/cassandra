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

package org.apache.cassandra.index.sai.json;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.function.IntFunction;

import javax.annotation.Nullable;

import org.apache.cassandra.index.json.RowDocument;
import org.apache.cassandra.index.json.text.TextPaths;
import org.apache.cassandra.index.json.text.TextSource;
import org.apache.cassandra.index.sai.disk.json.KeySource;
import org.apache.cassandra.index.sai.disk.json.MemorySegment;
import org.apache.cassandra.index.sai.disk.json.PreparedDocument;
import org.apache.cassandra.index.sai.disk.json.RowNumbers;
import org.apache.cassandra.index.sai.disk.json.SegmentFiles;
import org.apache.cassandra.index.sai.disk.json.SegmentMerge;
import org.apache.cassandra.index.sai.disk.json.SegmentReader;
import org.apache.cassandra.index.sai.disk.json.SegmentTextMerge;
import org.apache.cassandra.index.sai.disk.json.SegmentWriter;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.concurrent.OpOrder;

/**
 * The documents of a new sstable that no segment has yet, such as those of a stream or of an sstable from before the index. They
 * are collected in memory, and in parts on disk when they are too many.
 */
final class ParsedDocuments implements Closeable
{
    /** So many parts are merged into one, as all that are left are open together at the end, each with 4 files and up to 1 MB of buffers. */
    static final int MERGED_PARTS = 256;

    private static final class Part
    {
        private final SegmentFiles files;
        /** The rows of the sstable, by row of the part. */
        private final RowNumbers numbers;
        private final int rows;
        /** How often its rows were merged. */
        private final int merges;

        private Part(SegmentFiles files, RowNumbers numbers, int rows, int merges)
        {
            this.files = files;
            this.numbers = numbers;
            this.rows = rows;
            this.merges = merges;
        }
    }

    private final IntFunction<SegmentFiles> partFiles;
    private final long maxBytes;
    private final Set<String> patternPaths;
    @Nullable
    private final TextPaths textPaths;
    private final Runnable onLongWord;
    private final OpOrder readOrder = new OpOrder();

    @Nullable
    private MemorySegment memory;
    private RowNumbers numbers = new RowNumbers();
    /** In the order of their rows. None was merged less often than a later one. */
    private final List<Part> parts = new ArrayList<>();
    private int partsWritten;
    private final List<SegmentReader> readers = new ArrayList<>();
    private int count;

    /**
     * @param partFiles gives the files of a part, none of which may be left at the end
     * @param maxBytes the memory to use
     * @param patternPaths those that have the keys for patterns
     * @param textPaths the analyzed paths, {@code null} if there are none
     * @param onLongWord called for each document with a word that has too many bytes for the index
     */
    ParsedDocuments(IntFunction<SegmentFiles> partFiles, long maxBytes, Set<String> patternPaths, @Nullable TextPaths textPaths, Runnable onLongWord)
    {
        this.textPaths = textPaths;
        this.onLongWord = onLongWord;
        this.partFiles = partFiles;
        this.maxBytes = maxBytes;
        this.patternPaths = patternPaths;
    }

    /**
     * @param row in the sstable, greater than the last one
     */
    void add(RowDocument document, int row) throws IOException
    {
        if (memory == null)
            memory = new MemorySegment(readOrder, BufferType.OFF_HEAP, patternPaths, textPaths);
        PreparedDocument prepared = document.prepare(patternPaths, textPaths);
        numbers.set(memory.add(prepared), row);
        if (prepared.hasLongWord())
            onLongWord.run();
        prepared.release();
        count++;
        if (memory.usedBytes() > maxBytes)
            writePart();
    }

    int count()
    {
        return count;
    }

    private void writePart() throws IOException
    {
        int rows = memory.rows();
        try (KeySource source = memory.source())
        {
            SegmentTextMerge text = new SegmentTextMerge(steps -> {});
            RowNumbers map = RowNumbers.consecutive(rows, 0);
            if (textPaths != null)
                text.add(memory.text(), map, true);
            writePart(Collections.singletonList(source), new RowNumbers[]{ map }, text, numbers, rows, 0);
        }
        numbers = new RowNumbers();
        discardMemory();
        while (parts.size() >= MERGED_PARTS && parts.get(parts.size() - MERGED_PARTS).merges == parts.get(parts.size() - 1).merges)
            mergeLastParts();
    }

    private void mergeLastParts() throws IOException
    {
        List<Part> merged = new ArrayList<>(parts.subList(parts.size() - MERGED_PARTS, parts.size()));
        List<KeySource> inputs = new ArrayList<>();
        RowNumbers[] maps = new RowNumbers[MERGED_PARTS];
        SegmentTextMerge text = new SegmentTextMerge(steps -> {});
        RowNumbers numbersOfAll = new RowNumbers();
        int rows = 0;
        try
        {
            for (Part part : merged)
            {
                SegmentReader reader = SegmentReader.openForMerge(part.files);
                readers.add(reader);
                RowNumbers map = RowNumbers.consecutive(part.rows, rows);
                maps[inputs.size()] = map;
                inputs.add(reader.source());
                if (reader.text() != null)
                    text.add(reader.text(), map, true);
                numbersOfAll.append(part.numbers, rows);
                rows += part.rows;
            }
            writePart(inputs, maps, text, numbersOfAll, rows, merged.get(0).merges + 1);
        }
        finally
        {
            FileUtils.closeQuietly(inputs);
            FileUtils.closeQuietly(readers);
            readers.clear();
        }
        parts.removeAll(merged);
        for (Part part : merged)
            part.files.delete();
    }

    private void writePart(List<KeySource> inputs, RowNumbers[] maps, SegmentTextMerge text, RowNumbers numbers, int rows, int merges) throws IOException
    {
        SegmentFiles files = partFiles.apply(partsWritten++);
        parts.add(new Part(files, numbers, rows, merges));
        if (textPaths != null)
            text.write(files, rows);
        try (SegmentWriter writer = new SegmentWriter(files, rows, OperationSegments.BLOCK_BYTES))
        {
            new SegmentMerge(inputs, maps, Collections.singletonList(writer), new int[]{ 0, rows }).write();
        }
    }

    private void discardMemory()
    {
        if (memory != null)
            memory.discard();
        memory = null;
    }

    /**
     * Adds the inputs of a merge.
     *
     * @param firstRow the row of the outputs of the merge that the first row of the sstable is
     */
    void addTo(List<KeySource> inputs, List<RowNumbers> maps, SegmentTextMerge text, int firstRow) throws IOException
    {
        for (Part part : parts)
        {
            SegmentReader reader = SegmentReader.openForMerge(part.files);
            readers.add(reader);
            add(reader.source(), reader.text(), part.numbers, inputs, maps, text, firstRow);
        }
        if (memory != null)
            add(memory.source(), memory.text(), numbers, inputs, maps, text, firstRow);
    }

    private static void add(KeySource source, @Nullable TextSource textSource, RowNumbers numbers, List<KeySource> inputs, List<RowNumbers> maps, SegmentTextMerge text, int firstRow)
    {
        RowNumbers shifted = numbers;
        if (firstRow != 0)
        {
            shifted = new RowNumbers();
            shifted.add(numbers, firstRow);
        }
        inputs.add(source);
        maps.add(shifted);
        if (textSource != null)
            text.add(textSource, shifted, true);
    }

    @Override
    public void close()
    {
        FileUtils.closeQuietly(readers);
        readers.clear();
        discardMemory();
        for (Part part : parts)
            part.files.delete();
        parts.clear();
    }
}
