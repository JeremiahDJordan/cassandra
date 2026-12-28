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
package org.apache.cassandra.index.json.text;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import javax.annotation.Nullable;

import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.BytesRef;

/**
 * Writes a segment of texts from others, on disk or in memory. No text is analyzed again.
 */
public final class TextSegmentWriter
{
    static final int META_MAGIC = 0x54584A41;
    static final int META_VERSION = 1;

    private static final int STEPS_BETWEEN_CHECKS = 1 << 16;

    private final TextFiles files;
    private final TextPaths paths;
    private final int rows;
    private final List<TextSource> sources;
    private final List<RowMap> maps;
    private final SearchLimit stop;
    /** By source, the first and the last row that the output has. */
    private final int[] firsts;
    private final int[] lasts;
    private int steps;

    private TextSegmentWriter(TextFiles files, TextPaths paths, int rows, List<TextSource> sources, List<RowMap> maps, SearchLimit stop)
    {
        this.files = files;
        this.paths = paths;
        this.rows = rows;
        this.sources = sources;
        this.maps = maps;
        this.stop = stop;
        this.firsts = new int[sources.size()];
        this.lasts = new int[sources.size()];
        for (int i = 0; i < firsts.length; i++)
        {
            lasts[i] = sources.get(i).rows() - 1;
            while (firsts[i] <= lasts[i] && maps.get(i).outputRow(firsts[i]) == RowMap.DROPPED)
                firsts[i]++;
            while (lasts[i] > firsts[i] && maps.get(i).outputRow(lasts[i]) == RowMap.DROPPED)
                lasts[i]--;
        }
    }

    /**
     * After a failure it can be called again with new files.
     *
     * @param files of the segment, none of which is there
     * @param rows of the output. A row that no source has is one without a text
     * @param maps by source
     * @param stop called with the words and rows that were read
     */
    public static void write(TextFiles files, TextPaths paths, int rows, CheckedSources sources, List<RowMap> maps, SearchLimit stop)
    throws IOException
    {
        new TextSegmentWriter(files, paths, rows, sources.sources, maps, stop).write();
    }

    private void write() throws IOException
    {
        int pathCount = paths.size();
        long[] documents = new long[pathCount];
        long[] sums = new long[pathCount];
        TextLengths.PathMeta[] lengthMetas = new TextLengths.PathMeta[pathCount];
        byte[] encodedLengths = new byte[rows];

        long rowsLen;
        long rowsCrc;
        long wordsLen;
        long wordsCrc;
        long treeLen;
        long treeCrc;
        long lengthsLen;
        long lengthsCrc;
        long blocksEnd;
        long treeRoot;
        int numBlocks;

        try (TextWordsWriter wordsWriter = new TextWordsWriter(files.create(TextFiles.WORDS), files.create(TextFiles.ROWS));
             IndexOutput lengthsOut = files.create(TextFiles.LENGTHS))
        {
            TextWordsWriter.writeDataHeader(lengthsOut);
            for (int path = 0; path < pathCount; path++)
            {
                Arrays.fill(encodedLengths, (byte) 0);
                int count = 0;
                long sum = 0;
                for (int i = 0; i < sources.size(); i++)
                {
                    if (firsts[i] > lasts[i])
                        continue;
                    RowMap map = maps.get(i);
                    TextSource.Lengths values = sources.get(i).lengths(path);
                    for (int row = values.advance(firsts[i]); row <= lasts[i]; row = values.next())
                    {
                        step();
                        int outputRow = map.outputRow(row);
                        if (outputRow == RowMap.DROPPED)
                            continue;
                        byte len = values.length();
                        encodedLengths[outputRow] = len;
                        count++;
                        sum += TextDocument.decodedLength(len);
                    }
                }
                documents[path] = count;
                sums[path] = sum;
                lengthMetas[path] = TextLengths.writePath(lengthsOut, encodedLengths, rows, count);

                wordsWriter.setEncodedLengths(encodedLengths);
                mergeWordsOfPath(path, wordsWriter);
            }

            try (IndexOutput treeOut = files.create(TextFiles.TREE))
            {
                wordsWriter.finish(treeOut);
                treeLen = treeOut.getFilePointer();
                treeCrc = treeOut.getChecksum();
            }
            TextWordsWriter.writeDataFooter(lengthsOut);

            rowsLen = wordsWriter.rowsLength();
            rowsCrc = wordsWriter.rowsChecksum();
            wordsLen = wordsWriter.wordsLength();
            wordsCrc = wordsWriter.wordsChecksum();
            lengthsLen = lengthsOut.getFilePointer();
            lengthsCrc = lengthsOut.getChecksum();
            blocksEnd = wordsWriter.blocksEnd();
            treeRoot = wordsWriter.treeRoot();
            numBlocks = wordsWriter.numBlocks();
        }

        // Sync in TextFiles.names() order before META
        files.sync(TextFiles.ROWS);
        files.sync(TextFiles.WORDS);
        files.sync(TextFiles.TREE);
        files.sync(TextFiles.LENGTHS);

        long[] fileLengths = { rowsLen, wordsLen, treeLen, lengthsLen };
        long[] fileChecksums = { rowsCrc, wordsCrc, treeCrc, lengthsCrc };
        writeMeta(documents, sums, lengthMetas, blocksEnd, treeRoot, numBlocks, fileLengths, fileChecksums);
    }

    private void mergeWordsOfPath(int path, TextWordsWriter wordsWriter) throws IOException
    {
        List<Input> inputs = new ArrayList<>(sources.size());
        for (int i = 0; i < sources.size(); i++)
        {
            if (firsts[i] > lasts[i])
                continue;
            TextSource.SourceWords words = sources.get(i).words(path);
            inputs.add(maps.get(i).isAscending() ? new Input(words, maps.get(i), firsts[i], lasts[i])
                                                 : new UnorderedInput(words, maps.get(i), firsts[i], lasts[i]));
        }
        if (inputs.isEmpty())
            return;

        MergedWords merged = new MergedWords(inputs);
        BytesRef word;
        while ((word = merged.next()) != null)
            wordsWriter.add(path, word.bytes, word.offset, word.length, merged.rows());
    }

    private void writeMeta(long[] documents,
                           long[] sums,
                           TextLengths.PathMeta[] lengthMetas,
                           long blocksEnd,
                           long treeRoot,
                           int numBlocks,
                           long[] fileLengths,
                           long[] fileChecksums) throws IOException
    {
        try (IndexOutput out = files.create(TextFiles.META))
        {
            out.writeInt(META_MAGIC);
            out.writeInt(META_VERSION);
            byte[] hash = paths.hash();
            out.writeBytes(hash, hash.length);
            out.writeVInt(rows);
            for (int path = 0; path < documents.length; path++)
            {
                out.writeVLong(documents[path]);
                out.writeVLong(sums[path]);
                TextLengths.PathMeta lm = lengthMetas[path];
                out.writeByte((byte) lm.kind);
                out.writeByte(lm.constant);
                out.writeVLong(lm.start);
                out.writeVLong(lm.length);
                out.writeVInt(lm.count);
                out.writeByte((byte) lm.rowWidth);
            }
            out.writeVLong(blocksEnd);
            out.writeZLong(treeRoot);
            out.writeVInt(numBlocks);
            for (int i = 0; i < fileLengths.length; i++)
            {
                out.writeVLong(fileLengths[i]);
                out.writeLong(fileChecksums[i]);
            }
            out.writeLong(out.getChecksum());
        }
        files.sync(TextFiles.META);
    }

    private void step()
    {
        if (++steps == STEPS_BETWEEN_CHECKS)
        {
            stop.spend(steps);
            steps = 0;
        }
    }

    /**
     * The words of a source, and the rows of the current one that are kept.
     */
    private class Input
    {
        final TextSource.SourceWords words;
        final RowMap map;
        final int first;
        final int last;
        @Nullable
        BytesRef word;
        TextSource.WordRows source;
        /** Of the output. */
        int row;

        private Input(TextSource.SourceWords words, RowMap map, int first, int last)
        {
            this.words = words;
            this.map = map;
            this.first = first;
            this.last = last;
        }

        boolean start() throws IOException
        {
            source = words.rows();
            return find(first == 0 ? source.next() : source.advance(first));
        }

        boolean next() throws IOException
        {
            return find(source.next());
        }

        private boolean find(int sourceRow) throws IOException
        {
            while (sourceRow <= last)
            {
                step();
                row = map.outputRow(sourceRow);
                if (row != RowMap.DROPPED)
                    return true;
                sourceRow = source.next();
            }
            return false;
        }

        int frequency() throws IOException
        {
            return source.frequency();
        }
    }

    /**
     * Its rows are in another order in the output, so those of a word are sorted.
     */
    private final class UnorderedInput extends Input
    {
        private long[] sorted = new long[64];
        private int size;
        private int current;

        private UnorderedInput(TextSource.SourceWords words, RowMap map, int first, int last)
        {
            super(words, map, first, last);
        }

        @Override
        boolean start() throws IOException
        {
            size = 0;
            source = words.rows();
            for (int sourceRow = source.advance(first); sourceRow <= last; sourceRow = source.next())
            {
                step();
                int outputRow = map.outputRow(sourceRow);
                if (outputRow == RowMap.DROPPED)
                    continue;
                if (size == sorted.length)
                    sorted = Arrays.copyOf(sorted, 2 * size);
                sorted[size++] = (long) outputRow << Integer.SIZE | source.frequency();
            }
            Arrays.sort(sorted, 0, size);
            current = -1;
            return next();
        }

        @Override
        boolean next()
        {
            current++;
            if (current == size)
                return false;
            row = (int) (sorted[current] >>> Integer.SIZE);
            return true;
        }

        @Override
        int frequency()
        {
            return (int) sorted[current];
        }
    }

    /**
     * The words of all sources in ascending order.
     */
    private final class MergedWords
    {
        private final Input[] sorted;
        private final MergedRows mergedRows;
        private int size;
        private int matches;

        private MergedWords(List<Input> inputs) throws IOException
        {
            sorted = new Input[inputs.size()];
            mergedRows = new MergedRows(sorted.length);
            for (Input input : inputs)
                insert(input, 0);
        }

        private void insert(Input input, int low) throws IOException
        {
            step();
            input.word = input.words.next();
            if (input.word == null)
                return;
            int high = size;
            while (low < high)
            {
                int middle = (low + high) >>> 1;
                if (input.word.compareTo(sorted[middle].word) <= 0)
                    high = middle;
                else
                    low = middle + 1;
            }
            System.arraycopy(sorted, low, sorted, low + 1, size - low);
            sorted[low] = input;
            size++;
        }

        @Nullable
        BytesRef next() throws IOException
        {
            for (int i = matches - 1; i >= 0; i--)
            {
                Input input = sorted[i];
                size--;
                System.arraycopy(sorted, i + 1, sorted, i, size - i);
                insert(input, i);
            }
            matches = 0;
            if (size == 0)
                return null;
            matches = 1;
            while (matches < size && sorted[matches].word.bytesEquals(sorted[0].word))
                matches++;
            return sorted[0].word;
        }

        TextSource.WordRows rows() throws IOException
        {
            return mergedRows.reset(sorted, matches);
        }
    }

    /**
     * Tournament tree merging ascending row lists across sources for one word.
     */
    private static final class MergedRows implements TextSource.WordRows
    {
        private final long[] tree;
        private Input[] inputs;
        private int count;
        private int row;

        private MergedRows(int inputs)
        {
            tree = new long[2 * inputs];
        }

        private TextSource.WordRows reset(Input[] inputs, int count) throws IOException
        {
            this.inputs = inputs;
            this.count = count;
            for (int i = 0; i < count; i++)
                tree[count + i] = inputs[i].start() ? (long) inputs[i].row << Integer.SIZE | i : Long.MAX_VALUE;
            for (int i = count - 1; i > 0; i--)
                tree[i] = Math.min(tree[2 * i], tree[2 * i + 1]);
            row = -1;
            return this;
        }

        @Override
        public int next() throws IOException
        {
            if (row >= 0)
            {
                int i = (int) tree[1];
                Input input = inputs[i];
                tree[count + i] = input.next() ? (long) input.row << Integer.SIZE | i : Long.MAX_VALUE;
                for (int parent = (count + i) >>> 1; parent > 0; parent >>>= 1)
                    tree[parent] = Math.min(tree[2 * parent], tree[2 * parent + 1]);
            }
            long top = tree[1];
            row = top == Long.MAX_VALUE ? END : (int) (top >>> Integer.SIZE);
            return row;
        }

        @Override
        public int advance(int target) throws IOException
        {
            int r;
            while ((r = next()) < target)
                ;
            return r;
        }

        @Override
        public int frequency() throws IOException
        {
            return inputs[(int) tree[1]].frequency();
        }
    }
}
