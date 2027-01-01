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

import com.google.common.io.Closer;
import com.google.common.primitives.Longs;

import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.lucene.store.IndexOutput;
import org.apache.lucene.util.BytesRef;

/**
 * Writes a segment of texts from others, on disk or in memory. No text is analyzed again.
 */
public final class TextSegmentWriter
{
    private static final int STEPS_BETWEEN_CHECKS = 1 << 16;

    private final TextPaths paths;
    private final List<TextSource> sources;
    private final List<RowMap> maps;
    private final SearchLimit stop;
    /** By source, the first and the last row that the output has. */
    private final int[] firsts;
    private final int[] lasts;
    private int steps;

    private TextSegmentWriter(TextPaths paths, List<TextSource> sources, List<RowMap> maps, SearchLimit stop)
    {
        this.paths = paths;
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
        write(new TextFiles[]{ files }, paths, new int[]{ 0, rows }, sources, maps, stop);
    }

    /**
     * @param bounds the first row of each output and the end. The maps number the rows of all outputs together, starting at zero.
     */
    public static void write(TextFiles[] files, TextPaths paths, int[] bounds, CheckedSources sources, List<RowMap> maps, SearchLimit stop)
    throws IOException
    {
        new TextSegmentWriter(paths, sources.sources, maps, stop).write(files, bounds);
    }

    private void write(TextFiles[] files, int[] bounds) throws IOException
    {
        Output[] outputs = new Output[files.length];
        try (Closer closer = Closer.create())
        {
            for (int i = 0; i < outputs.length; i++)
                outputs[i] = new Output(files[i], bounds[i], bounds[i + 1], closer);

            for (int path = 0; path < paths.size(); path++)
            {
                for (Output output : outputs)
                    Arrays.fill(output.encodedLengths, (byte) 0);
                for (int i = 0; i < sources.size(); i++)
                {
                    if (firsts[i] > lasts[i])
                        continue;
                    RowMap map = maps.get(i);
                    TextSource.Lengths values = sources.get(i).lengths(path);
                    int index = 0;
                    for (int row = values.advance(firsts[i]); row <= lasts[i]; row = values.next())
                    {
                        step();
                        int outputRow = map.outputRow(row);
                        if (outputRow == RowMap.DROPPED)
                            continue;
                        if (outputRow < outputs[index].first)
                            index = 0;
                        while (outputRow >= outputs[index].end)
                            index++;
                        Output output = outputs[index];
                        byte len = values.length();
                        output.encodedLengths[outputRow - output.first] = len;
                        output.documents[path]++;
                        output.sums[path] += TextDocument.decodedLength(len);
                    }
                }
                for (Output output : outputs)
                    output.writeLengths(path);
                mergeWordsOfPath(path, outputs);
            }
            for (Output output : outputs)
                output.finish();
        }
        for (Output output : outputs)
            output.writeMeta();
    }

    private final class Output
    {
        private final TextFiles files;
        private final int first;
        private final int end;
        private final long[] documents = new long[paths.size()];
        private final long[] sums = new long[paths.size()];
        private final TextLengths.PathMeta[] lengthMetas = new TextLengths.PathMeta[paths.size()];
        private final byte[] encodedLengths;
        private final TextWordsWriter words;
        private final IndexOutput lengthsOut;
        private final IndexOutput startsOut;
        private final StartCounts.Writer starts;
        private final IndexOutput bitsOut;
        private final RowBits.Writer bits;
        private long[] fileLengths;
        private long[] fileChecksums;

        private Output(TextFiles files, int first, int end, Closer closer) throws IOException
        {
            this.files = files;
            this.first = first;
            this.end = end;
            encodedLengths = new byte[end - first];
            words = closer.register(TextWordsWriter.open(files, paths.havePositions()));
            lengthsOut = closer.register(files.create(TextFiles.LENGTHS));
            startsOut = closer.register(files.create(TextFiles.STARTS));
            starts = new StartCounts.Writer(startsOut, end - first);
            bitsOut = closer.register(files.create(TextFiles.BITS));
            bits = new RowBits.Writer(bitsOut, end - first);
            TextWordsWriter.writeDataHeader(lengthsOut);
        }

        private void writeLengths(int path) throws IOException
        {
            lengthMetas[path] = TextLengths.writePath(lengthsOut, encodedLengths, encodedLengths.length, (int) documents[path]);
            words.setEncodedLengths(encodedLengths);
        }

        private void finish() throws IOException
        {
            try (IndexOutput tree = files.create(TextFiles.TREE))
            {
                words.finish(tree);
                starts.finish();
                bits.finish();
                fileLengths = new long[]{ words.rowsLength(), words.wordsLength(), tree.getFilePointer(), lengthsOut.getFilePointer(), startsOut.getFilePointer(), bitsOut.getFilePointer() };
                fileChecksums = new long[]{ words.rowsChecksum(), words.wordsChecksum(), tree.getChecksum(), lengthsOut.getChecksum(), startsOut.getChecksum(), bitsOut.getChecksum() };
                IndexOutput positions = words.positionsOutput();
                if (positions != null)
                {
                    fileLengths = Longs.concat(fileLengths, new long[]{ positions.getFilePointer() });
                    fileChecksums = Longs.concat(fileChecksums, new long[]{ positions.getChecksum() });
                }
            }
        }

        private void writeMeta() throws IOException
        {
            files.sync(TextFiles.ROWS);
            files.sync(TextFiles.WORDS);
            files.sync(TextFiles.TREE);
            files.sync(TextFiles.LENGTHS);
            files.sync(TextFiles.STARTS);
            files.sync(TextFiles.BITS);
            if (paths.havePositions())
                files.sync(TextFiles.POSITIONS);
            TextSegmentWriter.this.writeMeta(files, encodedLengths.length, documents, sums, lengthMetas, words.blocksEnd(), words.treeRoot(), words.numBlocks(),
                                             starts, bits, fileLengths, fileChecksums);
        }
    }

    private void mergeWordsOfPath(int path, Output[] outputs) throws IOException
    {
        List<Input> inputs = new ArrayList<>(sources.size());
        for (int i = 0; i < sources.size(); i++)
        {
            if (firsts[i] > lasts[i])
                continue;
            TextSource.SourceWords words = sources.get(i).words(path);
            inputs.add(maps.get(i).isAscending() ? new Input(words, maps.get(i), firsts[i], lasts[i])
                                                 : new UnorderedInput(words, maps.get(i), firsts[i], lasts[i], paths.hasPositions(path)));
        }
        if (inputs.isEmpty())
            return;

        MergedWords merged = new MergedWords(inputs);
        BytesRef word;
        while ((word = merged.next()) != null)
        {
            MergedRows rows = merged.rows();
            int index = 0;
            int next;
            while ((next = rows.firstRow()) != RowIterator.END)
            {
                while (next >= outputs[index].end)
                    index++;
                Output output = outputs[index];
                rows.first = output.first;
                rows.end = output.end;
                rows.given = 0;
                rows.starts = output.starts;
                rows.bits = output.bits;
                output.bits.startWord();
                output.starts.startWord(path, word.bytes, word.offset, paths.isOfMembers(path) ? MemberWords.startOfWord(word.bytes, word.offset, word.offset + word.length) : word.offset, word.length);
                long list = output.words.rowsLength();
                output.words.add(path, word.bytes, word.offset, word.length, rows, paths.hasPositions(path));
                output.bits.endWord(list, path, word.bytes, word.offset, word.length);
                output.starts.endWord(word.bytes, word.offset, word.length, rows.given);
            }
        }
    }

    private void writeMeta(TextFiles files, int rows,
                           long[] documents,
                           long[] sums,
                           TextLengths.PathMeta[] lengthMetas,
                           long blocksEnd,
                           long treeRoot,
                           int numBlocks,
                           StartCounts.Writer starts,
                           RowBits.Writer bits,
                           long[] fileLengths,
                           long[] fileChecksums) throws IOException
    {
        try (IndexOutput out = files.create(TextFiles.META))
        {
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
            starts.writeFirstKeys(out);
            bits.writeWords(out);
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
        /** The rows of the output for the next ones of the source, or {@link RowMap#DROPPED}. Found together, so that the processor waits for several at the same time. */
        private final int[] outputRows = new int[V10PostingsWriter.BP128_SIZE];
        private int place;
        private int count;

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
            place = count = 0;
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
                row = outputRow(sourceRow);
                if (row != RowMap.DROPPED)
                    return true;
                sourceRow = source.next();
            }
            return false;
        }

        private int outputRow(int sourceRow)
        {
            if (place == count)
            {
                place = 0;
                count = source.decodedRows(outputRows);
                if (count == 0)
                    return map.outputRow(sourceRow);
                assert outputRows[0] == sourceRow;
                for (int i = 0; i < count; i++)
                    outputRows[i] = map.outputRow(outputRows[i]);
            }
            return outputRows[place++];
        }

        int frequency() throws IOException
        {
            return source.frequency();
        }

        void writePositions(DataOutputBuffer out) throws IOException
        {
            source.writePositions(out);
        }
    }

    /**
     * Its rows are in another order in the output, so those of a word are sorted.
     */
    private final class UnorderedInput extends Input
    {
        /** The row, and in the lower half the frequency or, with positions, the place in {@link #frequencies}. */
        private long[] sorted = new long[64];
        private int size;
        private int current;
        /** Of the word in the order of the source, {@code null} if its path keeps none. */
        @Nullable
        private DataOutputBuffer positions;
        private int[] frequencies;
        /** Where the positions of each row begin, and where the last ones end. */
        private int[] offsets;

        private UnorderedInput(TextSource.SourceWords words, RowMap map, int first, int last, boolean hasPositions)
        {
            super(words, map, first, last);
            if (hasPositions)
            {
                positions = new DataOutputBuffer();
                frequencies = new int[64];
                offsets = new int[65];
            }
        }

        @Override
        boolean start() throws IOException
        {
            size = 0;
            if (positions != null)
                positions = TextWordsWriter.emptied(positions);
            source = words.rows();
            for (int sourceRow = source.advance(first); sourceRow <= last; sourceRow = source.next())
            {
                step();
                if (size == sorted.length)
                    sorted = Arrays.copyOf(sorted, 2 * size);
                int inLowerHalf = source.frequency();
                if (positions != null)
                {
                    if (size == frequencies.length)
                    {
                        frequencies = Arrays.copyOf(frequencies, 2 * size);
                        offsets = Arrays.copyOf(offsets, 2 * size + 1);
                    }
                    frequencies[size] = inLowerHalf;
                    source.writePositions(positions);
                    offsets[size + 1] = positions.getLength();
                    inLowerHalf = size;
                }
                sorted[size++] = (long) sourceRow << Integer.SIZE | inLowerHalf;
            }
            mapRows();
            Arrays.sort(sorted, 0, size);
            current = -1;
            return next();
        }

        /**
         * After all were read, so that the processor waits for several numbers at the same time.
         */
        private void mapRows()
        {
            int kept = 0;
            for (int i = 0; i < size; i++)
            {
                int outputRow = map.outputRow((int) (sorted[i] >>> Integer.SIZE));
                if (outputRow != RowMap.DROPPED)
                    sorted[kept++] = (long) outputRow << Integer.SIZE | sorted[i] & 0xFFFFFFFFL;
            }
            size = kept;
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
            int inLowerHalf = (int) sorted[current];
            return positions == null ? inLowerHalf : frequencies[inLowerHalf];
        }

        @Override
        void writePositions(DataOutputBuffer out) throws IOException
        {
            int i = (int) sorted[current];
            out.write(positions.getData(), offsets[i], offsets[i + 1] - offsets[i]);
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

        MergedRows rows() throws IOException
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
        /** Of the current word, the rows given to this output. */
        private int given;
        private int first;
        private int end;
        private StartCounts.Writer starts;
        private RowBits.Writer bits;

        private MergedRows(int inputs)
        {
            tree = new long[2 * inputs];
        }

        private MergedRows reset(Input[] inputs, int count) throws IOException
        {
            this.inputs = inputs;
            this.count = count;
            for (int i = 0; i < count; i++)
                tree[count + i] = inputs[i].start() ? (long) inputs[i].row << Integer.SIZE | i : Long.MAX_VALUE;
            for (int i = count - 1; i > 0; i--)
                tree[i] = Math.min(tree[2 * i], tree[2 * i + 1]);
            return this;
        }

        private int firstRow()
        {
            return (int) (tree[1] >>> Integer.SIZE);
        }

        @Override
        public int next() throws IOException
        {
            if (given > 0)
            {
                int i = (int) tree[1];
                Input input = inputs[i];
                tree[count + i] = input.next() ? (long) input.row << Integer.SIZE | i : Long.MAX_VALUE;
                for (int parent = (count + i) >>> 1; parent > 0; parent >>>= 1)
                    tree[parent] = Math.min(tree[2 * parent], tree[2 * parent + 1]);
            }
            // the first row of the next output stays at the root, so this isn't called again after the end
            int row = firstRow();
            if (row >= end)
                return END;
            given++;
            starts.addRow(row - first);
            bits.addRow(row - first);
            return row - first;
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

        @Override
        public void writePositions(DataOutputBuffer out) throws IOException
        {
            inputs[(int) tree[1]].writePositions(out);
        }
    }
}
