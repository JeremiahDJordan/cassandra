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

import java.io.Closeable;
import java.io.EOFException;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.zip.CRC32;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.v10.dict.V10SectionB;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.lucene.index.CorruptIndexException;
import org.apache.lucene.store.IndexInput;
import org.apache.lucene.util.IOUtils;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * The texts of the rows of one sstable. Safe to share between threads.
 */
public final class TextSegment implements TextSource, RowText, Closeable
{
    private static final int BYTES_BETWEEN_CHECKS = 1 << 18;
    /** That are read and added to a checksum. */
    private static final int BYTES_OF_A_STEP = 16;

    private final TextFiles files;
    private final TextPaths paths;
    private final int rows;
    /** By path. */
    private final long[] documents;
    private final long[] lengthSums;
    private final TextLengths.PathMeta[] lengthMetas;
    private final long blocksEnd;
    private final long treeRoot;
    private final int numBlocks;
    /** By file in {@link TextFiles#names} before {@link TextFiles#META}. */
    private final long[] fileLengths;
    private final long[] checksums;
    private final TextWordsReader words;
    private final TextLengths lengths;
    private final StartCounts starts;
    private final RowBits bits;
    private final TextFiles.Ahead startsAhead;
    private final TextAhead ahead;
    @Nullable
    private TextWordsReader wholeWords;
    @Nullable
    private TextLengths wholeLengths;
    private final int bytesOfReader;
    private final int bytesOfPagePart;

    private TextSegment(TextFiles files, TextPaths paths, IndexInput meta) throws IOException
    {
        this.files = files;
        this.paths = paths;
        this.documents = new long[paths.size()];
        this.lengthSums = new long[paths.size()];
        this.lengthMetas = new TextLengths.PathMeta[paths.size()];

        byte[] expected = paths.hash();
        byte[] hash = new byte[expected.length];
        meta.readBytes(hash, 0, hash.length);
        if (!Arrays.equals(hash, expected))
            throw new CorruptIndexException("Made for other paths", meta);

        rows = meta.readVInt();
        for (int path = 0; path < documents.length; path++)
        {
            documents[path] = meta.readVLong();
            lengthSums[path] = meta.readVLong();
            int kind = meta.readByte() & 0xFF;
            byte constant = meta.readByte();
            long start = meta.readVLong();
            long len = meta.readVLong();
            int count = meta.readVInt();
            int rowWidth = meta.readByte() & 0xFF;
            lengthMetas[path] = new TextLengths.PathMeta(kind, constant, start, len, count, rowWidth);
        }
        blocksEnd = meta.readVLong();
        treeRoot = meta.readZLong();
        numBlocks = meta.readVInt();
        byte[][] keysOfStarts = StartCounts.readFirstKeys(meta);
        RowBits.FrequentWord[] frequentWords = RowBits.readWords(meta);

        List<String> names = TextFiles.names(paths);
        int dataFiles = names.size() - 1;
        fileLengths = new long[dataFiles];
        checksums = new long[dataFiles];
        for (int i = 0; i < dataFiles; i++)
        {
            fileLengths[i] = meta.readVLong();
            checksums[i] = meta.readLong();
            try (IndexInput in = files.open(names.get(i)))
            {
                if (in.length() != fileLengths[i])
                    throw new CorruptIndexException("Not the file that was written", in);
            }
        }

        try (IndexInput in = files.open(TextFiles.ROWS))
        {
            bytesOfReader = in instanceof TextInput ? ((TextInput) in).bytesOfReader() : 0;
            bytesOfPagePart = in instanceof TextInput ? ((TextInput) in).bytesOfPagePart() : 0;
        }

        IndexInput wordsIn = null;
        IndexInput rowsIn = null;
        IndexInput treeIn = null;
        IndexInput positionsIn = null;
        IndexInput lengthsIn = null;
        TextWordsReader openedWords = null;
        TextLengths openedLengths = null;
        StartCounts openedStarts = null;
        RowBits openedBits = null;
        TextFiles.Ahead openedStartsAhead = null;
        TextAhead openedAhead = null;
        boolean isOpen = false;
        try
        {
            wordsIn = files.open(TextFiles.WORDS);
            rowsIn = files.open(TextFiles.ROWS);
            treeIn = files.open(TextFiles.TREE);
            if (paths.havePositions())
                positionsIn = files.open(TextFiles.POSITIONS);
            openedWords = new TextWordsReader(wordsIn, rowsIn, treeIn, positionsIn, blocksEnd, treeRoot, numBlocks);
            wordsIn = rowsIn = treeIn = positionsIn = null;

            lengthsIn = files.open(TextFiles.LENGTHS);
            openedLengths = new TextLengths(lengthsIn, lengthMetas, rows);
            lengthsIn = null;

            openedStarts = new StartCounts(files.open(TextFiles.STARTS), keysOfStarts);
            openedStartsAhead = files.openAhead(TextFiles.STARTS);
            openedBits = new RowBits(files, frequentWords, rows);

            openedAhead = TextAhead.open(files, openedLengths, paths);
            isOpen = true;
        }
        finally
        {
            if (!isOpen)
                IOUtils.closeWhileHandlingException(openedAhead, openedBits, openedStarts, openedLengths, openedWords, wordsIn, rowsIn, treeIn, positionsIn, lengthsIn);
        }
        this.words = openedWords;
        this.lengths = openedLengths;
        this.starts = openedStarts;
        this.bits = openedBits;
        this.startsAhead = openedStartsAhead;
        this.ahead = openedAhead;
    }

    /**
     * @throws CorruptTextException if a file is damaged or the segment was made for other paths
     */
    public static TextSegment open(TextFiles files, TextPaths paths) throws IOException
    {
        try (IndexInput meta = files.open(TextFiles.META))
        {
            verifyMetaChecksum(meta);
            meta.seek(0);
            return new TextSegment(files, paths, meta);
        }
        catch (CorruptIndexException | EOFException e)
        {
            throw damaged(e);
        }
    }

    private static void verifyMetaChecksum(IndexInput meta) throws IOException
    {
        long bodyLen = meta.length() - Long.BYTES;
        if (bodyLen < 0)
            throw new CorruptIndexException("Meta file too short: " + meta.length(), meta);
        CRC32 crc = new CRC32();
        byte[] buf = new byte[(int) Math.min(4096, bodyLen)];
        long remaining = bodyLen;
        while (remaining > 0)
        {
            int take = (int) Math.min(buf.length, remaining);
            meta.readBytes(buf, 0, take);
            crc.update(buf, 0, take);
            remaining -= take;
        }
        long stored = meta.readLong();
        if (stored != crc.getValue())
            throw new CorruptIndexException("Another checksum of text metadata", meta);
    }

    private static CorruptTextException damaged(Exception e)
    {
        return new CorruptTextException("The texts are damaged: " + e.getMessage(), e);
    }

    interface Read
    {
        int read() throws IOException;
    }

    int checked(Read read) throws IOException
    {
        try
        {
            return read.read();
        }
        catch (IOException | RuntimeException e)
        {
            throw failure(e);
        }
    }

    /**
     * When the underlying files don't compare per-page checksums on read, validates the whole files on unexpected
     * read failures so damage is reported as {@link CorruptTextException}.
     *
     * @param e of a read
     * @return what to throw for it, unless that is a {@link RuntimeException}, which is thrown here
     */
    private IOException failure(Exception e) throws IOException
    {
        if (e instanceof CorruptIndexException || e instanceof EOFException)
            return damaged(e);
        boolean canBeDamage = e instanceof IOException || e instanceof IndexOutOfBoundsException || e instanceof IllegalArgumentException || e.getClass() == RuntimeException.class;
        if (canBeDamage && !files.areCompared())
            validate(steps -> {});
        if (e instanceof RuntimeException)
            throw (RuntimeException) e;
        return (IOException) e;
    }

    /**
     * @return the same rows, with the failures of {@link #checked}
     */
    RowIterator checked(RowIterator rows)
    {
        return new CheckedRows(rows);
    }

    /**
     * Has no lambda, as the compiler can't always take one out of a loop over many rows.
     */
    private final class CheckedRows implements RowIterator
    {
        private final RowIterator rows;

        private CheckedRows(RowIterator rows)
        {
            this.rows = rows;
        }

        @Override
        public int next() throws IOException
        {
            try
            {
                return rows.next();
            }
            catch (IOException | RuntimeException e)
            {
                throw failure(e);
            }
        }

        @Override
        public int advance(int row) throws IOException
        {
            try
            {
                return rows.advance(row);
            }
            catch (IOException | RuntimeException e)
            {
                throw failure(e);
            }
        }

        @Override
        public int mark(long[] marks, int first, int end, int row) throws IOException
        {
            try
            {
                return rows.mark(marks, first, end, row);
            }
            catch (IOException | RuntimeException e)
            {
                throw failure(e);
            }
        }
    }

    @Override
    public boolean arePagesCompared()
    {
        return files.areCompared();
    }

    @Override
    public void validate(SearchLimit stop) throws IOException
    {
        List<String> names = TextFiles.names(paths);
        for (int i = 0; i < checksums.length; i++)
        {
            String name = names.get(i);
            try (IndexInput in = files.openWhole(name))
            {
                if (in.length() != fileLengths[i])
                    throw new CorruptIndexException("Another length", in);
                if (checksum(in, stop) != checksums[i])
                    throw new CorruptIndexException("Another checksum", in);
            }
            catch (CorruptIndexException | EOFException e)
            {
                throw new CorruptTextException("The texts are damaged: " + e.getMessage(), name, e);
            }
        }
        try (TextWordsReader ofWords = openWholeWords(); IndexInput ofBits = files.openWhole(TextFiles.BITS))
        {
            bits.validate(ofWords, ofBits, stop);
        }
        catch (CorruptIndexException | EOFException e)
        {
            throw new CorruptTextException("The texts are damaged: " + e.getMessage(), TextFiles.BITS, e);
        }
    }

    /**
     * @return whether a filter reads bits for the word and not its list
     */
    boolean hasBits(V10SectionB.Entry entry)
    {
        return bits.find(entry) >= 0;
    }

    private static long checksum(IndexInput file, SearchLimit stop) throws IOException
    {
        CRC32 crc = new CRC32();
        long remaining = file.length();
        byte[] buf = new byte[(int) Math.min(BYTES_BETWEEN_CHECKS, Math.max(1L, remaining))];
        while (remaining > 0)
        {
            int bytes = (int) Math.min(buf.length, remaining);
            file.readBytes(buf, 0, bytes);
            crc.update(buf, 0, bytes);
            remaining -= bytes;
            stop.spend(bytes / BYTES_OF_A_STEP);
        }
        return crc.getValue();
    }

    /**
     * @param rows that the filter of the search can keep, ascending, {@code null} for all. Only their words are looked for
     * @param arrays shared with the other segments that the same thread searches
     */
    public RankedSegment ranked(RankedText ranked, @Nullable int[] rows, SearchArrays arrays)
    {
        return new TextSearch(this, ranked, rows, arrays);
    }

    public TextMatches matches(TextQuery query, SearchLimit work)
    {
        return new TextMatches(this, query, work);
    }

    /**
     * @return about how many blocks of words a search goes through for the patterns of a query
     */
    public long blocksOfPatterns(TextQuery query) throws IOException
    {
        long[] blocks = new long[1];
        checked(() -> {
            // any word is found without a look at the words
            for (int word = 0; !query.isAnyWord() && word < query.words().size(); word++)
                blocks[0] += blocksOfPattern(query, query.words().get(word));
            return 0;
        });
        return blocks[0];
    }

    private long blocksOfPattern(TextQuery query, TextQuery.Word word) throws IOException
    {
        long blocks = 0;
        for (int i = 0; word.pattern() != null && i < query.pathCount(); i++)
        {
            if (word.isAt(i))
                blocks += words.blocksWith(query.path(i), word.pattern().prefix());
        }
        return blocks;
    }

    /**
     * @return all rows that match
     */
    public RowIterator rows(TextQuery query, SearchLimit work) throws IOException
    {
        return rows(query, matches(query, work), work);
    }

    /**
     * @param found has the rows of the patterns, or finds them
     */
    RowIterator rows(TextQuery query, TextMatches found, SearchLimit work) throws IOException
    {
        RowIterator[] matches = new RowIterator[1];
        checked(() -> {
            matches[0] = TextSearch.rows(this, query, found, work);
            return 0;
        });
        return matches[0];
    }

    /**
     * @return at least the number of rows that match, from the counts of the words
     */
    public long expectedRows(TextQuery query, SearchLimit work) throws IOException
    {
        return expectedRows(query, wordCounts(), work);
    }

    long expectedRows(TextQuery query, WordCounts counts, SearchLimit work) throws IOException
    {
        // Each pattern opens its own reader, whose chunks aren't needed for the next word.
        try (TextInput.Chunks chunks = query.hasPatterns() ? null : TextInput.chunksOfSearch())
        {
            if (!query.isAnyWord())
                return query.expectedRows(this, counts, rows, work);
            long withText = 0;
            for (int i = 0; i < query.pathCount(); i++)
                withText += query.key(i).length == 0 ? documents(query.path(i)) : counts.documents(query.path(i), query.key(i));
            return Math.min(rows, withText);
        }
    }

    /**
     * @param documents that have a word
     * @return how many entries of a list take the same time to mark as the rows of the word
     */
    long costOfMarks(long documents)
    {
        return RowBits.isFrequent(documents, rows) ? rows / Long.SIZE : documents;
    }

    @Override
    public RowIterator rowsWithText(int path)
    {
        return lengths.sourceLengths(path);
    }

    TextReader reader(int end, SearchLimit work, int stepsOfEntry)
    {
        return new TextReader(words, lengths, bits, rows, end, work, stepsOfEntry, null);
    }

    /**
     * @return one for a filter
     */
    TextReader reader(HeldTerms held, int stepsOfEntry)
    {
        return new TextReader(words, lengths, bits, rows, rows, held.work, stepsOfEntry, held);
    }

    @Override
    public int bytesOfReader()
    {
        return bytesOfReader;
    }

    @Override
    public int bytesOfPagePart()
    {
        return bytesOfPagePart;
    }

    int pathCount()
    {
        return documents.length;
    }

    void askForStart(Prefetches loads, int path, byte[] start)
    {
        long place = starts.placeOf(path, start);
        if (place >= 0)
            startsAhead.ask(loads, place, Math.min(place + (1 << 12), startsAhead.length()));
    }

    TextWordsReader words()
    {
        return words;
    }

    TextAhead ahead()
    {
        return ahead;
    }

    @Override
    public int rows()
    {
        return rows;
    }

    @Override
    public long documents(int path)
    {
        return documents[path];
    }

    @Override
    public long length(int path)
    {
        return lengthSums[path];
    }

    @Override
    public long documents(int path, byte[] word) throws IOException
    {
        try (TextInput.Chunks chunks = TextInput.chunksOfSearch())
        {
            return wordCounts().documents(path, word);
        }
    }

    @Override
    public WordCounts wordCounts()
    {
        TextWordsReader.Lookup lookup = words.newLookup();
        return (path, word) -> {
            // of a mapped file only the time tells whether it was in memory
            boolean isTimed = TextInput.stopsAtMissing() && !ahead.isCached();
            long started = isTimed ? nanoTime() : 0;
            long found = lookup.documents(path, word);
            if (isTimed && TextAhead.isSlow(started))
                throw MissingPart.INSTANCE;
            return found;
        };
    }

    @Override
    public StartCounts.Counts countsOfStart(int path, byte[] start, LimitedWords.Steps steps) throws IOException
    {
        steps.add(SearchSteps.LOOKUP);
        StartCounts.Counts[] stored = new StartCounts.Counts[1];
        try (TextInput.Chunks chunks = TextInput.chunksOfSearch())
        {
            checked(() -> {
                stored[0] = starts.find(path, start);
                return 0;
            });
        }
        return stored[0] != null ? stored[0] : RowText.super.countsOfStart(path, start, steps);
    }

    /**
     * @param start that {@link StartCounts#canHave}
     * @return how many rows have a word that begins with it, or -1 if that isn't stored
     */
    int rowsOfStart(int path, byte[] start) throws IOException
    {
        try (TextInput.Chunks chunks = TextInput.chunksOfSearch())
        {
            StartCounts.Counts stored = starts.find(path, start);
            if (stored == null)
                return -1;
            if (stored.rows > rows)
                throw new CorruptIndexException(stored.rows + " of " + rows + " rows with a start", TextFiles.STARTS);
            return stored.rows;
        }
    }

    @Override
    public RowIterator rowsWith(int path, byte[] word) throws IOException
    {
        return rowsWith(words.find(path, word));
    }

    RowIterator rowsWith(@Nullable V10SectionB.Entry entry) throws IOException
    {
        return entry == null ? TextSearch.NO_ROWS : TextWordsReader.asWordRows(words.openList(entry, false));
    }

    @Override
    public RowLengths lengthsOf(int path)
    {
        return lengths.rowLengths(path);
    }

    @Override
    public RowWords wordList(int path)
    {
        TextAhead.Lists lists = ahead.new Lists();
        return words.wordList(path, (loads, entry, first, last) -> lists.ask(loads, entry, first, last, rows));
    }

    @Override
    public synchronized Lengths lengths(int path) throws IOException
    {
        if (wholeLengths == null)
            wholeLengths = new TextLengths(files.openWhole(TextFiles.LENGTHS), lengthMetas, rows);
        return wholeLengths.sourceLengths(path);
    }

    @Override
    public synchronized SourceWords words(int path) throws IOException
    {
        if (wholeWords == null)
            wholeWords = openWholeWords();
        return wholeWords.sourceWords(path, paths.hasPositions(path));
    }

    private TextWordsReader openWholeWords() throws IOException
    {
        List<IndexInput> opened = new ArrayList<>();
        try
        {
            for (String name : List.of(TextFiles.WORDS, TextFiles.ROWS, TextFiles.TREE))
                opened.add(files.openWhole(name));
            if (paths.havePositions())
                opened.add(files.openWhole(TextFiles.POSITIONS));
            return new TextWordsReader(opened.get(0), opened.get(1), opened.get(2), paths.havePositions() ? opened.get(3) : null, blocksEnd, treeRoot, numBlocks);
        }
        catch (Throwable t)
        {
            IOUtils.closeWhileHandlingException(opened);
            throw t;
        }
    }

    @Override
    public void close() throws IOException
    {
        IOUtils.close(words, lengths, starts, bits, ahead, wholeWords, wholeLengths);
    }
}
