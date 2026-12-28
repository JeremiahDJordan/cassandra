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
import java.util.Arrays;
import java.util.List;
import java.util.zip.CRC32;
import javax.annotation.Nullable;

import org.apache.cassandra.index.sai.disk.v10.dict.V10SectionB;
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
    private final TextAhead ahead;
    @Nullable
    private TextWordsReader wholeWords;
    @Nullable
    private TextLengths wholeLengths;
    private final int bytesOfReader;

    private TextSegment(TextFiles files, TextPaths paths, IndexInput meta) throws IOException
    {
        this.files = files;
        this.documents = new long[paths.size()];
        this.lengthSums = new long[paths.size()];
        this.lengthMetas = new TextLengths.PathMeta[paths.size()];

        int magic = meta.readInt();
        int version = meta.readInt();
        if (magic != TextSegmentWriter.META_MAGIC || version != TextSegmentWriter.META_VERSION)
            throw new CorruptIndexException("Invalid text metadata header", meta);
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

        List<String> names = TextFiles.names();
        int dataFiles = names.size() - 1;
        fileLengths = new long[dataFiles];
        checksums = new long[dataFiles];
        for (int i = 0; i < dataFiles; i++)
        {
            fileLengths[i] = meta.readVLong();
            checksums[i] = meta.readLong();
            String name = names.get(i);
            try (IndexInput in = files.open(name))
            {
                if (in.length() != fileLengths[i])
                    throw new CorruptIndexException("Not the file that was written", in);
                if (!name.equals(TextFiles.TREE))
                    verifyDataFile(in);
            }
        }

        try (IndexInput in = files.open(TextFiles.ROWS))
        {
            bytesOfReader = in instanceof TextInput ? ((TextInput) in).bytesOfReader() : 0;
        }

        IndexInput wordsIn = null;
        IndexInput rowsIn = null;
        IndexInput treeIn = null;
        IndexInput lengthsIn = null;
        TextWordsReader openedWords = null;
        TextLengths openedLengths = null;
        TextAhead openedAhead = null;
        boolean isOpen = false;
        try
        {
            wordsIn = files.open(TextFiles.WORDS);
            rowsIn = files.open(TextFiles.ROWS);
            treeIn = files.open(TextFiles.TREE);
            openedWords = new TextWordsReader(wordsIn, rowsIn, treeIn, blocksEnd, treeRoot, numBlocks);
            wordsIn = rowsIn = treeIn = null;

            lengthsIn = files.open(TextFiles.LENGTHS);
            openedLengths = new TextLengths(lengthsIn, lengthMetas, rows);
            lengthsIn = null;

            openedAhead = TextAhead.open(files, openedLengths, paths.size());
            isOpen = true;
        }
        finally
        {
            if (!isOpen)
                IOUtils.closeWhileHandlingException(openedAhead, openedLengths, openedWords, wordsIn, rowsIn, treeIn, lengthsIn);
        }
        this.words = openedWords;
        this.lengths = openedLengths;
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

    private static void verifyDataFile(IndexInput in) throws IOException
    {
        long len = in.length();
        if (len < TextWordsWriter.DATA_HEADER_BYTES + TextWordsWriter.DATA_FOOTER_BYTES)
            throw new CorruptIndexException("Text data file too short: " + len, in);
        int magic = in.readInt();
        int version = in.readInt();
        long reserved = in.readLong();
        if (magic != TextWordsWriter.DATA_MAGIC || version != TextWordsWriter.DATA_VERSION || reserved != 0L)
            throw new CorruptIndexException("Invalid text data header", in);
        in.seek(len - TextWordsWriter.DATA_FOOTER_BYTES);
        int footerMagic = in.readInt();
        int footerReserved = in.readInt();
        long footerReserved2 = in.readLong();
        if (footerMagic != ~TextWordsWriter.DATA_MAGIC || footerReserved != 0 || footerReserved2 != 0L)
            throw new CorruptIndexException("Invalid text data footer", in);
    }

    private static void verifyMetaChecksum(IndexInput meta) throws IOException
    {
        long bodyLen = meta.length() - Long.BYTES;
        if (bodyLen < 2 * Integer.BYTES)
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

    /**
     * When the underlying files don't compare per-page checksums on read, validates the whole files on unexpected
     * read failures so damage is reported as {@link CorruptTextException}.
     */
    int checked(Read read) throws IOException
    {
        try
        {
            return read.read();
        }
        catch (CorruptIndexException | EOFException e)
        {
            throw damaged(e);
        }
        catch (IOException | RuntimeException e)
        {
            boolean canBeDamage = e instanceof IOException || e instanceof IndexOutOfBoundsException || e instanceof IllegalArgumentException || e.getClass() == RuntimeException.class;
            if (canBeDamage && !files.areCompared())
                validate(steps -> {});
            throw e;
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
        List<String> names = TextFiles.names();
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

    /**
     * @return all rows that match
     */
    public RowIterator rows(TextQuery query, SearchLimit work) throws IOException
    {
        RowIterator[] matches = new RowIterator[1];
        checked(() -> {
            matches[0] = TextSearch.rows(this, query, work);
            return 0;
        });
        return matches[0];
    }

    /**
     * @return at least the number of rows that match, from the counts of the words
     */
    public long expectedRows(TextQuery query, SearchLimit work) throws IOException
    {
        long expected = query.isAll() && !query.words().isEmpty() ? rows : 0;
        for (int i = 0; i < query.words().size(); )
        {
            long ofWord = query.documentsIn(this, query.words().get(i++), work);
            for (; i < query.words().size() && query.words().get(i).isAlternative(); i++)
                ofWord += query.documentsIn(this, query.words().get(i), work);
            expected = query.isAll() ? Math.min(expected, ofWord) : Math.min(rows, expected + ofWord);
        }
        return expected;
    }

    TextReader reader(int end, SearchLimit work, int stepsOfEntry)
    {
        return new TextReader(words, lengths, rows, end, work, stepsOfEntry, null);
    }

    /**
     * @return one for a filter
     */
    TextReader reader(HeldTerms held, int stepsOfEntry)
    {
        return new TextReader(words, lengths, rows, rows, held.work, stepsOfEntry, held);
    }

    @Override
    public int bytesOfReader()
    {
        return bytesOfReader;
    }

    int pathCount()
    {
        return documents.length;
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
            // of a mapped file only the time tells whether it was in memory
            boolean isTimed = TextInput.stopsAtMissing() && !ahead.isCached();
            long started = isTimed ? nanoTime() : 0;
            long found = words.documents(path, word);
            if (isTimed && TextAhead.isSlow(started))
                throw MissingPart.INSTANCE;
            return found;
        }
    }

    @Override
    public RowIterator rowsWith(int path, byte[] word) throws IOException
    {
        V10SectionB.Entry entry = words.find(path, word);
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
            wholeWords = new TextWordsReader(files.openWhole(TextFiles.WORDS), files.openWhole(TextFiles.ROWS),
                                             files.openWhole(TextFiles.TREE), blocksEnd, treeRoot, numBlocks);
        return wholeWords.sourceWords(path);
    }

    @Override
    public void close() throws IOException
    {
        IOUtils.close(words, lengths, ahead, wholeWords, wholeLengths);
    }
}
