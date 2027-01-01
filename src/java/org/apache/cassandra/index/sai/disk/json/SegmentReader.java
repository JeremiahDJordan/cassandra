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

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.hash.HashCode;

import org.apache.cassandra.index.json.search.SearchTooExpensiveException;
import org.apache.cassandra.index.json.text.CorruptTextException;
import org.apache.cassandra.index.json.text.FilterCache;
import org.apache.cassandra.index.json.text.MissingPart;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.TextSegment;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.v1.trie.TrieTermsDictionaryReader;
import org.apache.cassandra.index.sai.disk.v10.V10RebuffererPageSource;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.index.sai.utils.SAICodecUtils;
import org.apache.cassandra.io.compress.ICompressor;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.LoadedPages;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.io.util.ReadPattern;
import org.apache.cassandra.io.util.Rebufferer;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;

import static org.apache.cassandra.index.sai.disk.json.SegmentFiles.Component;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * An open segment on disk. On the heap are the open files and a few numbers, whatever the size and the paths.
 */
public final class SegmentReader implements Closeable
{
    /** Each search reads all of these documents, so there can't be many. */
    public static final int MAX_NOT_WHOLE = 1000;

    /** How many rank pages are read between clock checks. */
    private static final int PAGES_FOR_ONE_TIMED = 4;
    /** So much is asked for at once at most, as with a small page cache more could be gone again before it is read. */
    static final int MAX_ASKED_BYTES = 1 << 18;
    /** A read that takes longer had to wait for the disk. */
    @VisibleForTesting
    static volatile long slowReadNanos = 20_000;

    private final long id;
    private final FileHandle keys;
    private final FileHandle rows;
    private final FileHandle ranks;
    private final int rowCount;
    private final int documents;
    private final long documentsStart;
    private final int documentsBytes;
    private final int[] documentsMarks;
    private final long keyCount;
    private final long root;
    private final int blockBytes;
    private final long endOfKeys;
    /** Of the keys, or {@code null}. */
    @Nullable
    private final ICompressor compressor;
    private final int maxChunkLength;
    /** What a reader has found, if a file isn't as it was written. Shared with those {@link #forSearch}. */
    private final AtomicReference<CorruptSSTableException> damage;
    /** The segment of which this is the one {@link #forSearch}, which has the words. */
    @Nullable
    private final SegmentReader origin;
    /** Of the search that uses this reader, if the files are read through the chunk cache. */
    @Nullable
    private final Prefetches prefetches;
    /** Of a search, by what stands for the pattern. */
    private final Map<HashCode, PatternMatches.Found> found = new ConcurrentHashMap<>();
    /** Of a search of mapped files, for all of its lists. It holds nothing that has to be closed. */
    @Nullable
    private RandomAccessReader rowsOfSearch;
    /** Of a search: the block of each key that it looks up, as far as they were found ahead. */
    @Nullable
    private Map<byte[], Long> blockOfKey;
    /** A part of the index of the blocks that a look-up ahead needs first. */
    private long missing;
    @Nullable
    private final int[] notWhole;
    private final SegmentFiles files;
    /** Has the small parts of the segment. */
    private final FileHandle meta;
    private final SegmentHead head;
    private final SegmentChecksums checksums;
    /** The words of the analyzed paths, from their first use on. */
    @Nullable
    private volatile TextSegment text;
    /** Of the words, from when they were asked for or opened. Guarded by this. */
    @Nullable
    private SegmentTextFiles textFiles;
    private boolean isClosed;
    /** Whether this is a copy without the words. */
    private final boolean isForKeysOnly;
    private final boolean isForMerge;

    /**
     * @param files know whether they are for searches
     */
    public SegmentReader(SegmentFiles files) throws IOException
    {
        this(files, false);
    }

    /**
     * Opens a segment that is read from its start to its end.
     */
    public static SegmentReader openForMerge(SegmentFiles files) throws IOException
    {
        return new SegmentReader(files, true);
    }

    /**
     * Reads the head of the last file and nothing else.
     *
     * @throws CorruptSSTableException if the head is damaged or doesn't match the index
     */
    private SegmentReader(SegmentFiles files, boolean isForMerge) throws IOException
    {
        this.files = files;
        this.isForKeysOnly = false;
        this.isForMerge = isForMerge;
        id = FilterCache.nextSegment();
        damage = new AtomicReference<>();
        origin = null;
        prefetches = null;
        List<AutoCloseable> opened = new ArrayList<>();
        try
        {
            checksums = new SegmentChecksums(files, damage::set);
            opened.add(meta = files.openMeta(checksums));
            head = SegmentHead.read(meta);
            checksums.start(head, meta);
            if (!head.column.equals(files.column))
                throw notOurs("The segment is of the column " + head.column + " and not of " + files.column);
            if (!head.patternPaths.equals(files.patternPaths()))
                throw notOurs("The segment has the keys for patterns of the paths " + head.patternPaths + " and not of " + files.patternPaths());
            if (files.textPaths != null && head.textPaths == null)
                throw notOurs("The segment has no words");
            if (files.textPaths != null && !Arrays.equals(head.textPaths, files.textPaths.hash()))
                throw notOurs("The segment has the words of other paths or of other analyzers");
            rowCount = head.rowCount;
            documents = head.documents;
            documentsStart = head.documentsStart;
            documentsBytes = head.documentsBytes;
            documentsMarks = head.documentsMarks;
            keyCount = head.keyCount;
            endOfKeys = head.endOfKeys;
            // its nodes have the distances to others, so it is read where it is
            root = head.entry(MetaWriter.BLOCKS).place + head.root;
            blockBytes = head.blockBytes;
            maxChunkLength = head.maxChunkLength;
            notWhole = head.notWhole;
            compressor = head.compression == null ? null : CompressionParams.fromStoredMap(head.compression, "file", meta.path()).getSstableCompressor();
            opened.add(keys = isForMerge ? files.openForMerge(Component.KEYS, head, checksums) : files.open(Component.KEYS, head, checksums));
            opened.add(rows = isForMerge ? files.openForMerge(Component.ROWS, head, checksums) : files.open(Component.ROWS, head, checksums));
            opened.add(ranks = isForMerge ? files.openForMerge(Component.RANKS, head, checksums) : files.open(Component.RANKS, head, checksums));
            files.checkText(head);
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(opened);
            throw t;
        }
    }

    private CorruptSSTableException notOurs(String message)
    {
        return new CorruptSSTableException(new IOException(message), files.file(Component.META));
    }

    private SegmentReader(SegmentReader other)
    {
        id = FilterCache.nextSegment();
        damage = new AtomicReference<>();
        origin = null;
        prefetches = null;
        rowCount = other.rowCount;
        documents = other.documents;
        documentsStart = other.documentsStart;
        documentsBytes = other.documentsBytes;
        documentsMarks = other.documentsMarks;
        keyCount = other.keyCount;
        root = other.root;
        blockBytes = other.blockBytes;
        endOfKeys = other.endOfKeys;
        compressor = other.compressor;
        maxChunkLength = other.maxChunkLength;
        files = other.files;
        isForKeysOnly = true;
        isForMerge = true;
        head = other.head;
        notWhole = other.notWhole;
        checksums = new SegmentChecksums(files, damage::set);
        List<AutoCloseable> opened = new ArrayList<>();
        try
        {
            opened.add(meta = other.meta.sharedCopy());
            checksums.start(head, meta);
            opened.add(keys = SegmentFiles.copyForMerge(other.keys, checksums.of(Component.KEYS)));
            opened.add(rows = SegmentFiles.copyForMerge(other.rows, checksums.of(Component.ROWS)));
            opened.add(ranks = SegmentFiles.copyForMerge(other.ranks, checksums.of(Component.RANKS)));
        }
        catch (Throwable t)
        {
            FileUtils.closeQuietly(opened);
            throw t;
        }
    }

    /**
     * @return the segment without its words for reading it from its start to its end, which can be closed after this one
     */
    public SegmentReader copyForMerge()
    {
        return new SegmentReader(this);
    }

    private SegmentReader(SegmentReader other, @Nullable Prefetches prefetches)
    {
        origin = other;
        this.prefetches = prefetches;
        id = other.id;
        damage = other.damage;
        rowCount = other.rowCount;
        documents = other.documents;
        documentsStart = other.documentsStart;
        documentsBytes = other.documentsBytes;
        documentsMarks = other.documentsMarks;
        keyCount = other.keyCount;
        root = other.root;
        blockBytes = other.blockBytes;
        endOfKeys = other.endOfKeys;
        compressor = other.compressor;
        maxChunkLength = other.maxChunkLength;
        keys = other.keys;
        rows = other.rows;
        ranks = other.ranks;
        files = other.files;
        isForKeysOnly = other.isForKeysOnly;
        isForMerge = other.isForMerge;
        head = other.head;
        notWhole = other.notWhole;
        meta = other.meta;
        checksums = other.checksums;
    }

    /**
     * @param prefetches of the search, or {@code null} for mapped files
     * @return the segment for one search. It has the files of this one and isn't closed
     */
    public SegmentReader forSearch(@Nullable Prefetches prefetches)
    {
        return new SegmentReader(this, prefetches);
    }

    /**
     * @return what a walk of this search has found for a pattern, {@code null} if there was none
     */
    @Nullable
    PatternMatches.Found found(HashCode pattern)
    {
        return found.get(pattern);
    }

    void keep(HashCode pattern, PatternMatches.Found rows)
    {
        // another search can have the same reader if it isn't the one of a search
        if (origin != null)
            found.put(pattern, rows);
    }

    /**
     * @param prefetches as of {@link #forSearch}
     * @return the same for another thread that helps the search
     */
    SegmentReader forHelper(@Nullable Prefetches prefetches)
    {
        return new SegmentReader(origin == null ? this : origin, prefetches);
    }

    /**
     * Reads all of the files.
     *
     * @throws CorruptSSTableException if one of them isn't as it was written
     */
    public void compareChecksums() throws IOException
    {
        for (FileHandle file : List.of(meta, keys, rows, ranks))
        {
            try
            {
                FileChecksum.compare(file);
            }
            catch (CorruptSSTableException e)
            {
                damage.set(e);
                throw e;
            }
        }
        if (!hasText())
            return;
        readText(words -> {
            words.validate(steps -> {});
            return null;
        });
    }

    /**
     * Reads the file again that nobody has open.
     *
     * @throws CorruptSSTableException if it isn't as it was written
     */
    public void compareMeta(SegmentFiles files) throws IOException
    {
        try (FileHandle meta = files.open(Component.META))
        {
            FileChecksum.compare(meta);
        }
        catch (CorruptSSTableException e)
        {
            damage.set(e);
            throw e;
        }
    }

    /**
     * @return what a reader has found, if a file isn't as it was written
     */
    @Nullable
    public CorruptSSTableException damage()
    {
        return damage.get();
    }

    /**
     * @return a number that no other reader has had since the start of the process
     */
    long id()
    {
        return id;
    }

    /**
     * @return the words of the rows, {@code null} if no path is analyzed. They are opened by the first use
     * @throws CorruptSSTableException if they aren't as they were written
     */
    @Nullable
    public TextSegment text() throws IOException
    {
        if (origin != null)
            return origin.text();
        TextSegment opened = text;
        if (opened != null || !hasText())
            return opened;
        synchronized (this)
        {
            if (text != null)
                return text;
            if (isClosed)
                throw new IllegalStateException("The segment is closed");
            try
            {
                if (textFiles == null)
                    askForFilesOfText(null);
                text = files.openText(textFiles, rowCount);
            }
            catch (Throwable t)
            {
                closeFilesOfText(t);
                throw t;
            }
            return text;
        }
    }

    /**
     * Asks for what is read to open the words, if they aren't open.
     */
    public void askForText() throws IOException
    {
        if (origin.text != null || !hasText())
            return;
        synchronized (origin)
        {
            if (origin.textFiles != null || origin.isClosed)
                return;
            try
            {
                origin.askForFilesOfText(prefetches);
            }
            catch (Throwable t)
            {
                origin.closeFilesOfText(t);
                throw t;
            }
        }
    }

    private void askForFilesOfText(@Nullable Prefetches prefetches) throws IOException
    {
        textFiles = new SegmentTextFiles(files, head, meta, checksums, isForMerge);
        textFiles.askForStart(prefetches);
    }

    private void closeFilesOfText(Throwable failure)
    {
        if (failure instanceof CorruptSSTableException)
            damage.set((CorruptSSTableException) failure);
        FileUtils.closeQuietly(textFiles);
        textFiles = null;
    }

    private boolean hasText()
    {
        return files.textPaths != null && !isForKeysOnly;
    }

    SegmentHead head()
    {
        return head;
    }

    FileHandle meta()
    {
        return meta;
    }

    SegmentFiles files()
    {
        return files;
    }

    /**
     * To be called when a search has closed its conditions on this segment.
     */
    void release(SearchLimit work)
    {
        work.release(this);
        TextSegment opened = origin == null ? text : origin.text;
        if (opened != null)
            work.release(opened);
    }

    public int rowCount()
    {
        return rowCount;
    }

    /**
     * @return the number of rows with a valid document
     */
    public int documents()
    {
        return documents;
    }

    public long keyCount()
    {
        return keyCount;
    }

    /**
     * @return the rows of the documents that are over a limit, so that not all of their values have a key; more than {@link #MAX_NOT_WHOLE} of any if there are too many
     */
    public int[] notWhole() throws IOException
    {
        if (notWhole != null)
            return notWhole;
        byte[] key = SegmentKeys.prefix("", SegmentKeys.NOT_WHOLE);
        try (SegmentCursor cursor = cursor())
        {
            if (!cursor.find(key, key.length))
                return new int[0];
            int count = cursor.count();
            if (count > MAX_NOT_WHOLE)
                return new int[MAX_NOT_WHOLE + 1];
            int[] found = new int[count];
            cursor.rows(found, 0);
            return found;
        }
    }

    /**
     * @return the size of the number that a block has for each key
     */
    int rowBytes()
    {
        return SegmentWriter.rowBytes(rowCount, blockBytes);
    }

    long firstBlock()
    {
        return SegmentWriter.roundUp(SAICodecUtils.headerSize(), blockBytes);
    }

    /**
     * @return where the block after the place starts, when the keys aren't compressed
     */
    long nextBlock(long end)
    {
        return SegmentWriter.roundUp(end, blockBytes);
    }

    /**
     * @return where a block ends at the latest that starts at the place
     */
    long endOfBlock(long start)
    {
        if (compressor == null)
            return nextBlock(start + 1);
        return Math.min(endOfKeys, start + KeyBlockWriter.LENGTH_BYTES + maxChunkLength);
    }

    /**
     * Compressed blocks can start anywhere.
     */
    boolean canStartBlock(long place)
    {
        return place >= firstBlock() && place < endOfKeys && (compressor != null || place == nextBlock(place));
    }

    /**
     * @return a reader of compressed blocks, or {@code null} if they aren't
     */
    @Nullable
    KeyBlockChunk chunk(RandomAccessReader input)
    {
        return compressor == null ? null : new KeyBlockChunk(this, input, compressor, maxChunkLength, endOfKeys);
    }

    /**
     * @return whether the keys are compressed
     */
    boolean isCompressed()
    {
        return compressor != null;
    }

    long endOfKeys()
    {
        return endOfKeys;
    }

    long blockOf(byte[] key)
    {
        return blockOf(key, key.length);
    }

    /**
     * @return where the block starts that has the key, if any has
     */
    long blockOf(byte[] key, int length)
    {
        Long known = blockOfKey == null || length < key.length ? null : blockOfKey.get(key);
        return known != null ? known : blockOf(key, length, meta.instantiateRebufferer(null, ReadPattern.RANDOM));
    }

    private long blockOf(byte[] key, int length, Rebufferer index)
    {
        if (keyCount == 0)
            return firstBlock();
        try (TrieTermsDictionaryReader reader = new TrieTermsDictionaryReader(index, root, MemorySegment.KEY_VERSION))
        {
            long block = reader.floor(ByteComparable.preencoded(MemorySegment.KEY_VERSION, key, 0, length));
            if (block == TrieTermsDictionaryReader.NOT_FOUND)
                return firstBlock();
            if (!canStartBlock(block))
                throw damagedBlocks("No block starts at " + block);
            return block;
        }
        catch (LoadedPages.NotLoadedException | CorruptSSTableException e)
        {
            throw e;
        }
        catch (RuntimeException | AssertionError e)
        {
            compareBlocks(e);
            throw e;
        }
    }

    /**
     * Asks for the blocks of keys, or for what is needed to find them.
     *
     * @param wanted in ascending order, not empty
     * @param read the pages of the index of the blocks that nothing is asked for that needs them and misses them
     * @return whether all others were found
     */
    boolean askForKeys(List<byte[]> wanted, Set<Long> read)
    {
        if (blockOfKey == null)
            blockOfKey = new IdentityHashMap<>();
        missing = -1;
        int last = wanted.size() - 1;
        askForKey(wanted.get(0), read);
        askForKey(wanted.get(last), read);
        askForKeysBetween(wanted, 0, last, read);
        return missing < 0;
    }

    private void askForKeysBetween(List<byte[]> wanted, int first, int last, Set<Long> read)
    {
        if (last - first < 2)
            return;
        Long firstBlock = blockOfKey.get(wanted.get(first));
        Long lastBlock = blockOfKey.get(wanted.get(last));
        if (firstBlock != null && lastBlock != null && areDense(firstBlock, lastBlock, last - first + 1))
        {
            askForKeys(firstBlock, endOfBlock(lastBlock));
            return;
        }
        int middle = first + last >>> 1;
        askForKey(wanted.get(middle), read);
        askForKeysBetween(wanted, first, middle, read);
        askForKeysBetween(wanted, middle, last, read);
    }

    /**
     * @return whether to go through the blocks from the first to the last one takes less than to look up the block of each key
     */
    boolean areDense(long firstBlock, long lastBlock, int keys)
    {
        return (lastBlock - firstBlock) / PageAware.PAGE_SIZE < keys;
    }

    private void askForKey(byte[] key, Set<Long> read)
    {
        if (blockOfKey.containsKey(key))
            return;
        try
        {
            long block = blockOf(key, key.length, prefetches == null ? meta.instantiateRebufferer(null, ReadPattern.RANDOM) : new LoadedPages(meta));
            blockOfKey.put(key, block);
            askForKeys(block, endOfBlock(block));
        }
        catch (LoadedPages.NotLoadedException e)
        {
            if (e.position < 0 || e.position >= meta.dataLength())
                throw damagedBlocks("Nothing is at " + e.position);
            prefetches.ask(meta, e.position, e.position + 1);
            if (missing < 0 && !read.contains(PageAware.pageStart(e.position)))
                missing = e.position;
        }
    }

    /**
     * Waits for the first part of the index of the blocks that {@link #askForKeys} needed.
     *
     * @return the start of its page
     */
    long awaitBlocks()
    {
        meta.instantiateRebufferer(null, ReadPattern.RANDOM).rebuffer(missing).release();
        return PageAware.pageStart(missing);
    }

    /**
     * @param start of keys
     * @return the first bytes of the blocks that begin after it and before the end, each with the place of its block
     */
    TrieTermsDictionaryReader separators(byte[] start, byte[] end)
    {
        try
        {
            return new TrieTermsDictionaryReader(meta.instantiateRebufferer(null, ReadPattern.RANDOM), root, ByteComparable.preencoded(MemorySegment.KEY_VERSION, start),
                                                 ByteComparable.preencoded(MemorySegment.KEY_VERSION, end), false, false, true, MemorySegment.KEY_VERSION);
        }
        catch (CorruptSSTableException e)
        {
            throw e;
        }
        catch (RuntimeException | AssertionError e)
        {
            compareBlocks(e);
            throw e;
        }
    }

    /**
     * To be called when the index of the blocks can't be read. The pages that come through the chunk cache were compared when they were loaded.
     *
     * @throws CorruptSSTableException if the file isn't as it was written
     */
    void compareBlocks(Throwable failure)
    {
        if (areCompared(meta))
            return;
        try
        {
            FileChecksum.compare(meta);
        }
        catch (CorruptSSTableException e)
        {
            e.addSuppressed(failure);
            damage.set(e);
            throw e;
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    static boolean areCompared(FileHandle file)
    {
        return file.rebuffererFactory().pageCheck() != null;
    }

    CorruptSSTableException damagedKeys(String message)
    {
        return damaged(keys, message);
    }

    CorruptSSTableException damagedKeys(Throwable cause)
    {
        return damaged(keys, cause);
    }

    CorruptSSTableException damagedBlocks(String message)
    {
        return damaged(meta, message);
    }

    CorruptSSTableException damagedRows(String message)
    {
        return damaged(rows, message);
    }

    /**
     * Something that reads the words of the rows.
     */
    public interface TextRead<T>
    {
        T from(TextSegment text) throws IOException;
    }

    /**
     * @throws CorruptSSTableException if the files of the words are damaged
     */
    public <T> T readText(TextRead<T> read) throws IOException
    {
        try
        {
            return read.from(text());
        }
        catch (CorruptTextException e)
        {
            throw damagedText(e);
        }
        catch (AbortedOperationException | SearchTooExpensiveException | CorruptSSTableException | MissingPart e)
        {
            throw e;
        }
        catch (RuntimeException | AssertionError e)
        {
            // A damaged text file can fail with an unexpected runtime error
            if (!canBeDamage(e))
                throw e;
            try
            {
                text().validate(steps -> {});
            }
            catch (CorruptTextException found)
            {
                found.addSuppressed(e);
                throw damagedText(found);
            }
            throw e;
        }
    }

    /**
     * The last file has what isn't in the files of the words.
     */
    private CorruptSSTableException damagedText(CorruptTextException damage)
    {
        Component component = damage.file() == null ? null : Component.ofText(damage.file());
        return damaged(files.file(component == null ? Component.META : component), damage);
    }

    /**
     * @return whether a failure to read the words can come from a damaged file, so that it's worth reading them all
     */
    public boolean canBeDamage(Throwable failure)
    {
        if (failure instanceof CorruptTextException)
            return true;
        SegmentReader opened = origin == null ? this : origin;
        return opened.text != null && !opened.textFiles.areCompared();
    }

    private CorruptSSTableException damaged(FileHandle file, String message)
    {
        return damaged(file, new IOException(message));
    }

    private CorruptSSTableException damaged(FileHandle file, Throwable cause)
    {
        return damaged(file.file(), cause);
    }

    private CorruptSSTableException damaged(File file, Throwable cause)
    {
        CorruptSSTableException damaged = new CorruptSSTableException(cause, file);
        damage.set(damaged);
        return damaged;
    }

    /**
     * @return the rows with a valid document
     */
    PostingList documentRows() throws IOException
    {
        if (documents == rowCount)
            return new SegmentMatches.AllRows(rowCount);
        return documents == 0 ? PostingList.EMPTY : openDocuments(rowList());
    }

    /**
     * @return the rows without a document, ascending, or {@code null} if there are more than so many
     */
    @Nullable
    public int[] rowsWithoutDocument(int max) throws IOException
    {
        if (rowCount - documents > max)
            return null;
        int[] rows = new int[rowCount - documents];
        try (PostingList withDocument = documentRows())
        {
            int size = 0;
            int row = 0;
            while (size < rows.length)
            {
                int next = Math.min(withDocument.nextPosting(), rowCount);
                while (row < next)
                    rows[size++] = row++;
                row++;
            }
        }
        return rows;
    }

    /**
     * Lets the list read the rows with a valid document, which have to be fewer than all.
     */
    RowList openDocuments(RowList list)
    {
        return list.open(documentsStart, documentsBytes, documents, 0, documentsMarks);
    }

    void readKeysAhead(long from, long to)
    {
        if (to - from > PageAware.PAGE_SIZE)
            askForKeys(from, to);
        startAsked();
    }

    /**
     * Asks for several blocks before the first of them is read.
     *
     * @param starts of the blocks
     * @param first the number of the first one to ask for
     */
    void readBlocksAhead(long[] starts, int first)
    {
        if (starts.length - first < 2)
            return;
        for (int i = first; i < starts.length; i++)
        {
            if (i == first || starts[i] != starts[i - 1])
                askForKeys(starts[i], endOfBlock(starts[i]));
        }
        startAsked();
    }

    /**
     * @param to the place after the last one, or that of the first if nothing is wanted
     */
    void askForKeys(long from, long to)
    {
        if (from < to)
            ask(keys, PageAware.pageStart(from), PageAware.pageLimit(to - 1));
    }

    /**
     * Asks for the pages of several lists before the first of them is read.
     *
     * @return the end, or the place from which the rest can be asked for later
     */
    long askForRows(long from, long to)
    {
        return ask(rows, from, to);
    }

    /**
     * @return the end, or the place from which the rest can be asked for later
     */
    long askForRanks(long from, long to)
    {
        return from < to ? ask(ranks, from, to) : to;
    }

    static boolean isSlow(long started)
    {
        return nanoTime() - started > slowReadNanos;
    }

    void readRowsAhead(long from, long to)
    {
        if (to - from > PageAware.PAGE_SIZE)
            askForRows(from, to);
        startAsked();
    }

    /**
     * @return what a search asks with, {@code null} for mapped files
     */
    @Nullable
    Prefetches prefetches()
    {
        return prefetches;
    }

    /**
     * Called when everything was asked for that is read next. The pages of mapped files are read as soon as they are asked for.
     */
    void startAsked()
    {
        if (prefetches != null)
            prefetches.start();
    }

    /**
     * @return whether a search asks for everything before it reads it
     */
    boolean isAsking()
    {
        return prefetches != null;
    }

    /**
     * @return how much is asked for at once at most. What a search asks for has a limit of its own if the files are read through the chunk cache
     */
    long maxAskedBytes()
    {
        return prefetches != null ? Long.MAX_VALUE : MAX_ASKED_BYTES;
    }

    /**
     * @return whether the files are read through the chunk cache, so that a search needs a reader of its own
     */
    public boolean isInChunks()
    {
        return keys.rebuffererFactory().chunkSize() >= 0;
    }

    /**
     * @return how much {@link #askForBlocks} asks for, 0 if it is more than one read. A look-up walks through a few chunks then
     */
    public long bytesOfBlocks()
    {
        long length = head.entry(MetaWriter.BLOCKS).length;
        return length <= meta.rebuffererFactory().prefetchSize() ? length : 0;
    }

    /**
     * Asks for what each look-up of a key reads some of, if it isn't there.
     */
    public void askForBlocks()
    {
        // a look-up begins there, so if it is loaded, the others were loaded with it
        long length = bytesOfBlocks();
        long place = head.entry(MetaWriter.BLOCKS).place;
        if (length > 0 && !meta.rebuffererFactory().isLoaded(root))
            prefetches.ask(meta, place, place + length);
    }

    /**
     * @return the end, or the place from which the rest can be asked for later
     */
    private long ask(FileHandle file, long from, long to)
    {
        if (prefetches != null)
            return prefetches.ask(file, from, to);
        file.rebuffererFactory().willNeed(from, to);
        return to;
    }

    RowList rowList()
    {
        if (origin == null || rows.rebuffererFactory().chunkSize() >= 0)
            return new RowList(this, reader(rows), false);
        if (rowsOfSearch == null)
            rowsOfSearch = rows.createReader();
        return new RowList(this, rowsOfSearch, true);
    }

    private RandomAccessReader reader(FileHandle file)
    {
        return isForMerge ? file.createScanReader(V10RebuffererPageSource.SCAN_BUFFER_BYTES) : file.createReader();
    }

    public SegmentCursor cursor()
    {
        return new SegmentCursor(this, reader(keys));
    }

    /**
     * @return all keys, for a merge, which compares the files that it reads with their checksums
     */
    public SegmentCursor source() throws IOException
    {
        SegmentCursor cursor = new SegmentCursor(this, keys.createScanReader(V10RebuffererPageSource.SCAN_BUFFER_BYTES));
        try
        {
            cursor.start();
            return cursor;
        }
        catch (Throwable t)
        {
            cursor.close();
            throw t;
        }
    }

    /**
     * @param prefix the {@link SegmentKeys#prefix} of a path
     * @return the ranks of the values at the path by row, or {@code null} if few rows have it
     */
    RankColumn column(byte[] prefix) throws IOException
    {
        try (SegmentCursor cursor = cursor())
        {
            return column(prefix, cursor);
        }
    }

    RankColumn column(byte[] prefix, SegmentCursor cursor) throws IOException
    {
        byte[] key = SegmentMatches.withKind(prefix, SegmentKeys.PATH);
        if (!cursor.find(key, key.length))
            return null;
        SegmentCursor.PathEntry entry = cursor.path();
        if (entry.column < 0)
            return null;
        PostingList list = entry.column == SegmentWriter.RANKS_BESIDE_ROWS ? cursor.postingList() : null;
        return new RankColumn(prefix, entry, list instanceof RowList ? (RowList) list : null);
    }

    @Override
    public void close()
    {
        if (origin != null)
        {
            origin.close();
            return;
        }
        synchronized (this)
        {
            isClosed = true;
        }
        FilterCache.instance.remove(id);
        FileUtils.closeQuietly(keys, rows, ranks, text, textFiles, meta);
    }

    final class RankColumn implements Closeable
    {
        /** The rows that have the path. */
        final int rows;
        final int values;
        final SegmentCursor.PathEntry entry;
        private final byte[] prefix;
        private final RandomAccessReader input;
        private final int bits;
        private final int bitsOfPlace;
        private int[] found = new int[0];
        /** How many of these {@link #readLoaded} has read. */
        private int loaded;
        /** Whether a page wasn't in memory. From then on the ranks are asked for first. */
        private boolean isAnyMissing;
        @Nullable
        private Rebufferer loadedPages;
        private byte[] bytes = new byte[0];
        /** The rows with the path and their ranks, or {@code null} if there is a number for each row, or all rows have the same value. */
        @Nullable
        private final RowList list;
        /** Whether a rank had to be read from the disk. From then on the ranks are asked for before they are read. */
        private boolean isSlow = isAsking();

        private RankColumn(byte[] prefix, SegmentCursor.PathEntry entry, @Nullable RowList list)
        {
            this.list = list;
            this.entry = entry;
            this.prefix = prefix;
            this.rows = entry.rows;
            this.values = entry.values;
            this.input = reader(ranks);
            this.bits = PackedNumbers.bits(values);
            this.bitsOfPlace = PackedNumbers.bits(entry.lastBlock);
        }

        /**
         * Moves the cursor to the value with the rank.
         */
        void seek(SegmentCursor cursor, int rank) throws IOException
        {
            long block = PackedNumbers.read(input, entry.blocks, rank - 1 >>> SegmentWriter.RANK_INTERVAL_SHIFT, bitsOfPlace);
            cursor.seekRank(entry.firstBlock + block, prefix, rank);
        }

        /**
         * @return whether the ranks were asked for before they were read, so that the values should be, too
         */
        boolean isSlow()
        {
            return isSlow;
        }

        /**
         * Asks for what {@link #seek} reads first.
         */
        void askForPlace(int rank)
        {
            // all values are in one block
            if (bitsOfPlace == 0)
                return;
            long place = entry.blocks + ((long) (rank - 1 >>> SegmentWriter.RANK_INTERVAL_SHIFT) * bitsOfPlace >>> 3);
            SegmentReader.this.askForRanks(PageAware.pageStart(place), PageAware.pageLimit(place + Long.BYTES - 1));
        }

        /**
         * Asks for the blocks that {@link #seek} goes through, as if they had the same number of values.
         */
        void askForValue(int rank) throws IOException
        {
            int interval = rank - 1 >>> SegmentWriter.RANK_INTERVAL_SHIFT;
            long block = PackedNumbers.read(input, entry.blocks, interval, bitsOfPlace);
            long next = interval + 1 <= values - 1 >>> SegmentWriter.RANK_INTERVAL_SHIFT ? PackedNumbers.read(input, entry.blocks, interval + 1, bitsOfPlace) : entry.lastBlock;
            int inInterval = rank - 1 & (1 << SegmentWriter.RANK_INTERVAL_SHIFT) - 1;
            long last = entry.firstBlock + block + ((next - block) * inInterval >>> SegmentWriter.RANK_INTERVAL_SHIFT);
            // and one more, as some have fewer
            long end = Math.min(endOfBlock(entry.firstBlock + next), endOfBlock(Math.min(endOfKeys - 1, endOfBlock(last))));
            askForKeys(entry.firstBlock + block, end);
        }

        /**
         * Asks for the values of several ranks and starts to load them. Waits for their places.
         */
        void askForValues(int[] ranks, int size) throws IOException
        {
            for (int i = 0; i < size; i++)
            {
                if (ranks[i] != 0 && (i == 0 || ranks[i] != ranks[i - 1]))
                    askForPlace(ranks[i]);
            }
            startAsked();
            for (int i = 0; i < size; i++)
            {
                if (ranks[i] != 0 && (i == 0 || ranks[i] != ranks[i - 1]))
                    askForValue(ranks[i]);
            }
            startAsked();
        }

        /**
         * @return the first row from this one on that can have the path
         */
        int nextRow(int row) throws IOException
        {
            return list == null ? row : list.seek(row);
        }

        /**
         * @return whether there is a number for each row of the segment
         */
        boolean hasAllRows()
        {
            return list == null && isInColumn();
        }

        /**
         * @return how many rows {@link #nextRow} goes over
         */
        int candidates()
        {
            return list == null ? rowCount : rows;
        }

        /**
         * @return 0 when the row doesn't have the path
         */
        int rank(int row) throws IOException
        {
            return rank(row, true);
        }

        private int rank(int row, boolean readAhead) throws IOException
        {
            int rank;
            if (entry.column == SegmentWriter.RANKS_BESIDE_ROWS)
                rank = list == null ? 1 : list.contains(row, readAhead) ? 1 + list.number() : 0;
            else
                rank = (int) PackedNumbers.read(input, entry.column, row, bits);
            return checked(row, rank);
        }

        private int checked(int row, int rank)
        {
            if (rank > values)
                throw damaged(list == null ? ranks : SegmentReader.this.rows, "Row " + row + " has the value " + rank + " of " + values);
            return rank;
        }

        private boolean isInColumn()
        {
            return entry.column != SegmentWriter.RANKS_BESIDE_ROWS && bits > 0;
        }

        /**
         * @param rows ascending
         * @param asked how many of them {@link #askForRanks} was called for
         * @return the {@link #rank} of each until the next call
         */
        int[] ranks(int[] rows, int size, int asked) throws IOException
        {
            if (found.length < size)
                found = new int[size];
            boolean isInColumn = isInColumn();
            boolean askForList = list != null && size > 1 && isAsking();
            int pages = 0;
            int first = loaded;
            loaded = 0;
            for (int i = first; i < size; )
            {
                if (i >= asked && (isInColumn && isSlow || askForList))
                {
                    asked = Math.max(i + 1, askForRanks(rows, i, size));
                    startAsked();
                }
                if (!isInColumn)
                {
                    found[i] = rank(rows[i], !askForList);
                    i++;
                    continue;
                }
                long end = PageAware.pageStart(placeOf(rows[i])) + PageAware.PAGE_SIZE;
                int next = i + 1;
                while (next < (isSlow ? Math.min(asked, size) : size) && placeOf(rows[next]) < end)
                    next++;
                boolean isTimed = !isSlow && pages++ % PAGES_FOR_ONE_TIMED == 0;
                readRanks(rows, i, next, isTimed);
                i = next;
            }
            return found;
        }

        /**
         * Reads the ranks of rows in one page together, as a seek for each would take longer than the rest of a test.
         */
        private void readRanks(int[] rows, int from, int to, boolean isTimed) throws IOException
        {
            long start = placeOf(rows[from]);
            int length = (int) (placeOf(rows[to - 1]) - start) + Long.BYTES;
            if (bytes.length < length)
                bytes = new byte[PageAware.PAGE_SIZE + Long.BYTES];
            long started = isTimed ? nanoTime() : 0;
            input.seek(start);
            input.readFully(bytes, 0, length);
            if (isTimed)
                isSlow = SegmentReader.isSlow(started);
            for (int i = from; i < to; i++)
                found[i] = checked(rows[i], (int) PackedNumbers.read(bytes, (int) (placeOf(rows[i]) - start), rows[i], bits));
        }

        private long placeOf(int row)
        {
            return entry.column + ((long) row * bits >>> 3);
        }

        /**
         * Reads the ranks up to the first one that isn't in memory, and asks for the others, so that what is there is looked up once.
         *
         * @param rows those of the next call of {@link #ranks}
         * @return how many were read or asked for
         */
        int readOrAskForRanks(int[] rows, int size) throws IOException
        {
            loaded = isInColumn() && isAsking() && !isAnyMissing ? readLoaded(rows, size) : 0;
            isAnyMissing |= loaded < size;
            return askForRanks(rows, loaded, size);
        }

        private int readLoaded(int[] rows, int size) throws IOException
        {
            if (found.length < size)
                found = new int[size];
            if (loadedPages == null)
                loadedPages = ranks.instantiateRebufferer(null, ReadPattern.RANDOM);
            for (int i = 0; i < size; )
            {
                Rebufferer.BufferHolder page = loadedPages.rebufferIfLoaded(placeOf(rows[i]));
                if (page == null)
                    return i;
                try
                {
                    ByteBuffer buffer = page.buffer().order(ByteOrder.LITTLE_ENDIAN);
                    long start = page.offset();
                    long end = start + buffer.limit();
                    for (; i < size && placeOf(rows[i]) + Long.BYTES <= end; i++)
                        found[i] = checked(rows[i], (int) PackedNumbers.read(buffer, (int) (placeOf(rows[i]) - start), rows[i], bits));
                    // the next one goes on in another page
                    if (i < size && placeOf(rows[i]) < end)
                    {
                        if (!ranks.rebuffererFactory().isLoaded(end))
                            return i;
                        found[i] = rank(rows[i]);
                        i++;
                    }
                }
                finally
                {
                    page.release();
                }
            }
            return size;
        }

        /**
         * Asks for the ranks of the next rows.
         *
         * @return the first one that wasn't asked for
         */
        int askForRanks(int[] rows, int first, int size)
        {
            if (first == size)
                return size;
            if (!isInColumn())
                return list == null ? size : list.askForTests(rows, first, size);
            long from = PageAware.pageStart(placeOf(rows[first]));
            long to = from;
            int next = first;
            int firstOfRun = first;
            for (long bytes = 0; next < size && bytes < maxAskedBytes(); next++)
            {
                long place = placeOf(rows[next]);
                // a rank can go on in the next page
                long end = PageAware.pageLimit(place + Long.BYTES - 1);
                if (end <= to)
                    continue;
                long start = Math.max(to, PageAware.pageStart(place));
                if (start > to)
                {
                    if (SegmentReader.this.askForRanks(from, to) < to)
                        return firstOfRun;
                    from = start;
                    firstOfRun = next;
                }
                bytes += end - start;
                to = end;
            }
            return SegmentReader.this.askForRanks(from, to) < to ? firstOfRun : next;
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(input, list);
            if (loadedPages != null)
                loadedPages.closeReader();
        }
    }
}
