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
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.sai.disk.v1.trie.TrieTermsDictionaryReader;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.LoadedPages;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.io.util.ReadPattern;
import org.apache.cassandra.io.util.Rebufferer;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.lucene.codecs.CodecUtil;

/**
 * Reads what {@link RowKeysWriter} wrote. Nothing but a few numbers is on the heap.
 */
public final class RowKeysReader implements Closeable
{
    /** The time of a deletion that there isn't. */
    public static final long NO_DELETION = Long.MIN_VALUE;

    /** A trie no larger than one prefetch read is asked for whole, which saves a wait for each of its levels. */
    @VisibleForTesting
    static volatile boolean askWholeTrie = true;

    private final SegmentFiles files;
    private final SegmentHead head;
    private final FileHandle file;
    /** Has the directory of the pages and the optional trie. */
    private final FileHandle meta;
    private final long directory;
    private final long trie;
    private final long bytesOfTrie;
    /** Start of the trie root in {@link #meta}, or -1 if no trie was written. */
    private final long root;
    private final int pages;
    /** Of the pages. */
    private final long end;
    private final SegmentHead.RowKeys rows;
    /** What a reader has found, also one of a copy, if the file isn't as it was written. */
    private final AtomicReference<CorruptSSTableException> damage;

    /**
     * Opens the keys of the rows of a segment, of which nothing is read.
     *
     * @throws CorruptSSTableException if the segment has none, or not those of its rows
     */
    public RowKeysReader(SegmentReader segment)
    {
        SegmentHead head = segment.head();
        SegmentHead.Entry entries = head.entry(MetaWriter.PAGES_OF_ROW_KEYS);
        SegmentHead.Entry ofTrie = head.entry(MetaWriter.WHOLE_KEYS);
        if (head.rowKeys == null || head.rowKeys.rows != head.rowCount
            || entries == null || entries.length != (long) head.rowKeys.pages * RowKeysWriter.DIRECTORY_ENTRY_BYTES
            || (head.rowKeys.root >= 0) != (ofTrie != null))
            throw new CorruptSSTableException(new IOException("The segment doesn't have the keys of its rows"), segment.meta().file());
        files = segment.files();
        this.head = head;
        rows = head.rowKeys;
        pages = rows.pages;
        directory = entries.place;
        trie = ofTrie == null ? -1 : ofTrie.place;
        bytesOfTrie = ofTrie == null ? 0 : ofTrie.length;
        root = ofTrie == null ? -1 : trie + rows.root;
        damage = new AtomicReference<>();
        FileHandle metaCopy = segment.meta().sharedCopy();
        try
        {
            SegmentChecksums checksums = new SegmentChecksums(files, damage::set);
            checksums.start(head, metaCopy);
            file = files.open(SegmentFiles.Component.ROW_KEYS, head, checksums);
        }
        catch (Throwable t)
        {
            metaCopy.close();
            throw t;
        }
        meta = metaCopy;
        end = file.dataLength() - CodecUtil.footerLength();
    }

    private RowKeysReader(RowKeysReader other)
    {
        files = other.files;
        head = other.head;
        damage = other.damage;
        FileHandle metaCopy = other.meta.sharedCopy();
        try
        {
            SegmentChecksums checksums = new SegmentChecksums(files, damage::set);
            checksums.start(head, metaCopy);
            file = SegmentFiles.copyForMerge(other.file, checksums.of(SegmentFiles.Component.ROW_KEYS));
        }
        catch (Throwable t)
        {
            metaCopy.close();
            throw t;
        }
        meta = metaCopy;
        directory = other.directory;
        trie = other.trie;
        bytesOfTrie = other.bytesOfTrie;
        root = other.root;
        pages = other.pages;
        end = other.end;
        rows = other.rows;
    }

    private CorruptSSTableException damaged(FileHandle of)
    {
        CorruptSSTableException damaged = new CorruptSSTableException(new IOException("The keys of the rows aren't as they were written"), of.file());
        damage.set(damaged);
        return damaged;
    }

    public void compareChecksum() throws IOException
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

    public long bytesOfDirectory()
    {
        return (long) pages * RowKeysWriter.DIRECTORY_ENTRY_BYTES;
    }

    public void askForDirectory(Prefetches prefetches)
    {
        // only a look-up in a large partition needs the trie, and asks for its part
        if (pages > 0 && !meta.rebuffererFactory().isLoaded(directory))
            prefetches.ask(meta, directory, directory + bytesOfDirectory());
    }

    public RowKeysReader copyForMerge()
    {
        return new RowKeysReader(this);
    }

    @Nullable
    public CorruptSSTableException damage()
    {
        return damage.get();
    }

    public long checksum()
    {
        return rows.checksum;
    }

    public int rowCount()
    {
        return rows.rows;
    }

    public boolean isEmpty()
    {
        return pages == 0;
    }

    public boolean hasDeletions()
    {
        return rows.hasDeletions;
    }

    public long firstToken()
    {
        return rows.firstToken;
    }

    public long lastToken()
    {
        return rows.lastToken;
    }

    public boolean overlaps(RowKeysReader other)
    {
        SegmentHead.RowKeys others = other.rows;
        return !isEmpty() && !other.isEmpty() && isBefore(rows.first, others.end) && isBefore(others.first, rows.end);
    }

    private static boolean isBefore(byte[] place, byte[] end)
    {
        return end.length == 0 || Arrays.compareUnsigned(place, end) < 0;
    }

    public Cursor cursor()
    {
        return cursor(null);
    }

    public Cursor cursor(@Nullable Prefetches prefetches)
    {
        return new Cursor(prefetches);
    }

    public Partitions partitions()
    {
        if (!rows.hasClusterings)
            throw new UnsupportedOperationException("Each row is a partition");
        return new Partitions();
    }

    @Override
    public void close()
    {
        FileUtils.closeQuietly(file, meta);
    }

    /**
     * A look-up that needs a page that isn't in memory, of the trie or of the entries of the pages.
     */
    private static final class Unfinished
    {
        private final long token;
        @Nullable
        private final ByteBuffer key;
        @Nullable
        private final ByteBuffer clustering;
        @Nullable
        private final byte[] trieKey;
        private final long placeOfFirst;
        private final long missing;
        private final boolean isInTrie;

        private Unfinished(long token, @Nullable ByteBuffer key, @Nullable ByteBuffer clustering, long missing)
        {
            this.token = token;
            this.key = key == null ? null : ByteBufferUtil.clone(key);
            this.clustering = clustering == null ? null : ByteBufferUtil.clone(clustering);
            this.trieKey = null;
            this.placeOfFirst = -1;
            this.missing = missing;
            this.isInTrie = false;
        }

        private Unfinished(ByteCollector trieKey, long placeOfFirst, long missing)
        {
            this.token = 0;
            this.key = null;
            this.clustering = null;
            this.trieKey = Arrays.copyOf(trieKey.bytes, trieKey.length);
            this.placeOfFirst = placeOfFirst;
            this.missing = missing;
            this.isInTrie = true;
        }
    }

    /**
     * Has one page in memory. To look for a row can read another one than that of the current row.
     */
    public final class Cursor implements KeyedRows, TableRows
    {
        /** {@code null} when this is closed. */
        private Rebufferer input = file.instantiateRebufferer(null, ReadPattern.RANDOM);
        private final PagesOfRowKeys entries = new PagesOfRowKeys(meta, directory, pages);
        @Nullable
        private final Prefetches prefetches;
        private final RowKeysPage page = new RowKeysPage(rows.maxPageBytes, rows.hasClusterings);
        /** Of the page that is in memory, or -1. */
        private long placeOfPage = -1;
        /** Directory index of the page in memory, or -1 if unknown. */
        private int pageNumber = -1;
        private final ByteCollector wanted = new ByteCollector(128);

        private int current = -1;
        /** In the page, of the row that was read last. */
        private int partition;
        /** Of the partition that was read last. */
        @Nullable
        private ByteBuffer key;
        private long placeOfKey = -1;
        private int partitionOfKey;

        /** The page that can have the place that is wanted, and the next one if that begins with the same token, or -1. */
        private int pageOfFirst;
        private long placeOfFirst;
        private int pageOfSecond;
        private long placeOfSecond;
        /** The look-ups that wait for a page that they were asked for. */
        private List<Unfinished> unfinished = new ArrayList<>();

        /** The partition whose deletion was asked for last. */
        @Nullable
        private ByteBuffer keyOfDeletion;
        private long tokenOfDeletion;
        private long deletion;

        private int openedPages;

        private Cursor(@Nullable Prefetches prefetches)
        {
            this.prefetches = prefetches;
        }

        /**
         * @return how many pages were opened since the last call
         */
        public int takeOpenedPages()
        {
            int opened = openedPages;
            openedPages = 0;
            return opened;
        }

        private boolean hasClusterings()
        {
            return rows.hasClusterings;
        }

        private void openPage(int number, long place) throws IOException
        {
            if (place == placeOfPage)
            {
                if (number >= 0)
                    pageNumber = number;
                return;
            }
            openedPages++;
            // the one before isn't there any more if this one can't be read
            placeOfPage = -1;
            pageNumber = -1;
            if (!page.read(input, place, end))
                throw damaged(file);
            placeOfPage = place;
            pageNumber = number;
            partition = 0;
        }

        /**
         * @return whether there is one more page
         */
        private boolean openNextPage() throws IOException
        {
            if (placeOfPage + page.length() >= end)
                return false;
            int nextNumber = pageNumber >= 0 ? pageNumber + 1 : -1;
            openPage(nextNumber, placeOfPage + page.length());
            return true;
        }

        private void checkRow(int row)
        {
            if (row < 0 || row >= rowCount())
                throw new IndexOutOfBoundsException("Row " + row + " of " + rowCount());
        }

        /**
         * @return the number of the row in the page that is in memory then
         */
        private int openPageOf(int row) throws IOException
        {
            if (placeOfPage < 0 || row < page.firstRow() || row >= page.firstRow() + page.rows())
            {
                checkRow(row);
                if (placeOfPage < 0 || row != page.firstRow() + page.rows() || !openNextPage() || page.rows() == 0)
                {
                    int number = pageOf(row);
                    entries.read(number);
                    openPage(number, (long) entries.place * RowKeysPage.BYTES);
                }
                if (row < page.firstRow() || row >= page.firstRow() + page.rows())
                    throw damaged(file);
            }
            int inPage = row - page.firstRow();
            if (!rows.hasClusterings)
                partition = inPage;
            else if (inPage < page.firstRow(partition) || inPage >= page.endRow(partition))
                partition = page.partitionOf(inPage);
            return inPage;
        }

        /**
         * @return the last page whose first row isn't after the row. The pages before it can have no row
         */
        private int pageOf(int row) throws IOException
        {
            return entries.lastBefore(row + 1L, false, 0, rowCount());
        }

        /**
         * The entries of the pages have their first tokens. When more than two pages can have the token, a large partition is in them, and the trie tells which one it is,
         * unless a token alone is wanted.
         *
         * @return whether {@link #placeOfFirst} and {@link #placeOfSecond} are the only pages that can have the place that is wanted
         */
        private boolean findByToken(long token, boolean hasKey) throws IOException
        {
            int number = entries.lastBefore(token, true, rows.firstToken, rows.lastToken);
            entries.read(number);
            pageOfFirst = number;
            placeOfFirst = (long) entries.place * RowKeysPage.BYTES;
            pageOfSecond = -1;
            placeOfSecond = -1;
            for (int next = number + 1; next < pages && hasKey; next++)
            {
                entries.read(next);
                if (entries.firstToken != token)
                    break;
                if (placeOfSecond >= 0)
                    return false;
                pageOfSecond = next;
                placeOfSecond = (long) entries.place * RowKeysPage.BYTES;
            }
            return true;
        }

        private long findInTrie(Rebufferer index, byte[] keyBytes, int keyLen, long minPlace) throws IOException
        {
            if (root < 0)
                throw damaged(meta);
            try (TrieTermsDictionaryReader reader = new TrieTermsDictionaryReader(index, root, MemorySegment.KEY_VERSION))
            {
                long found = reader.floor(ByteComparable.preencoded(MemorySegment.KEY_VERSION, keyBytes, 0, keyLen));
                return found == TrieTermsDictionaryReader.NOT_FOUND ? minPlace : Math.max(minPlace, found * RowKeysPage.BYTES);
            }
        }

        /**
         * Checks whether the next page is guaranteed to contain a target after the current page, without opening a wrong page on jumps.
         */
        private boolean tryAdvanceOnePage(long token) throws IOException
        {
            if (pageNumber < 0)
                return false;
            if (pageNumber + 1 == pages)
                return true;
            if (pageNumber + 2 < pages)
            {
                entries.read(pageNumber + 2);
                if (entries.firstToken <= token)
                    return false;
            }
            openNextPage();
            return true;
        }

        @Nullable
        private ByteBuffer trieClustering(@Nullable ByteBuffer key, @Nullable ByteBuffer clustering)
        {
            return rows.hasClusterings ? clustering : (key != null ? ByteBufferUtil.EMPTY_BYTE_BUFFER : null);
        }

        private void openPageOf(long token, @Nullable ByteBuffer key, @Nullable ByteBuffer clustering, boolean isAfterPartition) throws IOException
        {
            if (placeOfPage >= 0 && page.compareFirst(token, key, clustering, isAfterPartition) <= 0)
            {
                if (page.compareLast(token, key, clustering, isAfterPartition) >= 0)
                    return;
                if (tryAdvanceOnePage(token))
                    return;
            }
            if (!findByToken(token, key != null))
            {
                if (isAfterPartition)
                    WholeKey.setAfter(wanted, token, key);
                else
                    WholeKey.set(wanted, token, key, trieClustering(key, clustering));
                openPage(-1, findInTrie(meta.instantiateRebufferer(null, ReadPattern.RANDOM), wanted.bytes, wanted.length, placeOfFirst));
                return;
            }
            if (placeOfSecond >= 0)
            {
                openPage(pageOfSecond, placeOfSecond);
                if (page.compareFirst(token, key, clustering, isAfterPartition) <= 0)
                    return;
            }
            openPage(pageOfFirst, placeOfFirst);
        }

        private void openPageOfBound(byte[] place, int len) throws IOException
        {
            if (placeOfPage >= 0 && page.compareFirstBound(place, len) <= 0 && page.compareLastBound(place, len) >= 0)
                return;
            long token = WholeKey.token(place);
            if (!findByToken(token, len > Long.BYTES))
            {
                openPage(-1, findInTrie(meta.instantiateRebufferer(null, ReadPattern.RANDOM), place, len, placeOfFirst));
                return;
            }
            if (placeOfSecond >= 0)
            {
                openPage(pageOfSecond, placeOfSecond);
                if (page.compareFirstBound(place, len) <= 0)
                    return;
            }
            openPage(pageOfFirst, placeOfFirst);
        }

        public int find(long token, ByteBuffer key) throws IOException
        {
            return find(token, key, ByteBufferUtil.EMPTY_BYTE_BUFFER);
        }

        public int find(long token, ByteBuffer key, ByteBuffer clustering) throws IOException
        {
            if (isEmpty() || token < rows.firstToken || token > rows.lastToken)
                return -1;
            openPageOf(token, key, clustering, false);
            int row = page.findRow(token, key, clustering);
            return row >= 0 ? page.firstRow() + row : -1;
        }

        public int find(Cursor other) throws IOException
        {
            int otherPartition = other.partition;
            ByteBuffer keyBuf = other.page.keySlice(otherPartition);
            ByteBuffer clBuf;
            if (other.hasClusterings())
            {
                byte[] clBytes = other.page.readClusteringArray(other.currentInPage(), otherPartition);
                clBuf = ByteBuffer.wrap(clBytes, 0, other.page.clusteringLength());
            }
            else
            {
                clBuf = ByteBufferUtil.EMPTY_BYTE_BUFFER;
            }
            return find(other.token(), keyBuf, clBuf);
        }

        public int find(KeyedRows other) throws IOException
        {
            return other instanceof Cursor ? find((Cursor) other) : find(other.token(), other.key(), other.clustering());
        }

        public int firstRowFrom(long token) throws IOException
        {
            return firstRowFrom(token, null, null);
        }

        public int firstRowFrom(long token, @Nullable ByteBuffer key, @Nullable ByteBuffer clustering) throws IOException
        {
            if (isEmpty() || token < rows.firstToken)
                return 0;
            if (token > rows.lastToken)
                return rowCount();
            openPageOf(token, key, clustering, false);
            return page.firstRow() + page.firstRowFrom(token, key, clustering, false);
        }

        @Override
        public int firstRowAfter(long token, @Nullable ByteBuffer key, @Nullable ByteBuffer clustering) throws IOException
        {
            if (isEmpty() || token < rows.firstToken)
                return 0;
            if (token > rows.lastToken)
                return rowCount();
            if (key == null)
                return token == Long.MAX_VALUE ? rowCount() : firstRowFrom(token + 1, null, null);
            if (clustering == null)
            {
                openPageOf(token, key, null, true);
                return page.firstRow() + page.firstRowFrom(token, key, null, true);
            }
            openPageOf(token, key, clustering, false);
            int row = page.firstRowFrom(token, key, clustering, false);
            if (row < page.rows() && page.compare(row, page.partitionOf(row), token, key, clustering, false) == 0)
                return page.firstRow() + row + 1;
            return page.firstRow() + row;
        }

        @Override
        public int firstRowAfter(long token, @Nullable ByteBuffer key) throws IOException
        {
            return firstRowAfter(token, key, null);
        }

        private int firstRowFromBound(byte[] place) throws IOException
        {
            if (isEmpty())
                return 0;
            openPageOfBound(place, place.length);
            return page.firstRow() + page.firstRowFromBound(place, place.length);
        }

        public int firstRowWithin(RowKeysReader other) throws IOException
        {
            if (!overlaps(other))
                return rowCount();
            byte[] place = other.rows.first;
            return Arrays.compareUnsigned(place, rows.first) <= 0 ? 0 : firstRowFromBound(place);
        }

        public int endRowWithin(RowKeysReader other) throws IOException
        {
            byte[] place = other.rows.end;
            boolean isAfterAll = place.length == 0 || rows.end.length > 0 && Arrays.compareUnsigned(place, rows.end) >= 0;
            return !overlaps(other) || isAfterAll ? rowCount() : firstRowFromBound(place);
        }

        public long partitionDeletion(long token, ByteBuffer key) throws IOException
        {
            if (!hasDeletions() || token < rows.firstToken || token > rows.lastToken)
                return NO_DELETION;
            if (keyOfDeletion != null && token == tokenOfDeletion && keyOfDeletion.equals(key))
                return deletion;
            keyOfDeletion = null;
            openPageOf(token, key, null, false);
            int found = page.findPartition(token, key);
            deletion = found >= 0 ? page.deletion(found) : NO_DELETION;
            tokenOfDeletion = token;
            keyOfDeletion = key;
            return deletion;
        }

        public boolean hides(long token, ByteBuffer key, ByteBuffer clustering, long timestamp) throws IOException
        {
            int row = find(token, key, clustering);
            return row >= 0 && KeyedRows.hides(timestamp(row), hash(row), timestamp) || partitionDeletion(token, key) >= timestamp;
        }

        private void ask(FileHandle of, long from, long to)
        {
            if (prefetches != null)
                prefetches.ask(of, from, to);
            else
                of.rebuffererFactory().willNeed(from, to);
        }

        @Override
        public void askForPlaces(int[] rows, int size)
        {
            // the pages have about as many rows
            for (int i = 0; i < size; i++)
                entries.askFor((double) rows[i] * pages / rowCount(), prefetches);
        }

        private long pageEnd(int number) throws IOException
        {
            if (number + 1 >= pages)
                return end;
            entries.read(number + 1);
            return (long) entries.place * RowKeysPage.BYTES;
        }

        @Override
        public void askForKeys(int[] rows, int size) throws IOException
        {
            for (int i = 0; i < size; i++)
            {
                checkRow(rows[i]);
                int number = pageOf(rows[i]);
                entries.read(number);
                ask(file, (long) entries.place * RowKeysPage.BYTES, pageEnd(number));
            }
        }

        @Override
        public void askForPlace(long token) throws IOException
        {
            askForPlace(token, null, null);
        }

        @Override
        public void askForPlace(long token, @Nullable ByteBuffer key, @Nullable ByteBuffer clustering) throws IOException
        {
            if (isEmpty())
                return;
            long missing = entries.askForToken(token, rows.firstToken, rows.lastToken, prefetches);
            if (missing >= 0)
                unfinished.add(new Unfinished(token, key, clustering, missing));
            else if (prefetches != null)
                askForPages(token, key, clustering);
        }

        /**
         * Asks for the pages that can have the place that is wanted, or for the first page of the trie on the way to them that is missing.
         */
        private void askForPages(long token, @Nullable ByteBuffer key, @Nullable ByteBuffer clustering) throws IOException
        {
            if (findByToken(token, key != null))
            {
                // the first row with a token can also begin the next page
                long firstEnd = pageEnd(key != null ? pageOfFirst : pageOfFirst + 1);
                ask(file, placeOfFirst, firstEnd);
                if (placeOfSecond >= 0)
                    ask(file, placeOfSecond, pageEnd(pageOfSecond));
            }
            else if (prefetches != null)
            {
                WholeKey.set(wanted, token, key, trieClustering(key, clustering));
                if (askWholeTrie && bytesOfTrie <= meta.rebuffererFactory().prefetchSize() && !meta.rebuffererFactory().isLoaded(root))
                    ask(meta, trie, trie + bytesOfTrie);
                askInTrie(wanted.bytes, wanted.length, placeOfFirst, Long.MAX_VALUE);
            }
            else
            {
                WholeKey.set(wanted, token, key, trieClustering(key, clustering));
                long place = findInTrie(meta.instantiateRebufferer(null, ReadPattern.RANDOM), wanted.bytes, wanted.length, placeOfFirst);
                ask(file, place, place + RowKeysPage.BYTES);
            }
        }

        /**
         * @param before where the last page was that was missing. One that is missing again doesn't stay in the cache, so the rest is left to the look-up
         */
        private void askInTrie(byte[] trieKey, int trieKeyLen, long minPlace, long before) throws IOException
        {
            try
            {
                long place = findInTrie(new LoadedPages(meta), trieKey, trieKeyLen, minPlace);
                ask(file, place, place + RowKeysPage.BYTES);
            }
            catch (LoadedPages.NotLoadedException e)
            {
                if (e.position < 0 || e.position >= meta.dataLength())
                    throw damaged(meta);
                prefetches.ask(meta, e.position, e.position + 1);
                // the pages of a trie are after those that they lead to
                if (e.position < before)
                {
                    wanted.length = 0;
                    wanted.put(trieKey, 0, trieKeyLen);
                    unfinished.add(new Unfinished(wanted, minPlace, e.position));
                }
            }
        }

        @Override
        public boolean askForRestOfPlaces(SearchLimit work) throws IOException
        {
            if (unfinished.isEmpty())
                return false;
            List<Unfinished> all = unfinished;
            unfinished = new ArrayList<>();
            Rebufferer index = meta.instantiateRebufferer(null, ReadPattern.RANDOM);
            try
            {
                for (Unfinished lookup : all)
                {
                    work.spend(0);
                    index.rebuffer(lookup.missing).release();
                    if (lookup.isInTrie)
                        askInTrie(lookup.trieKey, lookup.trieKey.length, lookup.placeOfFirst, lookup.missing);
                    else
                        askForPages(lookup.token, lookup.key, lookup.clustering);
                }
            }
            finally
            {
                index.closeReader();
            }
            return !unfinished.isEmpty();
        }

        @Override
        public void askForFirstRow(long token) throws IOException
        {
            askForFirstRow(token, null, null);
        }

        @Override
        public void askForFirstRow(long token, @Nullable ByteBuffer key, @Nullable ByteBuffer clustering) throws IOException
        {
            // else the page was asked for with its place
            if (isEmpty() || prefetches != null)
                return;
            askForPages(token, key, clustering);
        }

        /**
         * @return the first token of the page with the row
         */
        @Override
        public long tokenBefore(int row) throws IOException
        {
            checkRow(row);
            entries.read(pageOf(row));
            return entries.firstToken;
        }

        @Override
        public long token(int row) throws IOException
        {
            openPageOf(row);
            return page.token(partition);
        }

        @Override
        public ByteBuffer key(int row) throws IOException
        {
            openPageOf(row);
            if (placeOfKey == placeOfPage && partitionOfKey == partition)
                return key;
            ByteBuffer read = page.key(partition);
            // a partition can go on from the page before
            if (!read.equals(key))
                key = read;
            placeOfKey = placeOfPage;
            partitionOfKey = partition;
            return key;
        }

        @Override
        public ByteBuffer clustering(int row) throws IOException
        {
            return page.clustering(openPageOf(row), partition);
        }

        public long timestamp(int row) throws IOException
        {
            return page.timestamp(openPageOf(row));
        }

        public long hash(int row) throws IOException
        {
            return page.hash(openPageOf(row));
        }

        @Override
        public boolean seek(long token) throws IOException
        {
            return seekRow(firstRowFrom(token, null, null));
        }

        public boolean seekRow(int row) throws IOException
        {
            current = row;
            return isAtRow();
        }

        @Override
        public boolean advance() throws IOException
        {
            current = Math.min(current + 1, rowCount());
            return isAtRow();
        }

        private boolean isAtRow() throws IOException
        {
            if (current == rowCount())
                return false;
            openPageOf(current);
            return true;
        }

        private int currentInPage()
        {
            return current - page.firstRow();
        }

        @Override
        public int row()
        {
            return current;
        }

        @Override
        public long token()
        {
            return page.token(partition);
        }

        @Override
        public ByteBuffer key()
        {
            try
            {
                return key(current);
            }
            catch (IOException e)
            {
                // the page is in memory
                throw new AssertionError(e);
            }
        }

        @Override
        public ByteBuffer clustering()
        {
            return page.clustering(currentInPage(), partition);
        }

        @Override
        public long timestamp()
        {
            return page.timestamp(currentInPage());
        }

        @Override
        public long hash()
        {
            return page.hash(currentInPage());
        }

        @Override
        public int compareTo(long token, ByteBuffer key, ByteBuffer clustering)
        {
            return page.compare(currentInPage(), partition, token, key, clustering, false);
        }

        @Override
        public void close()
        {
            if (input == null)
                return;
            page.release();
            input.closeReader();
            input = null;
            FileUtils.closeQuietly(entries);
        }
    }

    public final class Partitions implements Closeable
    {
        /** {@code null} when this is closed. */
        private Rebufferer input = file.instantiateRebufferer(null, ReadPattern.RANDOM);
        private final RowKeysPage page = new RowKeysPage(rows.maxPageBytes, rows.hasClusterings);
        private long placeOfPage;
        private int partition = -1;
        private int firstRow;
        /** Looks for the end of a partition that goes on in the next page. */
        @Nullable
        private Cursor cursor;

        public boolean advance() throws IOException
        {
            while (partition + 1 == page.partitions() || partition + 1 == 0 && placeOfPage > 0 && page.isContinued())
            {
                if (partition + 1 < page.partitions())
                {
                    partition++;
                    continue;
                }
                long next = placeOfPage == 0 ? RowKeysPage.BYTES : placeOfPage + page.length();
                if (next >= end)
                    return false;
                if (!page.read(input, next, end))
                    throw damaged(file);
                placeOfPage = next;
                partition = -1;
            }
            partition++;
            firstRow = page.firstRow() + page.firstRow(partition);
            return true;
        }

        public boolean advanceToDeletion() throws IOException
        {
            while (hasDeletions() && advance())
            {
                if (deletion() != NO_DELETION)
                    return true;
            }
            return false;
        }

        public long token()
        {
            return page.token(partition);
        }

        public ByteBuffer key()
        {
            return page.key(partition);
        }

        public long deletion()
        {
            return page.deletion(partition);
        }

        public int firstRow()
        {
            return firstRow;
        }

        public int endRow() throws IOException
        {
            if (partition + 1 < page.partitions() || placeOfPage + page.length() >= end)
                return page.firstRow() + page.endRow(partition);
            if (cursor == null)
                cursor = new Cursor(null);
            return cursor.firstRowAfter(token(), key(), null);
        }

        @Override
        public void close()
        {
            if (input == null)
                return;
            page.release();
            input.closeReader();
            input = null;
            FileUtils.closeQuietly(cursor);
        }
    }
}
