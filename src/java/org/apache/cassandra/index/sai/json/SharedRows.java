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
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

import com.carrotsearch.hppc.IntArrayList;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Throwables;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.lucene.util.BitSet;
import org.apache.lucene.util.FixedBitSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.LocalAwareExecutorPlus;
import org.apache.cassandra.concurrent.SharedExecutorPool;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.sai.disk.json.OtherVersionException;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.Ref;
import org.apache.lucene.search.DocIdSetIterator;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * For indexes whose documents are parts of rows: which rows of a segment another one has a part of as well. Each segment has a list of them for each other one that it shares
 * rows with. A comparison with several others writes all its lists to one file, so there are about as many files as segments.
 * <p>
 * The lists belong to this node, not to the sstables, which other nodes can have as well, so they are with the saved caches. One that is missing is made again.
 */
public final class SharedRows<S extends SharedRows.Source<S>> implements Closeable
{
    public static final String SAI_GROUP_INDEX = "sai.group";
    private static final Logger logger = LoggerFactory.getLogger(SharedRows.class);
    private static final String NAME = "-SharedRows-";
    private static final String SUFFIX = ".rows";
    private static final Pattern NAME_OF_FILE = Pattern.compile("([0-9a-f]{32})-(.+)" + NAME + ".*");
    static final int ROWS_BETWEEN_CHECKS = 1024;
    /** What one thread compares at once. */
    @VisibleForTesting
    static volatile int rowsOfAPart = 1 << 18;
    private static final int MAX_PARTS = 64;
    /** That the parts of a comparison have in memory together, before they are written. */
    private static final int MAX_FOUND_IN_MEMORY = 1 << 20;
    /** Few, as each reads the keys of many rows. */
    public static final LocalAwareExecutorPlus comparer = SharedExecutorPool.SHARED.newExecutor(Math.max(1, FBUtilities.getAvailableProcessors() / 4), "internal", "JsonIndexComparison");

    private static final long MAX_WAIT_FOR_COMPARISON_NANOS = TimeUnit.SECONDS.toNanos(1);

    /**
     * Long enough for the SSTables of a flush. The thread that waits is one of all reads of the node, so only the first
     * searches wait for a longer comparison.
     */
    public static long maxWaitForComparisonNanos()
    {
        return Math.min(MAX_WAIT_FOR_COMPARISON_NANOS, DatabaseDescriptor.getRangeRpcTimeout(TimeUnit.NANOSECONDS) / 10 * 8);
    }

    /** Rows found in a comparison, in ascending order. */
    public interface MatchSink
    {
        default void add(int rowInFew, int rowInMany) throws IOException
        {
            add(rowInFew, rowInMany, false, false);
        }

        /**
         * @param isFewOlder whether all that the segment with fewer rows has of the row was written before all that the other one has
         * @param isManyOlder the same the other way round
         */
        void add(int rowInFew, int rowInMany, boolean isFewOlder, boolean isManyOlder) throws IOException;

        void addFewOnly(int rowInFew) throws IOException;

        void addManyOnly(int rowInMany) throws IOException;
    }

    /** A segment whose rows are compared with others. */
    public interface Source<S extends Source<S>>
    {
        String key();

        String id();

        boolean isRemoved();

        int rowCount();

        long firstToken();

        long lastToken();

        boolean overlaps(S other);

        /** The {@code [startRow, endRow)} range overlapping {@code other}. */
        int[] overlapRowRange(S other) throws IOException;

        void compareRange(S other,
                          int first,
                          int last,
                          @Nullable SSTableReader otherSstable,
                          MatchSink sink,
                          SearchLimit work,
                          BooleanSupplier isOver) throws IOException;

        default boolean hasExtraComparisons(S other)
        {
            return false;
        }

        default void compareExtras(S other,
                                   @Nullable SSTableReader otherSstable,
                                   MatchSink sink,
                                   SearchLimit work,
                                   BooleanSupplier isOver) throws IOException
        {
        }

        void checkDamage();
    }

    /**
     * What this needs of the segments of the table.
     */
    public interface Segments<S extends Source<S>>
    {
        /** @return the identifiers of the sstables of the table */
        Set<String> identifiers();

        /** @return the open segments, also those of sstables that aren't in the table yet */
        Collection<S> open();

        /** @return the sstable of the segment for its bloom filter, {@code null} if it isn't in the table yet */
        @Nullable
        Ref<SSTableReader> sstable(S segment);
    }

    /**
     * Rows in ascending order, for one thread.
     */
    public interface RowList extends Closeable
    {
        /**
         * @param row not less than the last one
         * @return the first row of the list that isn't less, or {@link DocIdSetIterator#NO_MORE_DOCS}
         */
        int firstFrom(int row) throws IOException;

        /**
         * @return whether all that the segment has of the row that was found last was written before all that the other one has
         */
        default boolean isOlder() throws IOException
        {
            return false;
        }

        @Override
        void close();
    }

    /**
     * The file of a comparison. Closed, and deleted if none of its lists is wanted any more, when the last one is released.
     */
    private static final class Written
    {
        private final File file;
        private final SharedRowsFile lists;
        private final AtomicInteger used;
        private volatile boolean isNeeded;

        private Written(File file, SharedRowsFile lists, int used)
        {
            this.file = file;
            this.lists = lists;
            this.used = new AtomicInteger(used);
        }

        private void release(boolean isStillNeeded)
        {
            isNeeded |= isStillNeeded;
            if (used.decrementAndGet() > 0)
                return;
            lists.close();
            if (!isNeeded)
                deleteQuietly(file);
        }
    }

    /**
     * One list, which is released by the last user.
     */
    private static final class Run implements UpdatedRowsCache.Kept
    {
        /** The keys of the segments that it was compared with and that are still there. Guarded by the lists. */
        private final Set<String> others;
        private final int count;
        private final Written written;
        private final SharedRowsFile.RowsOfSegment rows;
        /** For some columns, by what is asked of them, the rows whose value the other segment has replaced. */
        private final Map<Object, ReplacedRows> replaced = new ConcurrentHashMap<>();
        private final AtomicInteger references = new AtomicInteger(1);
        private volatile boolean isNeeded = true;
        private volatile long lastUsedAt = nanoTime();

        /**
         * @param others one if there are rows
         */
        private Run(Set<String> others, Written written, SharedRowsFile.RowsOfSegment rows)
        {
            this.others = others;
            this.written = written;
            this.count = rows.count();
            this.rows = rows;
        }

        @Override
        public long lastUsedAt()
        {
            return lastUsedAt;
        }

        /**
         * A search needs what all other segments have replaced together, and the next one is made from these when there is another segment.
         */
        @Override
        public boolean isSpare()
        {
            return true;
        }

        private void keep(Object key, ReplacedRows rows)
        {
            replaced.put(key, rows);
            UpdatedRowsCache.register(this);
        }

        @Override
        public long bytesKept()
        {
            long bytes = 0;
            for (ReplacedRows rows : replaced.values())
                bytes += rows.bytes();
            return bytes;
        }

        @Override
        public void forgetKept()
        {
            replaced.clear();
        }

        private void release()
        {
            if (references.decrementAndGet() > 0)
                return;
            forgetKept();
            written.release(isNeeded);
        }

        private void drop()
        {
            isNeeded = false;
            release();
        }
    }

    /** In the place of the keys of all segments. No segment has this one. */
    private static final Set<String> ALL = Collections.singleton("");

    /**
     * The lists of some segments.
     */
    public final class View implements Closeable, UpdatedRowsCache.Kept
    {
        /** The rows that searches with other columns share are others. */
        private static final int MAX_MARKS = 16;
        private static final int MAX_BYTES_OF_A_MARK = 24;
        /** Of an entry with its set, and of each segment in that, whose key others have, too. */
        private static final int BYTES_OF_A_COUNT = 200;
        private static final int BYTES_OF_A_KEY = 48;
        /** Room that wasn't there isn't asked for again in this time. */
        private static final long NANOS_BETWEEN_TRIES = 10_000_000_000L;

        /** Those with rows, by the key of the segment that shares them. */
        private final Map<S, Map<String, Run>> runs = new IdentityHashMap<>();
        /** For the segments that some searches asked about, each row that is in one of its lists. */
        private final Map<Set<String>, Map<S, BitSet>> marks = new ConcurrentHashMap<>();
        /** By a segment, others and what is asked, the rows whose value one of the others has replaced. */
        private final Map<Object, ReplacedRows> replaced = new ConcurrentHashMap<>();
        /** By the segments, how many rows they have that several of them have a part of. A search of some tokens can have fewer than are here. */
        private final Map<Set<String>, Long> counts = new ConcurrentHashMap<>();
        /** When there was no room for one of them. */
        private final Map<Object, Long> refused = new ConcurrentHashMap<>();
        private volatile long lastUsedAt = nanoTime();

        /**
         * @return whether this was made for these segments, and perhaps others
         */
        boolean hasAll(List<S> segments)
        {
            for (S segment : segments)
            {
                if (!runs.containsKey(segment))
                    return false;
            }
            return true;
        }

        Set<S> segments()
        {
            return runs.keySet();
        }

        /**
         * @return whether no other segment has a part of any row
         */
        public boolean isEmpty(S segment)
        {
            return count(segment) == 0;
        }

        /**
         * @return how many rows other segments have a part of at most
         */
        public long count(S segment)
        {
            return count(segment, null);
        }

        /**
         * @param others the keys of the other segments, {@code null} for all
         */
        long count(S segment, @Nullable Set<String> others)
        {
            long count = 0;
            for (Map.Entry<String, Run> run : runs.getOrDefault(segment, Collections.emptyMap()).entrySet())
                count += others == null || others.contains(run.getKey()) ? run.getValue().count : 0;
            return count;
        }

        /**
         * @param others as for {@link #count}
         * @return the same rows as {@link #open}, kept for the next search, or {@code null} without room for them. Not to be changed
         */
        @Nullable
        BitSet marks(S segment, @Nullable Set<String> others, SearchLimit work) throws IOException
        {
            Set<String> key = others == null ? ALL : others;
            if (marks.size() > MAX_MARKS && !marks.containsKey(key))
                marks.clear();
            Map<S, BitSet> ofOthers = marks.computeIfAbsent(key, ofKey -> new ConcurrentHashMap<>());
            lastUsedAt = nanoTime();
            BitSet known = ofOthers.get(segment);
            if (known != null)
            {
                UpdatedRowsCache.metrics().recordHits(1);
                return known;
            }
            // a word and its array for each of them at most, or all words, and the places of both
            long bytes = Math.min(segment.rowCount() / Byte.SIZE, count(segment, others) * MAX_BYTES_OF_A_MARK) + segment.rowCount() / Long.SIZE + MAX_BYTES_OF_A_MARK;
            if (!hasRoom(List.of(segment.key(), key), bytes))
                return null;
            UpdatedRowsCache.metrics().recordMisses(1);
            FixedBitSet rows = new FixedBitSet(Math.max(1, segment.rowCount()));
            try (Reader reader = open(segment, others))
            {
                int steps = 0;
                for (int row = reader.firstFrom(0); row < rows.length(); row = reader.firstFrom(row + 1))
                {
                    rows.set(row);
                    if ((++steps & ROWS_BETWEEN_CHECKS - 1) == 0)
                        work.spend(ROWS_BETWEEN_CHECKS * SearchSteps.ENTRY);
                }
            }
            BitSet kept = ReplacedRows.compact(rows);
            ofOthers.put(segment, kept);
            UpdatedRowsCache.register(this);
            return kept;
        }

        @Override
        public long lastUsedAt()
        {
            return lastUsedAt;
        }

        @Override
        public long bytesKept()
        {
            long bytes = 0;
            for (Map<S, BitSet> ofOthers : marks.values())
            {
                for (BitSet rows : ofOthers.values())
                    bytes += rows.ramBytesUsed();
            }
            for (ReplacedRows rows : replaced.values())
                bytes += rows.bytes();
            for (Set<String> segments : counts.keySet())
                bytes += bytesOfCount(segments);
            return bytes;
        }

        @Override
        public void forgetKept()
        {
            marks.clear();
            replaced.clear();
            counts.clear();
        }

        /**
         * @return the rows that two different segments of this view share, {@code null} if there are none
         */
        @Nullable
        PairedRows pairs(S first, S second)
        {
            Run ofFirst = with(first, second);
            Run ofSecond = with(second, first);
            if (ofFirst == null || ofSecond == null)
                return null;
            SharedRowsFile.Rows rows = ofFirst.rows.open();
            try
            {
                return new PairedRows.OnDisk(rows, ofSecond.rows.open(), first.key().compareTo(second.key()) < 0);
            }
            catch (RuntimeException | FSError e)
            {
                FileUtils.closeQuietly(rows);
                throw e;
            }
        }

        /**
         * @param others the keys of other segments
         * @return what these replace in a segment all together, {@code null} if nobody has found that out
         */
        @Nullable
        ReplacedRows replaced(S segment, Set<String> others, Object key)
        {
            lastUsedAt = nanoTime();
            ReplacedRows known = replaced.get(List.of(segment.key(), others, key));
            if (known != null)
                UpdatedRowsCache.metrics().recordHits(1);
            return known;
        }

        /**
         * To be asked before they are found, so that no search finds them for itself alone.
         *
         * @param bytes that they can take at most
         */
        boolean hasRoomForReplaced(S segment, Set<String> others, Object key, long bytes)
        {
            return hasRoom(List.of(segment.key(), Set.copyOf(others), key), bytes);
        }

        private boolean hasRoom(Object key, long bytes)
        {
            Long refusedAt = refused.get(key);
            if (refusedAt != null && nanoTime() - refusedAt < NANOS_BETWEEN_TRIES && refusedAt - UpdatedRowsCache.changedAt() > 0)
                return false;
            if (UpdatedRowsCache.makesRoomFor(bytes))
            {
                refused.remove(key);
                return true;
            }
            refused.put(key, nanoTime());
            return false;
        }

        /**
         * @param segments the keys of all that a search has, which has all of their rows
         * @return how many rows several of them have a part of, each once, or -1 if nobody has counted them
         */
        long countOfAll(Set<String> segments)
        {
            lastUsedAt = nanoTime();
            return counts.getOrDefault(segments, -1L);
        }

        /**
         * Does nothing without room for it. Searches of other tokens can have other segments.
         */
        void keepCountOfAll(Set<String> segments, long count)
        {
            if (!UpdatedRowsCache.makesRoomFor(bytesOfCount(segments)))
                return;
            counts.put(segments, count);
            UpdatedRowsCache.register(this);
        }

        private long bytesOfCount(Set<String> segments)
        {
            return BYTES_OF_A_COUNT + (long) segments.size() * BYTES_OF_A_KEY;
        }

        void keepReplaced(S segment, Set<String> others, Object key, ReplacedRows rows)
        {
            UpdatedRowsCache.metrics().recordMisses(1);
            if (!UpdatedRowsCache.makesRoomFor(rows.bytes()))
                return;
            replaced.put(List.of(segment.key(), Set.copyOf(others), key), rows);
            UpdatedRowsCache.register(this);
        }

        /**
         * @return what the two segments replace in each other, {@code null} if nobody has found that out
         */
        @Nullable
        ReplacedRows[] replaced(S first, S second, Object key)
        {
            Run ofFirst = with(first, second);
            Run ofSecond = with(second, first);
            ReplacedRows inFirst = ofFirst == null ? null : ofFirst.replaced.get(key);
            ReplacedRows inSecond = ofSecond == null ? null : ofSecond.replaced.get(key);
            if (inFirst == null || inSecond == null)
                return null;
            ofFirst.lastUsedAt = ofSecond.lastUsedAt = nanoTime();
            return new ReplacedRows[]{ inFirst, inSecond };
        }

        /**
         * Does nothing if there isn't much room.
         */
        void keepReplaced(S first, S second, Object key, ReplacedRows[] rows)
        {
            if (!UpdatedRowsCache.hasSpareRoomFor(rows[0].bytes() + rows[1].bytes()))
                return;
            with(first, second).keep(key, rows[0]);
            with(second, first).keep(key, rows[1]);
        }

        @Nullable
        private Run with(S segment, S other)
        {
            return runs.getOrDefault(segment, Collections.emptyMap()).get(other.key());
        }

        public Reader open(S segment)
        {
            return open(segment, null);
        }

        /**
         * @param others as for {@link #count}
         */
        Reader open(S segment, @Nullable Set<String> others)
        {
            List<RowList> lists = new ArrayList<>();
            try
            {
                for (Map.Entry<String, Run> run : runs.getOrDefault(segment, Collections.emptyMap()).entrySet())
                {
                    if (others == null || others.contains(run.getKey()))
                        lists.add(run.getValue().rows.open());
                }
                return new Reader(lists);
            }
            catch (RuntimeException | FSError e)
            {
                FileUtils.closeQuietly(lists);
                throw e;
            }
        }

        @Override
        public void close()
        {
            forgetKept();
            for (Map<String, Run> ofSegment : runs.values())
                ofSegment.values().forEach(Run::release);
        }
    }

    /**
     * Several lists as one.
     */
    public static final class Reader implements RowList
    {
        private final List<RowList> lists;

        public Reader(List<RowList> lists)
        {
            this.lists = lists;
        }

        @Override
        public int firstFrom(int row) throws IOException
        {
            int first = DocIdSetIterator.NO_MORE_DOCS;
            for (int i = 0; i < lists.size(); i++)
                first = Math.min(first, lists.get(i).firstFrom(row));
            return first;
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(lists);
        }
    }

    /**
     * The rows that a part of a comparison has found, in a file if there are too many.
     */
    private final class Found implements Closeable
    {
        private final int maxInMemory;
        private int count;
        private IntArrayList rows = new IntArrayList();
        /** The places of the older ones among them. */
        private final java.util.BitSet older = new java.util.BitSet();
        @Nullable
        private File file;
        @Nullable
        private SharedRowsFile.Writer writer;

        private Found(int maxInMemory)
        {
            this.maxInMemory = maxInMemory;
        }

        private void add(int row, boolean isOlder) throws IOException
        {
            count++;
            if (writer == null && rows.size() < maxInMemory)
            {
                if (isOlder)
                    older.set(rows.size());
                rows.add(row);
                return;
            }
            if (writer == null)
            {
                file = newFile();
                writer = new SharedRowsFile.Writer(file);
                for (int i = 0; i < rows.size(); i++)
                    writer.add(rows.get(i), older.get(i));
                rows = new IntArrayList();
            }
            writer.add(row, isOlder);
        }

        private void finish() throws IOException
        {
            if (writer == null)
                return;
            writer.endList(Collections.emptyList());
            writer.finish();
            writer.close();
            writer = null;
        }

        private RowList open() throws IOException
        {
            if (file == null)
                return new InMemory(rows, older);
            SharedRowsFile written = new SharedRowsFile(file, false);
            SharedRowsFile.Rows list = written.lists().get(0).open();
            return new RowList()
            {
                @Override
                public int firstFrom(int row) throws IOException
                {
                    return list.firstFrom(row);
                }

                @Override
                public boolean isOlder() throws IOException
                {
                    return list.isOlder();
                }

                @Override
                public void close()
                {
                    FileUtils.closeQuietly(list, written);
                }
            };
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(writer);
            if (file != null)
                deleteQuietly(file);
        }
    }

    private static final class InMemory implements RowList
    {
        private final IntArrayList rows;
        private final java.util.BitSet older;
        private int position;

        private InMemory(IntArrayList rows, java.util.BitSet older)
        {
            this.rows = rows;
            this.older = older;
        }

        @Override
        public int firstFrom(int row)
        {
            while (position < rows.size() && rows.get(position) < row)
                position++;
            return position < rows.size() ? rows.get(position) : DocIdSetIterator.NO_MORE_DOCS;
        }

        @Override
        public boolean isOlder()
        {
            return older.get(position);
        }

        @Override
        public void close()
        {
        }
    }

    /**
     * What the parts of a comparison have found, one after the other.
     */
    private final class InSequence implements RowList
    {
        private final Iterator<Found> parts;
        @Nullable
        private RowList current;

        private InSequence(List<Found> parts)
        {
            this.parts = parts.iterator();
        }

        @Override
        public int firstFrom(int row) throws IOException
        {
            while (current != null || parts.hasNext())
            {
                if (current == null)
                    current = parts.next().open();
                int found = current.firstFrom(row);
                if (found != DocIdSetIterator.NO_MORE_DOCS)
                    return found;
                close();
            }
            return DocIdSetIterator.NO_MORE_DOCS;
        }

        @Override
        public boolean isOlder() throws IOException
        {
            return current.isOlder();
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(current);
            current = null;
        }
    }

    /**
     * A segment with another one. The rows of the one with fewer are looked for in the other one, by several threads.
     */
    private final class Comparison implements Closeable
    {
        private final S segment;
        private final S other;
        private final S few;
        private final S many;
        private final int start;
        private final int end;
        private final int rowsOfPart;
        private final boolean hasExtra;
        private final AtomicInteger left;
        private final List<Found> inFew = new ArrayList<>();
        private final List<Found> inMany = new ArrayList<>();
        @Nullable
        private Found extraInMany;

        private Comparison(S segment, S other) throws IOException
        {
            this.segment = segment;
            this.other = other;
            boolean isSmaller = segment.rowCount() < other.rowCount();
            few = isSmaller ? segment : other;
            many = isSmaller ? other : segment;
            int[] range = few.overlapRowRange(many);
            start = range[0];
            end = range[1];
            int size = Math.max(0, end - start);
            rowsOfPart = Math.max(rowsOfAPart, size / MAX_PARTS + 1);
            int rangeParts = (int) ((size + rowsOfPart - 1L) / rowsOfPart);
            hasExtra = few.hasExtraComparisons(many);
            left = new AtomicInteger(rangeParts + (hasExtra ? 1 : 0));
        }

        private int parts()
        {
            return left.get();
        }

        private void prepare(int maxInMemory)
        {
            int rangeParts = left.get() - (hasExtra ? 1 : 0);
            for (int i = rangeParts; i > 0; i--)
            {
                inFew.add(new Found(maxInMemory));
                inMany.add(new Found(maxInMemory));
            }
            if (hasExtra)
                extraInMany = new Found(maxInMemory);
        }

        private boolean isOver()
        {
            return isGone(segment) || isGone(other);
        }

        private boolean isDone()
        {
            return left.get() == 0 && !isOver();
        }

        private void compare(int part, SearchLimit work) throws IOException
        {
            Ref<SSTableReader> sstable = segments.sstable(many);
            try
            {
                if (hasExtra && part == inFew.size())
                {
                    Found extra = extraInMany;
                    MatchSink sink = new MatchSink()
                    {
                        @Override
                        public void add(int rowInFew, int rowInMany, boolean isFewOlder, boolean isManyOlder) throws IOException
                        {
                            extra.add(rowInMany, isManyOlder);
                        }

                        @Override
                        public void addFewOnly(int rowInFew)
                        {
                        }

                        @Override
                        public void addManyOnly(int rowInMany) throws IOException
                        {
                            extra.add(rowInMany, false);
                        }
                    };
                    few.compareExtras(many, sstable == null ? null : sstable.get(), sink, work, this::isOver);
                    extra.finish();
                    left.decrementAndGet();
                    return;
                }
                int first = start + part * rowsOfPart;
                int last = Math.min(end - first, rowsOfPart) + first;
                Found ofFew = inFew.get(part);
                Found ofMany = inMany.get(part);
                MatchSink sink = new MatchSink()
                {
                    @Override
                    public void add(int rowInFew, int rowInMany, boolean isFewOlder, boolean isManyOlder) throws IOException
                    {
                        ofFew.add(rowInFew, isFewOlder);
                        ofMany.add(rowInMany, isManyOlder);
                    }

                    @Override
                    public void addFewOnly(int rowInFew) throws IOException
                    {
                        ofFew.add(rowInFew, false);
                    }

                    @Override
                    public void addManyOnly(int rowInMany) throws IOException
                    {
                        ofMany.add(rowInMany, false);
                    }
                };
                few.compareRange(many, first, last, sstable == null ? null : sstable.get(), sink, work, this::isOver);
                ofFew.finish();
                ofMany.finish();
                left.decrementAndGet();
            }
            finally
            {
                if (sstable != null)
                    sstable.release();
            }
        }

        private long countOf(S of)
        {
            long count = 0;
            if (of == few)
            {
                for (Found found : inFew)
                    count += found.count;
            }
            else
            {
                for (Found found : inMany)
                    count += found.count;
                if (extraInMany != null)
                    count += extraInMany.count;
            }
            return count;
        }

        private RowList rowsOf(S of)
        {
            if (of == few || extraInMany == null || extraInMany.count == 0)
                return new InSequence(of == few ? inFew : inMany);
            List<RowList> merged = new ArrayList<>(2);
            merged.add(new InSequence(inMany));
            merged.add(new InSequence(Collections.singletonList(extraInMany)));
            return new Reader(merged);
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(inFew);
            FileUtils.closeQuietly(inMany);
            FileUtils.closeQuietly(extraInMany);
        }
    }

    @Nullable
    private final File directory;
    private final String prefix;
    private final Segments<S> segments;
    /** The lock of those that write lists. */
    private final Object writing = new Object();
    private volatile boolean isLoaded;
    private boolean isClosed;
    /** By the keys of both segments. One that shares no rows with several others has one list for these. Guarded by this object. */
    private final Map<String, Map<String, Run>> runs = new HashMap<>();
    /** How many comparisons are going on. Guarded by this object. */
    private int comparing;
    /** The keys of the segments that have gone while the saved lists are read or segments compared. Guarded by this object. */
    private final Set<String> forgotten = new HashSet<>();
    /** The files that were written before the saved lists are read. */
    private final Set<File> written = new HashSet<>();

    /**
     * @param directory {@code null} if there is no place for the lists, in a process that doesn't search
     */
    public SharedRows(@Nullable File directory, TableId table, String index, Segments<S> segments)
    {
        this.directory = directory;
        this.prefix = table.toHexString() + '-' + index + NAME;
        this.segments = segments;
    }

    /** One that stays is deleted at the next start. */
    private static void deleteQuietly(File file)
    {
        try
        {
            file.deleteIfExists();
        }
        catch (RuntimeException | FSError e)
        {
            logger.warn("Can't delete {}", file, e);
        }
    }

    public boolean isUsable()
    {
        return directory != null;
    }

    private static String idOf(String key)
    {
        return key.substring(0, key.indexOf(' '));
    }

    private synchronized boolean isGone(S segment)
    {
        return isClosed || segment.isRemoved() || forgotten.contains(segment.key());
    }

    private File newFile()
    {
        directory.tryCreateDirectories();
        File file = new File(directory, prefix + TimeUUID.Generator.nextTimeUUID() + SUFFIX);
        synchronized (this)
        {
            if (!isLoaded)
                written.add(file);
        }
        return file;
    }

    /**
     * Reads the saved lists once, without the lock that searches need.
     */
    private void load()
    {
        if (isLoaded)
            return;
        synchronized (writing)
        {
            if (isLoaded)
                return;
            Set<String> live = segments.identifiers();
            Set<String> open = new HashSet<>();
            Set<String> identifiers = new HashSet<>();
            for (S segment : segments.open())
            {
                open.add(segment.key());
                identifiers.add(segment.id());
            }
            Map<Run, String> loaded = new LinkedHashMap<>();
            for (File file : files(""))
            {
                Matcher name = NAME_OF_FILE.matcher(file.name());
                if (!file.name().startsWith(prefix))
                {
                    if (name.matches() && !isIndex(name.group(1), name.group(2)))
                        deleteQuietly(file);
                    continue;
                }
                synchronized (this)
                {
                    if (written.contains(file))
                        continue;
                }
                load(file, live, open, identifiers, loaded);
            }
            synchronized (this)
            {
                for (Map.Entry<Run, String> entry : loaded.entrySet())
                {
                    Run run = entry.getKey();
                    run.others.removeAll(forgotten);
                    if (isClosed)
                        run.release();
                    else if (forgotten.contains(entry.getValue()) || run.others.isEmpty())
                        run.drop();
                    else
                        insert(entry.getValue(), run);
                }
                isLoaded = true;
                written.clear();
                clearForgotten();
            }
        }
    }

    /** An index can have gone while the node didn't run. */
    private static boolean isIndex(String table, String index)
    {
        TableMetadata metadata = Schema.instance.getTableMetadata(TableId.fromHexString(table));
        if (metadata == null)
            return false;
        if (SAI_GROUP_INDEX.equals(index))
            return metadata.params.allowMultiColumnBm25() && !metadata.indexes.isEmpty();
        return metadata.indexes.has(index);
    }

    /**
     * Deletes the file if it can't be used or isn't needed.
     *
     * @param live the identifiers of all sstables
     * @param open the keys of the segments that are open
     * @param identifiers of the sstables of these
     */
    private void load(File file, Set<String> live, Set<String> open, Set<String> identifiers, Map<Run, String> loaded)
    {
        try
        {
            SharedRowsFile rows = new SharedRowsFile(file, true);
            Map<SharedRowsFile.RowsOfSegment, Set<String>> used = new LinkedHashMap<>();
            boolean canBeOpened = false;
            for (SharedRowsFile.RowsOfSegment list : rows.lists())
            {
                List<String> names = list.names();
                Set<String> others = new HashSet<>(names);
                others.retainAll(open);
                boolean isOpen = !names.isEmpty() && others.remove(names.get(0));
                if (isOpen && !others.isEmpty())
                    used.put(list, others);
                // the segment can be opened later
                canBeOpened |= !names.isEmpty() && live.contains(idOf(names.get(0))) && !identifiers.contains(idOf(names.get(0)));
            }
            Written written = new Written(file, rows, used.size());
            for (Map.Entry<SharedRowsFile.RowsOfSegment, Set<String>> list : used.entrySet())
                loaded.put(new Run(list.getValue(), written, list.getKey()), list.getKey().names().get(0));
            if (!used.isEmpty())
                return;
            rows.close();
            if (canBeOpened)
                return;
        }
        catch (OtherVersionException e)
        {
            logger.debug("{}, so the rows of its SSTable are compared again", e.getMessage());
        }
        catch (IOException | RuntimeException | FSError e)
        {
            logger.warn("Can't use {}, so the rows of its SSTable are compared again", file, e);
        }
        deleteQuietly(file);
    }

    /**
     * @return how many rows of the segments have a part in another one, about
     */
    public synchronized long count()
    {
        long count = 0;
        for (Map<String, Run> ofSegment : runs.values())
        {
            for (Run run : ofSegment.values())
                count += run.count;
        }
        return count;
    }

    private void insert(String key, Run run)
    {
        Map<String, Run> ofSegment = runs.computeIfAbsent(key, any -> new HashMap<>());
        for (String other : run.others)
        {
            // two threads can have compared the same ones
            Run before = ofSegment.put(other, run);
            if (before != null)
                leaveOut(before, other);
        }
    }

    private void leaveOut(Run run, String other)
    {
        if (run.others.remove(other) && run.others.isEmpty())
            run.drop();
    }

    /**
     * @return {@code null} if two of the segments weren't compared yet, or the saved lists weren't read
     */
    @Nullable
    public synchronized View view(List<S> segments)
    {
        if (isClosed)
            return null;
        View view = new View();
        if (segments.size() < 2)
            return view;
        if (!isLoaded || !missing(segments, true).isEmpty())
            return null;
        Set<String> keys = new HashSet<>();
        for (S segment : segments)
            keys.add(segment.key());
        for (S segment : segments)
        {
            Map<String, Run> ofSegment = new HashMap<>(runs.getOrDefault(segment.key(), Collections.emptyMap()));
            // a flush or an import can have compared newer segments already, which a search with these ones doesn't have
            ofSegment.keySet().retainAll(keys);
            ofSegment.values().removeIf(run -> run.count == 0);
            for (Run run : ofSegment.values())
                run.references.incrementAndGet();
            view.runs.put(segment, ofSegment);
        }
        return view;
    }

    /**
     * @param onlyFirst whether one pair is enough
     * @return for each segment those that it has to be compared with, each pair once
     */
    private synchronized Map<S, List<S>> missing(List<S> segments, boolean onlyFirst)
    {
        Map<S, List<S>> missing = new IdentityHashMap<>();
        List<S> byToken = new ArrayList<>(segments);
        byToken.sort(Comparator.comparingLong(Source::firstToken));
        for (int i = 0; i < byToken.size(); i++)
        {
            S segment = byToken.get(i);
            for (int j = i + 1; j < byToken.size() && byToken.get(j).firstToken() <= segment.lastToken(); j++)
            {
                if (!segment.overlaps(byToken.get(j)) || areCompared(segment, byToken.get(j)))
                    continue;
                missing.computeIfAbsent(segment, key -> new ArrayList<>()).add(byToken.get(j));
                if (onlyFirst)
                    return missing;
            }
        }
        return missing;
    }

    /** That symmetric segments share no rows is known from one of them, otherwise each has a list. */
    private synchronized boolean areCompared(S segment, S other)
    {
        Run ofSegment = with(segment.key(), other.key());
        Run ofOther = with(other.key(), segment.key());
        if (segment.hasExtraComparisons(other) || other.hasExtraComparisons(segment))
            return ofSegment != null && ofOther != null;
        if (ofSegment != null && ofSegment.count == 0)
            return true;
        return ofOther != null && (ofOther.count == 0 || ofSegment != null);
    }

    @Nullable
    private Run with(String key, String other)
    {
        return runs.getOrDefault(key, Collections.emptyMap()).get(other);
    }

    /**
     * Loads the saved lists if that wasn't done yet.
     *
     * @return whether all segments are compared with each other
     */
    public boolean areCompared(List<S> segments)
    {
        load();
        return missing(segments, true).isEmpty();
    }

    /**
     * @return whether all segments are compared with each other, as far as that is known without the saved lists
     */
    boolean isNothingMissing(List<S> segments)
    {
        return segments.size() < 2 || isLoaded && missing(segments, true).isEmpty();
    }

    /**
     * Compares all segments with each other that weren't yet. What is done stays so if it is stopped.
     */
    public void compareAll(List<S> segments, SearchLimit work) throws IOException
    {
        boolean isFirst = !isLoaded;
        if (isFirst)
            load();
        Map<S, List<S>> missing = missing(segments, false);
        if (missing.isEmpty())
            return;
        if (!isUsable())
            throw new IOException("There is no directory for saved caches");
        if (isFirst)
            logger.info("Comparing the rows of {} SSTables, for which there are no lists {}* in {}. Searches on this node wait for it", missing.size(), prefix, directory);
        for (Map.Entry<S, List<S>> ofSegment : missing.entrySet())
            compare(ofSegment.getKey(), ofSegment.getValue(), work);
    }

    /**
     * Compares a segment with others. Several threads can do that, also with the same ones, as a list that is there twice does no harm.
     *
     * @param work can be called by several threads
     */
    public void compare(S segment, Collection<S> others, SearchLimit work) throws IOException
    {
        if (segment.rowCount() == 0 && !anyHasExtraComparisons(segment, others))
            return;
        synchronized (this)
        {
            comparing++;
        }
        List<Comparison> comparisons = new ArrayList<>();
        try
        {
            int parts = 0;
            for (S other : others)
            {
                if (!other.overlaps(segment) || areCompared(segment, other))
                    continue;
                Comparison comparison = new Comparison(segment, other);
                comparisons.add(comparison);
                parts += comparison.parts();
            }
            for (Comparison comparison : comparisons)
                comparison.prepare(MAX_FOUND_IN_MEMORY / (2 * Math.max(1, parts)));
            Throwable failure = compareInParallel(comparisons, work);
            addAll(segment, comparisons);
            if (failure != null)
            {
                Throwables.propagateIfPossible(failure, IOException.class);
                throw new IOException(failure);
            }
        }
        catch (CorruptSSTableException e)
        {
            segment.checkDamage();
            for (S other : others)
                other.checkDamage();
            throw e;
        }
        finally
        {
            FileUtils.closeQuietly(comparisons);
            synchronized (this)
            {
                comparing--;
                clearForgotten();
            }
        }
    }

    private boolean anyHasExtraComparisons(S segment, Collection<S> others)
    {
        for (S other : others)
        {
            if (segment.hasExtraComparisons(other) || other.hasExtraComparisons(segment))
                return true;
        }
        return false;
    }

    private void clearForgotten()
    {
        if (comparing == 0 && isLoaded)
            forgotten.clear();
    }

    /**
     * @return the first failure
     */
    @Nullable
    private Throwable compareInParallel(List<Comparison> comparisons, SearchLimit work)
    {
        List<Comparison> comparisonOfPart = new ArrayList<>();
        IntArrayList numbers = new IntArrayList();
        for (Comparison comparison : comparisons)
        {
            int partCount = comparison.inFew.size() + (comparison.hasExtra ? 1 : 0);
            for (int part = 0; part < partCount; part++)
            {
                comparisonOfPart.add(comparison);
                numbers.add(part);
            }
        }
        AtomicInteger next = new AtomicInteger();
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Runnable worker = () -> {
            for (int i = next.getAndIncrement(); i < comparisonOfPart.size() && failure.get() == null; i = next.getAndIncrement())
            {
                try
                {
                    comparisonOfPart.get(i).compare(numbers.get(i), work);
                }
                catch (Throwable t)
                {
                    failure.compareAndSet(null, t);
                }
            }
        };
        List<Future<?>> helpers = new ArrayList<>();
        for (int i = Math.min(comparisonOfPart.size() - 1, comparer.getMaximumPoolSize()); i > 0; i--)
            helpers.add(comparer.submit(worker));
        worker.run();
        // this can be one of the same threads, so it doesn't wait for one that hasn't begun
        for (Future<?> helper : helpers)
        {
            if (!helper.cancel(false))
                helper.syncUninterruptibly();
        }
        return failure.get();
    }

    /**
     * Writes the lists without the lock that searches need.
     */
    private void addAll(S segment, List<Comparison> comparisons) throws IOException
    {
        List<Comparison> done = new ArrayList<>(comparisons);
        done.removeIf(comparison -> !comparison.isDone());
        if (done.isEmpty())
            return;
        File file = newFile();
        SharedRowsFile written;
        try
        {
            try (SharedRowsFile.Writer writer = new SharedRowsFile.Writer(file))
            {
                List<String> notSharing = new ArrayList<>();
                notSharing.add(segment.key());
                for (Comparison comparison : done)
                {
                    S other = comparison.other;
                    boolean isEmpty = comparison.countOf(segment) == 0;
                    if (isEmpty)
                        notSharing.add(other.key());
                    else
                        write(writer, comparison, segment, other);
                    // if both share no rows, one of them tells
                    if (!isEmpty || comparison.countOf(other) > 0 || comparison.hasExtra || segment.hasExtraComparisons(other) || other.hasExtraComparisons(segment))
                        write(writer, comparison, other, segment);
                }
                if (notSharing.size() > 1)
                    writer.endList(notSharing);
                writer.finish();
            }
            written = new SharedRowsFile(file, false);
        }
        catch (IOException | RuntimeException | FSError e)
        {
            deleteQuietly(file);
            throw e;
        }
        synchronized (this)
        {
            Written ofAll = new Written(file, written, written.lists().size());
            Map<String, S> byKey = new HashMap<>();
            byKey.put(segment.key(), segment);
            for (Comparison comparison : done)
                byKey.put(comparison.other.key(), comparison.other);
            for (SharedRowsFile.RowsOfSegment list : written.lists())
            {
                String key = list.names().get(0);
                Set<String> others = new HashSet<>(list.names().subList(1, list.names().size()));
                // some can have gone since then
                others.removeIf(other -> isGone(byKey.get(other)));
                Run run = new Run(others, ofAll, list);
                if (others.isEmpty() || isGone(byKey.get(key)))
                    run.drop();
                else
                    insert(key, run);
            }
        }
    }

    private void write(SharedRowsFile.Writer writer, Comparison comparison, S segment, S other) throws IOException
    {
        try (RowList rows = comparison.rowsOf(segment))
        {
            for (int row = rows.firstFrom(0); row != DocIdSetIterator.NO_MORE_DOCS; row = rows.firstFrom(row + 1))
                writer.add(row, rows.isOlder());
        }
        writer.endList(List.of(segment.key(), other.key()));
    }

    /**
     * Called when an sstable leaves the table or its segment is built again.
     */
    public synchronized void forget(S segment)
    {
        String key = segment.key();
        if (!isLoaded || comparing > 0)
            forgotten.add(key);
        Map<String, Run> gone = runs.remove(key);
        if (gone != null)
            gone.forEach((other, run) -> leaveOut(run, other));
        for (Map<String, Run> ofSegment : runs.values())
        {
            Run run = ofSegment.remove(key);
            if (run != null)
                leaveOut(run, key);
        }
    }

    /**
     * Called when the index is dropped, after these are closed. Searches that still use the lists have them open.
     */
    public void delete()
    {
        for (File file : files(prefix))
            deleteQuietly(file);
    }

    private File[] files(String start)
    {
        if (directory == null || !directory.exists())
            return new File[0];
        File[] files = directory.tryList((dir, name) -> name.startsWith(start) && name.contains(NAME) && name.endsWith(SUFFIX));
        return files == null ? new File[0] : files;
    }

    @Override
    public synchronized void close()
    {
        for (Map<String, Run> ofSegment : runs.values())
            new HashSet<>(ofSegment.values()).forEach(Run::release);
        runs.clear();
        isClosed = true;
    }
}
