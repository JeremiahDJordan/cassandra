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
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.annotation.Nullable;

import com.carrotsearch.hppc.IntArrayList;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Throwables;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.LocalAwareExecutorPlus;
import org.apache.cassandra.concurrent.SharedExecutorPool;
import org.apache.cassandra.db.BufferDecoratedKey;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.json.RowKeysReader;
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

/**
 * For an index whose documents are parts of rows: which rows of a segment another one has a part of as well. Each segment has a few lists of them, with the segments that
 * they were compared with. A list can have a row too many, as when the other segment is gone, which only costs a read of that row.
 * <p>
 * The lists belong to this node, not to the sstables, which other nodes can have as well, so they are with the saved caches. One that is missing is made again.
 */
final class SharedRows implements Closeable
{
    private static final Logger logger = LoggerFactory.getLogger(SharedRows.class);
    private static final String NAME = "-SharedRows-";
    private static final String SUFFIX = ".rows";
    private static final Pattern NAME_OF_FILE = Pattern.compile("([0-9a-f]{32})-(.+)" + NAME + ".*");
    /** A new list takes the last one of the segment in as long as that isn't so many times as long, so that there are few, and each row is written a few times. */
    private static final int GROWTH = 4;
    private static final int ROWS_BETWEEN_CHECKS = 1024;
    /** What one thread compares at once. */
    @VisibleForTesting
    static volatile int rowsOfAPart = 1 << 18;
    private static final int MAX_PARTS = 64;
    /** That the parts of a comparison have in memory together, before they are written. */
    private static final int MAX_FOUND_IN_MEMORY = 1 << 20;
    /** Few, as each reads the keys of many rows. */
    static final LocalAwareExecutorPlus comparer = SharedExecutorPool.SHARED.newExecutor(Math.max(1, FBUtilities.getAvailableProcessors() / 4), "internal", "JsonIndexComparison");

    /**
     * What this needs of the segments of the table.
     */
    interface Segments
    {
        /** @return the identifiers of the sstables of the table */
        Set<String> identifiers();

        /** @return the open segments, also those of sstables that aren't in the table yet */
        Collection<SSTableSegment> open();

        /** @return the sstable of the segment for its bloom filter, {@code null} if it isn't in the table yet */
        @Nullable
        Ref<SSTableReader> sstable(SSTableSegment segment);
    }

    /**
     * Rows in ascending order, for one thread.
     */
    interface RowList extends Closeable
    {
        /**
         * @param row not less than the last one
         * @return the first row of the list that isn't less, or {@link DocIdSetIterator#NO_MORE_DOCS}
         */
        int firstFrom(int row) throws IOException;

        @Override
        void close();
    }

    /**
     * One list. Closed, and deleted if it isn't wanted any more, when the last user has released it.
     */
    private final class Run
    {
        /** The keys of the segments that it was compared with and that are still there. Guarded by the lists. */
        private final Set<String> others;
        private final int count;
        private final File file;
        /** {@code null} if there are no rows. */
        @Nullable
        private final SharedRowsFile rows;
        private final AtomicInteger references = new AtomicInteger(1);
        private volatile boolean isNeeded = true;

        private Run(Set<String> others, File file, SharedRowsFile rows)
        {
            this.others = others;
            this.file = file;
            this.count = rows.count();
            this.rows = count > 0 ? rows : null;
            if (count == 0)
                rows.close();
        }

        private void release()
        {
            if (references.decrementAndGet() > 0)
                return;
            FileUtils.closeQuietly(rows);
            if (!isNeeded)
                deleteQuietly(file);
        }

        private void drop()
        {
            isNeeded = false;
            release();
        }
    }

    private static final Run[] NO_RUNS = new Run[0];

    /**
     * The lists of some segments.
     */
    final class View implements Closeable
    {
        private final Map<SSTableSegment, Run[]> runs = new IdentityHashMap<>();

        /**
         * @return whether no other segment has a part of any row
         */
        boolean isEmpty(SSTableSegment segment)
        {
            return count(segment) == 0;
        }

        /**
         * @return how many rows other segments have a part of at most
         */
        long count(SSTableSegment segment)
        {
            long count = 0;
            for (Run run : runs.getOrDefault(segment, NO_RUNS))
                count += run.count;
            return count;
        }

        Reader open(SSTableSegment segment)
        {
            List<RowList> lists = new ArrayList<>();
            try
            {
                for (Run run : runs.get(segment))
                {
                    if (run.count > 0)
                        lists.add(run.rows.open());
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
            for (Run[] ofSegment : runs.values())
            {
                for (Run run : ofSegment)
                    run.release();
            }
        }
    }

    /**
     * Several lists as one.
     */
    static final class Reader implements RowList
    {
        private final List<RowList> lists;

        private Reader(List<RowList> lists)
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
        @Nullable
        private File file;
        @Nullable
        private SharedRowsFile.Writer writer;

        private Found(int maxInMemory)
        {
            this.maxInMemory = maxInMemory;
        }

        private void add(int row) throws IOException
        {
            count++;
            if (writer == null && rows.size() < maxInMemory)
            {
                rows.add(row);
                return;
            }
            if (writer == null)
            {
                file = newFile();
                writer = new SharedRowsFile.Writer(file);
                for (int i = 0; i < rows.size(); i++)
                    writer.add(rows.get(i));
                rows = new IntArrayList();
            }
            writer.add(row);
        }

        private void finish() throws IOException
        {
            if (writer == null)
                return;
            writer.finish(Collections.emptyList());
            writer.close();
            writer = null;
        }

        private RowList open() throws IOException
        {
            if (file == null)
                return new InMemory(rows);
            SharedRowsFile written = new SharedRowsFile(file, false);
            SharedRowsFile.Rows list = written.open();
            return new RowList()
            {
                @Override
                public int firstFrom(int row) throws IOException
                {
                    return list.firstFrom(row);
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
        private int position;

        private InMemory(IntArrayList rows)
        {
            this.rows = rows;
        }

        @Override
        public int firstFrom(int row)
        {
            while (position < rows.size() && rows.get(position) < row)
                position++;
            return position < rows.size() ? rows.get(position) : DocIdSetIterator.NO_MORE_DOCS;
        }

        @Override
        public void close()
        {
        }
    }

    /**
     * What the parts of a comparison have found, one after the other.
     */
    private static final class InSequence implements RowList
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
        private final SSTableSegment segment;
        private final SSTableSegment other;
        private final SSTableSegment few;
        private final SSTableSegment many;
        private final int start;
        private final int end;
        private final int rowsOfPart;
        private final AtomicInteger left;
        private final List<Found> inFew = new ArrayList<>();
        private final List<Found> inMany = new ArrayList<>();

        private Comparison(SSTableSegment segment, SSTableSegment other) throws IOException
        {
            this.segment = segment;
            this.other = other;
            boolean isSmaller = segment.keys.rowCount() < other.keys.rowCount();
            few = isSmaller ? segment : other;
            many = isSmaller ? other : segment;
            try (RowKeysReader.Cursor rows = few.keys.cursor())
            {
                start = rows.firstRowWithin(many.keys);
                end = rows.endRowWithin(many.keys);
            }
            int size = Math.max(0, end - start);
            rowsOfPart = Math.max(rowsOfAPart, size / MAX_PARTS + 1);
            left = new AtomicInteger((int) ((size + rowsOfPart - 1L) / rowsOfPart));
        }

        private int parts()
        {
            return left.get();
        }

        private void prepare(int maxInMemory)
        {
            for (int i = left.get(); i > 0; i--)
            {
                inFew.add(new Found(maxInMemory));
                inMany.add(new Found(maxInMemory));
            }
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
            int first = start + part * rowsOfPart;
            int last = Math.min(end - first, rowsOfPart) + first;
            Found ofFew = inFew.get(part);
            Found ofMany = inMany.get(part);
            Ref<SSTableReader> sstable = segments.sstable(many);
            try (RowKeysReader scan = few.keys.copyForMerge();
                 RowKeysReader.Cursor rows = scan.cursor();
                 RowKeysReader.Cursor found = many.keys.cursor())
            {
                for (int row = first; row < last; row++)
                {
                    if ((row - first & ROWS_BETWEEN_CHECKS - 1) == 0)
                    {
                        work.spend(ROWS_BETWEEN_CHECKS * SearchSteps.ROW_TESTED);
                        if (isOver())
                            return;
                    }
                    rows.seekRow(row);
                    // most rows aren't in the other one, for which a page of keys would be read each time
                    if (sstable != null && !sstable.get().mayContainAssumingKeyIsInRange(new BufferDecoratedKey(new Murmur3Partitioner.LongToken(rows.token()), rows.key())))
                        continue;
                    int rowInMany = found.find(rows);
                    if (rowInMany < 0)
                        continue;
                    ofFew.add(row);
                    ofMany.add(rowInMany);
                }
                ofFew.finish();
                ofMany.finish();
                left.decrementAndGet();
            }
            catch (CorruptSSTableException e)
            {
                segment.checkDamage();
                other.checkDamage();
                throw e;
            }
            finally
            {
                if (sstable != null)
                    sstable.release();
            }
        }

        private long count()
        {
            long count = 0;
            for (Found found : inFew)
                count += found.count;
            return count;
        }

        private RowList rowsOf(SSTableSegment of)
        {
            return new InSequence(of == few ? inFew : inMany);
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(inFew);
            FileUtils.closeQuietly(inMany);
        }
    }

    @Nullable
    private final File directory;
    private final String prefix;
    private final Segments segments;
    /** The lock of those that write lists. */
    private final Object writing = new Object();
    private volatile boolean isLoaded;
    private boolean isClosed;
    /** By the key of the segment, the longest list first. Guarded by this object, the lists aren't changed. */
    private final Map<String, List<Run>> runs = new HashMap<>();
    /** How many comparisons are going on. Guarded by this object. */
    private int comparing;
    /** The keys of the segments that have gone while the saved lists are read or segments compared. Guarded by this object. */
    private final Set<String> forgotten = new HashSet<>();
    /** The files that were written before the saved lists are read. */
    private final Set<File> written = new HashSet<>();

    /**
     * @param directory {@code null} if there is no place for the lists, in a process that doesn't search
     */
    SharedRows(@Nullable File directory, TableId table, String index, Segments segments)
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

    boolean isUsable()
    {
        return directory != null;
    }

    private static String idOf(String key)
    {
        return key.substring(0, key.indexOf(' '));
    }

    private synchronized boolean isGone(SSTableSegment segment)
    {
        return isClosed || segment.isRemoved || forgotten.contains(segment.key());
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
        synchronized (writing)
        {
            if (isLoaded)
                return;
            Set<String> live = segments.identifiers();
            Set<String> open = new HashSet<>();
            Set<String> identifiers = new HashSet<>();
            for (SSTableSegment segment : segments.open())
            {
                open.add(segment.key());
                identifiers.add(segment.id());
            }
            Map<Run, String> loaded = new IdentityHashMap<>();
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
        return metadata != null && metadata.indexes.has(index);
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
        SharedRowsFile rows = null;
        try
        {
            rows = new SharedRowsFile(file, true);
            List<String> names = rows.names();
            Set<String> others = new HashSet<>(names);
            others.retainAll(open);
            boolean isOpen = !names.isEmpty() && others.remove(names.get(0));
            if (isOpen && !others.isEmpty())
            {
                loaded.put(new Run(others, file, rows), names.get(0));
                return;
            }
            rows.close();
            // the segment can be opened later
            if (!names.isEmpty() && live.contains(idOf(names.get(0))) && !identifiers.contains(idOf(names.get(0))))
                return;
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
    synchronized long count()
    {
        long count = 0;
        for (List<Run> ofSegment : runs.values())
        {
            for (Run run : ofSegment)
                count += run.count;
        }
        return count;
    }

    private void insert(String key, Run run)
    {
        List<Run> ofSegment = new ArrayList<>(runs.getOrDefault(key, Collections.emptyList()));
        ofSegment.add(run);
        ofSegment.sort((left, right) -> Integer.compare(right.count, left.count));
        runs.put(key, ofSegment);
    }

    /**
     * @return {@code null} if two of the segments weren't compared yet, or the saved lists weren't read
     */
    @Nullable
    synchronized View view(List<SSTableSegment> segments)
    {
        if (isClosed)
            return null;
        View view = new View();
        if (segments.size() < 2)
            return view;
        if (!isLoaded || !missing(segments, true).isEmpty())
            return null;
        for (SSTableSegment segment : segments)
        {
            Run[] ofSegment = runs.getOrDefault(segment.key(), Collections.emptyList()).toArray(NO_RUNS);
            for (Run run : ofSegment)
                run.references.incrementAndGet();
            view.runs.put(segment, ofSegment);
        }
        return view;
    }

    /**
     * @param onlyFirst whether one pair is enough
     * @return for each segment those that it has to be compared with, each pair once
     */
    private synchronized Map<SSTableSegment, List<SSTableSegment>> missing(List<SSTableSegment> segments, boolean onlyFirst)
    {
        Map<SSTableSegment, List<SSTableSegment>> missing = new IdentityHashMap<>();
        List<SSTableSegment> byToken = new ArrayList<>(segments);
        byToken.sort(Comparator.comparingLong(SSTableSegment::firstToken));
        for (int i = 0; i < byToken.size(); i++)
        {
            SSTableSegment segment = byToken.get(i);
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

    /** That they share no rows is known from one of them, otherwise each has a list. */
    private synchronized boolean areCompared(SSTableSegment segment, SSTableSegment other)
    {
        Run ofSegment = with(segment.key(), other.key());
        if (ofSegment != null && ofSegment.count == 0)
            return true;
        Run ofOther = with(other.key(), segment.key());
        return ofOther != null && (ofOther.count == 0 || ofSegment != null);
    }

    @Nullable
    private Run with(String key, String other)
    {
        for (Run run : runs.getOrDefault(key, Collections.emptyList()))
        {
            if (run.others.contains(other))
                return run;
        }
        return null;
    }

    /**
     * Loads the saved lists if that wasn't done yet.
     *
     * @return whether all segments are compared with each other
     */
    boolean areCompared(List<SSTableSegment> segments)
    {
        load();
        return missing(segments, true).isEmpty();
    }

    /**
     * Compares all segments with each other that weren't yet. What is done stays so if it is stopped.
     */
    void compareAll(List<SSTableSegment> segments, SearchLimit work) throws IOException
    {
        boolean isFirst = !isLoaded;
        if (isFirst)
            load();
        Map<SSTableSegment, List<SSTableSegment>> missing = missing(segments, false);
        if (missing.isEmpty())
            return;
        if (!isUsable())
            throw new IOException("There is no directory for saved caches");
        if (isFirst)
            logger.info("Comparing the rows of {} SSTables, for which there are no lists {}* in {}. Searches on this node wait for it", missing.size(), prefix, directory);
        for (Map.Entry<SSTableSegment, List<SSTableSegment>> ofSegment : missing.entrySet())
            compare(ofSegment.getKey(), ofSegment.getValue(), work);
    }

    /**
     * Compares a segment with others. Several threads can do that, also with the same ones, as a list that is there twice does no harm.
     *
     * @param work can be called by several threads
     */
    void compare(SSTableSegment segment, Collection<SSTableSegment> others, SearchLimit work) throws IOException
    {
        if (segment.keys.isEmpty())
            return;
        synchronized (this)
        {
            comparing++;
        }
        List<Comparison> comparisons = new ArrayList<>();
        try
        {
            int parts = 0;
            for (SSTableSegment other : others)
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

    private void clearForgotten()
    {
        if (comparing == 0 && isLoaded)
            forgotten.clear();
    }

    /**
     * @return the first failure
     */
    @Nullable
    private static Throwable compareInParallel(List<Comparison> comparisons, SearchLimit work)
    {
        List<Comparison> comparisonOfPart = new ArrayList<>();
        IntArrayList numbers = new IntArrayList();
        for (Comparison comparison : comparisons)
        {
            for (int part = 0; part < comparison.inFew.size(); part++)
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

    private void addAll(SSTableSegment segment, List<Comparison> comparisons) throws IOException
    {
        List<SSTableSegment> sharing = new ArrayList<>();
        List<SSTableSegment> notSharing = new ArrayList<>();
        List<RowList> lists = new ArrayList<>();
        long count = 0;
        for (Comparison comparison : comparisons)
        {
            if (!comparison.isDone())
                continue;
            long shared = comparison.count();
            if (shared == 0)
            {
                notSharing.add(comparison.other);
                continue;
            }
            add(comparison.other, Collections.singletonList(segment), Collections.singletonList(comparison.rowsOf(comparison.other)), shared);
            sharing.add(comparison.other);
            lists.add(comparison.rowsOf(segment));
            count += shared;
        }
        if (!sharing.isEmpty())
            add(segment, sharing, lists, count);
        if (!notSharing.isEmpty())
            add(segment, notSharing, Collections.emptyList(), 0);
    }

    /**
     * Writes a list without the lock that searches need.
     *
     * @param count of the rows of all lists, 0 if the segments share none
     */
    private void add(SSTableSegment segment, List<SSTableSegment> compared, List<RowList> lists, long count) throws IOException
    {
        synchronized (writing)
        {
            String key = segment.key();
            Set<String> others = new HashSet<>();
            List<Run> merged = new ArrayList<>();
            synchronized (this)
            {
                if (isGone(segment))
                    return;
                List<Run> ofSegment = runs.getOrDefault(key, Collections.emptyList());
                long all = count;
                for (int i = ofSegment.size() - 1; i >= 0 && ofSegment.get(i).count <= GROWTH * all; i--)
                {
                    Run last = ofSegment.get(i);
                    // those without rows stay among themselves
                    if (last.count == 0 && count > 0)
                        continue;
                    last.references.incrementAndGet();
                    merged.add(last);
                    all += last.count;
                    others.addAll(last.others);
                }
            }
            for (SSTableSegment other : compared)
                others.add(other.key());

            Run added;
            try
            {
                added = write(key, others, lists, merged);
            }
            finally
            {
                merged.forEach(Run::release);
            }
            synchronized (this)
            {
                if (isGone(segment))
                {
                    added.drop();
                    return;
                }
                // some can have gone since then
                added.others.clear();
                for (SSTableSegment other : compared)
                {
                    if (!isGone(other))
                        added.others.add(other.key());
                }
                List<Run> kept = new ArrayList<>(runs.getOrDefault(key, Collections.emptyList()));
                for (Run run : merged)
                {
                    if (!kept.remove(run))
                        continue;
                    added.others.addAll(run.others);
                    run.drop();
                }
                runs.put(key, kept);
                if (added.others.isEmpty())
                    added.drop();
                else
                    insert(key, added);
            }
        }
    }

    private Run write(String key, Set<String> others, List<RowList> lists, List<Run> merged) throws IOException
    {
        List<String> names = new ArrayList<>();
        names.add(key);
        names.addAll(others);
        File file = newFile();
        List<RowList> all = new ArrayList<>(lists);
        try (SharedRowsFile.Writer writer = new SharedRowsFile.Writer(file); Reader rows = new Reader(all))
        {
            for (Run run : merged)
            {
                if (run.count > 0)
                    all.add(run.rows.open());
            }
            for (int row = rows.firstFrom(0); row != DocIdSetIterator.NO_MORE_DOCS; row = rows.firstFrom(row + 1))
                writer.add(row);
            writer.finish(names);
        }
        catch (IOException | RuntimeException | FSError e)
        {
            deleteQuietly(file);
            throw e;
        }
        try
        {
            return new Run(others, file, new SharedRowsFile(file, false));
        }
        catch (IOException | RuntimeException | FSError e)
        {
            deleteQuietly(file);
            throw e;
        }
    }

    /**
     * Called when an sstable leaves the table or its segment is built again.
     */
    synchronized void forget(SSTableSegment segment)
    {
        String key = segment.key();
        if (!isLoaded || comparing > 0)
            forgotten.add(key);
        for (Run run : runs.getOrDefault(key, Collections.emptyList()))
            run.drop();
        runs.remove(key);
        for (Map.Entry<String, List<Run>> ofSegment : runs.entrySet())
        {
            List<Run> kept = new ArrayList<>();
            for (Run run : ofSegment.getValue())
            {
                // one with others that are still there stays as it is, with some rows too many
                if (run.others.remove(key) && run.others.isEmpty())
                    run.drop();
                else
                    kept.add(run);
            }
            ofSegment.setValue(kept);
        }
    }

    /**
     * Called when the index is dropped, after these are closed. Searches that still use the lists have them open.
     */
    void delete()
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
        for (List<Run> ofSegment : runs.values())
            ofSegment.forEach(Run::release);
        runs.clear();
        isClosed = true;
    }
}
