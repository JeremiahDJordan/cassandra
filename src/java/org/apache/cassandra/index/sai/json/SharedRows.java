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
import java.util.HashMap;
import java.util.HashSet;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import javax.annotation.Nullable;

import com.google.common.collect.HashMultiset;
import com.google.common.collect.Multiset;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.disk.json.RowKeysReader;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.utils.TimeUUID;
import org.apache.lucene.search.DocIdSetIterator;
import org.apache.lucene.util.BitSetIterator;
import org.apache.lucene.util.SparseFixedBitSet;

/**
 * For an index whose documents are parts of rows: which rows of a segment another one has a part of as well. Each segment has a few lists of them, with the segments that
 * they were compared with. A list can have a row too many, as when the other segment is gone, which only costs a read of that row.
 * <p>
 * The lists belong to this node, not to the sstables, which other nodes can have as well, so they are with the saved caches. One that is missing is made again.
 */
final class SharedRows implements Closeable
{
    private static final Logger logger = LoggerFactory.getLogger(SharedRows.class);
    private static final String SUFFIX = ".rows";
    /** A new list takes the last one of the segment in as long as that isn't so many times as long, so that there are few, and each row is written a few times. */
    private static final int GROWTH = 4;
    private static final int ROWS_BETWEEN_CHECKS = 1024;

    /**
     * One list. Closed, and deleted if it isn't wanted any more, when the last user has released it.
     */
    private final class Run
    {
        /** The keys of the segments that it was compared with. */
        private final Set<String> others;
        private final int count;
        private final File file;
        private final SharedRowsFile rows;
        private final String name;
        private final AtomicInteger references = new AtomicInteger(1);
        private volatile boolean isNeeded = true;

        private Run(Set<String> others, int count, File file, SharedRowsFile rows, String name)
        {
            this.others = others;
            this.count = count;
            this.file = file;
            this.rows = rows;
            this.name = name;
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
     * The lists of all segments of a snapshot.
     */
    final class View implements Closeable
    {
        private final Map<SSTableSegment, Run[]> runs = new IdentityHashMap<>();

        /**
         * @return whether another segment has a part of any row
         */
        boolean isEmpty(SSTableSegment segment)
        {
            // one without rows isn't there
            for (Run run : runs.getOrDefault(segment, NO_RUNS))
            {
                if (run.count > 0)
                    return false;
            }
            return true;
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

        Reader open(SSTableSegment segment) throws IOException
        {
            Reader reader = new Reader();
            try
            {
                for (Run run : runs.get(segment))
                {
                    if (run.count > 0)
                        reader.lists.add(run.rows.open(run.name));
                }
                return reader;
            }
            catch (IOException | RuntimeException | FSError e)
            {
                reader.close();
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
     * All lists of a segment as one, for one thread. It is asked for ascending rows.
     */
    static final class Reader implements Closeable
    {
        private final List<SharedRowsFile.Rows> lists = new ArrayList<>();

        boolean contains(int row) throws IOException
        {
            for (SharedRowsFile.Rows list : lists)
            {
                if (list.contains(row))
                    return true;
            }
            return false;
        }

        /**
         * @return the first shared row that isn't less, or {@link DocIdSetIterator#NO_MORE_DOCS}
         */
        int firstFrom(int row) throws IOException
        {
            int first = DocIdSetIterator.NO_MORE_DOCS;
            for (SharedRowsFile.Rows list : lists)
                first = Math.min(first, list.firstFrom(row));
            return first;
        }

        @Override
        public void close()
        {
            FileUtils.closeQuietly(lists);
        }
    }

    /**
     * Goes through several lists at the same time.
     */
    private static final class Union extends DocIdSetIterator
    {
        private final List<DocIdSetIterator> lists;
        private int row = -1;

        private Union(List<DocIdSetIterator> lists)
        {
            this.lists = lists;
        }

        @Override
        public int docID()
        {
            return row;
        }

        @Override
        public int nextDoc() throws IOException
        {
            int next = NO_MORE_DOCS;
            for (DocIdSetIterator list : lists)
                next = Math.min(next, list.docID() > row ? list.docID() : list.nextDoc());
            row = next;
            return row;
        }

        @Override
        public int advance(int target)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public long cost()
        {
            return 0;
        }
    }

    @Nullable
    private final File directory;
    private final String prefix;
    private final Supplier<Set<String>> live;
    /** The lock of those that write lists. */
    private final Object writing = new Object();
    private volatile boolean isLoaded;
    private boolean isClosed;
    /** By the key of the segment, the longest list first. Guarded by this object, the lists aren't changed. */
    private final Map<String, List<Run>> runs = new HashMap<>();
    /** The keys of the segments whose own list is written at the end of a comparison that is going on. Guarded by this object. */
    private final Multiset<String> comparing = HashMultiset.create();
    /** The keys of the segments that went before the saved lists were read. Guarded by this object. */
    private final Set<String> forgotten = new HashSet<>();

    /**
     * @param directory {@code null} if there is no place for the lists, in a process that doesn't search
     * @param live gives the identifiers of the sstables of the table
     */
    SharedRows(@Nullable File directory, String prefix, Supplier<Set<String>> live)
    {
        this.directory = directory;
        this.prefix = prefix;
        this.live = live;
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

    /** An identifier of an sstable can be used again, and a segment can be built again. */
    private static String key(SSTableSegment segment)
    {
        return segment.id() + ' ' + Long.toHexString(segment.checksum()) + ' ' + segment.files.indexComponents().buildId();
    }

    private static String idOf(String key)
    {
        return key.substring(0, key.indexOf(' '));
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
            List<Run> loaded = new ArrayList<>();
            Set<String> ids = live.get();
            for (File file : files())
            {
                Run run = load(file, ids);
                if (run == null)
                    deleteQuietly(file);
                else
                    loaded.add(run);
            }
            synchronized (this)
            {
                for (Run run : loaded)
                {
                    String key = run.name.split("\n")[0];
                    run.others.removeAll(forgotten);
                    if (isClosed)
                        run.release();
                    else if (forgotten.contains(key) || run.others.isEmpty())
                        run.drop();
                    else
                        insert(key, run);
                }
                forgotten.clear();
                isLoaded = true;
            }
        }
    }

    /**
     * @param ids of the sstables of the table
     * @return {@code null} if the file can't be used or isn't needed
     */
    @Nullable
    private Run load(File file, Set<String> ids)
    {
        SharedRowsFile rows = null;
        try
        {
            rows = new SharedRowsFile(file);
            String name = rows.names().iterator().next();
            String[] keys = name.split("\n");
            Set<String> others = new HashSet<>();
            for (int i = 1; i < keys.length; i++)
            {
                if (ids.contains(idOf(keys[i])))
                    others.add(keys[i]);
            }
            if (ids.contains(idOf(keys[0])) && !others.isEmpty())
            {
                try (SharedRowsFile.Rows list = rows.open(name))
                {
                    return new Run(others, list.count(), file, rows, name);
                }
            }
        }
        catch (IOException | RuntimeException | FSError e)
        {
            logger.warn("Can't use {}, so the rows of its SSTable are compared again", file, e);
        }
        FileUtils.closeQuietly(rows);
        return null;
    }

    private void insert(String key, Run run)
    {
        List<Run> ofSegment = new ArrayList<>(runs.getOrDefault(key, Collections.emptyList()));
        ofSegment.add(run);
        ofSegment.sort((left, right) -> Integer.compare(right.count, left.count));
        runs.put(key, ofSegment);
    }

    /**
     * @return whether the segment has lists or gets them
     */
    private boolean isPresent(String key)
    {
        return runs.containsKey(key) || comparing.contains(key);
    }

    private boolean hasPresent(Set<String> keys)
    {
        for (String key : keys)
        {
            if (isPresent(key))
                return true;
        }
        return false;
    }

    private boolean isComparedWith(String key, String other)
    {
        for (Run run : runs.getOrDefault(key, Collections.emptyList()))
        {
            if (run.others.contains(other))
                return true;
        }
        return false;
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
        if (!isLoaded || !missing(segments).isEmpty())
            return null;
        for (SSTableSegment segment : segments)
        {
            Run[] ofSegment = runs.getOrDefault(key(segment), Collections.emptyList()).toArray(new Run[0]);
            for (Run run : ofSegment)
                run.references.incrementAndGet();
            view.runs.put(segment, ofSegment);
        }
        return view;
    }

    /**
     * @return for each segment those that it has to be compared with, each pair once
     */
    private synchronized Map<SSTableSegment, List<SSTableSegment>> missing(List<SSTableSegment> segments)
    {
        Map<SSTableSegment, List<SSTableSegment>> missing = new IdentityHashMap<>();
        for (int i = 0; i < segments.size(); i++)
        {
            for (int j = i + 1; j < segments.size(); j++)
            {
                if (segments.get(i).overlaps(segments.get(j)) && !areCompared(segments.get(i), segments.get(j)))
                    missing.computeIfAbsent(segments.get(i), segment -> new ArrayList<>()).add(segments.get(j));
            }
        }
        return missing;
    }

    private synchronized boolean areCompared(SSTableSegment segment, SSTableSegment other)
    {
        return isComparedWith(key(segment), key(other)) && isComparedWith(key(other), key(segment));
    }

    /**
     * Compares all segments with each other that weren't yet. What is done stays so if it is stopped.
     */
    void compareAll(List<SSTableSegment> segments, SearchLimit work) throws IOException
    {
        load();
        Map<SSTableSegment, List<SSTableSegment>> missing = missing(segments);
        if (!isUsable() && !missing.isEmpty())
            throw new IOException("There is no directory for saved caches");
        for (Map.Entry<SSTableSegment, List<SSTableSegment>> ofSegment : missing.entrySet())
            compare(ofSegment.getKey(), ofSegment.getValue(), work);
    }

    /**
     * Compares a segment with others. Several threads can do that, also with the same ones, as a list that is there twice does no harm.
     */
    void compare(SSTableSegment segment, Collection<SSTableSegment> others, SearchLimit work) throws IOException
    {
        if (segment.keys.isEmpty())
            return;
        load();
        SparseFixedBitSet ofSegment = new SparseFixedBitSet(segment.keys.rowCount());
        List<SSTableSegment> compared = new ArrayList<>();
        String key = key(segment);
        synchronized (this)
        {
            comparing.add(key);
        }
        try
        {
            for (SSTableSegment other : others)
            {
                if (!other.overlaps(segment) || areCompared(segment, other))
                    continue;
                SparseFixedBitSet ofOther = new SparseFixedBitSet(other.keys.rowCount());
                SparseFixedBitSet ofPair = new SparseFixedBitSet(segment.keys.rowCount());
                boolean isSmaller = segment.keys.rowCount() < other.keys.rowCount();
                if (isSmaller)
                    compare(segment, ofPair, other, ofOther, work);
                else
                    compare(other, ofOther, segment, ofPair, work);
                add(other, List.of(segment), ofOther);
                ofSegment.or(new BitSetIterator(ofPair, 0));
                compared.add(other);
            }
        }
        finally
        {
            try
            {
                if (!compared.isEmpty())
                    add(segment, compared, ofSegment);
            }
            finally
            {
                synchronized (this)
                {
                    comparing.remove(key);
                    if (segment.isRemoved)
                        dropWithout(key);
                }
            }
        }
    }

    /**
     * @param few the segment with fewer rows, which are looked for in the other one
     */
    private static void compare(SSTableSegment few, SparseFixedBitSet ofFew, SSTableSegment many, SparseFixedBitSet ofMany, SearchLimit work) throws IOException
    {
        try (RowKeysReader scan = few.keys.copyForMerge();
             RowKeysReader.Cursor rows = scan.cursor();
             RowKeysReader.Cursor found = many.keys.cursor())
        {
            int end = rows.endRowWithin(many.keys);
            for (int row = rows.firstRowWithin(many.keys); row < end; row++)
            {
                if ((row & ROWS_BETWEEN_CHECKS - 1) == 0)
                    work.spend(ROWS_BETWEEN_CHECKS * SearchSteps.ROW_TESTED);
                rows.seekRow(row);
                int other = found.find(rows);
                if (other < 0)
                    continue;
                ofFew.set(row);
                ofMany.set(other);
            }
        }
    }

    /**
     * Writes a list without the lock that searches need.
     */
    private void add(SSTableSegment segment, List<SSTableSegment> compared, SparseFixedBitSet rows) throws IOException
    {
        synchronized (writing)
        {
            String key = key(segment);
            Set<String> others = keysOf(compared);
            Set<String> all = new HashSet<>(others);
            List<Run> merged = new ArrayList<>();
            synchronized (this)
            {
                if (isClosed || segment.isRemoved)
                    return;
                List<Run> ofSegment = runs.getOrDefault(key, Collections.emptyList());
                long count = rows.cardinality();
                for (int i = ofSegment.size() - 1; i >= 0 && ofSegment.get(i).count <= GROWTH * count; i--)
                {
                    Run last = ofSegment.get(i);
                    last.references.incrementAndGet();
                    merged.add(last);
                    all.addAll(last.others);
                    count += last.count;
                }
                // of those that are gone
                all.removeIf(other -> !others.contains(other) && !isPresent(other));
            }

            Run added;
            try
            {
                added = write(key, all, rows, merged);
            }
            finally
            {
                merged.forEach(Run::release);
            }
            synchronized (this)
            {
                // some can have gone since then
                if (isClosed || segment.isRemoved || Collections.disjoint(all, keysOf(compared)) && !hasPresent(all))
                {
                    added.drop();
                    return;
                }
                List<Run> kept = new ArrayList<>(runs.getOrDefault(key, Collections.emptyList()));
                for (Run run : merged)
                {
                    // the segment that it was compared with can be gone since then, and the run with it
                    if (kept.remove(run))
                        run.drop();
                }
                runs.put(key, kept);
                insert(key, added);
            }
        }
    }

    private static Set<String> keysOf(List<SSTableSegment> segments)
    {
        Set<String> keys = new HashSet<>();
        for (SSTableSegment segment : segments)
        {
            if (!segment.isRemoved)
                keys.add(key(segment));
        }
        return keys;
    }

    private Run write(String key, Set<String> others, SparseFixedBitSet rows, List<Run> merged) throws IOException
    {
        List<String> names = new ArrayList<>();
        names.add(key);
        names.addAll(others);
        String name = String.join("\n", names);
        directory.tryCreateDirectories();
        File file = new File(directory, prefix + TimeUUID.Generator.nextTimeUUID() + SUFFIX);
        List<SharedRowsFile.Rows> open = new ArrayList<>();
        try
        {
            int written;
            try (SharedRowsFile.Writer writer = new SharedRowsFile.Writer(file))
            {
                List<DocIdSetIterator> lists = new ArrayList<>();
                lists.add(new BitSetIterator(rows, 0));
                for (Run run : merged)
                {
                    SharedRowsFile.Rows list = run.rows.open(run.name);
                    open.add(list);
                    lists.add(list.iterator());
                }
                written = writer.add(name, new Union(lists));
                writer.finish();
            }
            return new Run(others, written, file, new SharedRowsFile(file, false), name);
        }
        catch (IOException | RuntimeException | FSError e)
        {
            deleteQuietly(file);
            throw e;
        }
        finally
        {
            FileUtils.closeQuietly(open);
        }
    }

    /**
     * Called when an sstable leaves the table or its segment is built again.
     */
    synchronized void forget(SSTableSegment segment)
    {
        String key = key(segment);
        if (!isLoaded)
            forgotten.add(key);
        for (Run run : runs.getOrDefault(key, Collections.emptyList()))
            run.drop();
        runs.remove(key);
        dropWithout(key);
    }

    /**
     * Drops the lists that were compared with the segment and with none that is still there.
     */
    private void dropWithout(String key)
    {
        for (Map.Entry<String, List<Run>> ofSegment : runs.entrySet())
        {
            List<Run> kept = new ArrayList<>();
            for (Run run : ofSegment.getValue())
            {
                // a run with others that are still there stays as it is, with some rows too many
                if (run.others.contains(key) && !hasPresent(run.others))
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
        for (File file : files())
            deleteQuietly(file);
    }

    private File[] files()
    {
        if (directory == null || !directory.exists())
            return new File[0];
        File[] files = directory.tryList((dir, name) -> name.startsWith(prefix) && name.endsWith(SUFFIX));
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
