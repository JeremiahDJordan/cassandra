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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Throwables;
import com.google.common.collect.Iterables;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.compaction.TableOperation;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.lifecycle.Tracker;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexBuildDecider;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.index.sai.AttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.json.OtherVersionException;
import org.apache.cassandra.index.sai.disk.json.SegmentFiles;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.sstable.Component;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableWatcher;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.AbstractReplicationStrategy;
import org.apache.cassandra.locator.PendingRangeMaps;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.concurrent.AsyncPromise;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.Ref;

/**
 * The segments of the sstables of a table, and the only owner of their files: nobody else opens, replaces or deletes them. A build writes files with names of its own and gives
 * them to {@link #publish}, so an sstable has its segment until the next one is complete. The monitor of this object is the lock for what searches use. The reservation of the
 * sstable for a rebuild is the one for its TOC and the deletion of files, which streams read.
 */
final class SSTableSegments
{
    private static final Logger logger = LoggerFactory.getLogger(SSTableSegments.class);

    private final ColumnFamilyStore cfs;
    private final JsonIndex index;
    private final JsonComponents components;
    private final String name;
    /** Gets the sstable of a segment in which a user has found damage. */
    private final Consumer<SSTableReader> onDamage;
    private final SavedDeadRows saved;
    /** Only for an index whose documents are merged. */
    final SharedRows<SSTableSegment> sharedRows;
    /** Those that searches use, by the sstables of the table. Guarded by this object, as all below. */
    private final Map<Descriptor, SSTableSegment> segments = new HashMap<>();
    /** Immutable snapshot of {@link #segments} with precomputed replacement candidates. Replaced as a whole under lock. */
    private volatile Snapshot snapshot = Snapshot.EMPTY;
    /** Those of sstables that aren't in the table yet. Searches open them again. */
    private final Map<Descriptor, SSTableSegment> prepared = new HashMap<>();
    private volatile boolean isClosed;
    private volatile boolean isDropped;
    /** Those that were open or prepared then, as searches can still use them when the index is dropped. */
    private final Map<Descriptor, SSTableSegment> atClose = new HashMap<>();
    /** Those whose segment is damaged, until another one is built. */
    private final Set<Descriptor> damaged = new HashSet<>();
    /** Whether some had files of another version, which are as if they were damaged. */
    private boolean hasOtherVersion;
    /** Those with a row that a segment can't have, until they are gone or a rebuild has made one. Another build would read all of the sstable again to fail. */
    private final Set<Descriptor> refused = ConcurrentHashMap.newKeySet();
    /** The segments of these that were open. Some searches can still use them, so their files stay until then. */
    private final Map<Descriptor, SSTableSegment> damagedSegments = new HashMap<>();
    /** Whether they have made the index non-queryable. */
    private boolean isHidden;
    /** How often the segment of an sstable of the table was replaced, if it was. */
    private final Map<Descriptor, Integer> changes = new HashMap<>();

    private final Consumer<Descriptor> onRebuild;
    /** What searches wait for, until the next comparison takes it. */
    private final AtomicReference<Set<Descriptor>> wanted = new AtomicReference<>(Collections.emptySet());
    @Nullable
    private volatile RangesOfNode rangesOfNode;

    SSTableSegments(ColumnFamilyStore cfs, JsonIndex index, JsonComponents components, Consumer<SSTableReader> onDamage, Consumer<Descriptor> onRebuild)
    {
        this.cfs = cfs;
        this.index = index;
        this.components = components;
        this.name = index.getIndexMetadata().name;
        this.onDamage = onDamage;
        this.onRebuild = onRebuild;
        this.saved = new SavedDeadRows(savedDeadRows(), this::liveIdentifiers);
        this.sharedRows = new SharedRows<>(DatabaseDescriptor.getSavedCachesLocation(), cfs.metadata().id, name, new ComparedSegments());
    }

    private final class ComparedSegments implements SharedRows.Segments<SSTableSegment>
    {
        @Override
        public Set<String> identifiers()
        {
            return liveIdentifiers();
        }

        @Override
        public Collection<SSTableSegment> open()
        {
            return SSTableSegments.this.open();
        }

        @Override
        @Nullable
        public Ref<SSTableReader> sstable(SSTableSegment segment)
        {
            SSTableReader sstable = cfs.getTracker().getLiveSSTable(segment.descriptor.fileFor(SSTableFormat.Components.DATA).name());
            return sstable == null ? null : sstable.tryRef();
        }
    }

    private Set<String> liveIdentifiers()
    {
        Set<String> live = new HashSet<>();
        for (SSTableReader sstable : cfs.getLiveSSTables())
            live.add(sstable.descriptor.id.toString());
        return live;
    }

    @Nullable
    private File savedDeadRows()
    {
        File directory = DatabaseDescriptor.getSavedCachesLocation();
        return directory == null ? null : new File(directory, cfs.metadata().id.toHexString() + '-' + name + "-DeadRows.db");
    }

    /**
     * Immutable snapshot of the open segments of a table, owning one reference to each of them and the precomputed
     * segments that can replace each segment's rows (found by sweeping sorted token bounds).
     */
    static final class Snapshot
    {
        private static final SSTableSegment[] NO_REPLACERS = new SSTableSegment[0];
        static final Snapshot EMPTY = new Snapshot();

        static final class Entry
        {
            final SSTableSegment segment;
            final SSTableSegment[] replacers;

            private Entry(SSTableSegment segment, SSTableSegment[] replacers)
            {
                this.segment = segment;
                this.replacers = replacers;
            }
        }

        private final Map<Descriptor, Entry> entries;
        volatile ComparedRows.OnDisk compared;
        /** For merged documents, {@code null} until all of them are compared. */
        @Nullable
        private SharedRows<SSTableSegment>.View shared;
        /** Searches can still use them. */
        private final List<SharedRows<SSTableSegment>.View> replaced = new ArrayList<>();
        private final AtomicInteger references = new AtomicInteger(1);

        private Snapshot()
        {
            this.entries = Collections.emptyMap();
        }

        /**
         * @param areMerged whether each segment has parts of rows, which none of another one replaces
         */
        private Snapshot(Collection<SSTableSegment> all, boolean areMerged)
        {
            int size = all.size();
            Map<Descriptor, Entry> map = new HashMap<>(size * 2);
            List<SSTableSegment> nonEmpty = new ArrayList<>(size);
            for (SSTableSegment segment : all)
            {
                if (areMerged || segment.keys.isEmpty())
                    map.put(segment.descriptor, new Entry(segment, NO_REPLACERS));
                else
                    nonEmpty.add(segment);
            }
            nonEmpty.sort(Comparator.comparingLong(SSTableSegment::firstToken));
            int n = nonEmpty.size();
            @SuppressWarnings("unchecked")
            List<SSTableSegment>[] replacers = new List[n];
            for (int i = 0; i < n; i++)
            {
                SSTableSegment a = nonEmpty.get(i);
                long aLast = a.lastToken();
                for (int j = i + 1; j < n; j++)
                {
                    SSTableSegment b = nonEmpty.get(j);
                    if (b.firstToken() > aLast)
                        break;
                    if (a.canBeReplacedBy(b))
                    {
                        if (replacers[i] == null)
                            replacers[i] = new ArrayList<>();
                        replacers[i].add(b);
                    }
                    if (b.canBeReplacedBy(a))
                    {
                        if (replacers[j] == null)
                            replacers[j] = new ArrayList<>();
                        replacers[j].add(a);
                    }
                }
            }
            for (int i = 0; i < n; i++)
            {
                SSTableSegment segment = nonEmpty.get(i);
                SSTableSegment[] list = replacers[i] == null ? NO_REPLACERS : replacers[i].toArray(NO_REPLACERS);
                map.put(segment.descriptor, new Entry(segment, list));
            }
            this.entries = map;
        }

        @Nullable
        Entry get(Descriptor descriptor)
        {
            return entries.get(descriptor);
        }

        List<SSTableSegment> all()
        {
            List<SSTableSegment> all = new ArrayList<>(entries.size());
            for (Entry entry : entries.values())
                if (!entry.segment.keys.isEmpty())
                    all.add(entry.segment);
            return all;
        }

        boolean covers(List<SSTableReader> sstables)
        {
            if (entries.size() != sstables.size())
                return false;
            for (SSTableReader sstable : sstables)
                if (!contains(sstable.descriptor))
                    return false;
            return true;
        }

        /**
         * To be called with a reference.
         *
         * @param searched those that a search looks into
         * @return the rows that they share with others, {@code null} if two of the segments that this node needs weren't compared yet, or if it needs one that is searched only now
         */
        @Nullable
        synchronized SharedRows<SSTableSegment>.View shared(SSTableSegments of, List<SSTableSegment> searched)
        {
            // there is only one empty snapshot for all indexes
            if (searched.size() < 2)
                return entries.isEmpty() ? of.sharedRows.view(Collections.emptyList()) : null;
            if (shared != null && shared.hasAll(searched))
                return shared;
            // others were compared since, or this node has other ranges
            Set<SSTableSegment> wider = new HashSet<>(shared == null ? of.needed(all()) : shared.segments());
            wider.addAll(searched);
            SharedRows<SSTableSegment>.View view = of.sharedRows.view(new ArrayList<>(wider));
            if (view == null)
                return null;
            if (shared != null)
                replaced.add(shared);
            shared = view;
            return view;
        }

        boolean contains(Object descriptor)
        {
            return entries.containsKey(descriptor);
        }

        boolean tryReference()
        {
            if (entries.isEmpty())
                return true;
            int count = references.get();
            while (count > 0 && !references.compareAndSet(count, count + 1))
                count = references.get();
            return count > 0;
        }

        void release()
        {
            if (entries.isEmpty() || references.decrementAndGet() > 0)
                return;
            for (Entry entry : entries.values())
                entry.segment.release();
            synchronized (this)
            {
                if (shared != null)
                    shared.close();
                replaced.forEach(SharedRows.View::close);
            }
        }
    }

    /**
     * Takes a reference to the current snapshot of segments with no lock. The caller must {@link Snapshot#release} it.
     */
    Snapshot takeSnapshot()
    {
        while (true)
        {
            Snapshot current = snapshot;
            if (current.tryReference())
                return current;
        }
    }

    /**
     * @return the segments with a prepared one, and without those of the sstables whose place it takes. {@code null} if it isn't there any more
     */
    @Nullable
    synchronized Snapshot takeSnapshotWith(Descriptor added, Set<Descriptor> originals)
    {
        SSTableSegment segment = prepared.get(added);
        if (segment == null)
            return null;
        List<SSTableSegment> all = new ArrayList<>(segments.size() + 1);
        all.add(segment);
        for (SSTableSegment other : segments.values())
        {
            if (!originals.contains(other.descriptor))
                all.add(other);
        }
        Snapshot taken = new Snapshot(all, areMerged());
        for (SSTableSegment one : all)
        {
            boolean referenced = one.tryReference();
            assert referenced : one.descriptor;
        }
        return taken;
    }

    /**
     * @return the keys of the segments of these sstables, each with those of the others that it overlaps. {@code null} if one has no segment
     */
    @Nullable
    synchronized Map<String, Set<String>> keys(Set<Descriptor> sstables)
    {
        Map<String, Set<String>> keys = new HashMap<>();
        for (Descriptor sstable : sstables)
        {
            SSTableSegment segment = segments.get(sstable);
            if (segment == null)
                return null;
            Set<String> overlapping = new HashSet<>();
            for (SSTableSegment other : open())
            {
                if (other != segment && other.overlaps(segment))
                    overlapping.add(other.key());
            }
            keys.put(segment.key(), overlapping);
        }
        return keys;
    }

    synchronized Collection<SSTableSegment> open()
    {
        List<SSTableSegment> open = new ArrayList<>(segments.values());
        open.addAll(prepared.values());
        return open;
    }

    boolean isCurrent(Snapshot taken)
    {
        return snapshot == taken;
    }

    /**
     * Publishes a new snapshot for the current {@link #segments}. Called with the lock of this object.
     *
     * @return the previous snapshot, to be released outside the lock
     */
    private Snapshot replaceSnapshotLocked()
    {
        Snapshot old = snapshot;
        if (segments.isEmpty())
        {
            snapshot = Snapshot.EMPTY;
            return old;
        }
        Snapshot next = new Snapshot(segments.values(), areMerged());
        for (SSTableSegment segment : segments.values())
        {
            boolean referenced = segment.tryReference();
            assert referenced : segment.descriptor;
        }
        snapshot = next;
        return old;
    }

    @VisibleForTesting
    synchronized int preparedCount()
    {
        return prepared.size();
    }

    boolean isClosed()
    {
        return isClosed;
    }

    /**
     * Closes all segments. From then on nothing is added.
     */
    void close()
    {
        Snapshot old;
        List<SSTableSegment> preparedSegments;
        synchronized (this)
        {
            isClosed = true;
            preparedSegments = new ArrayList<>(prepared.values());
            atClose.putAll(damagedSegments);
            atClose.putAll(segments);
            atClose.putAll(prepared);
            segments.clear();
            prepared.clear();
            old = replaceSnapshotLocked();
        }
        old.release();
        for (SSTableSegment segment : preparedSegments)
            segment.release();
        saved.close();
        sharedRows.close();
    }

    /**
     * Called when these are closed. The files are deleted when no search and no stream uses them.
     */
    void deleteAll()
    {
        Map<Descriptor, SSTableSegment> closed;
        synchronized (this)
        {
            isDropped = true;
            closed = new HashMap<>(atClose);
        }
        for (SSTableReader sstable : sstables())
            drop(sstable, closed.remove(sstable.descriptor));
        // of sstables that aren't in the table yet; their writers take the names out
        for (SSTableSegment segment : closed.values())
            segment.whenClosed(segment.files::delete);
        saved.delete();
        if (areMerged())
            sharedRows.delete();
    }

    private void drop(SSTableReader sstable, @Nullable SSTableSegment closed)
    {
        // a build that can't report its files lists those of the one before again
        Set<Component> dropped = new HashSet<>();
        whenReserved(sstable, current -> {
            synchronized (StorageAttachedIndex.SAME_NAME_FILES_LOCK)
            {
                // an index that was created with this name since has taken them out, and its own files are named alike
                if (current.metadata().indexes.has(name))
                    return;
                dropped.addAll(components.ofThisName(current.components()));
                current.unregisterComponents(dropped, trackerOf(current));
                updateOtherReaders(current);
            }
        }, () -> deleteUnused(sstable, closed, dropped));
    }

    /**
     * Deletes the files of builds that aren't listed any more, or won't be, when no search and no stream uses them.
     *
     * @param released the segment of one of them, which searches can still use
     */
    private void deleteUnused(SSTableReader sstable, @Nullable SSTableSegment released, Set<Component> names)
    {
        for (IndexComponents.ForWrite build : components.builds(sstable.descriptor, names))
        {
            if (!isOf(released, build))
                deleteFiles(sstable, build);
        }
        if (released != null)
            released.whenClosed(() -> deleteFiles(sstable, released.files.indexComponents()));
    }

    /**
     * Takes out what an index with the same name has left, before this one has segments. The generations of its builds are counted, so that no new one has the same names.
     */
    void discardAll()
    {
        synchronized (StorageAttachedIndex.SAME_NAME_FILES_LOCK)
        {
            Set<SSTableReader> sstables = sstables();
            Map<SSTableReader, Set<Component>> files = Collections.emptyMap();
            try
            {
                files = components.countBuilds(sstables, true);
            }
            catch (IOException | RuntimeException e)
            {
                // a build counts them again and doesn't begin without, and a marker says which definition its build is of
                logger.warn("Can't list the files that an index with the name of the JSON index {} has left, so they stay", name, e);
            }
            for (SSTableReader sstable : sstables)
            {
                Set<Component> names = components.ofThisName(sstable.components());
                if (!names.isEmpty())
                    sstable.unregisterComponents(names, trackerOf(sstable));
                names.addAll(files.getOrDefault(sstable, Collections.emptySet()));
                for (IndexComponents.ForWrite build : components.builds(sstable.descriptor, names))
                    whenReserved(sstable, current -> SSTableWatcher.instance.onIndexDropped(cfs.metadata(), build));
            }
        }
    }

    private void deleteFiles(SSTableReader sstable, IndexComponents.ForWrite build)
    {
        whenReserved(sstable, current -> {
            if (isDropped)
                SSTableWatcher.instance.onIndexDropped(cfs.metadata(), build);
            // otherwise others can read them, too
            else if (!build.version().useImmutableComponentFiles(cfs.getKeyspaceName()))
                build.forceDeleteAllComponents();
        });
    }

    /**
     * Runs the action while no stream reads the files of the sstable and nobody else changes them, now or later in another thread. What it wants to delete itself waits for
     * its end. Does nothing if the sstable is gone, as all of its files go with it.
     *
     * @param action gets the reader that the table has then, as another one can take the place of the given one
     */
    private void whenReserved(SSTableReader sstable, Consumer<SSTableReader> action)
    {
        whenReserved(sstable, action, () -> {});
    }

    /**
     * @param afterwards runs in the same thread when the reservation has ended, unless the action has failed
     */
    private void whenReserved(SSTableReader sstable, Consumer<SSTableReader> action, Runnable afterwards)
    {
        sstable.streamRebuildState().runWhenReserved(ScheduledExecutors.optionalTasks, () -> {
            Ref<SSTableReader> reference = referenceToCurrent(sstable);
            if (reference == null)
                return;
            try
            {
                action.accept(reference.get());
            }
            finally
            {
                reference.release();
            }
        }, afterwards);
    }

    /**
     * @return a reference to the reader that the table has for the sstable, or to the given one if it has none, {@code null} if the sstable is gone
     */
    @Nullable
    private Ref<SSTableReader> referenceToCurrent(SSTableReader sstable)
    {
        SSTableReader last = null;
        while (true)
        {
            SSTableReader live = liveReader(sstable);
            SSTableReader current = live == null ? sstable : live;
            Ref<SSTableReader> reference = current.tryRef();
            // another one can have taken its place just now
            if (reference != null || current == last)
                return reference;
            last = current;
        }
    }

    /**
     * @throws CorruptSSTableException if the files of an sstable that isn't in the table yet are damaged
     * @return false if some are missing
     */
    boolean canImport(Descriptor descriptor, boolean comparesChecksums)
    {
        IndexComponents.ForWrite build = components.completeForImport(descriptor, cfs.metadata());
        if (build == null)
            return false;
        try
        {
            SSTableSegment segment = new SSTableSegment(descriptor, components.files(build).forSearches(), saved, (damaged, damage) -> {});
            try
            {
                if (comparesChecksums)
                    segment.compareChecksums();
                return true;
            }
            finally
            {
                segment.release();
            }
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    @Nullable
    private SSTableReader liveReader(SSTableReader sstable)
    {
        SSTableReader live = cfs.getTracker().getLiveSSTable(sstable.getDataFile().name());
        return sstable.equals(live) ? live : null;
    }

    /**
     * Gives the other readers of an sstable the names that the TOC has. While it is compacted there can be two of them, and one that is made from another has the names of that
     * time.
     */
    private void updateOtherReaders(SSTableReader sstable)
    {
        Set<Component> names = components.ofThisName(sstable.components());
        List<SSTableReader> others = new ArrayList<>(cfs.getTracker().getCompacting());
        SSTableReader live = liveReader(sstable);
        if (live != null)
            others.add(live);
        for (SSTableReader other : others)
        {
            if (other.equals(sstable) && !components.ofThisName(other.components()).equals(names))
                other.reloadComponentsFromTOC(null);
        }
    }

    /**
     * @return the build that searches use, or would, {@code null} if there is none
     */
    @Nullable
    IndexComponents.ForRead build(SSTableReader sstable)
    {
        Snapshot.Entry entry = snapshot.get(sstable.descriptor);
        if (entry != null)
            return entry.segment.files.indexComponents();
        synchronized (this)
        {
            SSTableSegment segment = segments.get(sstable.descriptor);
            if (segment != null)
                return segment.files.indexComponents();
            if (isClosed || damaged.contains(sstable.descriptor))
                return null;
        }
        return components.complete(sstable);
    }

    /**
     * The canonical sstables, which are only the sources of a compaction until it has cleaned up, and the results of compactions that are complete.
     *
     * @param gone sources whose results are in the view, to leave out
     */
    static Set<SSTableReader> sstables(View current, Set<Descriptor> gone)
    {
        Set<SSTableReader> all = new HashSet<>();
        for (SSTableReader sstable : Iterables.concat(current.select(SSTableSet.CANONICAL), current.liveSSTables()))
        {
            // the first one of an sstable stays, which is the canonical one
            if (sstable.openReason != SSTableReader.OpenReason.EARLY && !gone.contains(sstable.descriptor))
                all.add(sstable);
        }
        return all;
    }

    Set<SSTableReader> sstables()
    {
        return sstables(cfs.getTracker().getView(), Collections.emptySet());
    }

    /**
     * Finds out whether the sstable has a segment that can be used, with all of its files. One with a wrong checksum isn't used any more, and that of an sstable of the table
     * is built again.
     */
    boolean isUsable(SSTableReader sstable, boolean comparesChecksums)
    {
        boolean isLive = isLive(sstable);
        if (isLive)
        {
            // nobody may have told of the files that others have built
            changeOver(sstable);
            if (!open(sstable))
                return false;
        }
        if (isLive && !comparesChecksums)
            return true;
        SSTableSegment segment = isLive ? reference(sstable) : read(sstable, null).segment;
        if (segment == null)
            // the index was dropped, or the sstable compacted
            return isLive;
        try
        {
            if (comparesChecksums)
                segment.compareChecksums();
            return true;
        }
        catch (CorruptSSTableException e)
        {
            synchronized (this)
            {
                // another one can have taken its place, and its files are looked for by their names
                if (!isLive)
                    addDamaged(sstable.descriptor, e);
                // the release of one of the table does more
                if (!isLive || segments.get(sstable.descriptor) == segment)
                    return false;
            }
            return isUsable(sstable, true);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
        finally
        {
            segment.release();
        }
    }

    /**
     * @return the open segment of an sstable, for a user that has to release it, or {@code null}
     */
    @Nullable
    SSTableSegment reference(SSTableReader sstable)
    {
        Snapshot.Entry entry = snapshot.get(sstable.descriptor);
        return entry != null && entry.segment.tryReference() ? entry.segment : null;
    }

    /**
     * @return the segment of an input of a compaction, for a user that has to release it, or {@code null} if it has none that can be used
     */
    @Nullable
    SSTableSegment openForCompaction(SSTableReader sstable, boolean isInTable)
    {
        if (isInTable)
            return openAll(Collections.singletonList(sstable), true).isEmpty() ? reference(sstable) : null;
        try
        {
            IndexComponents.ForWrite build = components.complete(sstable);
            // nobody would tell when it is gone, and its files aren't of this node
            return build == null ? null : new SSTableSegment(sstable.descriptor, components.files(build), saved, (segment, damage) -> {});
        }
        catch (IOException | RuntimeException | FSError e)
        {
            logger.warn("The segment of {} for the JSON index {} can't be used, so its documents are read", sstable.descriptor, name, e);
            return null;
        }
    }

    private static final class ReadSegment
    {
        final SSTableReader sstable;
        @Nullable
        final SSTableSegment segment;
        final int changes;

        ReadSegment(SSTableReader sstable, @Nullable SSTableSegment segment, int changes)
        {
            this.sstable = sstable;
            this.segment = segment;
            this.changes = changes;
        }
    }

    /**
     * Makes the segment of an sstable of the table known to searches. Fails if the storage does.
     *
     * @return {@code false} if it has none that can be used, so that one has to be built
     */
    boolean open(SSTableReader sstable)
    {
        return openAll(Collections.singletonList(sstable), false).isEmpty();
    }

    /**
     * Opens the segments of several sstables outside the lock and publishes them in one snapshot.
     *
     * @return the sstables that have no usable segment and need to be built
     */
    List<SSTableReader> openAllIfPossible(Collection<SSTableReader> sstables)
    {
        return openAll(sstables, true);
    }

    private List<SSTableReader> openAll(Collection<SSTableReader> sstables, boolean ignoreStorageFailures)
    {
        List<SSTableReader> missing = new ArrayList<>();
        Collection<SSTableReader> remaining = sstables;
        while (!remaining.isEmpty())
        {
            List<SSTableReader> toRead = new ArrayList<>(remaining.size());
            List<ReadSegment> opened = new ArrayList<>(remaining.size());
            List<SSTableSegment> discarded = new ArrayList<>();
            List<SSTableReader> retry = new ArrayList<>();
            Opened[] files = new Opened[0];
            Snapshot old = null;
            try
            {
                synchronized (this)
                {
                    for (SSTableReader sstable : remaining)
                    {
                        if (!needsSegment(sstable) || segments.containsKey(sstable.descriptor))
                            takePreparedLocked(sstable.descriptor, discarded);
                        else
                            toRead.add(sstable);
                    }
                }
                files = openFiles(toRead);
                for (int i = 0; i < files.length; i++)
                {
                    SSTableReader sstable = toRead.get(i);
                    try
                    {
                        Opened ofSSTable = files[i];
                        files[i] = null;
                        opened.add(read(sstable, ofSSTable));
                    }
                    catch (RuntimeException | FSError e)
                    {
                        if (!ignoreStorageFailures)
                            throw e;
                        logNotOpened(sstable, e);
                    }
                }
                if (opened.isEmpty())
                    break;
                synchronized (this)
                {
                    boolean installed = false;
                    for (ReadSegment read : opened)
                    {
                        SSTableReader sstable = read.sstable;
                        if (!needsSegment(sstable) || segments.containsKey(sstable.descriptor))
                            takePreparedLocked(sstable.descriptor, discarded);
                        else if (changes(sstable) != read.changes || read.segment != null && damaged.contains(sstable.descriptor))
                            retry.add(sstable);
                        else
                        {
                            SSTableSegment prep = takePreparedLocked(sstable.descriptor, discarded);
                            if (read.segment == null)
                                missing.add(sstable);
                            else
                            {
                                if (prep != null)
                                    read.segment.takeOver(prep);
                                installLocked(sstable, read.segment);
                                installed = true;
                            }
                        }
                    }
                    if (installed)
                        old = replaceSnapshotLocked();
                }
            }
            finally
            {
                for (SSTableSegment segment : discarded)
                    segment.release();
                for (ReadSegment read : opened)
                    discard(read.segment);
                for (Opened unused : files)
                    discard(unused == null ? null : unused.segment);
                if (old != null)
                    old.release();
            }
            remaining = retry;
        }
        return missing;
    }

    @Nullable
    private SSTableSegment takePreparedLocked(Descriptor descriptor, List<SSTableSegment> discarded)
    {
        SSTableSegment prep = prepared.remove(descriptor);
        if (prep != null)
            discarded.add(prep);
        return prep;
    }

    /**
     * @return whether the sstable has no segment that can be used, as far as the storage tells
     */
    boolean needsBuild(SSTableReader sstable)
    {
        try
        {
            return !isUsable(sstable, false);
        }
        catch (RuntimeException | FSError e)
        {
            logNotOpened(sstable, e);
            return false;
        }
    }

    private void logNotOpened(SSTableReader sstable, Throwable failure)
    {
        JVMStabilityInspector.inspectThrowable(failure);
        logger.error("Can't open the segment of {} for the JSON index {}, the next search tries it again", sstable.descriptor, name, failure);
    }

    private static void discard(@Nullable SSTableSegment segment)
    {
        if (segment != null)
            segment.release();
    }

    /**
     * Installs {@code segment} into {@link #segments} under the lock of this object. Caller must call
     * {@link #replaceSnapshotLocked()} before releasing the lock, then release its own reference to {@code segment}.
     */
    private void installLocked(SSTableReader sstable, SSTableSegment segment)
    {
        Set<Descriptor> compacted = new HashSet<>();
        for (SSTableReader other : cfs.getTracker().getCompacting())
            compacted.add(other.descriptor);
        // what a compaction has written is as old as its sources
        if (segment.compactedAtArrival() != null)
            compacted.retainAll(segment.compactedAtArrival());
        segment.setCompactedAtArrival(compacted);
        segments.put(sstable.descriptor, segment);
        components.used(sstable, segment.files.indexComponents().buildId());
    }

    /**
     * The open files of a segment, or why there are none.
     */
    private static final class Opened
    {
        /** As {@link #changes} before. */
        private final int changes;
        @Nullable
        private IndexComponents.ForWrite build;
        @Nullable
        private SSTableSegment segment;
        @Nullable
        private CorruptSSTableException damage;
        @Nullable
        private Throwable failure;

        private Opened(int changes)
        {
            this.changes = changes;
        }
    }

    /**
     * Opens the files of several segments at the same time, as each needs a read of its storage. This only reads. What the threads find is judged by the caller, who can have
     * locks that they would wait for.
     *
     * @return {@code null} for those that the caller opens
     */
    private Opened[] openFiles(List<SSTableReader> sstables)
    {
        Opened[] opened = new Opened[sstables.size()];
        if (opened.length < 2)
            return opened;
        SSTableSegment[] prepared = new SSTableSegment[opened.length];
        synchronized (this)
        {
            for (int i = 0; i < opened.length; i++)
            {
                Descriptor descriptor = sstables.get(i).descriptor;
                if (segments.containsKey(descriptor) || damaged.contains(descriptor) || refused.contains(descriptor))
                    continue;
                opened[i] = new Opened(changes(sstables.get(i)));
                prepared[i] = this.prepared.get(descriptor);
            }
        }
        // on the threads that SAI opens its indexes with
        Arrays.parallelSetAll(opened, i -> {
            if (opened[i] == null)
                return null;
            try
            {
                return open(sstables.get(i), prepared[i], opened[i]);
            }
            catch (Throwable t)
            {
                // the others go on, and the caller has to get what they open
                opened[i].failure = t;
                return opened[i];
            }
        });
        return opened;
    }

    private Opened open(SSTableReader sstable, @Nullable SSTableSegment ofBuild, Opened opened)
    {
        try
        {
            opened.build = ofBuild != null ? ofBuild.files.indexComponents() : components.complete(sstable);
            if (opened.build != null)
                opened.segment = new SSTableSegment(sstable.descriptor, components.files(opened.build).forSearches(), saved, this::buildAgain);
        }
        catch (CorruptSSTableException e)
        {
            opened.damage = e;
        }
        catch (IOException | RuntimeException | FSError e)
        {
            opened.failure = e;
        }
        return opened;
    }

    /**
     * Opens the files of a segment. This is the only place that decides whether they can be used. Queries don't wait for it, so the segment can be replaced meanwhile, and then
     * whatever this has met says nothing. It begins again, and ends at the latest with the one that was opened in its place.
     *
     * @param first the files if they are open already, which are closed if they aren't used
     * @return the opened segment, or one with {@code segment == null} if none can be used
     */
    private ReadSegment read(SSTableReader sstable, @Nullable Opened first)
    {
        Opened opened = first;
        while (true)
        {
            if (opened == null)
            {
                SSTableSegment ofBuild;
                int before;
                synchronized (this)
                {
                    before = changes(sstable);
                    SSTableSegment known = reference(sstable);
                    if (known != null)
                        return new ReadSegment(sstable, known, before);
                    if (damaged.contains(sstable.descriptor) || refused.contains(sstable.descriptor))
                    {
                        hideFor(sstable);
                        return new ReadSegment(sstable, null, before);
                    }
                    ofBuild = prepared.get(sstable.descriptor);
                }
                opened = open(sstable, ofBuild, new Opened(before));
            }
            int before = opened.changes;
            IndexComponents.ForWrite build = opened.build;
            SSTableSegment segment = opened.segment;
            CorruptSSTableException damage = opened.damage;
            Throwable failure = opened.failure;
            opened = null;
            ReadSegment result = null;
            try
            {
                synchronized (this)
                {
                    if (changes(sstable) == before)
                    {
                        if (failure != null && needsSegment(sstable))
                        {
                            Throwables.throwIfUnchecked(failure);
                            throw new UncheckedIOException((IOException) failure);
                        }
                        if (damage != null || damaged.contains(sstable.descriptor))
                        {
                            if (damage != null)
                                addDamaged(sstable.descriptor, damage);
                            hideFor(sstable);
                            return new ReadSegment(sstable, null, before);
                        }
                        // if there is none, the names stay for the build that replaces them
                        if (segment != null)
                            leaveOutOthers(sstable, build);
                        result = new ReadSegment(sstable, segment, before);
                        return result;
                    }
                }
            }
            finally
            {
                if (result == null)
                    discard(segment);
            }
        }
    }

    /**
     * Files that no TOC lists are among the components of an sstable after a start, and streams would send them.
     *
     * @param build the only one that counts
     */
    private void leaveOutOthers(SSTableReader sstable, IndexComponents.ForWrite build)
    {
        Set<Component> names = build.allAsCustomComponents();
        if (components.ofThisName(sstable.components()).equals(names))
            return;
        sstable.reloadComponentsFromTOC(trackerOf(sstable));
        Set<Component> listed = components.ofThisName(sstable.components());
        // otherwise a stream reads the TOC, and the next start does it
        if (listed.equals(names) || !sstable.streamRebuildState().tryBeginRebuild())
            return;
        try
        {
            sstable.replaceComponents(listed, names, trackerOf(sstable));
        }
        finally
        {
            sstable.streamRebuildState().endRebuild();
        }
    }

    /**
     * Leaves the searches to the other replicas as long as an sstable of the table has a damaged segment. If this data center has no other one, those that don't need the
     * sstable go on. No search comes any more that would start the builds of the damaged ones, so they begin here. Called with the lock.
     */
    private void hide()
    {
        if (isClosed || isHidden || ConsistencyLevel.localQuorumForOurDc(cfs.keyspace.getReplicationStrategy()) == 1)
            return;
        if (!JsonIndexGroup.buildsMissingSegments())
            cfs.indexManager.invalidateRunningBuilds(index);
        else if (!cfs.indexManager.isIndexQueryable(index))
            // it is being built, and if this sstable isn't in that build, the first search after it comes here again
            return;
        isHidden = true;
        cfs.indexManager.makeIndexNonQueryable(index, Index.Status.BUILD_FAILED);
        logger.warn("The JSON index {} of {}.{} isn't queryable on this node until all of its SSTables have a sound segment again. Until then the other replicas answer its searches",
                    name, cfs.getKeyspaceName(), cfs.name);
        if (!JsonIndexGroup.buildsMissingSegments())
            return;
        for (SSTableReader sstable : sstables())
        {
            if (damaged.contains(sstable.descriptor))
                onDamage.accept(sstable);
        }
    }

    /**
     * Called with the lock when the segment of the sstable was found damaged, or still is.
     */
    private void hideFor(SSTableReader sstable)
    {
        if (!isLive(sstable))
            return;
        hide();
        // it can be hidden for another one
        if (isHidden && JsonIndexGroup.buildsMissingSegments())
            onDamage.accept(sstable);
    }

    /**
     * Makes the index queryable again. Called with the lock, so it can't ask the index manager for running builds, which has a lock of its own.
     */
    private void show()
    {
        if (!isHidden || hasRefused())
            return;
        isHidden = false;
        cfs.indexManager.forgetRunningBuildInvalidations(index);
        // any other status is that of a build of the whole index, whose end decides
        Index.Status status = IndexStatusManager.instance.getIndexStatus(FBUtilities.getBroadcastAddressAndPort(), cfs.getKeyspaceName(), name);
        if (status == Index.Status.BUILD_FAILED && IndexBuildDecider.instance.isIndexQueryableAfterInitialBuild(cfs))
            cfs.indexManager.makeIndexQueryable(index, Index.Status.BUILD_SUCCEEDED);
    }

    /**
     * Called when a build that was started for the sstable has ended. If it was stopped, only the next search starts another one, so the index mustn't stay hidden.
     */
    synchronized void onBuildEnded(SSTableReader sstable)
    {
        if (refused.contains(sstable.descriptor))
        {
            hideFor(sstable);
            return;
        }
        if (!damaged.contains(sstable.descriptor))
            return;
        logger.warn("The build of a segment in place of the damaged one of {} for the JSON index {} has ended without one. The next search that needs it starts another",
                    sstable.descriptor, name);
        show();
    }

    /**
     * Called for an sstable that can't have a segment, also before it is in the table. Nobody builds one by himself any more.
     */
    void refuse(Descriptor descriptor)
    {
        refused.add(descriptor);
    }

    /**
     * @return whether one is in the table, as others may never get there
     */
    private boolean hasRefused()
    {
        if (refused.isEmpty())
            return false;
        for (SSTableReader sstable : cfs.getTracker().getView().liveSSTables())
        {
            if (refused.contains(sstable.descriptor))
                return true;
        }
        return false;
    }

    boolean isRefused(SSTableReader sstable)
    {
        return refused.contains(sstable.descriptor);
    }

    private synchronized void addDamaged(Descriptor descriptor, CorruptSSTableException damage)
    {
        if (!isOfOtherVersion(damage))
            logger.error("{} of the JSON index {} of {}.{} is damaged. This node can't answer searches that need this SSTable until {}", damage.file, name, cfs.getKeyspaceName(),
                         cfs.name, howToBuildAgain(), damage);
        else if (!hasOtherVersion || damaged.isEmpty())
            logger.info("The JSON index {} of {}.{} has files of another version: {}. Searches can't use their SSTables until {}", name, cfs.getKeyspaceName(), cfs.name,
                        damage.getCause().getMessage(), howToBuildAgain());
        // once for all SSTables that are found together
        hasOtherVersion = isOfOtherVersion(damage) || hasOtherVersion && !damaged.isEmpty();
        damaged.add(descriptor);
    }

    private static boolean isOfOtherVersion(Throwable failure)
    {
        return failure.getCause() instanceof OtherVersionException;
    }

    private static String howToBuildAgain()
    {
        return JsonIndexGroup.buildsMissingSegments() ? "it has built the segment again, which it does by itself" : "others have built the segment again";
    }

    /**
     * @return the sstables that a search reads. While a compaction opens its results early, they are its sources
     */
    private List<SSTableReader> searched()
    {
        List<SSTableReader> searched = new ArrayList<>();
        for (SSTableReader sstable : cfs.getTracker().getView().select(SSTableSet.CANONICAL))
        {
            if (needsSegment(sstable))
                searched.add(sstable);
        }
        return searched;
    }

    List<AttachedIndex.SSTableState> states()
    {
        List<AttachedIndex.SSTableState> states = new ArrayList<>();
        List<SSTableReader> without = new ArrayList<>();
        List<SSTableReader> searched = searched();
        Snapshot current = takeSnapshot();
        try
        {
            for (SSTableReader sstable : searched)
            {
                Snapshot.Entry entry = current.get(sstable.descriptor);
                if (entry == null)
                {
                    without.add(sstable);
                    continue;
                }
                String version = entry.segment.files.indexComponents().version().toString();
                // the rows have numbers of their own, and the index shares no files
                states.add(AttachedIndex.SSTableState.ready(sstable, version, entry.segment.segment.documents(), null, null, null, entry.segment::diskSize));
            }
        }
        finally
        {
            current.release();
        }
        if (!without.isEmpty())
            addStatesWithoutSegment(without, states);
        return states;
    }

    private synchronized void addStatesWithoutSegment(List<SSTableReader> sstables, List<AttachedIndex.SSTableState> states)
    {
        for (SSTableReader sstable : sstables)
        {
            // it can have been compacted or got its segment meanwhile, and one that was just added gets it as soon as it is opened
            if (!needsSegment(sstable) || prepared.containsKey(sstable.descriptor) || segments.containsKey(sstable.descriptor))
                continue;
            AttachedIndex.SSTableStatus status = refused.contains(sstable.descriptor) ? AttachedIndex.SSTableStatus.REFUSED
                                               : damaged.contains(sstable.descriptor) ? AttachedIndex.SSTableStatus.DAMAGED
                                               : AttachedIndex.SSTableStatus.MISSING;
            states.add(AttachedIndex.SSTableState.without(sstable, status));
        }
    }

    /**
     * @return {@code false} if the index was dropped, or the sstable compacted
     */
    boolean needsSegment(SSTableReader sstable)
    {
        return !isClosed && !sstable.isMarkedCompacted();
    }

    /**
     * Puts the segment that a build has written in the place of the one that the sstable has, if that still needs one.
     *
     * @param sstable that the caller has a reference of
     * @return done when that is over, which a stream that reads the files of the sstable delays
     */
    Future<Void> publish(SSTableReader sstable, SegmentFiles built)
    {
        AsyncPromise<Void> published = new AsyncPromise<>();
        Ref<SSTableReader> reference = sstable.ref();
        whenReserved(sstable, current -> {
            try
            {
                publishReserved(current, built);
                published.trySuccess(null);
            }
            catch (Throwable t)
            {
                JVMStabilityInspector.inspectThrowable(t);
                logger.error("Can't use the new segment of {} for the JSON index {}", sstable.descriptor, name, t);
                published.tryFailure(t);
            }
            finally
            {
                reference.release();
            }
        });
        if (!published.isDone())
            logger.info("The new segment of {} for the JSON index {} is used when no stream reads the files of the SSTable any more", sstable.descriptor, name);
        return published;
    }

    private void publishReserved(SSTableReader sstable, SegmentFiles built)
    {
        Set<Component> names = built.indexComponents().allAsCustomComponents();
        Set<Component> replaced;
        synchronized (this)
        {
            if (!needsSegment(sstable) || hasNewer(sstable, built))
            {
                built.delete();
                return;
            }
            countChange(sstable);
            replaced = components.ofThisName(sstable.components());
            sstable.replaceComponents(replaced, names, trackerOf(sstable));
        }
        // there is nothing to commit, but it is told of the new files
        try (LifecycleTransaction transaction = LifecycleTransaction.offline(OperationType.INDEX_BUILD, sstable))
        {
            transaction.trackNewAttachedIndexFiles(sstable);
        }
        catch (Throwable t)
        {
            giveBack(sstable, built, replaced);
            throw t;
        }
        SSTableSegment released = change(sstable, built);
        // changeOver does the same for one that takes its place later
        updateOtherReaders(sstable);
        deleteUnused(sstable, released, replaced);
    }

    private boolean hasNewer(SSTableReader sstable, SegmentFiles built)
    {
        return components.maxGeneration(sstable.components()) > built.indexComponents().buildId().generation();
    }

    /**
     * Lists the old build again, as nobody was told of the new one.
     */
    private void giveBack(SSTableReader sstable, SegmentFiles built, Set<Component> replaced)
    {
        SSTableSegment open;
        Snapshot old = null;
        synchronized (this)
        {
            countChange(sstable);
            // an index that was created with this name since the drop has deleted the files of the old build
            boolean isReplaced = isDropped && sstable.metadata().indexes.has(name);
            sstable.replaceComponents(built.indexComponents().allAsCustomComponents(), isReplaced ? Collections.emptySet() : replaced, trackerOf(sstable));
            // a search can have opened it already
            open = isOf(segments.get(sstable.descriptor), built.indexComponents()) ? segments.remove(sstable.descriptor) : null;
            if (open != null)
                old = replaceSnapshotLocked();
            else if (isClosed && isOf(atClose.get(sstable.descriptor), built.indexComponents()))
                open = atClose.get(sstable.descriptor);
        }
        if (old != null)
            old.release();
        updateOtherReaders(sstable);
        if (open == null)
        {
            built.delete();
            return;
        }
        open.whenClosed(built::delete);
    }

    private static boolean isOf(@Nullable SSTableSegment segment, IndexComponents build)
    {
        return segment != null && segment.files.indexComponents().buildId().equals(build.buildId());
    }

    private synchronized int changes(SSTableReader sstable)
    {
        return changes.getOrDefault(sstable.descriptor, 0);
    }

    private synchronized void countChange(SSTableReader sstable)
    {
        if (needsSegment(sstable))
            changes.merge(sstable.descriptor, 1, Integer::sum);
    }

    /**
     * Lets searches use a build that is listed.
     *
     * @return the segment that they have used, which some still can
     */
    @Nullable
    private SSTableSegment change(SSTableReader sstable, SegmentFiles built)
    {
        SSTableSegment opened = null;
        try
        {
            if (isLive(sstable))
                opened = new SSTableSegment(sstable.descriptor, built.forSearches(), saved, this::buildAgain);
        }
        catch (IOException | RuntimeException | FSError e)
        {
            // the next search finds that out, too
            logger.error("Can't open the new segment of {} for the JSON index {}", sstable.descriptor, name, e);
        }
        SSTableSegment replaced;
        Snapshot oldSnapshot;
        synchronized (this)
        {
            replaced = replaceLocked(sstable, opened, built.indexComponents());
            oldSnapshot = replaceSnapshotLocked();
        }
        discard(opened);
        oldSnapshot.release();
        return replaced;
    }

    /**
     * Lets searches use the build that the sstable lists, if it isn't the one that is open or was found damaged.
     */
    void changeOver(SSTableReader sstable)
    {
        while (true)
        {
            int before;
            synchronized (this)
            {
                SSTableSegment known = segments.getOrDefault(sstable.descriptor, damagedSegments.get(sstable.descriptor));
                if (known == null && !damaged.contains(sstable.descriptor))
                    return;
                if (known != null && known.files.indexComponents().allAsCustomComponents().equals(components.ofThisName(sstable.components())))
                    return;
                before = changes(sstable);
            }
            IndexComponents.ForWrite listed;
            SSTableSegment opened;
            try
            {
                listed = components.complete(sstable);
                if (listed == null)
                    return;
                opened = new SSTableSegment(sstable.descriptor, components.files(listed).forSearches(), saved, this::buildAgain);
            }
            catch (IOException | RuntimeException | FSError e)
            {
                if (changes(sstable) != before)
                    continue;
                // the files are still those that couldn't be opened before
                if (!isOfOtherVersion(e))
                    logger.error("Can't change over to another segment of {} for the JSON index {}", sstable.descriptor, name, e);
                return;
            }
            SSTableSegment replaced;
            Snapshot oldSnapshot;
            synchronized (this)
            {
                if (changes(sstable) != before)
                {
                    // the build that was opened may be replaced already
                    opened.release();
                    continue;
                }
                boolean isKnown = isOf(segments.get(sstable.descriptor), listed);
                if (!needsSegment(sstable) || isKnown)
                {
                    opened.release();
                    // the reader was made from one that had the names of an earlier build
                    if (isKnown)
                        sstable.reloadComponentsFromTOC(null);
                    return;
                }
                replaced = replaceLocked(sstable, opened, listed);
                oldSnapshot = replaceSnapshotLocked();
            }
            opened.release();
            oldSnapshot.release();
            logger.info("The JSON index {} uses build {} of {}", name, listed.buildId(), sstable.descriptor);
            if (replaced != null)
                replaced.whenClosed(() -> deleteFiles(sstable, replaced.files.indexComponents()));
            return;
        }
    }

    @Nullable
    private SSTableSegment replaceLocked(SSTableReader sstable, @Nullable SSTableSegment opened, IndexComponents build)
    {
        countChange(sstable);
        SSTableSegment damagedOne = noLongerDamaged(sstable.descriptor);
        SSTableSegment old = isOf(segments.get(sstable.descriptor), build) ? null : segments.remove(sstable.descriptor);
        if (old != null)
            forgetBuild(old);
        if (old == null && damagedOne == null && isClosed && !isOf(atClose.get(sstable.descriptor), build))
            old = atClose.get(sstable.descriptor);
        if (opened != null && needsSegment(sstable) && !segments.containsKey(sstable.descriptor))
            installLocked(sstable, opened);
        return old != null ? old : damagedOne;
    }

    /**
     * Called when the sstable has another segment, or is gone.
     *
     * @return the damaged segment if it was open, which some searches can still use
     */
    @Nullable
    private SSTableSegment noLongerDamaged(Descriptor descriptor)
    {
        boolean wasRefused = refused.remove(descriptor);
        boolean wasDamaged = damaged.remove(descriptor);
        if ((wasRefused || wasDamaged) && damaged.isEmpty())
            show();
        return damagedSegments.remove(descriptor);
    }

    /** No comparison of an old build can be continued with row numbers of a new one. */
    private void forgetBuild(SSTableSegment segment)
    {
        segment.markRemoved();
        forgetShared(segment);
        for (SSTableSegment other : segments.values())
            other.forget(segment.descriptor);
        onRebuild.accept(segment.descriptor);
    }

    /**
     * Called when somebody has found out that a segment isn't as it was written.
     */
    private void buildAgain(SSTableSegment segment, CorruptSSTableException damage)
    {
        Snapshot old;
        synchronized (this)
        {
            if (segments.get(segment.descriptor) != segment)
                return;
            segments.remove(segment.descriptor);
            forgetBuild(segment);
            addDamaged(segment.descriptor, damage);
            damagedSegments.put(segment.descriptor, segment);
            hide();
            old = replaceSnapshotLocked();
        }
        old.release();
        if (!JsonIndexGroup.buildsMissingSegments())
            return;
        for (SSTableReader sstable : sstables())
        {
            if (sstable.descriptor.equals(segment.descriptor))
                onDamage.accept(sstable);
        }
    }

    /**
     * @param originals the sstables that the data of an output comes from, none if it is new
     * @return the sstables that were being compacted when some of it came, {@code null} if that isn't known
     */
    @Nullable
    private Set<Descriptor> compactedAtArrival(Set<Descriptor> originals)
    {
        if (originals.isEmpty())
            return null;
        Set<Descriptor> compacted = new HashSet<>();
        synchronized (this)
        {
            for (Descriptor original : originals)
            {
                SSTableSegment segment = segments.get(original);
                if (segment == null)
                    return null;
                compacted.addAll(segment.compactedAtArrival());
            }
        }
        return compacted;
    }

    /**
     * Opens the segment of an sstable that is about to be added to the table. Where searches have found replaced documents, it is compared with the
     * others now and not by a search later, and so it is for merged documents.
     *
     * @param originals the sstables whose place it takes
     */
    void prepare(SSTableSegmentWriter writer, Set<Descriptor> originals)
    {
        Descriptor descriptor = writer.descriptor();
        SSTableSegment segment = null;
        try
        {
            // the files can still be somewhere else than those that searches open
            segment = new SSTableSegment(descriptor, writer.files(), saved, (damaged, damage) -> {});
            segment.setCompactedAtArrival(compactedAtArrival(originals));
            if (!areMerged())
                compareReplaced(segment, originals);
        }
        catch (IOException | RuntimeException | FSError e)
        {
            // searches go on without that
            logger.warn("Can't prepare the segment of {} for the JSON index {}", descriptor, name, e);
        }
        synchronized (this)
        {
            if (isClosed)
            {
                if (segment != null)
                    segment.release();
                if (isDropped)
                    writer.files().delete();
                else if (segment != null)
                    atClose.put(descriptor, segment);
                return;
            }
            if (segment != null)
                prepared.put(descriptor, segment);
        }
        if (segment != null && areMerged())
            compareShared(segment, originals);
    }

    private boolean areMerged()
    {
        return index.documents().areMerged();
    }

    private void compareReplaced(SSTableSegment segment, Set<Descriptor> originals) throws IOException
    {
        boolean hasReplacedRows = false;
        List<SSTableSegment> sources = new ArrayList<>();
        List<SSTableSegment> others = new ArrayList<>();
        try
        {
            synchronized (this)
            {
                for (SSTableSegment other : segments.values())
                {
                    if (originals.contains(other.descriptor))
                        sources.add(other);
                    else if (other.overlaps(segment) && other.tryReference())
                        others.add(other);
                }
            }
            for (SSTableSegment source : sources)
                hasReplacedRows |= source.hasReplacedRows();
            for (SSTableSegment other : others)
            {
                if (cfs.metadata().comparator.size() == 0)
                {
                    if (hasReplacedRows || other.hasReplacedRows())
                    {
                        boolean smaller = other.keys.rowCount() < segment.keys.rowCount();
                        new VersionPairs().compare(smaller ? other : segment, smaller ? segment : other,
                                                   VersionRule::documents, new VersionPairs.Budget(steps -> {}, Long.MAX_VALUE));
                    }
                }
                else
                {
                    if (other.hasReplacedRows())
                        other.compareWith(segment);
                    if (hasReplacedRows)
                        segment.compareWith(other);
                }
            }
        }
        finally
        {
            for (SSTableSegment other : others)
                other.release();
        }
    }

    /**
     * Compares the segment of an sstable that isn't in the table yet with all others, as the next search needs that. Two that come at the same time are both prepared before,
     * so that one of them meets the other one.
     *
     * @param segment prepared
     */
    private void compareShared(SSTableSegment segment, Set<Descriptor> originals)
    {
        if (!sharedRows.isUsable() || needed(List.of(segment)).isEmpty() || !segment.tryReference())
            return;
        List<SSTableSegment> others = new ArrayList<>();
        try
        {
            checkStop(originals);
            synchronized (this)
            {
                for (SSTableSegment other : Iterables.concat(segments.values(), prepared.values()))
                {
                    if (other != segment && !other.descriptor.equals(segment.descriptor) && !originals.contains(other.descriptor) && other.overlaps(segment) && other.tryReference())
                        others.add(other);
                }
            }
            sharedRows.compare(segment, needed(others), steps -> checkStop(originals));
        }
        catch (AbortedOperationException e)
        {
            logger.debug("The rows of {} are compared later for the JSON index {}", segment.descriptor, name);
        }
        catch (IOException | RuntimeException | FSError e)
        {
            logger.warn("Can't compare the rows of {} for the JSON index {}, the next search tries it again", segment.descriptor, name, e);
        }
        finally
        {
            segment.release();
            for (SSTableSegment other : others)
                other.release();
        }
    }

    /**
     * Ends a comparison when nobody needs it any more, or when the compaction that waits for it is to stop, or a truncation waits.
     */
    void checkStop(Set<Descriptor> compacted)
    {
        if (isClosed)
            throw new AbortedOperationException();
        if (compacted.isEmpty())
        {
            // streamed sstables are compared while a truncation can't begin
            if (cfs.isTruncationWaiting())
                throw new AbortedOperationException();
            return;
        }
        for (TableOperation operation : CompactionManager.instance.active.getTableOperations())
        {
            if (!operation.isStopRequested())
                continue;
            for (SSTableReader sstable : operation.getProgress().sstables())
            {
                if (compacted.contains(sstable.descriptor))
                    throw new AbortedOperationException();
            }
        }
    }

    /**
     * Compares merged documents of sstables that are about to be added to the table with a segment of others, as one that this node has written is compared then.
     */
    void prepareAdded(Iterable<SSTableReader> sstables)
    {
        for (SSTableReader sstable : sstables)
        {
            if (sstable.openReason == SSTableReader.OpenReason.EARLY)
                continue;
            SSTableSegment segment = openAdded(sstable);
            if (segment != null)
                compareShared(segment, Collections.emptySet());
        }
    }

    /**
     * @return {@code null} if there is nothing to compare now
     */
    @Nullable
    private SSTableSegment openAdded(SSTableReader sstable)
    {
        synchronized (this)
        {
            if (isClosed || prepared.containsKey(sstable.descriptor) || segments.containsKey(sstable.descriptor))
                return null;
        }
        SSTableSegment segment;
        try
        {
            IndexComponents.ForWrite build = components.complete(sstable);
            if (build == null)
                return null;
            segment = new SSTableSegment(sstable.descriptor, components.files(build), saved, (damaged, damage) -> {});
        }
        catch (IOException | RuntimeException | FSError e)
        {
            // the one that is opened when the sstable is there decides what happens then
            logger.debug("Can't open the segment of {} for the JSON index {} yet", sstable.descriptor, name, e);
            return null;
        }
        synchronized (this)
        {
            if (!isClosed && prepared.putIfAbsent(sstable.descriptor, segment) == null)
                return segment;
        }
        segment.release();
        return null;
    }

    void discardPrepared(Descriptor descriptor)
    {
        SSTableSegment segment;
        synchronized (this)
        {
            segment = prepared.remove(descriptor);
            if (segment == null)
                return;
            segment.remove();
            for (SSTableSegment other : segments.values())
                other.forget(descriptor);
        }
        saved.forget(segment);
        forgetShared(segment);
    }

    /**
     * @return the ranges that this node replicates or will soon, in the order of the ring and without overlaps. All if it has or knows none
     */
    List<AbstractBounds<PartitionPosition>> rangesOfNode()
    {
        AbstractReplicationStrategy strategy = cfs.keyspace.getReplicationStrategy();
        TokenMetadata tokens = StorageService.instance.getTokenMetadataForKeyspace(cfs.getKeyspaceName());
        long ringVersion = tokens.getRingVersion();
        // another one after each change
        PendingRangeMaps pending = tokens.getPendingRanges(cfs.getKeyspaceName());
        RangesOfNode known = rangesOfNode;
        if (known == null || known.strategy != strategy || known.ringVersion != ringVersion || known.pending != pending)
            rangesOfNode = known = new RangesOfNode(strategy, ringVersion, pending, findRangesOfNode(strategy, tokens));
        return known.ranges;
    }

    /**
     * Goes through all tokens of the ring.
     */
    private List<AbstractBounds<PartitionPosition>> findRangesOfNode(AbstractReplicationStrategy strategy, TokenMetadata tokens)
    {
        List<Range<Token>> replicated = new ArrayList<>();
        for (Replica replica : strategy.getAddressReplicas(FBUtilities.getBroadcastAddressAndPort()))
            replicated.add(replica.range());
        for (Replica replica : tokens.getPendingRanges(cfs.getKeyspaceName(), FBUtilities.getBroadcastAddressAndPort()))
            replicated.add(replica.range());
        if (replicated.isEmpty())
            return List.of(DataRange.allData(cfs.getPartitioner()).keyRange());
        List<AbstractBounds<PartitionPosition>> ranges = new ArrayList<>();
        for (Range<Token> range : Range.normalize(replicated))
            ranges.add(Range.makeRowRange(range));
        return ranges;
    }

    private static final class RangesOfNode
    {
        private final AbstractReplicationStrategy strategy;
        private final long ringVersion;
        @Nullable
        private final PendingRangeMaps pending;
        private final List<AbstractBounds<PartitionPosition>> ranges;

        private RangesOfNode(AbstractReplicationStrategy strategy, long ringVersion, @Nullable PendingRangeMaps pending, List<AbstractBounds<PartitionPosition>> ranges)
        {
            this.strategy = strategy;
            this.ringVersion = ringVersion;
            this.pending = pending;
            this.ranges = ranges;
        }
    }

    /**
     * An sstable can have only rows of other nodes. No search of this node asks for these, unless it gets their ranges or is asked for all that it has.
     *
     * @return those that searches need
     */
    List<SSTableSegment> needed(Collection<SSTableSegment> all)
    {
        List<AbstractBounds<PartitionPosition>> ranges = rangesOfNode();
        List<SSTableSegment> needed = new ArrayList<>(all.size());
        for (SSTableSegment segment : all)
        {
            if (segment.overlapsAny(ranges))
                needed.add(segment);
        }
        return needed;
    }

    /**
     * Lets the next comparison have these as well.
     */
    void want(List<SSTableSegment> searched)
    {
        wanted.updateAndGet(before -> {
            Set<Descriptor> all = new HashSet<>(before);
            for (SSTableSegment segment : searched)
                all.add(segment.descriptor);
            return all;
        });
    }

    /**
     * @param isTaken whether they are compared now
     * @return those that are {@link #needed}, and those that searches wait for
     */
    List<SSTableSegment> toCompare(Collection<SSTableSegment> all, boolean isTaken)
    {
        Set<Descriptor> ofSearch = isTaken ? wanted.getAndSet(Collections.emptySet()) : wanted.get();
        List<SSTableSegment> compared = needed(all);
        if (ofSearch.isEmpty())
            return compared;
        Set<SSTableSegment> known = new HashSet<>(compared);
        for (SSTableSegment segment : all)
        {
            if (ofSearch.contains(segment.descriptor) && !known.contains(segment))
                compared.add(segment);
        }
        return compared;
    }

    /**
     * Called when sstables have left the table.
     */
    void remove(Set<Descriptor> removed)
    {
        List<SSTableSegment> gone = new ArrayList<>();
        Snapshot old = null;
        synchronized (this)
        {
            for (Descriptor descriptor : removed)
            {
                SSTableSegment segment = segments.remove(descriptor);
                if (segment != null)
                {
                    segment.markRemoved();
                    gone.add(segment);
                }
                changes.remove(descriptor);
                noLongerDamaged(descriptor);
                for (SSTableSegment other : segments.values())
                    other.forget(descriptor);
            }
            if (!gone.isEmpty())
                old = replaceSnapshotLocked();
        }
        if (old != null)
            old.release();
        // queries don't wait for this, as the file can be written again just now
        for (SSTableSegment segment : gone)
        {
            saved.forget(segment);
            forgetShared(segment);
        }
    }

    private void forgetShared(SSTableSegment segment)
    {
        if (areMerged())
            sharedRows.forget(segment);
    }

    synchronized void forget(Memtable memtable)
    {
        for (SSTableSegment segment : segments.values())
            segment.replacedByMemtable.remove(memtable);
    }

    /**
     * @param descriptor of an sstable; there is no segment for anything else
     */
    boolean has(Object descriptor)
    {
        return snapshot.contains(descriptor);
    }

    private boolean isLive(SSTableReader sstable)
    {
        return cfs.getTracker().getView().liveSSTables().contains(sstable);
    }

    /**
     * @return {@code null} for an sstable that isn't in the table yet, as its size isn't counted
     */
    @Nullable
    private Tracker trackerOf(SSTableReader sstable)
    {
        return isLive(sstable) ? cfs.getTracker() : null;
    }
}
