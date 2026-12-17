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

package org.apache.cassandra.db.compaction;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.google.common.collect.ImmutableSet;

import com.datastax.bdp.cassandra.db.tiered.TieredCompactionAwareWriter;
import com.datastax.bdp.cassandra.db.tiered.TieredStorageStrategy;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.compaction.writers.CompactionAwareWriter;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;

/**
 * Runs a compaction a tier's strategy or {@link TieredCompactionStrategy} picked, writing its output to the tiers.
 */
class TieredCompactionTask extends CompactionTask
{
    private final TieredStorageStrategy storageStrategy;
    private final CompactionTask task;
    // the path of each tier the compaction can write to, chosen once so that the space check, the writer and the
    // reservation of its space agree
    private volatile Directories.DataDirectory[] locations;
    private volatile Set<SSTableReader> locationsInputs;
    private volatile TieredCompactionAwareWriter writer;

    TieredCompactionTask(TieredCompactionStrategy strategy, TieredStorageStrategy storageStrategy, CompactionTask task)
    {
        super(task.realm, task.transaction, null, task.gcBefore, task.keepOriginals, strategy, null);
        this.storageStrategy = storageStrategy;
        this.task = task;
        for (CompactionObserver observer : task.getCompObservers())
            addObserver(observer);
    }

    @Override
    public CompactionAwareWriter getCompactionAwareWriter(CompactionRealm realm, Directories directories, Set<SSTableReader> nonExpiredSSTables)
    {
        if (!nonExpiredSSTables.equals(locationsInputs))
            chooseLocations(nonExpiredSSTables);
        writer = new TieredCompactionAwareWriter(storageStrategy, locations, realm, directories, transaction, nonExpiredSSTables, keepOriginals);
        return writer;
    }

    /**
     * The tiers the compaction of {@code sstables} can write to. Rows only age, so these are the tier of the newest
     * input and the older ones, or all of them for an input in no tier. A row whose oldest cell is purged can still
     * move to a younger tier, whose writer then chooses its path.
     */
    private List<TieredStorageStrategy.Tier> getOutputTiers(Set<SSTableReader> sstables)
    {
        List<TieredStorageStrategy.Tier> tiers = storageStrategy.getTiers();
        if (sstables.isEmpty())
            return Collections.emptyList();
        int first = tiers.size() - 1;
        for (SSTableReader sstable : sstables)
        {
            TieredStorageStrategy.Tier tier = storageStrategy.manages(sstable.descriptor.directory);
            first = Math.min(first, tier == null ? 0 : tier.getLevel());
        }
        return tiers.subList(first, tiers.size());
    }

    // a tier the table can't write to gets no path, and fails its writer only if it gets data
    private void chooseLocations(Set<SSTableReader> sstables)
    {
        Directories.DataDirectory[] chosen = new Directories.DataDirectory[storageStrategy.getTiers().size()];
        for (TieredStorageStrategy.Tier tier : getOutputTiers(sstables))
            chosen[tier.getLevel()] = tier.getOutputLocation(sstables);
        locations = chosen;
        locationsInputs = ImmutableSet.copyOf(sstables);
    }

    /**
     * The writer of each tier the compaction can write to needs the whole write size in the path chosen for it.
     */
    @Override
    protected Map<File, Long> getExpectedWriteSizes(Set<SSTableReader> sstables, long writeSize)
    {
        chooseLocations(sstables);
        Map<File, Long> expectedWriteSizes = new HashMap<>();
        for (File directory : chosenDirectories())
            expectedWriteSizes.merge(directory, writeSize, Long::sum);
        return expectedWriteSizes;
    }

    private List<File> chosenDirectories()
    {
        Directories.DataDirectory[] chosen = locations;
        List<File> directories = new ArrayList<>();
        for (int level = 0; chosen != null && level < chosen.length; level++)
        {
            if (chosen[level] != null)
                directories.add(storageStrategy.getTier(level).getDirectories().getLocationForDisk(chosen[level]));
        }
        return directories;
    }

    /**
     * The paths the writer has opened sstables in, or the chosen ones until it opens one.
     */
    @Override
    protected List<File> getOutputDirectories()
    {
        TieredCompactionAwareWriter current = writer;
        List<File> opened = current != null ? current.getOpenedDirectories() : Collections.emptyList();
        return opened.isEmpty() ? chosenDirectories() : opened;
    }

    @Override
    public AbstractCompactionTask setUserDefined(boolean isUserDefined)
    {
        task.setUserDefined(isUserDefined);
        return super.setUserDefined(isUserDefined);
    }

    @Override
    protected int getLevel()
    {
        return task.getLevel();
    }

    @Override
    protected CompactionController getCompactionController(Set<SSTableReader> toCompact)
    {
        // a garbage collection's controller takes its tombstone option
        return compactionType == OperationType.GARBAGE_COLLECT ? super.getCompactionController(toCompact) : task.getCompactionController(toCompact);
    }

    @Override
    protected boolean partialCompactionsAcceptable()
    {
        return task.partialCompactionsAcceptable();
    }
}
