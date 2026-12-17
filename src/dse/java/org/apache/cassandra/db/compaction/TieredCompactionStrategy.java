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
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.datastax.bdp.cassandra.db.tiered.TieredSSTableMultiWriter;
import com.datastax.bdp.cassandra.db.tiered.TieredStorageConfig;
import com.datastax.bdp.cassandra.db.tiered.TieredStorageConfigurations;
import com.datastax.bdp.cassandra.db.tiered.TieredStorageStrategy;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.SerializationHeader;
import org.apache.cassandra.db.commitlog.CommitLogPosition;
import org.apache.cassandra.db.commitlog.IntervalSet;
import org.apache.cassandra.db.lifecycle.LifecycleNewTracker;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SSTableMultiWriter;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.utils.TimeUUID;

/**
 * DSE's TieredCompactionStrategy: the tier set {@code config} of {@code tiered_storage_options} gives the tiers, and
 * the {@code tiering_strategy} puts each row and deletion in one, compacting each tier with its own strategy. Flush,
 * streaming and compaction write to the tiers. The sstables in no tier, such as those of a table altered to this
 * strategy, are compacted with the last tier's and rewritten into the tiers one at a time.
 */
public class TieredCompactionStrategy extends LegacyAbstractCompactionStrategy
{
    private static final Logger logger = LoggerFactory.getLogger(TieredCompactionStrategy.class);

    public static final String CONFIG = "config";
    public static final String TIERING_STRATEGY = "tiering_strategy";

    private final TieredStorageStrategy storageStrategy;
    private final Set<CompactionSSTable> orphans = new HashSet<>();

    public TieredCompactionStrategy(CompactionStrategyFactory factory, Map<String, String> options)
    {
        super(factory, options);
        String configName = options.get(CONFIG);
        TieredStorageConfig config = TieredStorageConfigurations.getConfigOrDefault(configName, realm.metadata());
        Map<String, String> localOptions = config.applyLocalOptions(options);
        storageStrategy = new TieredStorageStrategy(factory, localOptions.get(TIERING_STRATEGY), config, cleanStrategyOptions(localOptions));
    }

    private static Map<String, String> cleanStrategyOptions(Map<String, String> options)
    {
        Map<String, String> cleaned = new HashMap<>(options);
        cleaned.remove(CONFIG);
        cleaned.remove(TIERING_STRATEGY);
        cleaned.remove(CompactionParams.Option.CLASS.toString());
        return cleaned;
    }

    public TieredStorageStrategy getStorageStrategy()
    {
        return storageStrategy;
    }

    private static LegacyAbstractCompactionStrategy strategy(TieredStorageStrategy.Tier tier)
    {
        return (LegacyAbstractCompactionStrategy) tier.getCompactionStrategy();
    }

    private TieredStorageStrategy.Tier tierFor(CompactionSSTable sstable)
    {
        TieredStorageStrategy.Tier tier = storageStrategy.manages(sstable.getDescriptor().directory);
        return tier == null ? storageStrategy.getDefaultTier() : tier;
    }

    // the wrapping task runs the transaction; a task rejected before that has closed it
    private AbstractCompactionTask wrap(AbstractCompactionTask task)
    {
        return task.handOver() ? new TieredCompactionTask(this, storageStrategy, (CompactionTask) task) : task;
    }

    private List<AbstractCompactionTask> wrap(Collection<AbstractCompactionTask> tasks)
    {
        List<AbstractCompactionTask> wrapped = new ArrayList<>(tasks.size());
        for (AbstractCompactionTask task : tasks)
            wrapped.add(wrap(task));
        return wrapped;
    }

    @Override
    public AbstractCompactionTask createCompactionTask(LifecycleTransaction txn, long gcBefore, long maxSSTableBytes)
    {
        TieredStorageStrategy.Tier tier = tierFor(txn.originals().iterator().next());
        return wrap(tier.getCompactionStrategy().createCompactionTask(txn, gcBefore, maxSSTableBytes));
    }

    @Override
    protected AbstractCompactionTask createCompactionTask(long gcBefore, LifecycleTransaction txn, boolean isMaximal, boolean splitOutput)
    {
        return wrap(super.createCompactionTask(gcBefore, txn, isMaximal, splitOutput));
    }

    @Override
    public synchronized Collection<AbstractCompactionTask> getNextBackgroundTasks(long gcBefore)
    {
        for (TieredStorageStrategy.Tier tier : storageStrategy.getTiers())
        {
            Collection<AbstractCompactionTask> tasks = tier.getCompactionStrategy().getNextBackgroundTasks(gcBefore);
            if (!tasks.isEmpty())
                return wrap(tasks);
        }
        return relocationTasks(gcBefore);
    }

    @Override
    public synchronized CompactionTasks getMaximalTasks(long gcBefore, boolean splitOutput, int permittedParallelism)
    {
        removeDeadSSTables();
        List<AbstractCompactionTask> tasks = new ArrayList<>();
        for (TieredStorageStrategy.Tier tier : storageStrategy.getTiers())
            tasks.addAll(wrap(tier.getCompactionStrategy().getMaximalTasks(gcBefore, splitOutput, permittedParallelism)));
        tasks.addAll(relocationTasks(gcBefore));
        return CompactionTasks.create(tasks);
    }

    // an sstable in no tier is rewritten into the tiers on its own
    private Collection<AbstractCompactionTask> relocationTasks(long gcBefore)
    {
        synchronized (orphans)
        {
            for (CompactionSSTable sstable : orphans)
            {
                if (sstable.isMarkedSuspect())
                    continue;
                LifecycleTransaction txn = realm.tryModify(Collections.singleton(sstable), OperationType.COMPACTION);
                if (txn != null)
                    return ImmutableList.of(wrap(new CompactionTask(realm, txn, gcBefore, false, this)));
            }
            // an sstable that couldn't be marked compacting may no longer be live
            removeDeadSSTables(orphans);
        }
        return ImmutableList.of();
    }

    @Override
    public void replaceSSTables(Collection<CompactionSSTable> removed, Collection<CompactionSSTable> added)
    {
        for (CompactionSSTable sstable : removed)
            removeSSTable(sstable);
        for (CompactionSSTable sstable : added)
            addSSTable(sstable);
    }

    @Override
    void addSSTable(CompactionSSTable sstable)
    {
        TieredStorageStrategy.Tier tier = storageStrategy.manages(sstable.getDescriptor().directory);
        if (tier == null)
        {
            synchronized (orphans)
            {
                if (orphans.isEmpty())
                    logger.info("{} has sstables outside of the tiers of its tiered storage configuration, which it rewrites into the tiers",
                                realm.metadata());
                orphans.add(sstable);
            }
            tier = storageStrategy.getDefaultTier();
        }
        strategy(tier).addSSTable(sstable);
    }

    @Override
    void removeSSTable(CompactionSSTable sstable)
    {
        for (TieredStorageStrategy.Tier tier : storageStrategy.getTiers())
            strategy(tier).removeSSTable(sstable);
        synchronized (orphans)
        {
            orphans.remove(sstable);
        }
    }

    @Override
    void removeDeadSSTables()
    {
        for (TieredStorageStrategy.Tier tier : storageStrategy.getTiers())
            strategy(tier).removeDeadSSTables();
        removeDeadSSTables(orphans);
    }

    @Override
    public Set<CompactionSSTable> getSSTables()
    {
        ImmutableSet.Builder<CompactionSSTable> sstables = ImmutableSet.builder();
        for (TieredStorageStrategy.Tier tier : storageStrategy.getTiers())
            sstables.addAll(tier.getCompactionStrategy().getSSTables());
        return sstables.build();
    }

    @Override
    public Collection<Collection<CompactionSSTable>> groupSSTablesForAntiCompaction(Collection<? extends CompactionSSTable> sstablesToGroup)
    {
        Map<TieredStorageStrategy.Tier, List<CompactionSSTable>> byTier = new LinkedHashMap<>();
        for (CompactionSSTable sstable : sstablesToGroup)
            byTier.computeIfAbsent(storageStrategy.manages(sstable.getDescriptor().directory), tier -> new ArrayList<>()).add(sstable);
        List<Collection<CompactionSSTable>> groups = new ArrayList<>();
        for (Map.Entry<TieredStorageStrategy.Tier, List<CompactionSSTable>> entry : byTier.entrySet())
        {
            groups.addAll(entry.getKey() == null ? super.groupSSTablesForAntiCompaction(entry.getValue())
                                                 : entry.getKey().getCompactionStrategy().groupSSTablesForAntiCompaction(entry.getValue()));
        }
        return groups;
    }

    @Override
    public int getEstimatedRemainingTasks()
    {
        int tasks = 0;
        for (TieredStorageStrategy.Tier tier : storageStrategy.getTiers())
            tasks += tier.getCompactionStrategy().getEstimatedRemainingTasks();
        synchronized (orphans)
        {
            return tasks + orphans.size();
        }
    }

    @Override
    public long getMaxSSTableBytes()
    {
        long maxBytes = Long.MIN_VALUE;
        for (TieredStorageStrategy.Tier tier : storageStrategy.getTiers())
            maxBytes = Math.max(maxBytes, tier.getCompactionStrategy().getMaxSSTableBytes());
        return maxBytes;
    }

    @Override
    public synchronized void startup()
    {
        super.startup();
        for (TieredStorageStrategy.Tier tier : storageStrategy.getTiers())
            tier.getCompactionStrategy().startup();
    }

    @Override
    public synchronized void shutdown()
    {
        super.shutdown();
        for (TieredStorageStrategy.Tier tier : storageStrategy.getTiers())
            tier.getCompactionStrategy().shutdown();
    }

    @Override
    public SSTableMultiWriter createSSTableMultiWriter(Descriptor descriptor,
                                                       long keyCount,
                                                       long repairedAt,
                                                       TimeUUID pendingRepair,
                                                       boolean isTransient,
                                                       IntervalSet<CommitLogPosition> commitLogPositions,
                                                       int sstableLevel,
                                                       SerializationHeader header,
                                                       Collection<Index.Group> indexGroups,
                                                       LifecycleNewTracker lifecycleNewTracker)
    {
        return new TieredSSTableMultiWriter(storageStrategy, realm, keyCount, repairedAt, pendingRepair, isTransient,
                                            commitLogPositions, sstableLevel, header, indexGroups, lifecycleNewTracker);
    }

    @Override
    public boolean supportsEarlyOpen()
    {
        return false;
    }

    @Override
    public boolean choosesSSTableLocations()
    {
        return true;
    }

    /**
     * Those of the sstable's tier, or of the last tier for an sstable in none, as on DSE.
     */
    @Override
    public Directories getDirectoriesForRewrite(CompactionSSTable sstable)
    {
        return tierFor(sstable).getDirectories();
    }

    @Override
    public boolean supportsCursorCompaction()
    {
        return false;
    }

    /**
     * A schema change or the JMX setter can't give a table a tier set this node doesn't have.
     */
    public static void validateOptionsForChange(Map<String, String> options) throws ConfigurationException
    {
        String config = options.get(CONFIG);
        if (config != null && TieredStorageConfigurations.getConfig(config) == null)
            throw new ConfigurationException(String.format("The tiered storage configuration '%s' does not exist in tiered_storage_options", config));
    }

    public static Map<String, String> validateOptions(Map<String, String> options) throws ConfigurationException
    {
        // as on DSE, the min and max thresholds aren't added to the options of a table on this strategy
        if (options == CompactionStrategyOptions.DEFAULT_THRESHOLDS)
            return new HashMap<>(options);

        for (String option : new String[]{ CONFIG, TIERING_STRATEGY })
        {
            if (!options.containsKey(option))
                throw new ConfigurationException(String.format("The compaction option '%s' must be specified for %s", option, TieredCompactionStrategy.class.getSimpleName()));
        }
        Map<String, String> unchecked = new HashMap<>(TieredStorageStrategy.validateOptions(options.get(TIERING_STRATEGY), options));
        unchecked.remove(CONFIG);
        unchecked.remove(TIERING_STRATEGY);
        return unchecked;
    }
}
