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
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.schema.TableId;
import org.apache.cassandra.schema.TableMetadata;

/**
 * DSE's MemoryOnlyStrategy. It picks sstables to compact as DSE 6.8 and 6.9 do: once there are
 * {@code mos_min_threshold} of them, all of them up to {@code mos_max_threshold}, largest first, with at most
 * {@code mos_max_active_compactions} compactions of the table at a time, each smaller than what the running ones have
 * left. Unlike DSE, it doesn't lock the table's sstables in memory.
 */
public class MemoryOnlyStrategy extends LegacyAbstractCompactionStrategy.WithSSTableList
{
    private static final Logger logger = LoggerFactory.getLogger(MemoryOnlyStrategy.class);

    static final String MIN_THRESHOLD_KEY = "mos_min_threshold";
    static final String MAX_THRESHOLD_KEY = "mos_max_threshold";
    static final String MAX_ACTIVE_COMPACTIONS_KEY = "mos_max_active_compactions";

    // a strategy is created for each repair state and at each reload, so the tables that were logged are kept here
    private static final Set<TableId> logged = ConcurrentHashMap.newKeySet();

    private final Set<CompactionSSTable> sstables = new HashSet<>();
    private final int minThreshold;
    private final int maxThreshold;
    private final int maxActiveCompactions;

    public MemoryOnlyStrategy(CompactionStrategyFactory factory, Map<String, String> options)
    {
        super(factory, options);
        minThreshold = intOption(options, MIN_THRESHOLD_KEY, 2);
        maxThreshold = intOption(options, MAX_THRESHOLD_KEY, 32);
        maxActiveCompactions = intOption(options, MAX_ACTIVE_COMPACTIONS_KEY, 100);
        TableMetadata table = realm.metadata();
        if (logged.add(table.id))
            logger.info("{} uses MemoryOnlyStrategy, which compacts it as DSE does but doesn't lock its sstables in memory", table);
    }

    @Override
    protected synchronized List<CompactionSSTable> getNextBackgroundSSTables(long gcBefore)
    {
        TableId id = realm.metadata().id;
        int activeCompactions = 0;
        long minRemainingBytes = Long.MAX_VALUE;
        for (TableOperation operation : CompactionManager.instance.active.getTableOperations())
        {
            TableOperation.Progress progress = operation.getProgress();
            if (progress.metadata() != null && id.equals(progress.metadata().id))
            {
                activeCompactions++;
                minRemainingBytes = Math.min(minRemainingBytes, progress.total() - progress.completed());
            }
        }
        if (activeCompactions >= maxActiveCompactions)
            return ImmutableList.of();

        List<CompactionSSTable> candidates = new ArrayList<>();
        synchronized (sstables)
        {
            Iterables.addAll(candidates, nonSuspectAndNotIn(sstables, realm.getCompactingSSTables()));
        }
        if (candidates.size() < minThreshold)
            return ImmutableList.of();

        candidates.sort(Comparator.comparingLong(CompactionSSTable::onDiskLength).reversed());
        long maxBytes = minRemainingBytes / 16 * 15;
        int count = 0;
        long bytes = 0;
        while (count < Math.min(maxThreshold, candidates.size()) && (bytes += candidates.get(count).onDiskLength()) <= maxBytes)
            count++;
        return candidates.subList(0, count);
    }

    public static Map<String, String> validateOptions(Map<String, String> options) throws ConfigurationException
    {
        Map<String, String> uncheckedOptions = CompactionStrategyOptions.validateOptions(options);
        int minThreshold = intOption(options, MIN_THRESHOLD_KEY, 2);
        int maxThreshold = intOption(options, MAX_THRESHOLD_KEY, 32);
        if (minThreshold < 2)
            throw new ConfigurationException(String.format("'%s' must be at least 2", MIN_THRESHOLD_KEY));
        if (minThreshold > maxThreshold)
            throw new ConfigurationException(String.format("'%s' (%d) is greater than '%s' (%d)", MIN_THRESHOLD_KEY, minThreshold, MAX_THRESHOLD_KEY, maxThreshold));
        if (intOption(options, MAX_ACTIVE_COMPACTIONS_KEY, 100) <= 0)
            throw new ConfigurationException(String.format("'%s' must be greater than 0", MAX_ACTIVE_COMPACTIONS_KEY));
        uncheckedOptions.remove(MIN_THRESHOLD_KEY);
        uncheckedOptions.remove(MAX_THRESHOLD_KEY);
        uncheckedOptions.remove(MAX_ACTIVE_COMPACTIONS_KEY);
        return uncheckedOptions;
    }

    private static int intOption(Map<String, String> options, String key, int defaultValue)
    {
        String value = options.get(key);
        try
        {
            return value == null ? defaultValue : Integer.parseInt(value);
        }
        catch (NumberFormatException e)
        {
            throw new ConfigurationException(String.format("Option '%s' must be a number, not '%s'", key, value));
        }
    }

    @Override
    public int getEstimatedRemainingTasks()
    {
        int count = getSSTables().size();
        return count >= minThreshold ? count / maxThreshold + 1 : 0;
    }

    @Override
    public long getMaxSSTableBytes()
    {
        return Long.MAX_VALUE;
    }

    @Override
    public void replaceSSTables(Collection<CompactionSSTable> removed, Collection<CompactionSSTable> added)
    {
        synchronized (sstables)
        {
            sstables.removeAll(removed);
            sstables.addAll(added);
        }
    }

    @Override
    void addSSTable(CompactionSSTable added)
    {
        synchronized (sstables)
        {
            sstables.add(added);
        }
    }

    @Override
    void removeSSTable(CompactionSSTable sstable)
    {
        synchronized (sstables)
        {
            sstables.remove(sstable);
        }
    }

    @Override
    void removeDeadSSTables()
    {
        removeDeadSSTables(sstables);
    }

    @Override
    public Set<CompactionSSTable> getSSTables()
    {
        synchronized (sstables)
        {
            return ImmutableSet.copyOf(sstables);
        }
    }

    @Override
    public String toString()
    {
        return String.format("MemoryOnlyStrategy[%d/%d]", minThreshold, maxThreshold);
    }
}
