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

package com.datastax.bdp.cassandra.db.tiered;

import java.nio.file.FileStore;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import javax.annotation.Nullable;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;

import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.DisallowedDirectories;
import org.apache.cassandra.db.LivenessInfo;
import org.apache.cassandra.db.compaction.CompactionManager;
import org.apache.cassandra.db.compaction.CompactionStrategy;
import org.apache.cassandra.db.compaction.CompactionStrategyFactory;
import org.apache.cassandra.db.compaction.DateTieredCompactionStrategy;
import org.apache.cassandra.db.compaction.TimeWindowCompactionStrategy;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.FSError;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.Clock;

/**
 * Decides the tier of each row and deletion of a table on TieredCompactionStrategy: the first tier whose
 * {@code max_tier_ages} (in seconds) its oldest timestamp is within, and the last tier otherwise. The table's
 * {@code tiering_strategy}, DSE's TimeWindowStorageStrategy or DateTieredStorageStrategy, names the compaction strategy
 * of each tier over the sstables in its paths: TimeWindowCompactionStrategy or DateTieredCompactionStrategy.
 */
public final class TieredStorageStrategy
{
    static final String TIMESTAMP_RESOLUTION = "timestamp_resolution";
    static final TimeUnit DEFAULT_TIMESTAMP_RESOLUTION = TimeUnit.MICROSECONDS;
    static final String MAX_TIER_AGES = "max_tier_ages";
    private static final String PACKAGE = TieredStorageStrategy.class.getPackage().getName() + '.';
    private static final Map<String, Class<? extends CompactionStrategy>> TIER_COMPACTION =
        ImmutableMap.of("TimeWindowStorageStrategy", TimeWindowCompactionStrategy.class,
                        PACKAGE + "TimeWindowStorageStrategy", TimeWindowCompactionStrategy.class,
                        "DateTieredStorageStrategy", DateTieredCompactionStrategy.class,
                        PACKAGE + "DateTieredStorageStrategy", DateTieredCompactionStrategy.class);

    private final CompactionStrategyFactory factory;
    final TableMetadata metadata;
    private final TimeUnit resolution;
    private final List<Tier> tiers;

    public TieredStorageStrategy(CompactionStrategyFactory factory, String tieringStrategy, TieredStorageConfig config, Map<String, String> options)
    {
        this.factory = factory;
        this.metadata = factory.getRealm().metadata();
        this.resolution = resolution(options);
        Class<? extends CompactionStrategy> compactionClass = tierCompactionClass(tieringStrategy);
        long[] maxAges = getMaxAges(options);
        Map<String, String> compactionOptions = new HashMap<>(options);
        compactionOptions.remove(MAX_TIER_AGES);
        int numTiers = Math.min(maxAges.length + 1, config.tiers.size());
        ImmutableList.Builder<Tier> tiers = ImmutableList.builder();
        for (int level = 0; level < numTiers; level++)
        {
            long maxAge = level < maxAges.length ? resolution.convert(maxAges[level], TimeUnit.SECONDS) : Long.MAX_VALUE;
            tiers.add(new Tier(level, config.tiers.get(level), compactionClass, compactionOptions, maxAge));
        }
        this.tiers = tiers.build();
    }

    /**
     * The time a writer places what it writes by, the time it starts: now, in the timestamp resolution.
     */
    public long now()
    {
        return resolution.convert(Clock.Global.currentTimeMillis(), TimeUnit.MILLISECONDS);
    }

    public List<Tier> getTiers()
    {
        return tiers;
    }

    public Tier getTier(int level)
    {
        return tiers.get(level);
    }

    /**
     * The tier of the rows and deletions no tier applies to: the last.
     */
    public Tier getDefaultTier()
    {
        return tiers.get(tiers.size() - 1);
    }

    public int getTierForRow(Row row, long now)
    {
        return getTier(now - getMinTimestamp(row));
    }

    public int getTierForDeletion(DeletionTime deletion, long now)
    {
        return getTier(now - deletion.markedForDeleteAt());
    }

    private int getTier(long age)
    {
        for (Tier tier : tiers)
        {
            if (age <= tier.maxAge)
                return tier.level;
        }
        return getDefaultTier().level;
    }

    /**
     * The oldest timestamp of a row: of its liveness, deletion, cells and complex deletions.
     */
    private static long getMinTimestamp(Row row)
    {
        LivenessInfo liveness = row.primaryKeyLivenessInfo();
        long minTimestamp = liveness.isEmpty() ? Long.MAX_VALUE : liveness.timestamp();
        if (!row.deletion().isLive())
            minTimestamp = Math.min(minTimestamp, row.deletion().time().markedForDeleteAt());
        for (ColumnData data : row)
        {
            if (data instanceof Cell)
            {
                minTimestamp = Math.min(minTimestamp, ((Cell<?>) data).timestamp());
            }
            else
            {
                ComplexColumnData complex = (ComplexColumnData) data;
                for (Cell<?> cell : complex)
                    minTimestamp = Math.min(minTimestamp, cell.timestamp());
                if (!complex.complexDeletion().isLive())
                    minTimestamp = Math.min(minTimestamp, complex.complexDeletion().markedForDeleteAt());
            }
        }
        return minTimestamp;
    }

    /**
     * The tier whose paths hold {@code file}, or null if none does.
     */
    public Tier manages(File file)
    {
        Path path = file.toCanonical().toPath();
        for (Tier tier : tiers)
        {
            if (tier.managesPath(path))
                return tier;
        }
        return null;
    }

    private static Class<? extends CompactionStrategy> tierCompactionClass(String tieringStrategy)
    {
        Class<? extends CompactionStrategy> compactionClass = TIER_COMPACTION.get(tieringStrategy);
        if (compactionClass == null)
            throw new ConfigurationException(String.format("Unknown tiering strategy %s: this release has TimeWindowStorageStrategy " +
                                                           "and DateTieredStorageStrategy", tieringStrategy));
        return compactionClass;
    }

    private static TimeUnit resolution(Map<String, String> options)
    {
        String resolution = options.get(TIMESTAMP_RESOLUTION);
        return resolution == null ? DEFAULT_TIMESTAMP_RESOLUTION : TimeUnit.valueOf(resolution);
    }

    private static long[] getMaxAges(Map<String, String> options)
    {
        String[] ages = options.get(MAX_TIER_AGES).split(",");
        long[] maxAges = new long[ages.length];
        for (int i = 0; i < ages.length; i++)
            maxAges[i] = Long.parseLong(ages[i].trim());
        return maxAges;
    }

    /**
     * Validates the options of the tiering strategy {@code tieringStrategy}, and returns those it doesn't take.
     */
    public static Map<String, String> validateOptions(String tieringStrategy, Map<String, String> options) throws ConfigurationException
    {
        Class<? extends CompactionStrategy> compactionClass = tierCompactionClass(tieringStrategy);
        if (!options.containsKey(MAX_TIER_AGES))
            throw new ConfigurationException(String.format("%s not specified", MAX_TIER_AGES));
        long[] maxAges;
        try
        {
            maxAges = getMaxAges(options);
        }
        catch (NumberFormatException e)
        {
            throw new ConfigurationException(String.format("Invalid max ages value %s (%s)", options.get(MAX_TIER_AGES), e.getMessage()));
        }
        if (maxAges.length < 1)
            throw new ConfigurationException(String.format("at least one age must be specified for %s", MAX_TIER_AGES));
        try
        {
            resolution(options);
        }
        catch (IllegalArgumentException e)
        {
            throw new ConfigurationException(String.format("timestamp_resolution %s is not valid", options.get(TIMESTAMP_RESOLUTION)));
        }
        long lastAge = 0;
        for (long maxAge : maxAges)
        {
            if (maxAge < 1)
                throw new ConfigurationException(String.format("all max ages specified for %s must be greater than 0", MAX_TIER_AGES));
            if (maxAge <= lastAge)
                throw new ConfigurationException(String.format("Each tier age must be higher than the last (%s <= %s)", maxAge, lastAge));
            lastAge = maxAge;
        }
        Map<String, String> unchecked = new HashMap<>(options);
        unchecked.remove(MAX_TIER_AGES);
        return compactionClass == DateTieredCompactionStrategy.class ? DateTieredCompactionStrategy.validateOptions(unchecked)
                                                                    : TimeWindowCompactionStrategy.validateOptions(unchecked);
    }

    public class Tier
    {
        private final int level;
        private final List<File> paths;
        private final Directories directories;
        private final CompactionStrategy compactionStrategy;
        private final long maxAge;

        private Tier(int level, TieredStorageConfig.Tier config, Class<? extends CompactionStrategy> compactionClass, Map<String, String> options, long maxAge)
        {
            this.level = level;
            this.paths = config.paths;
            this.directories = config.createDirectories(metadata);
            this.compactionStrategy = factory.createStrategy(CompactionParams.create(compactionClass, options));
            this.maxAge = maxAge;
        }

        public int getLevel()
        {
            return level;
        }

        public Directories getDirectories()
        {
            return directories;
        }

        /**
         * The path of this tier that a writer of the table goes to: of those the table can write to, the one with the
         * most {@link #getOutputSpace output space}; null if the table can't write to any.
         */
        @Nullable
        public Directories.DataDirectory getOutputLocation(Set<SSTableReader> inputs)
        {
            Map<FileStore, Long> pending = pendingWrites(inputs);
            Directories.DataDirectory output = null;
            long outputSpace = Long.MIN_VALUE;
            for (File path : paths)
            {
                Directories.DataDirectory location = new Directories.DataDirectory(path);
                if (DisallowedDirectories.isUnwritable(location.location) || DisallowedDirectories.isUnwritable(directories.getLocationForDisk(location)))
                    continue;
                long space = getOutputSpace(location, pending);
                if (space > outputSpace)
                {
                    output = location;
                    outputSpace = space;
                }
            }
            return output;
        }

        /**
         * The space compactions can use for the table in {@code location}, the budget the space check of a compaction
         * uses: that of the file system of the table's directory, net of what running operations other than the one
         * of {@code inputs} are still to write there.
         */
        public long getOutputSpace(Directories.DataDirectory location, Set<SSTableReader> inputs)
        {
            return getOutputSpace(location, pendingWrites(inputs));
        }

        // Long.MIN_VALUE if the file system of the table's directory can't be found, as when its disk is missing
        private long getOutputSpace(Directories.DataDirectory location, Map<FileStore, Long> pending)
        {
            try
            {
                FileStore fileStore = Directories.getFileStore(directories.getLocationForDisk(location));
                return Directories.getAvailableSpaceForCompactions(fileStore) - pending.getOrDefault(fileStore, 0L);
            }
            catch (FSError e)
            {
                return Long.MIN_VALUE;
            }
        }

        private Map<FileStore, Long> pendingWrites(Set<SSTableReader> inputs)
        {
            Map<FileStore, Long> pending = new HashMap<>();
            CompactionManager.instance.active.estimatedRemainingWriteToDiskBytes(progress -> Collections.disjoint(progress.sstables(), inputs)).forEach((directory, bytes) -> {
                try
                {
                    pending.merge(Directories.getFileStore(directory), bytes, Long::sum);
                }
                catch (FSError e)
                {
                    // nothing is written where the disk is missing
                }
            });
            return pending;
        }

        public CompactionStrategy getCompactionStrategy()
        {
            return compactionStrategy;
        }

        boolean managesPath(Path path)
        {
            for (File tierPath : paths)
            {
                if (path.startsWith(tierPath.toPath()))
                    return true;
            }
            return false;
        }

        @Override
        public String toString()
        {
            return "tier " + level + ' ' + paths;
        }
    }
}
