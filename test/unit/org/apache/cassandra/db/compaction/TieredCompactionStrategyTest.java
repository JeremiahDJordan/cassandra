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
import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

import com.google.common.base.Strings;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import org.junit.BeforeClass;
import org.junit.Test;

import com.datastax.bdp.cassandra.db.tiered.TieredStorageConfigurations;
import com.datastax.bdp.cassandra.db.tiered.TieredStorageYamlConfig;
import org.apache.cassandra.Util;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.config.YamlConfigurationLoader;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.DisallowedDirectories;
import org.apache.cassandra.db.compaction.writers.DefaultCompactionWriter;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.streaming.CassandraOutgoingFile;
import org.apache.cassandra.dht.BootStrapper;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.io.sstable.IScrubber;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.RangesAtEndpoint;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.snapshot.TableSnapshot;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.OutputHandler;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.TimeUUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tables on TieredCompactionStrategy, with two tiers and two data directories: flush and compaction put each row in
 * the tier of its age, sstables outside the tiers are rewritten into them, a table whose tier set this node lacks
 * writes to the data directories, CREATE and ALTER refuse the strategy in HCD_1, their sstables aren't streamed
 * entire, and once the table is altered to another strategy, relocatesstables moves them into the data directories if
 * they fit.
 */
public class TieredCompactionStrategyTest extends CQLTester
{
    private static final String TIERS = "build/test/cassandra/tiers";
    private static final String TCS = "{'class': 'TieredCompactionStrategy', 'tiering_strategy': 'TimeWindowStorageStrategy', " +
                                      "'config': '%s', 'max_tier_ages': '3600'}";

    @BeforeClass
    public static void setUpClass() // method name must match the @BeforeClass annotated method in CQLTester
    {
        DatabaseDescriptor.daemonInitialization(() -> {
            Config config = DatabaseDescriptor.loadConfig();
            config.storage_compatibility_mode = StorageCompatibilityMode.NONE;
            config.dse_table_features_enabled = true;
            config.data_file_directories = new String[]{ "build/test/cassandra/data", "build/test/cassandra/data2" };
            // strategy2 overrides max_tier_ages with 60 seconds, a number as in dse.yaml
            // strategy3 has two paths in its first tier, listing one of them twice
            Map<String, Object> yaml = ImmutableMap.of("strategy1", ImmutableMap.of("tiers", ImmutableList.of(tier("t0"), tier("t1"))),
                                                       "strategy2", ImmutableMap.of("tiers", ImmutableList.of(tier("l0"), tier("l1")),
                                                                                    "local_options", ImmutableMap.of("max_tier_ages", 60)),
                                                       "strategy3", ImmutableMap.of("tiers", ImmutableList.of(tier("a0", "a1", "a1/../a0"), tier("b0"))));
            config.tiered_storage_options = YamlConfigurationLoader.fromMap(ImmutableMap.of("tiered_storage_options", yaml), Config.class).tiered_storage_options;
            return config;
        });
        CQLTester.setUpClass();
        // tokens, so that the two data directories split them
        TokenMetadata metadata = StorageService.instance.getTokenMetadata();
        metadata.updateNormalTokens(BootStrapper.getRandomTokens(metadata, 10), FBUtilities.getBroadcastAddressAndPort());
    }

    private static Map<String, Object> tier(String... names)
    {
        return ImmutableMap.of("paths", Arrays.stream(names).map(name -> TIERS + '/' + name).collect(Collectors.toList()));
    }

    @Test
    public void testRowsByAge() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v int, PRIMARY KEY (k, c)) WITH compaction = " + String.format(TCS, "strategy1"));
        disableCompaction();
        long now = TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis());
        long old = now - TimeUnit.HOURS.toMicros(2);
        for (int k = 0; k < 10; k++)
        {
            execute("INSERT INTO %s (k, c, v) VALUES (?, 0, 0) USING TIMESTAMP ?", k, now);
            execute("INSERT INTO %s (k, c, v) VALUES (?, 1, 1) USING TIMESTAMP ?", k, old);
            execute("DELETE FROM %s USING TIMESTAMP ? WHERE k = ? AND c > 5", old, k);
        }
        execute("DELETE FROM %s USING TIMESTAMP ? WHERE k = 10", old);
        execute("INSERT INTO %s (k, c, v) VALUES (10, 0, 0) USING TIMESTAMP ?", now);
        flush();

        assertTiersByAge(now);
        assertRowCount(execute("SELECT * FROM %s"), 21);
        compact();
        assertTiersByAge(now);
        assertRowCount(execute("SELECT * FROM %s"), 21);
        assertRows(execute("SELECT c, v FROM %s WHERE k = 10"), row(0, 0));
        assertThat(getCurrentColumnFamilyStore().hasMisplacedSSTables()).isFalse();
        // only the task that ran owned the transaction
        assertThat(CompactionManager.instance.active.getScheduledTasks()).noneMatch(task -> task.affectsAny(getCurrentColumnFamilyStore(), sstable -> true));

        // the sstables are found in the tiers when the table loads them again
        getCurrentColumnFamilyStore().clearUnsafe();
        assertRowCount(execute("SELECT * FROM %s"), 0);
        getCurrentColumnFamilyStore().loadNewSSTables();
        assertTiersByAge(now);
        assertRowCount(execute("SELECT * FROM %s"), 21);
    }

    @Test
    public void testScrubAndGarbageCollect() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH gc_grace_seconds = 0 AND compaction = " + String.format(TCS, "strategy1"));
        disableCompaction();
        long now = TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis());
        long old = now - TimeUnit.HOURS.toMicros(2);
        for (int k = 0; k < 10; k++)
        {
            execute("INSERT INTO %s (k, v) VALUES (?, ?) USING TIMESTAMP ?", k, k, now);
            execute("INSERT INTO %s (k, v) VALUES (?, ?) USING TIMESTAMP ?", k + 10, k, old);
        }
        flush();
        for (int k = 10; k < 15; k++)
            execute("DELETE FROM %s USING TIMESTAMP ? WHERE k = ?", old + 1, k);
        for (int k = 15; k < 20; k++)
            execute("UPDATE %s USING TIMESTAMP ? SET v = ? WHERE k = ?", old + 1, k, k);
        flush();

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertThat(cfs.scrub(true, IScrubber.options().checkData().build(), 1)).isEqualTo(CompactionManager.AllSSTableOpStatus.SUCCESSFUL);
        assertTiersByAge(now);
        // the rows the other sstable deletes are collected
        assertThat(CompactionManager.instance.performGarbageCollection(cfs, CompactionParams.TombstoneOption.ROW, 1)).isEqualTo(CompactionManager.AllSSTableOpStatus.SUCCESSFUL);
        assertTiersByAge(now);
        assertThat(count(false)).isEqualTo(20);
        assertThat(count(true)).isEqualTo(20);
        // so are the cells the other sstable overwrites, leaving the rows their markers
        assertThat(CompactionManager.instance.performGarbageCollection(cfs, CompactionParams.TombstoneOption.CELL, 1)).isEqualTo(CompactionManager.AllSSTableOpStatus.SUCCESSFUL);
        assertTiersByAge(now);
        assertThat(count(false)).isEqualTo(20);
        assertThat(count(true)).isEqualTo(15);
        assertRowCount(execute("SELECT * FROM %s"), 15);
    }

    // the rows, or cells, in the table's live sstables
    private long count(boolean cells)
    {
        long count = 0;
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
        {
            try (ISSTableScanner scanner = sstable.getScanner())
            {
                while (scanner.hasNext())
                {
                    try (UnfilteredRowIterator partition = scanner.next())
                    {
                        while (partition.hasNext())
                        {
                            Unfiltered unfiltered = partition.next();
                            if (unfiltered.isRow())
                                count += cells ? Iterables.size(((Row) unfiltered).cells()) : 1;
                        }
                    }
                }
            }
        }
        return count;
    }

    @Test
    public void testLocalOptions() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = " + String.format(TCS, "strategy2"));
        disableCompaction();
        execute("INSERT INTO %s (k, v) VALUES (0, 0) USING TIMESTAMP ?", TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis()) - TimeUnit.MINUTES.toMicros(30));
        flush();
        assertThat(tiers()).containsOnly("l1");
    }

    @Test
    public void testTierPaths()
    {
        assertThat(TieredStorageConfigurations.getConfig("strategy3").tiers.get(0).paths).hasSize(2);
        Map<String, Object> yaml = ImmutableMap.of("twice", ImmutableMap.of("tiers", ImmutableList.of(tier("t0"), tier("t0"))));
        Map<String, TieredStorageYamlConfig> options = YamlConfigurationLoader.fromMap(ImmutableMap.of("tiered_storage_options", yaml), Config.class).tiered_storage_options;
        assertThatThrownBy(() -> TieredStorageConfigurations.init(options)).hasMessageContaining("belongs to another tier");
    }

    @Test
    public void testCompactionSpace() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = " + String.format(TCS, "strategy1"));
        disableCompaction();
        long now = TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis());
        execute("INSERT INTO %s (k, v) VALUES (0, 0) USING TIMESTAMP ?", now);
        execute("INSERT INTO %s (k, v) VALUES (1, 1) USING TIMESTAMP ?", now - TimeUnit.HOURS.toMicros(2));
        flush();
        assertTiersByAge(now);

        // the compaction of an sstable of t1 writes only to t1, and that of one of t0 to both tiers, in one path each
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        for (SSTableReader sstable : cfs.getLiveSSTables())
        {
            Set<String> tiers = sstable.descriptor.directory.parent().parent().name().equals("t0") ? ImmutableSet.of("t0", "t1") : ImmutableSet.of("t1");
            TieredCompactionTask task = (TieredCompactionTask) cfs.getCompactionStrategy().createCompactionTask(cfs.getTracker().tryModify(sstable, OperationType.COMPACTION),
                                                                                                                CompactionManager.NO_GC, Long.MAX_VALUE);
            Map<File, Long> sizes = task.getExpectedWriteSizes(Collections.singleton(sstable), 100);
            assertThat(sizes.keySet().stream().map(directory -> directory.parent().parent().name())).containsExactlyInAnyOrderElementsOf(tiers);
            assertThat(sizes.values()).containsOnly(100L);

            List<File> targets = new ArrayList<>();
            task.addObserver(new CompactionObserver()
            {
                public void onInProgress(CompactionProgress progress)
                {
                    targets.addAll(progress.getTargetDirectories());
                }

                public void onCompleted(TimeUUID id, Throwable error)
                {
                }
            });
            task.execute(CompactionManager.instance.active);
            assertThat(targets.stream().map(directory -> directory.parent().parent().name()).collect(Collectors.toSet())).isEqualTo(tiers);
        }
    }

    @Test
    public void testUserDefinedCompaction() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = " + String.format(TCS, "strategy1"));
        disableCompaction();
        for (int k = 0; k < 2; k++)
        {
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", k, k);
            flush();
        }
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Set<SSTableReader> sstables = cfs.getLiveSSTables();
        assertThat(sstables).hasSize(2);

        // a user-defined compaction doesn't leave out sstables for lack of space
        try (CompactionTasks tasks = cfs.getCompactionStrategyContainer().getUserDefinedTasks(sstables, CompactionManager.NO_GC))
        {
            CompactionTask task = (CompactionTask) Iterables.getOnlyElement(tasks);
            assertThat(task.reduceScopeForLimitedSpace(new HashSet<>(sstables), 1)).isFalse();
            task.execute(CompactionManager.instance.active);
        }
        assertThat(cfs.getLiveSSTables()).hasSize(1);
    }

    @Test
    public void testCompactionPath() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = " + String.format(TCS, "strategy3"));
        disableCompaction();
        execute("INSERT INTO %s (k, v) VALUES (0, 0)");
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());

        // the table can't write to the first path of tier 0, so the space check, the reservation and the writer all use
        // the other one
        DisallowedDirectories.maybeMarkUnwritable(new File(TIERS + "/a0/" + KEYSPACE, sstable.descriptor.directory.name()).toCanonical());
        try
        {
            TieredCompactionTask task = (TieredCompactionTask) cfs.getCompactionStrategy().createCompactionTask(cfs.getTracker().tryModify(sstable, OperationType.COMPACTION),
                                                                                                                CompactionManager.NO_GC, Long.MAX_VALUE);
            assertThat(task.getExpectedWriteSizes(Collections.singleton(sstable), 100).keySet().stream().map(directory -> directory.parent().parent().name()))
            .containsExactlyInAnyOrder("a1", "b0");
            List<File> targets = new ArrayList<>();
            task.addObserver(new CompactionObserver()
            {
                public void onInProgress(CompactionProgress progress)
                {
                    targets.addAll(progress.getTargetDirectories());
                }

                public void onCompleted(TimeUUID id, Throwable error)
                {
                }
            });
            task.execute(CompactionManager.instance.active);
            assertThat(targets.stream().map(directory -> directory.parent().parent().name())).containsExactlyInAnyOrder("a1", "b0");
            assertThat(tiers()).containsOnly("a1");
        }
        finally
        {
            DisallowedDirectories.clearUnwritableUnsafe();
        }
    }

    @Test
    public void testCompactionWithoutSpace() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = " + String.format(TCS, "strategy1"));
        disableCompaction();
        execute("INSERT INTO %s (k, v) VALUES (0, 0)");
        flush();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());

        // with no room in the tier, the writer aborts the compaction, keeping its input
        cfs.compactionDiskSpaceCheck(false);
        long minFreeSpace = DatabaseDescriptor.getMinFreeSpacePerDriveInMebibytes();
        DatabaseDescriptor.setMinFreeSpacePerDriveInMebibytes(Integer.MAX_VALUE - 1);
        try
        {
            AbstractCompactionTask task = cfs.getCompactionStrategy().createCompactionTask(cfs.getTracker().tryModify(sstable, OperationType.COMPACTION),
                                                                                           CompactionManager.NO_GC, Long.MAX_VALUE);
            assertThatThrownBy(() -> task.execute(CompactionManager.instance.active)).hasMessageContaining("Not enough space for compactions");
        }
        finally
        {
            DatabaseDescriptor.setMinFreeSpacePerDriveInMebibytes(minFreeSpace);
            cfs.compactionDiskSpaceCheck(true);
        }
        assertThat(cfs.getLiveSSTables()).containsExactly(sstable);
        assertRows(execute("SELECT k, v FROM %s"), row(0, 0));
    }

    @Test
    public void testTieringStrategyNames() throws Throwable
    {
        // DSE stores the short or the full name
        for (String name : new String[]{ "com.datastax.bdp.cassandra.db.tiered.TimeWindowStorageStrategy", "com.datastax.bdp.cassandra.db.tiered.DateTieredStorageStrategy" })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY) WITH compaction = {'class': 'TieredCompactionStrategy', " +
                        "'tiering_strategy': '" + name + "', 'config': 'strategy1', 'max_tier_ages': '3600'}");
            TieredCompactionStrategy strategy = (TieredCompactionStrategy) ((CompactionStrategyManager) getCurrentColumnFamilyStore().getCompactionStrategyContainer()).getStrategies(false, null).get(0);
            assertThat(strategy.getStorageStrategy().getTier(0).getCompactionStrategy())
            .isExactlyInstanceOf(name.endsWith("DateTieredStorageStrategy") ? DateTieredCompactionStrategy.class : TimeWindowCompactionStrategy.class);
        }
        assertThatThrownBy(() -> createTable("CREATE TABLE %s (k int PRIMARY KEY) WITH compaction = {'class': 'TieredCompactionStrategy', " +
                                             "'tiering_strategy': 'SizeTieredStorageStrategy', 'config': 'strategy1', 'max_tier_ages': '3600'}"))
        .hasStackTraceContaining("Unknown tiering strategy SizeTieredStorageStrategy");
    }

    @Test
    public void testDateTieredStorageStrategy() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = {'class': 'TieredCompactionStrategy', " +
                    "'tiering_strategy': 'DateTieredStorageStrategy', 'config': 'strategy1', 'max_tier_ages': '3600'}");
        disableCompaction();
        TieredCompactionStrategy strategy = (TieredCompactionStrategy) ((CompactionStrategyManager) getCurrentColumnFamilyStore().getCompactionStrategyContainer()).getStrategies(false, null).get(0);
        assertThat(strategy.getStorageStrategy().getTier(0).getCompactionStrategy()).isInstanceOf(DateTieredCompactionStrategy.class);
        long now = TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis());
        execute("INSERT INTO %s (k, v) VALUES (0, 0) USING TIMESTAMP ?", now);
        execute("INSERT INTO %s (k, v) VALUES (1, 1) USING TIMESTAMP ?", now - TimeUnit.HOURS.toMicros(2));
        flush();
        assertTiersByAge(now);
        compact();
        assertTiersByAge(now);
        assertRows(execute("SELECT k, v FROM %s"), row(1, 1), row(0, 0));
    }

    @Test
    public void testSnapshot() throws Throwable
    {
        // the sstable written before the table is altered to the strategy stays in a data directory until compacted
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        execute("INSERT INTO %s (k, v) VALUES (2, 2)");
        flush();
        execute("ALTER TABLE %s WITH compaction = " + String.format(TCS, "strategy1"));
        disableCompaction();
        long now = TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis());
        execute("INSERT INTO %s (k, v) VALUES (0, 0) USING TIMESTAMP ?", now);
        execute("INSERT INTO %s (k, v) VALUES (1, 1) USING TIMESTAMP ?", now - TimeUnit.HOURS.toMicros(2));
        flush();
        assertThat(tiers()).containsOnly("data", "t0", "t1");

        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        TableSnapshot snapshot = cfs.snapshot("tiers");
        for (SSTableReader sstable : cfs.getLiveSSTables())
            assertThat(new File(Directories.getSnapshotDirectory(sstable.descriptor, "tiers"), sstable.descriptor.fileFor(Components.DATA).name()).exists()).isTrue();
        assertInDataDirectory(snapshot, Directories::getSnapshotManifestFile);
        assertInDataDirectory(snapshot, Directories::getSnapshotSchemaFile);
        assertThat(cfs.listSnapshots()).containsKey("tiers");
        cfs.clearSnapshot("tiers");
        assertThat(cfs.listSnapshots()).doesNotContainKey("tiers");
        for (SSTableReader sstable : cfs.getLiveSSTables())
            assertThat(new File(sstable.descriptor.directory, Directories.SNAPSHOT_SUBDIR + File.pathSeparator() + "tiers").exists()).isFalse();
    }

    @Test
    public void testSSTablesOutsideTiers() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        disableCompaction();
        for (int k = 0; k < 10; k++)
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", k, k);
        flush();
        assertThat(tiers()).containsOnly("data");

        execute("ALTER TABLE %s WITH compaction = " + String.format(TCS, "strategy1"));
        compact();
        assertThat(tiers()).containsOnly("t0");
        assertRowCount(execute("SELECT * FROM %s"), 10);
    }

    @Test
    public void testMissingTierSet() throws Throwable
    {
        assertThatThrownBy(() -> createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = " + String.format(TCS, "missing")))
        .hasStackTraceContaining("The tiered storage configuration 'missing' does not exist in tiered_storage_options");

        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        assertThatThrownBy(() -> execute("ALTER TABLE %s WITH compaction = " + String.format(TCS, "missing")))
        .hasMessageContaining("The tiered storage configuration 'missing' does not exist in tiered_storage_options");

        // a table that names a tier set this node lacks, as another node can give it, writes to the data directories
        QueryProcessor.executeInternal("UPDATE system_schema.tables SET compaction = ? WHERE keyspace_name = ? AND table_name = ?",
                                       ImmutableMap.of("class", TieredCompactionStrategy.class.getName(), "tiering_strategy", "TimeWindowStorageStrategy",
                                                       "config", "missing", "max_tier_ages", "3600"),
                                       KEYSPACE, table);
        Schema.instance.reloadSchemaAndAnnounceVersion();
        assertThat(getCurrentColumnFamilyStore().metadata().params.compaction.klass()).isEqualTo(TieredCompactionStrategy.class);
        execute("INSERT INTO %s (k, v) VALUES (0, 0)");
        flush();
        assertThat(tiers()).containsOnly("data");
        compact();
        assertThat(tiers()).containsOnly("data");
        assertThat(getCurrentColumnFamilyStore().getCompactionStrategyContainer().getEstimatedRemainingTasks()).isZero();
        assertRows(execute("SELECT k, v FROM %s"), row(0, 0));
    }

    @Test
    public void testRelocateAfterAlter() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v text) WITH compression = {'enabled': false} AND compaction = " + String.format(TCS, "strategy1"));
        disableCompaction();
        // the keys of the second data directory have most of the data
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        for (int k = 0; k < 100; k++)
        {
            boolean large = cfs.getDiskBoundaries().getCorrectDiskForKey(Util.dk(Int32Type.instance.decompose(k))).location.name().equals("data2");
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", k, large ? Strings.repeat("x", 10000) : "x");
        }
        flushWithoutTokens();
        assertThat(cfs.getLiveSSTables()).hasSize(1);
        assertThat(StorageService.instance.relocationSpace(false, new String[]{ KEYSPACE }, table)).isEmpty();

        execute("ALTER TABLE %s WITH compaction = {'class': 'SizeTieredCompactionStrategy'}");
        // the tier sstable spans the keys of both data directories, which are on one file system
        List<String> space = StorageService.instance.relocationSpace(false, new String[]{ KEYSPACE }, table);
        assertThat(space).hasSize(1);
        assertThat(space.get(0)).contains("/data/", "/data2/");
        assertThat(tiers()).containsOnly("t0");
        // data2 gets the bytes of its keys, and data at least the even split of the data that the relocation's own check
        // charges
        Map<String, Long> sizes = CompactionManager.relocationWriteSizes(cfs).entrySet().stream()
                                                   .collect(Collectors.toMap(entry -> entry.getKey().parent().parent().name(), Map.Entry::getValue));
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        assertThat(sizes.get("data")).isEqualTo(sstable.onDiskLength() / 2);
        assertThat(sizes.get("data2")).isGreaterThan(sstable.bytesOnDisk() * 9 / 10);
        long toWrite = sizes.values().stream().mapToLong(Long::longValue).sum();

        double maxSpace = DatabaseDescriptor.getMaxSpaceForCompactionsPerDrive();
        DatabaseDescriptor.setMaxSpaceForCompactionsPerDrive(0);
        try
        {
            assertThat(StorageService.instance.relocationSpace(false, new String[]{ KEYSPACE }, table).get(0)).endsWith(", " + FileUtils.stringifyFileSize(toWrite) + " short");
            assertThatThrownBy(() -> StorageService.instance.relocateSSTables(0, KEYSPACE, table))
            .hasMessageContaining("Not enough space to relocate the sstables of " + KEYSPACE + ", nothing was relocated");
            assertThat(tiers()).containsOnly("t0");
        }
        finally
        {
            DatabaseDescriptor.setMaxSpaceForCompactionsPerDrive(maxSpace);
        }

        StorageService.instance.relocateSSTables(0, KEYSPACE, table);
        assertThat(tiers()).containsOnly("data");
        assertRowCount(execute("SELECT * FROM %s"), 100);
    }

    @Test
    public void testWriteDirectoryAfterAlter() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = " + String.format(TCS, "strategy1"));
        disableCompaction();
        execute("INSERT INTO %s (k, v) VALUES (0, 0)");
        flush();
        assertThat(writeDirectory().readOnly).isTrue();

        // once the table is on another strategy, a rewrite keeping the input's directory doesn't keep it in a tier
        execute("ALTER TABLE %s WITH compaction = {'class': 'SizeTieredCompactionStrategy'}");
        disableCompaction();
        assertThat(writeDirectory().readOnly).isFalse();
    }

    private Directories.DataDirectory writeDirectory()
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        Set<SSTableReader> sstables = cfs.getLiveSSTables();
        try (LifecycleTransaction txn = cfs.getTracker().tryModify(sstables, OperationType.COMPACTION);
             DefaultCompactionWriter writer = new DefaultCompactionWriter(cfs, cfs.getDirectories(), txn, sstables, false, 0))
        {
            return writer.getWriteDirectory(sstables, 0);
        }
    }

    @Test
    public void testCleanupAndUpgradeAfterAlter() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = " + String.format(TCS, "strategy1"));
        disableCompaction();
        for (int k = 0; k < 20; k++)
        {
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", k, k);
            if (k % 10 == 9)
                flushWithoutTokens();
        }
        execute("ALTER TABLE %s WITH compaction = {'class': 'SizeTieredCompactionStrategy'}");
        disableCompaction();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        List<SSTableReader> sstables = new ArrayList<>(cfs.getLiveSSTables());
        assertThat(tiers()).containsOnly("t0");

        // the standalone upgrade rewrites a tier sstable into a data directory
        try (LifecycleTransaction txn = cfs.getTracker().tryModify(sstables.get(0), OperationType.UPGRADE_SSTABLES))
        {
            new Upgrader(cfs, txn, new OutputHandler.LogOutput()).upgrade(false);
        }
        assertThat(tiers()).containsOnly("data", "t0");

        // so does cleanup, once the node keeps only the first key of the other sstable
        SSTableReader sstable = sstables.get(1);
        TokenMetadata metadata = StorageService.instance.getTokenMetadata();
        Collection<Token> tokens = metadata.getTokens(FBUtilities.getBroadcastAddressAndPort());
        metadata.clearUnsafe();
        try
        {
            metadata.updateNormalToken(sstable.getFirst().getToken(), FBUtilities.getBroadcastAddressAndPort());
            metadata.updateNormalToken(sstable.getLast().getToken(), InetAddressAndPort.getByName("127.0.0.2"));
            assertThat(CompactionManager.instance.performCleanup(cfs, 1)).isEqualTo(CompactionManager.AllSSTableOpStatus.SUCCESSFUL);
        }
        finally
        {
            metadata.clearUnsafe();
            metadata.updateNormalTokens(tokens, FBUtilities.getBroadcastAddressAndPort());
        }
        assertThat(tiers()).containsOnly("data");
    }

    @Test
    public void testAntiCompactionInTier() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = " + String.format(TCS, "strategy3"));
        disableCompaction();
        for (int k = 0; k < 20; k++)
            execute("INSERT INTO %s (k, v) VALUES (?, ?)", k, k);
        flushWithoutTokens();
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader sstable = Iterables.getOnlyElement(cfs.getLiveSSTables());
        String path = Iterables.getOnlyElement(tiers());

        // the input's path of the first tier can't take the output, which goes to the tier's other path
        DisallowedDirectories.maybeMarkUnwritable(sstable.descriptor.directory);
        try (LifecycleTransaction txn = cfs.getTracker().tryModify(sstable, OperationType.ANTICOMPACTION))
        {
            Range<Token> range = new Range<>(sstable.getFirst().getToken(), sstable.getLast().getToken());
            CompactionManager.instance.antiCompactGroup(cfs, RangesAtEndpoint.of(new Replica(FBUtilities.getBroadcastAddressAndPort(), range, true)),
                                                        txn, TimeUUID.Generator.nextTimeUUID(), () -> false);
        }
        finally
        {
            DisallowedDirectories.clearUnwritableUnsafe();
        }
        assertThat(cfs.getLiveSSTables()).hasSize(2);
        assertThat(tiers()).containsOnly(path.equals("a0") ? "a1" : "a0");
        assertRowCount(execute("SELECT * FROM %s"), 20);
    }

    @Test
    public void testAlter() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY)");
        execute("ALTER TABLE %s WITH compaction = " + String.format(TCS, "strategy1"));
        assertThat(getCurrentColumnFamilyStore().metadata().params.compaction.klass()).isEqualTo(TieredCompactionStrategy.class);
    }

    @Test
    public void testNotStreamedEntire() throws Throwable
    {
        for (String compaction : new String[]{ "{'class': 'SizeTieredCompactionStrategy'}", String.format(TCS, "strategy1") })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = " + compaction);
            execute("INSERT INTO %s (k, v) VALUES (0, 0)");
            flush();
            SSTableReader sstable = getCurrentColumnFamilyStore().getLiveSSTables().iterator().next();
            List<Range<Token>> ranges = Collections.singletonList(new Range<>(sstable.getPartitioner().getMinimumToken(), sstable.getPartitioner().getMinimumToken()));
            CassandraOutgoingFile file = new CassandraOutgoingFile(StreamOperation.BOOTSTRAP, sstable.ref(), sstable.getPositionsForRanges(ranges), ranges, sstable.estimatedKeys());
            try
            {
                assertThat(file.computeShouldStreamEntireSSTables()).isEqualTo(compaction.contains("SizeTiered"));
            }
            finally
            {
                file.releaseStreamRebuildStatus();
                file.getRef().release();
            }
        }
    }

    @Test
    public void testFlushWithoutDataDirectorySpace() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH compaction = " + String.format(TCS, "strategy1"));
        disableCompaction();
        long now = TimeUnit.MILLISECONDS.toMicros(System.currentTimeMillis());
        execute("INSERT INTO %s (k, v) VALUES (0, 0) USING TIMESTAMP ?", now);
        execute("INSERT INTO %s (k, v) VALUES (1, 1) USING TIMESTAMP ?", now - TimeUnit.HOURS.toMicros(2));
        long minFreeSpace = DatabaseDescriptor.getMinFreeSpacePerDriveInMebibytes();
        DatabaseDescriptor.setMinFreeSpacePerDriveInMebibytes(Integer.MAX_VALUE - 1);
        try
        {
            flushWithoutTokens();
        }
        finally
        {
            DatabaseDescriptor.setMinFreeSpacePerDriveInMebibytes(minFreeSpace);
        }
        assertTiersByAge(now);
    }

    // without tokens, a flush writes one sstable over the keys of both data directories, as DSE does and as when an
    // index can't split the flush
    private void flushWithoutTokens()
    {
        TokenMetadata metadata = StorageService.instance.getTokenMetadata();
        Collection<Token> tokens = metadata.getTokens(FBUtilities.getBroadcastAddressAndPort());
        metadata.clearUnsafe();
        try
        {
            flush();
        }
        finally
        {
            metadata.updateNormalTokens(tokens, FBUtilities.getBroadcastAddressAndPort());
        }
    }

    // the manifest and the schema of a snapshot are each in a data directory, picked as for a new sstable
    private static void assertInDataDirectory(TableSnapshot snapshot, Function<File, File> metadataFile)
    {
        assertThat(snapshot.getDirectories().stream().filter(dir -> metadataFile.apply(dir).exists()))
        .singleElement()
        .satisfies(dir -> assertThat(dir.parent().parent().parent().parent().name()).isIn("data", "data2"));
    }

    // the sstables of tier t0 hold only data of the last hour, and those of t1 only older data
    private void assertTiersByAge(long now)
    {
        long hourAgo = now - TimeUnit.HOURS.toMicros(1);
        Set<String> tiers = new HashSet<>();
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
        {
            String tier = sstable.descriptor.directory.parent().parent().name();
            tiers.add(tier);
            if (tier.equals("t0"))
                assertThat(sstable.getMinTimestamp()).isGreaterThanOrEqualTo(hourAgo);
            else
                assertThat(tier.equals("t1") && sstable.getMaxTimestamp() < hourAgo).describedAs(sstable.toString()).isTrue();
        }
        assertThat(tiers).containsExactlyInAnyOrder("t0", "t1");
    }

    /**
     * The directory names of the roots the table's live sstables are in: t0 or t1 for the tiers, data for the data
     * directories.
     */
    private Set<String> tiers()
    {
        Set<String> tiers = new HashSet<>();
        for (SSTableReader sstable : getCurrentColumnFamilyStore().getLiveSSTables())
        {
            File root = sstable.descriptor.directory.parent().parent();
            tiers.add(root.name().startsWith("data") ? "data" : root.name());
        }
        return tiers;
    }
}
