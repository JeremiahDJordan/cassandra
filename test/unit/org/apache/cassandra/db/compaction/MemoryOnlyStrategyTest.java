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

import java.util.Collections;
import java.util.List;
import java.util.Map;

import com.google.common.collect.ImmutableMap;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.NonThrowingCloseable;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * MemoryOnlyStrategy picks sstables to compact as DSE does: all of them, largest first, up to mos_max_threshold, once
 * there are mos_min_threshold. With dse_table_features_enabled, tables are created on it and altered to and from it
 * like on any strategy.
 */
public class MemoryOnlyStrategyTest extends CQLTester
{
    private StorageCompatibilityMode mode;

    @Before
    public void setMode()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        DatabaseDescriptor.setDseTableFeaturesEnabled(true);
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.setDseTableFeaturesEnabled(false);
    }

    @Test
    public void testSelection() throws Throwable
    {
        MemoryOnlyStrategy strategy = createMosTable("");
        writeSSTable(1);
        assertThat(strategy.getNextBackgroundSSTables(0)).isEmpty();
        writeSSTable(100);
        writeSSTable(10);
        List<CompactionSSTable> picked = strategy.getNextBackgroundSSTables(0);
        assertThat(picked).hasSize(3);
        assertThat(picked.get(0).onDiskLength()).isGreaterThan(picked.get(1).onDiskLength());
        assertThat(picked.get(1).onDiskLength()).isGreaterThan(picked.get(2).onDiskLength());

        strategy = createMosTable(", 'mos_min_threshold': '4', 'mos_max_threshold': '4'");
        for (int i = 0; i < 3; i++)
            writeSSTable(1);
        assertThat(strategy.getNextBackgroundSSTables(0)).isEmpty();
        writeSSTable(100);
        writeSSTable(10);
        picked = strategy.getNextBackgroundSSTables(0);
        assertThat(picked).hasSize(4);
        assertThat(picked.get(0).onDiskLength()).isEqualTo(getCurrentColumnFamilyStore().getLiveSSTables().stream().mapToLong(s -> s.onDiskLength()).max().getAsLong());
    }

    @Test
    public void testWhileCompacting() throws Throwable
    {
        MemoryOnlyStrategy strategy = createMosTable(", 'mos_max_active_compactions': '2'");
        writeSSTable(100);
        writeSSTable(50);
        writeSSTable(10);
        long[] sizes = getCurrentColumnFamilyStore().getLiveSSTables().stream().mapToLong(s -> -s.onDiskLength()).sorted().map(l -> -l).toArray();
        // a running compaction with a little more left than the largest and half the second sstables
        long remaining = (sizes[0] + sizes[1] / 2) / 15 * 16 + 16;
        try (NonThrowingCloseable c = CompactionManager.instance.active.onOperationStart(running(remaining)))
        {
            assertThat(strategy.getNextBackgroundSSTables(0)).extracting(CompactionSSTable::onDiskLength).containsExactly(sizes[0]);
            try (NonThrowingCloseable c2 = CompactionManager.instance.active.onOperationStart(running(remaining)))
            {
                assertThat(strategy.getNextBackgroundSSTables(0)).isEmpty();
            }
        }
    }

    private AbstractTableOperation running(long remaining)
    {
        TableMetadata metadata = getCurrentColumnFamilyStore().metadata();
        return new AbstractTableOperation()
        {
            public OperationProgress getProgress()
            {
                return new OperationProgress(metadata, OperationType.COMPACTION, 0, remaining, nextTimeUUID(), Collections.emptyList());
            }

            public boolean isGlobal()
            {
                return false;
            }
        };
    }

    @Test
    public void testOptions()
    {
        assertRefused(ImmutableMap.of("mos_min_threshold", "1"), "'mos_min_threshold' must be at least 2");
        assertRefused(ImmutableMap.of("mos_min_threshold", "8", "mos_max_threshold", "4"), "'mos_min_threshold' (8) is greater than 'mos_max_threshold' (4)");
        assertRefused(ImmutableMap.of("mos_max_active_compactions", "0"), "'mos_max_active_compactions' must be greater than 0");
    }

    @Test
    public void testAlter() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY) WITH compaction = {'class': 'MemoryOnlyStrategy', 'mos_max_threshold': '8'}");
        assertCompaction(ImmutableMap.of("class", MemoryOnlyStrategy.class.getName(), "mos_max_threshold", "8"));
        execute("ALTER TABLE %s WITH compaction = {'class': 'SizeTieredCompactionStrategy'}");
        assertThat(getCurrentColumnFamilyStore().metadata().params.compaction.klass()).isEqualTo(SizeTieredCompactionStrategy.class);
        execute("ALTER TABLE %s WITH compaction = {'class': 'MemoryOnlyStrategy'}");
        assertCompaction(ImmutableMap.of("class", MemoryOnlyStrategy.class.getName()));
        getCurrentColumnFamilyStore().setCompactionParameters(ImmutableMap.of("class", "MemoryOnlyStrategy", "mos_min_threshold", "4"));
        assertThat(getCurrentColumnFamilyStore().getCompactionParameters()).containsEntry("mos_min_threshold", "4");
    }

    private MemoryOnlyStrategy createMosTable(String options)
    {
        createTable("CREATE TABLE %s (k int, c int, v text, PRIMARY KEY (k, c)) WITH compaction = {'class': 'MemoryOnlyStrategy'" + options + '}');
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        cfs.disableAutoCompaction();
        return (MemoryOnlyStrategy) ((CompactionStrategyManager) cfs.getCompactionStrategyContainer()).getStrategies(false, null).get(0);
    }

    private void assertCompaction(Map<String, String> compaction)
    {
        assertThat(getCurrentColumnFamilyStore().metadata().params.compaction.asMap()).isEqualTo(compaction);
        assertThat(((CompactionStrategyManager) getCurrentColumnFamilyStore().getCompactionStrategyContainer()).getStrategies(false, null).get(0))
        .isInstanceOf(MemoryOnlyStrategy.class);
    }

    private void writeSSTable(int rows) throws Throwable
    {
        for (int c = 0; c < rows; c++)
            execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", rows, c, "value " + c);
        flush();
    }

    private static void assertRefused(Map<String, String> options, String message)
    {
        assertThatThrownBy(() -> CompactionParams.create(MemoryOnlyStrategy.class, options)).isInstanceOf(ConfigurationException.class)
                                                                                            .hasMessageContaining(message);
    }
}
