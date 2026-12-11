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

import java.util.Map;
import java.util.stream.Collectors;

import com.google.common.collect.ImmutableMap;

import com.datastax.driver.core.ResultSet;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.datastax.bdp.hadoop.cfs.compaction.CFSCompactionStrategy;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Without dse_table_features_enabled, CREATE and ALTER TABLE replace DSE's compaction strategies with the default
 * compaction, with a warning; with it, they refuse them in HCD_1.
 */
public class DseCompactionStrategiesTest extends CQLTester
{
    private StorageCompatibilityMode mode;

    @Before
    public void saveMode()
    {
        mode = DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @After
    public void restoreMode()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(mode);
        DatabaseDescriptor.setDseTableFeaturesEnabled(false);
    }

    @Test
    public void testMemoryOnlyStrategy() throws Throwable
    {
        assertReplacedAndRefused("MemoryOnlyStrategy", "{'class': 'MemoryOnlyStrategy'}", "{'class': '" + MemoryOnlyStrategy.class.getName() + "'}");
    }

    @Test
    public void testTieredCompactionStrategy() throws Throwable
    {
        String options = ", 'tiering_strategy': 'TimeWindowStorageStrategy', 'config': 'missing', 'max_tier_ages': '3600'}";
        assertReplacedAndRefused("TieredCompactionStrategy", "{'class': 'TieredCompactionStrategy'" + options,
                                 "{'class': '" + TieredCompactionStrategy.class.getName() + "'" + options);
    }

    @Test
    public void testCFSCompactionStrategy() throws Throwable
    {
        String strategy = CFSCompactionStrategy.class.getName();
        assertReplacedAndRefused(strategy, "{'class': '" + strategy + "'}", "{'class': '" + strategy + "'}");
    }

    /**
     * The sblocks tables of DSE's CFS keyspaces load from the schema tables and compact as size-tiered in every DSE mode,
     * with DSE's class and options kept.
     */
    @Test
    public void testCFSCompactionStrategyTables() throws Throwable
    {
        DatabaseDescriptor.setDseTableFeaturesEnabled(true);
        Map<String, String> compaction = ImmutableMap.of("class", CFSCompactionStrategy.class.getName(),
                                                         "max_threshold", "64",
                                                         "min_threshold", "2",
                                                         "max_sstable_fragmentation", "10",
                                                         "max_multirow_sstable_count", "10");
        for (StorageCompatibilityMode dseMode : new StorageCompatibilityMode[]{ StorageCompatibilityMode.DSE_5_1, StorageCompatibilityMode.DSE_6_8, StorageCompatibilityMode.DSE_6_9 })
        {
            DatabaseDescriptor.setStorageCompatibilityMode(dseMode);
            String table = createTable("CREATE TABLE %s (key blob, column1 blob, value blob, PRIMARY KEY (key, column1)) WITH compaction = " +
                                       compaction.entrySet().stream().map(e -> "'" + e.getKey() + "': '" + e.getValue() + "'").collect(Collectors.joining(", ", "{", "}")));
            ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
            for (int i = 0; i < 2; i++)
            {
                execute("INSERT INTO %s (key, column1, value) VALUES (?, 0x00, 0x00)", ByteBufferUtil.bytes(i));
                flush();
            }
            cfs.forceMajorCompaction();
            assertThat(cfs.getLiveSSTables()).hasSize(1);
            assertThat(cfs.getCompactionStrategyContainer().getStrategies()).allMatch(s -> s instanceof CFSCompactionStrategy);

            assertThat(cfs.metadata().params.compaction.asMap()).isEqualTo(compaction);
            TableMetadata loaded = SchemaKeyspace.fetchNonSystemKeyspaces().getNullable(KEYSPACE).getTableOrViewNullable(table);
            assertThat(loaded.params.compaction.asMap()).isEqualTo(compaction);
        }
    }

    /**
     * @param shortCompaction the compaction of the strategy by its short name, which CREATE TABLE uses
     * @param fullCompaction the same by its full class name, which ALTER TABLE uses
     */
    private void assertReplacedAndRefused(String strategy, String shortCompaction, String fullCompaction) throws Throwable
    {
        // without dse_table_features_enabled, in any mode, CREATE and ALTER replace the strategy with the default
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        String table = createTableName();
        ResultSet result = executeNet(String.format("CREATE TABLE %s.%s (k int PRIMARY KEY) WITH compaction = %s", KEYSPACE, table, shortCompaction));
        assertThat(result.getExecutionInfo().getWarnings()).anyMatch(w -> w.contains("The given compaction strategy (" + strategy + ") is not supported"));
        assertThat(getCurrentColumnFamilyStore().metadata().params.compaction).isEqualTo(CompactionParams.defaultCompaction());

        execute("ALTER TABLE %s WITH compaction = {'class': 'LeveledCompactionStrategy'}");
        result = executeNet(String.format("ALTER TABLE %s.%s WITH compaction = %s", KEYSPACE, table, fullCompaction));
        assertThat(result.getExecutionInfo().getWarnings()).anyMatch(w -> w.contains("is not supported"));
        assertThat(getCurrentColumnFamilyStore().metadata().params.compaction).isEqualTo(CompactionParams.defaultCompaction());

        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.HCD_1);
        execute("ALTER TABLE %s WITH compaction = {'class': 'LeveledCompactionStrategy'}");
        execute("ALTER TABLE %s WITH compaction = " + fullCompaction);
        assertThat(getCurrentColumnFamilyStore().metadata().params.compaction).isEqualTo(CompactionParams.defaultCompaction());

        // with it, HCD_1 refuses the strategy, which DataStax 4.0 nodes don't have
        DatabaseDescriptor.setDseTableFeaturesEnabled(true);
        assertThatThrownBy(() -> createTable("CREATE TABLE %s (k int PRIMARY KEY) WITH compaction = " + shortCompaction))
        .hasStackTraceContaining(strategy + " is not supported while storage_compatibility_mode is HCD_1");
        createTable("CREATE TABLE %s (k int PRIMARY KEY)");
        assertThatThrownBy(() -> execute("ALTER TABLE %s WITH compaction = " + fullCompaction))
        .hasMessageContaining(" is not supported while storage_compatibility_mode is HCD_1");
    }
}
