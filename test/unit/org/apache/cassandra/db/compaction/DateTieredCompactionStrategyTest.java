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
import java.util.concurrent.TimeUnit;

import com.google.common.collect.ImmutableMap;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.schema.Schema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A table DSE created with DateTieredCompactionStrategy loads and compacts as
 * TimeWindowCompactionStrategy with windows of max_window_size_seconds, with its options as DSE stored them. No table
 * gets it otherwise.
 */
public class DateTieredCompactionStrategyTest extends CQLTester
{
    private static final String DTCS = DateTieredCompactionStrategy.class.getName();

    @Test
    public void testTimeWindowOptions()
    {
        assertWindow(ImmutableMap.of(), TimeUnit.DAYS, 1);
        assertWindow(ImmutableMap.of("max_window_size_seconds", "172800"), TimeUnit.DAYS, 2);
        assertWindow(ImmutableMap.of("max_window_size_seconds", "7200"), TimeUnit.HOURS, 2);
        assertWindow(ImmutableMap.of("max_window_size_seconds", "90"), TimeUnit.MINUTES, 2);
        assertWindow(ImmutableMap.of("max_window_size_seconds", Long.toString(TimeUnit.DAYS.toSeconds(Integer.MAX_VALUE))), TimeUnit.DAYS, Integer.MAX_VALUE);

        Map<String, String> options = DateTieredCompactionStrategy.asTimeWindowOptions(ImmutableMap.of("base_time_seconds", "60",
                                                                                                       "max_sstable_age_days", "10",
                                                                                                       "timestamp_resolution", "MILLISECONDS",
                                                                                                       "tombstone_threshold", "0.3"));
        assertThat(options).doesNotContainKeys("base_time_seconds", "max_sstable_age_days", "max_window_size_seconds")
                           .containsEntry("timestamp_resolution", "MILLISECONDS")
                           .containsEntry("tombstone_threshold", "0.3");
    }

    @Test
    public void testTableFromDse() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        Map<String, String> stored = ImmutableMap.of("class", DTCS,
                                                     "max_window_size_seconds", "3600",
                                                     "base_time_seconds", "60",
                                                     "min_threshold", "4",
                                                     "max_threshold", "32");
        setStoredCompaction(table, stored);
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        assertThat(cfs.metadata().params.compaction.asMap()).isEqualTo(stored);
        cfs.disableAutoCompaction();

        long now = System.currentTimeMillis() * 1000;
        long[] timestamps = { now, now, now - TimeUnit.HOURS.toMicros(2), now - TimeUnit.HOURS.toMicros(2) };
        for (int k = 0; k < timestamps.length; k++)
        {
            execute("INSERT INTO %s (k, v) VALUES (?, ?) USING TIMESTAMP " + timestamps[k], k, k);
            flush();
        }
        // one-hour windows: the two sstables of two hours ago share an older window, which compacts two of them; the
        // newest window needs min_threshold (4)
        CompactionStrategyManager manager = (CompactionStrategyManager) cfs.getCompactionStrategyContainer();
        DateTieredCompactionStrategy strategy = (DateTieredCompactionStrategy) manager.getStrategies(false, null).get(0);
        long cutoff = now - TimeUnit.HOURS.toMicros(1);
        assertThat(strategy.getNextBackgroundAggregate(0).getSelected().sstables()).hasSize(2)
                                                                                    .allSatisfy(sstable -> assertThat(sstable.getMaxTimestamp()).isLessThan(cutoff));

        execute("ALTER TABLE %s WITH comment = 'altered'");
        assertThat(getCurrentColumnFamilyStore().metadata().params.compaction.asMap()).isEqualTo(stored);
        execute("ALTER TABLE %s WITH compaction = {'class': 'DateTieredCompactionStrategy', 'max_window_size_seconds': '7200'}");
        assertThat(getCurrentColumnFamilyStore().metadata().params.compaction.klass()).isEqualTo(DateTieredCompactionStrategy.class);
    }

    @Test
    public void testOptionsNotRepresentable()
    {
        assertRefused(ImmutableMap.of("max_window_size_seconds", "0"), "max_window_size_seconds 0 can't be a TimeWindowCompactionStrategy window");
        assertRefused(ImmutableMap.of("max_window_size_seconds", Long.toString(Long.MAX_VALUE)), "can't be a TimeWindowCompactionStrategy window");
        CompactionParams.create(DateTieredCompactionStrategy.class, ImmutableMap.of("max_window_size_seconds", Long.toString(TimeUnit.DAYS.toSeconds(Integer.MAX_VALUE))));
        assertRefused(ImmutableMap.of("timestamp_resolution", "DAYS"), "DAYS is not valid for timestamp_resolution");
        assertRefused(ImmutableMap.of("base_time_seconds", "0"), "base_time_seconds must be greater than 0");
        assertRefused(ImmutableMap.of("compaction_window_size", "1"), "Properties specified [compaction_window_size]");
    }

    @Test
    public void testNoNewTables()
    {
        assertThatThrownBy(() -> createTable("CREATE TABLE %s (k int PRIMARY KEY) WITH compaction = {'class': 'DateTieredCompactionStrategy'}"))
        .hasStackTraceContaining("DateTieredCompactionStrategy is only for the tables DSE 6.8 and 6.9 created with it");
        createTable("CREATE TABLE %s (k int PRIMARY KEY)");
        assertThatThrownBy(() -> execute("ALTER TABLE %s WITH compaction = {'class': '" + DTCS + "'}"))
        .hasMessageContaining(DTCS + " is only for the tables DSE 6.8 and 6.9 created with it");
    }

    private static void assertWindow(Map<String, String> options, TimeUnit unit, int size)
    {
        assertThat(DateTieredCompactionStrategy.asTimeWindowOptions(options)).containsEntry("compaction_window_unit", unit.name())
                                                                             .containsEntry("compaction_window_size", Integer.toString(size));
    }

    private static void assertRefused(Map<String, String> options, String message)
    {
        assertThatThrownBy(() -> CompactionParams.create(DateTieredCompactionStrategy.class, options))
        .isInstanceOf(ConfigurationException.class)
        .hasMessageContaining(message);
    }

    private void setStoredCompaction(String table, Map<String, String> compaction)
    {
        QueryProcessor.executeInternal("UPDATE system_schema.tables SET compaction = ? WHERE keyspace_name = ? AND table_name = ?", compaction, KEYSPACE, table);
        Schema.instance.reloadSchemaAndAnnounceVersion();
    }
}
