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

import com.google.common.collect.ImmutableMap;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.schema.CompactionParams;
import org.apache.cassandra.schema.Schema;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * DSE's split_during_flush option of TimeWindowCompactionStrategy loads, and is ignored, in a table DSE created with it,
 * and is refused in CQL.
 */
public class SplitDuringFlushTest extends CQLTester
{
    @Test
    public void testStoredByDse() throws Throwable
    {
        String table = createTable("CREATE TABLE %s (k int PRIMARY KEY, v int)");
        ImmutableMap<String, String> stored = ImmutableMap.of("class", TimeWindowCompactionStrategy.class.getName(), "split_during_flush", "true",
                                                              "min_threshold", "4", "max_threshold", "32");
        QueryProcessor.executeInternal("UPDATE system_schema.tables SET compaction = ? WHERE keyspace_name = ? AND table_name = ?", stored, KEYSPACE, table);
        Schema.instance.reloadSchemaAndAnnounceVersion();
        assertThat(getCurrentColumnFamilyStore().metadata().params.compaction.asMap()).isEqualTo(stored);

        execute("INSERT INTO %s (k, v) VALUES (1, 1)");
        flush();
        execute("ALTER TABLE %s WITH comment = 'altered'");
        assertThat(getCurrentColumnFamilyStore().metadata().params.compaction.asMap()).isEqualTo(stored);
        assertRows(execute("SELECT v FROM %s WHERE k = 1"), row(1));
    }

    @Test
    public void testRefusedInCql()
    {
        assertThatThrownBy(() -> createTable("CREATE TABLE %s (k int PRIMARY KEY) WITH compaction = {'class': 'TimeWindowCompactionStrategy', 'split_during_flush': 'true'}"))
        .hasStackTraceContaining("split_during_flush is a DSE option, which this release ignores in the tables DSE created with it");
        createTable("CREATE TABLE %s (k int PRIMARY KEY)");
        assertThatThrownBy(() -> execute("ALTER TABLE %s WITH compaction = {'class': 'TimeWindowCompactionStrategy', 'split_during_flush': 'false'}"))
        .hasMessageContaining("split_during_flush is a DSE option");
        assertThat(CompactionParams.fromMap(ImmutableMap.of("class", "TimeWindowCompactionStrategy", "split_during_flush", "true")).klass())
        .isEqualTo(TimeWindowCompactionStrategy.class);

        // a DSE TieredCompactionStrategy with the option, which CREATE replaces with the default compaction
        createTable("CREATE TABLE %s (k int PRIMARY KEY) WITH compaction = {'class': 'TieredCompactionStrategy', " +
                    "'tiering_strategy': 'TimeWindowStorageStrategy', 'config': 'strategy1', 'split_during_flush': 'true'}");
        assertThat(getCurrentColumnFamilyStore().metadata().params.compaction).isEqualTo(CompactionParams.defaultCompaction());
    }
}
