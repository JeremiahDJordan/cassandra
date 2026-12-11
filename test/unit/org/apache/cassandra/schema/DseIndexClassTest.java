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

package org.apache.cassandra.schema;

import com.google.common.collect.ImmutableMap;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.index.sai.StorageAttachedIndex;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * DSE's other name of the storage-attached index loads as SAI from system_schema, and isn't taken in CREATE INDEX.
 */
public class DseIndexClassTest extends CQLTester
{
    @Test
    public void testDseStorageAttachedIndexName() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        execute("INSERT INTO system_schema.indexes (keyspace_name, table_name, index_name, kind, options) VALUES (?, ?, 'dse_sai', 'CUSTOM', ?)",
                KEYSPACE, currentTable(), ImmutableMap.of("class_name", SchemaKeyspace.DSE_STORAGE_ATTACHED_INDEX, "target", "v"));
        Schema.instance.reloadSchemaAndAnnounceVersion();
        assertThat(getCurrentColumnFamilyStore().indexManager.getIndexByName("dse_sai")).isInstanceOf(StorageAttachedIndex.class);

        execute("INSERT INTO %s (k, v) VALUES (1, 'one')");
        assertRows(execute("SELECT k FROM %s WHERE v = 'one'"), row(1));

        assertThatThrownBy(() -> createIndex("CREATE CUSTOM INDEX ON %s (v) USING '" + SchemaKeyspace.DSE_STORAGE_ATTACHED_INDEX + "'"))
        .hasStackTraceContaining("Unable to find custom indexer class");
    }
}
