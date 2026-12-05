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

package org.apache.cassandra.triggers;

import com.google.common.collect.ImmutableMap;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.schema.Schema;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The SolrAugmentationTrigger DSE left on a table loads and adds nothing to writes; CREATE TRIGGER refuses it.
 */
public class DseStandInTriggerTest extends CQLTester
{
    private static final String TRIGGER = "com.datastax.bdp.search.solr.triggers.SolrAugmentationTrigger";

    @Test
    public void testTriggerFromDse() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v text)");
        execute("INSERT INTO system_schema.triggers (keyspace_name, table_name, trigger_name, options) VALUES (?, ?, 'dse_augmentation', ?)",
                KEYSPACE, currentTable(), ImmutableMap.of("class", TRIGGER));
        Schema.instance.reloadSchemaAndAnnounceVersion();

        execute("INSERT INTO %s (k, v) VALUES (1, 'one')");
        assertRows(execute("SELECT k, v FROM %s"), row(1, "one"));

        assertThatThrownBy(() -> execute("CREATE TRIGGER t ON %s USING '" + TRIGGER + "'"))
        .hasMessageContaining(TRIGGER + " is only for the tables DSE 6.8 and 6.9 created with it");
    }
}
