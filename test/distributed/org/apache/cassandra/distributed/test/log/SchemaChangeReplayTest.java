/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.cassandra.distributed.test.log;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.Schema;

import static org.apache.cassandra.config.CassandraRelevantProperties.ALLOW_UNSAFE_AGGRESSIVE_SSTABLE_EXPIRATION;
import static org.apache.cassandra.config.CassandraRelevantProperties.MV_ALLOW_FILTERING_NONKEY_COLUMNS_UNSAFE;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

/**
 * Tests that a restarted node, which replays its persisted metadata log, ends with the schema it had.
 */
@RequiresClusterMetadataService
public class SchemaChangeReplayTest extends TestBaseImpl
{
    @Test
    public void testReplicationFactorOfAuthKeyspace() throws Exception
    {
        try (Cluster cluster = Cluster.build().withRacks(2, 1, 1).start())
        {
            cluster.schemaChange("ALTER KEYSPACE system_auth WITH replication = {'class': 'NetworkTopologyStrategy', 'replication_factor': 1}");
            for (IInvokableInstance node : cluster)
                assertSameAfterRestarts(node, "system_auth", schema(node, "system_auth"));
        }
    }

    @Test
    public void testFunctionsDisabledLater() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(1).withConfig(c -> c.set("user_defined_functions_enabled", true).set("dynamic_data_masking_enabled", true)).start()))
        {
            IInvokableInstance node = cluster.get(1);
            for (String name : new String[]{ "in_snapshot", "in_log" })
            {
                cluster.schemaChange(String.format("CREATE FUNCTION %s.%s(v int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return v;'", KEYSPACE, name));
                cluster.schemaChange(String.format("CREATE FUNCTION %s.state_%s(s int, v int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return s + v;'", KEYSPACE, name));
                cluster.schemaChange(String.format("CREATE AGGREGATE %1$s.agg_%2$s(int) SFUNC state_%2$s STYPE int INITCOND %2$s((int) 1)", KEYSPACE, name));
                cluster.schemaChange(String.format("CREATE TABLE %1$s.t_%2$s (k int PRIMARY KEY, v int MASKED WITH %1$s.%2$s())", KEYSPACE, name));
                if (name.equals("in_snapshot"))
                    node.nodetoolResult("cms", "snapshot").asserts().success();
            }

            String before = schema(node, KEYSPACE);
            node.config().set("user_defined_functions_enabled", false);
            assertSameAfterRestarts(node, KEYSPACE, before);
            assertThatThrownBy(() -> cluster.coordinator(1).execute(withKeyspace("SELECT %1$s.in_log(k) FROM %1$s.t_in_log WHERE k = %1$s.in_log(1)"), ALL))
            .hasMessageContaining("User-defined functions are disabled");
            for (String name : new String[]{ "in_snapshot", "in_log" })
            {
                cluster.schemaChange(String.format("DROP TABLE %s.t_%s", KEYSPACE, name));
                cluster.schemaChange(String.format("DROP AGGREGATE %s.agg_%s", KEYSPACE, name));
                cluster.schemaChange(String.format("DROP FUNCTION %s.%s", KEYSPACE, name));
            }
        }
    }

    @Test
    public void testAccordDisabledLater() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(1).withConfig(c -> c.set("accord.enabled", true).set("paxos_variant", "v2")).start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t2 (k int PRIMARY KEY, v int)"));
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.t2 WITH transactional_mode = 'full'"));

            IInvokableInstance node = cluster.get(1);
            String before = schema(node, KEYSPACE);
            node.config().set("accord.enabled", false);
            assertSameAfterRestarts(node, KEYSPACE, before);
        }
    }

    @Test
    public void testSystemPropertiesUnsetLater() throws Exception
    {
        try (Cluster cluster = Cluster.build(1).withConfig(c -> c.set("materialized_views_enabled", true)).createWithoutStarting())
        {
            IInvokableInstance node = cluster.get(1);
            String before;
            try (WithProperties properties = new WithProperties().set(ALLOW_UNSAFE_AGGRESSIVE_SSTABLE_EXPIRATION, true)
                                                                 .set(MV_ALLOW_FILTERING_NONKEY_COLUMNS_UNSAFE, true))
            {
                node.startup();
                cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"));
                cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int) WITH compaction = " +
                                                  "{'class': 'TimeWindowCompactionStrategy', 'unsafe_aggressive_sstable_expiration': 'true'}"));
                cluster.schemaChange(withKeyspace("CREATE MATERIALIZED VIEW %1$s.mv AS SELECT * FROM %1$s.t WHERE k IS NOT NULL AND v = 1 PRIMARY KEY (k)"));
                before = schema(node, KEYSPACE);
                node.shutdown().get();
            }
            node.startup();
            assertSameAfterRestarts(node, KEYSPACE, before);
        }
    }

    /** Restarts the node from its log, then from a snapshot. */
    private static void assertSameAfterRestarts(IInvokableInstance node, String keyspace, String expected) throws Exception
    {
        node.shutdown().get();
        node.startup();
        assertEquals(expected, schema(node, keyspace));

        node.nodetoolResult("cms", "snapshot").asserts().success();
        node.shutdown().get();
        node.startup();
        assertEquals(expected, schema(node, keyspace));
    }

    private static String schema(IInvokableInstance node, String name)
    {
        return node.callOnInstance(() -> {
            KeyspaceMetadata keyspace = Schema.instance.getKeyspaceMetadata(name);
            StringBuilder schema = new StringBuilder(keyspace.params.toString());
            keyspace.tables.forEach(table -> schema.append(table.toCqlString(false, true, false)));
            keyspace.views.forEach(view -> schema.append(view.toCqlString(false, true, false)));
            keyspace.userFunctions.stream().map(function -> function.toCqlString(false, true, false)).sorted().forEach(schema::append);
            return schema.toString();
        });
    }
}
