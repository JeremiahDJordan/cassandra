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
    public void testAccordDisabledLater() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(1).withConfig(c -> c.set("accord.enabled", true)).start()))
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
            return schema.toString();
        });
    }
}
