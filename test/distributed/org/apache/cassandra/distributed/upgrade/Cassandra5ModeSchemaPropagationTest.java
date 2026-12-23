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

package org.apache.cassandra.distributed.upgrade;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.hints.HintsService;
import org.apache.cassandra.net.Verb;

import static org.apache.cassandra.config.CassandraRelevantProperties.RING_DELAY;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ALL;
import static org.apache.cassandra.distributed.api.ConsistencyLevel.ONE;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Schema changes that a node of this build in storage_compatibility_mode CASSANDRA_5 or an Apache node missed, and gets
 * from the other kind of node.
 */
public class Cassandra5ModeSchemaPropagationTest extends ApacheMixedClusterTestBase
{
    private static final WithProperties properties = new WithProperties();

    @BeforeClass
    public static void setRingDelay()
    {
        properties.set(RING_DELAY, 5000); // slept in by the bootstrap
    }

    @AfterClass
    public static void resetRingDelay()
    {
        properties.close();
    }

    @Test
    public void testHintToApacheNodeBehindOnTableCreation() throws Throwable
    {
        try (UpgradeableCluster cluster = startCluster(2,
                                                       config -> {
                                                           if (config.num() == 2)
                                                               config.set("storage_compatibility_mode", "CASSANDRA_5");
                                                       },
                                                       apacheVersion(), CURRENT_VERSION))
        {
            IUpgradeableInstance apache = cluster.get(1);
            IUpgradeableInstance mode = cluster.get(2);
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"), false, mode);
            assertSchemaAgreement(cluster);

            // the Apache node doesn't get the new table, and misses a write to it, which the mode node hints
            IMessageFilters.Filter noSchema = cluster.filters().verbs(Verb.SCHEMA_PUSH_REQ.id, Verb.SCHEMA_PULL_REQ.id).drop();
            mode.coordinator().execute(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"), ONE);
            IMessageFilters.Filter noWrites = cluster.filters().verbs(Verb.MUTATION_REQ.id).from(2).to(1).drop();
            mode.coordinator().execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (1, 1)"), ONE);
            UUID apacheHostId = (UUID) apache.executeInternal("SELECT host_id FROM system.local")[0][0];
            await().atMost(1, TimeUnit.MINUTES).until(() -> ((IInvokableInstance) mode).callOnInstance(() -> HintsService.instance.getTotalHintsSize(apacheHostId)) > 0);
            noWrites.off();

            mode.logs().watchFor(Duration.ofMinutes(1), "Not delivering hints to endpoint");
            assertTrue(((IInvokableInstance) mode).callOnInstance(() -> HintsService.instance.getTotalHintsSize(apacheHostId)) > 0);

            noSchema.off();
            apache.nodetoolResult("resetlocalschema").asserts().success();
            assertSchemaAgreement(cluster);
            await().atMost(1, TimeUnit.MINUTES).until(() -> apache.executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE pk = 1")).length == 1);
        }
    }

    @Test
    public void testSchemaFromApacheNode() throws Throwable
    {
        try (UpgradeableCluster cluster = startCluster(3,
                                                       config -> {
                                                           if (config.num() > 1)
                                                               config.set("storage_compatibility_mode", "CASSANDRA_5");
                                                       },
                                                       apacheVersion(), CURRENT_VERSION))
        {
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}"), false, cluster.get(1));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"), false, cluster.get(1));
            for (int pk = 0; pk < 20; pk++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, ?)"), ALL, pk, pk);

            // a node in the mode bootstraps beside the Apache node and the mode node, and streams the rows of its ranges
            IUpgradeableInstance bootstrapped = bootstrapNode(cluster, CURRENT_VERSION);
            assertSchemaAgreement(cluster);
            assertEquals(20, cluster.coordinator(bootstrapped.config().num()).execute(withKeyspace("SELECT pk FROM %s.tbl"), ALL).length);

            // node 2, in UPGRADING after CASSANDRA_5, gets a change it missed from the Apache node alone
            IUpgradeableInstance upgrading = cluster.get(2);
            upgrading.shutdown().get();
            bootstrapped.shutdown().get();
            cluster.schemaChange(withKeyspace("ALTER TABLE %s.tbl WITH comment = 'from Apache'"), true, cluster.get(1));
            upgrading.config().set("storage_compatibility_mode", "UPGRADING");
            upgrading.startup();
            await().atMost(1, TimeUnit.MINUTES)
                   .until(() -> "from Apache".equals(upgrading.executeInternal("SELECT comment FROM system_schema.tables WHERE keyspace_name = ? AND table_name = 'tbl'", KEYSPACE)[0][0]));
        }
    }
}
