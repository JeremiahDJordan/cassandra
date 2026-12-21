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

package org.apache.cassandra.distributed.test.dsecompat;

import java.util.Map;

import org.junit.Ignore;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.dsecompat.DseFixtures;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.locator.LocalStrategy;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A node whose schema holds the keyspaces of a DSE 5.1 graph, {@code <graph>}, {@code <graph>_system} and
 * {@code <graph>_pvt} of {@code LocalStrategy}, refuses to start in {@code storage_compatibility_mode: DSE_5_1} with
 * the refusal of the DSE features this software does not support.
 */
@Ignore("switches from HCD_1 to a DSE mode, which upgrade_source_mode refuses on this release")
@Category(SlowDseUpgradeTests.class)
public class Dse51GraphRefusalTest extends TestBaseImpl
{
    @Test
    public void aNodeWithADse51GraphDoesNotStartInTheMode() throws Throwable
    {
        DseFixtures.assumeSupported(StorageCompatibilityMode.DSE_5_1);
        // the node first runs without the mode on the storage settings the mode requires
        try (Cluster cluster = Cluster.build(1)
                                      .withDynamicPortAllocation(true)
                                      .withConfig(c -> c.set("storage_compatibility_mode", "HCD_1")
                                                        .set("uuid_sstable_identifiers_enabled", false)
                                                        .set("sstable", Map.of("selected_format", "big")))
                                      .start())
        {
            for (String keyspace : new String[]{ "g", "g_system", "g_pvt" })
                cluster.schemaChange("CREATE KEYSPACE " + keyspace +
                                     " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            IInvokableInstance node = cluster.get(1);
            // the replication DSE 5.1 gives the private keyspace of a graph, which no CQL statement sets
            node.executeInternal("UPDATE system_schema.keyspaces SET replication = {'class': '" +
                                 LocalStrategy.class.getName() + "'} WHERE keyspace_name = 'g_pvt'");
            node.flush("system_schema");
            node.shutdown().get();
            node.config().set("storage_compatibility_mode", "DSE_5_1");

            assertThatThrownBy(node::startup)
            .hasStackTraceContaining("storage_compatibility_mode DSE_5_1 refuses starting with DSE features: this " +
                                     "software does not support them; remove them on DSE as the preflight report " +
                                     "says; found: [graph keyspace g]");
        }
    }
}
