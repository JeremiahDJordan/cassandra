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

import java.util.concurrent.ExecutionException;

import org.junit.Test;
import org.junit.experimental.categories.Category;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.dsecompat.SlowDseUpgradeTests;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.utils.CassandraVersion;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Outside the DSE modes, a node refuses to start on the data of a DSE node. */
@Category(SlowDseUpgradeTests.class)
public class DseDataRefusalTest extends TestBaseImpl
{
    /** A restart in HCD_2 whose commit log replay alone restores a DSE release to system.local is refused. */
    @Test
    public void testDseReleaseRestoredByTheReplayIsRefused() throws Throwable
    {
        try (Cluster cluster = Cluster.build(1)
                                      .withConfig(config -> config.with(GOSSIP, NETWORK)
                                                                  .set("storage_compatibility_mode", "HCD_2")
                                                                  .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false))
                                      .start())
        {
            cluster.setUncaughtExceptionsFilter(t -> t.getMessage() != null && t.getMessage().contains(StartupException.class.getName()));
            IInvokableInstance node = cluster.get(1);
            node.flush(SchemaConstants.SYSTEM_KEYSPACE_NAME);
            // in the commit log only, as the shutdown doesn't flush system.local
            node.runOnInstance(() -> Nodes.local().updateAndAwaitPersistence(local -> local.setReleaseVersion(new CassandraVersion("4.0.0.6865"))));
            node.shutdown().get();

            assertThatThrownBy(node::startup).hasStackTraceContaining("system.local names DSE release 4.0.0.6865");
            try
            {
                node.shutdown().get();
            }
            catch (ExecutionException e)
            {
                // a start refused before it set up the cluster metadata leaves parts of the shutdown nothing to stop
            }
        }
    }
}
