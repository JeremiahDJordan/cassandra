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

package org.apache.cassandra.distributed.test;

import java.io.IOException;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.FixedValue;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IMessageFilters;
import org.apache.cassandra.hints.HintsEndpointProvider;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.utils.concurrent.CountDownLatch;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.net.Verb.MUTATION_REQ;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;

/**
 * Once the metadata service is initialized, hints go to a node whatever schema version it gossips: a node behind on a
 * table's schema fails the hint itself. The wait for the receiver's schema version before initialization is tested
 * with DataStax 5.0 nodes in {@code HintsSchemaVersionDataStax50UpgradeTest}.
 */
@RequiresClusterMetadataService
public class HintsSchemaMismatchTest extends TestBaseImpl
{
    @Test
    public void testHintsDeliveredWhateverTheSchemaVersionOnceInitialized() throws IOException
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withInstanceInitializer(BBHelper::install)
                                           .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                       .set("write_request_timeout", "1000ms"))
                                           .start(), 2))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));
            assertNotEquals(ClusterMetadataService.State.GOSSIP.name(),
                            cluster.get(1).callOnInstance(() -> ClusterMetadataService.state().name()));

            CountDownLatch dropped = CountDownLatch.newCountDownLatch(1);
            IMessageFilters.Filter noWrites = cluster.filters().verbs(MUTATION_REQ.id).from(1).to(2).messagesMatching((from, to, message) -> {
                dropped.decrement();
                return true;
            }).drop();
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (1, 1)"), ConsistencyLevel.ONE);
            assertTrue(dropped.awaitUninterruptibly(1, TimeUnit.MINUTES));
            noWrites.off();

            await().atMost(1, TimeUnit.MINUTES)
                   .until(() -> cluster.get(2).executeInternal(withKeyspace("SELECT v FROM %s.tbl WHERE pk = 1")).length == 1);
        }
    }

    public static class BBHelper
    {
        // node 1 takes the schema version node 2 gossips for another one
        static void install(ClassLoader classLoader, Integer node)
        {
            if (node != 1)
                return;

            new ByteBuddy().rebase(HintsEndpointProvider.DefaultHintsEndpointProvider.class)
                           .method(named("isSameSchemaVersion").and(takesArguments(UUID.class)))
                           .intercept(FixedValue.value(false))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }
    }
}
