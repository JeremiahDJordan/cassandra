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

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.locator.SimpleSeedProvider;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;

import static org.apache.cassandra.config.CassandraRelevantProperties.TCM_SHADOW_ROUND_TIMEOUT;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A new cluster in storage compatibility mode NONE whose seeds start one at a time: each waits in its shadow round for
 * every other seed, which answers once it is listening, so the cluster forms soon after the last seed starts.
 */
public class StaggeredFormationTest extends TestBaseImpl
{
    private static final Logger logger = LoggerFactory.getLogger(StaggeredFormationTest.class);
    private static final int NODES = 3;
    private static final long STAGGER_MILLIS = 2000;

    @Test
    public void testSeedsStartedOneAtATime() throws Throwable
    {
        IInstanceConfig.ParameterizedClass seeds = new IInstanceConfig.ParameterizedClass(SimpleSeedProvider.class.getName(),
                                                                                          Collections.singletonMap("seeds", "127.0.0.1,127.0.0.2,127.0.0.3"));
        // longer than the formation may take, so that waiting for the next attempt's syns fails the test
        try (WithProperties properties = new WithProperties().set(TCM_SHADOW_ROUND_TIMEOUT, 30000);
             Cluster cluster = Cluster.build(NODES)
                                      .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                  .set("storage_compatibility_mode", "NONE")
                                                                  .set("seed_provider", seeds))
                                      .createWithoutStarting())
        {
            long start = System.nanoTime();
            List<CompletableFuture<Void>> starts = new ArrayList<>();
            for (int n = 1; n <= NODES; n++)
            {
                IInvokableInstance node = cluster.get(n);
                starts.add(CompletableFuture.runAsync(node::startup));
                if (n < NODES)
                    Uninterruptibles.sleepUninterruptibly(STAGGER_MILLIS, TimeUnit.MILLISECONDS);
            }
            CompletableFuture.allOf(starts.toArray(new CompletableFuture[0])).get(5, TimeUnit.MINUTES);
            long formationMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
            logger.info("The cluster formed in {} ms", formationMillis);
            assertThat(formationMillis).isLessThan(30000);
            for (int n = 1; n <= NODES; n++)
                assertThat(cluster.get(n).callOnInstance(() -> ClusterMetadata.current().epoch.isAfter(Epoch.FIRST))).isTrue();
        }
    }
}
