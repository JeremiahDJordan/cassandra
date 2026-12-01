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
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import com.google.common.util.concurrent.Uninterruptibles;

import org.assertj.core.api.AbstractThrowableAssert;
import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.locator.SimpleSeedProvider;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A new node decides how it starts from what its seeds show: it doesn't vote for a new metadata service next to an
 * initialized one, or next to a ring whose metadata service isn't initialized.
 */
public class FreshNodeAdmissionTest extends TestBaseImpl
{
    /**
     * A new seed with the lowest address whose discovery requests get no answers sees the members of the metadata
     * service in the gossip states of the shadow round, and doesn't start a metadata service of its own.
     */
    @Test
    public void testLostDiscoveryAnswersNextToTheMetadataService() throws Throwable
    {
        try (Cluster cluster = Cluster.build(3)
                                      .withConfig(config -> config.with(GOSSIP, NETWORK)
                                                                  .set("storage_compatibility_mode", "NONE")
                                                                  .set("discovery_timeout", "5s")
                                                                  .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false)
                                                                  .set(Constants.KEY_DTEST_STARTUP_TIMEOUT, "3m")
                                                                  .set("seed_provider", seeds(config.num() == 1 ? "127.0.0.1,127.0.0.2" : "127.0.0.2")))
                                      .createWithoutStarting())
        {
            cluster.setUncaughtExceptionsFilter(t -> t.getMessage() != null && t.getMessage().contains(StartupException.class.getName()));
            cluster.get(2).startup();
            cluster.get(3).startup();
            cluster.filters().verbs(Verb.TCM_DISCOVER_RSP.id).to(1).drop();

            assertStartupRefused(cluster.get(1), "The cluster metadata service is initialized (seen on [/127.0.0.2:7012, /127.0.0.3:7012]), but none of its members answered");
            for (int node = 2; node <= 3; node++)
                assertThat(cluster.get(node).callOnInstance(() -> ClusterMetadata.current().directory.allAddresses().size())).isEqualTo(2);
        }
    }

    /**
     * New nodes in NONE next to a gossip-mode ring are refused once the ring's seed answers their shadow round, also
     * when its discovery answer comes first, and when another seed, new too, answers at once with an empty
     * acknowledgement from its own shadow round.
     */
    @Test
    public void testRefusedNextToAGossipModeRingThatAnswersLate() throws Throwable
    {
        try (Cluster cluster = Cluster.build(4)
                                      .withConfig(config -> config.with(GOSSIP, NETWORK)
                                                                  .set("storage_compatibility_mode", config.num() <= 2 ? "HCD_2" : "NONE")
                                                                  .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false)
                                                                  .set(Constants.KEY_DTEST_STARTUP_TIMEOUT, "3m")
                                                                  .set("seed_provider", seeds(config.num() <= 2 ? "127.0.0.1" : "127.0.0.1,127.0.0.3")))
                                      .createWithoutStarting())
        {
            cluster.setUncaughtExceptionsFilter(t -> t.getMessage() != null && t.getMessage().contains(StartupException.class.getName()));
            cluster.get(1).startup();
            cluster.get(2).startup();
            cluster.filters().verbs(Verb.GOSSIP_DIGEST_ACK.id).from(1).to(3, 4).messagesMatching((from, to, message) -> {
                Uninterruptibles.sleepUninterruptibly(3, TimeUnit.SECONDS);
                return false;
            }).drop();

            List<CompletableFuture<Void>> refusals = new ArrayList<>();
            for (int node = 3; node <= 4; node++)
            {
                IInvokableInstance fresh = cluster.get(node);
                refusals.add(CompletableFuture.runAsync(() -> {
                    try
                    {
                        assertStartupRefused(fresh, "This node is new to a cluster whose cluster metadata service isn't initialized (seen on [/127.0.0.1:7012, /127.0.0.2:7012])");
                    }
                    catch (InterruptedException e)
                    {
                        throw new RuntimeException(e);
                    }
                }));
            }
            CompletableFuture.allOf(refusals.toArray(new CompletableFuture[0])).get(5, TimeUnit.MINUTES);
            for (int node = 1; node <= 2; node++)
                assertThat(cluster.get(node).callOnInstance(() -> ClusterMetadataService.state().name())).isEqualTo("GOSSIP");
        }
    }

    /**
     * A new cluster in NONE forms one metadata service when a node that isn't a seed has the lowest address.
     */
    @Test
    public void testNewClusterWhoseLowestAddressIsNotASeed() throws Throwable
    {
        try (Cluster cluster = Cluster.build(3)
                                      .withConfig(config -> config.with(GOSSIP, NETWORK)
                                                                  .set("storage_compatibility_mode", "NONE")
                                                                  .set("seed_provider", seeds("127.0.0.2,127.0.0.3")))
                                      .createWithoutStarting())
        {
            List<CompletableFuture<Void>> starts = new ArrayList<>();
            for (int node = 1; node <= 3; node++)
                starts.add(CompletableFuture.runAsync(cluster.get(node)::startup));
            CompletableFuture.allOf(starts.toArray(new CompletableFuture[0])).get(5, TimeUnit.MINUTES);
            Set<String> services = new HashSet<>();
            for (int node = 1; node <= 3; node++)
            {
                assertThat(cluster.get(node).callOnInstance(() -> ClusterMetadata.current().epoch.isAfter(Epoch.FIRST))).isTrue();
                services.add(cluster.get(node).callOnInstance(() -> ClusterMetadata.current().fullCMSMembers().toString()));
                assertThat(cluster.get(node).callOnInstance(() -> ClusterMetadata.current().directory.allAddresses().size())).isEqualTo(3);
            }
            assertThat(services).hasSize(1);
        }
    }

    static IInstanceConfig.ParameterizedClass seeds(String seeds)
    {
        return new IInstanceConfig.ParameterizedClass(SimpleSeedProvider.class.getName(), Collections.singletonMap("seeds", seeds));
    }

    static void assertStartupRefused(IInvokableInstance node, String... messages) throws InterruptedException
    {
        AbstractThrowableAssert<?, ?> refusal = assertThatThrownBy(node::startup);
        for (String message : messages)
            refusal.hasStackTraceContaining(message);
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
