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
import java.io.UncheckedIOException;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.Ec2LocationProvider;
import org.apache.cassandra.locator.InitialLocationProvider;
import org.apache.cassandra.locator.SnitchProperties;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.Location;

import static org.apache.cassandra.config.CassandraRelevantProperties.REPLACE_ADDRESS_FIRST_BOOT;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.ClusterUtils.awaitRingJoin;
import static org.apache.cassandra.utils.Pair.create;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * A new node on EC2 is refused if its ec2_naming_scheme differs from the one of the cluster.
 */
public class Ec2NamingSchemeTest extends TestBaseImpl
{
    private static final String REFUSED = "appears to be using the standard naming scheme";

    @Test
    public void testBootstrapInGossipMode() throws Throwable
    {
        testBootstrap("HCD_2");
    }

    @Test
    public void testBootstrapWithMetadataLog() throws Throwable
    {
        testBootstrap("NONE");
    }

    private static void testBootstrap(String mode) throws Throwable
    {
        try (Cluster cluster = legacyCluster(mode))
        {
            IInvokableInstance standard = addNode(cluster, StandardNames.class);
            assertThatThrownBy(() -> standard.startup(cluster)).hasMessageContaining(REFUSED);

            IInvokableInstance legacy = addNode(cluster, LegacyNames.class);
            legacy.startup(cluster);
            awaitRingJoin(cluster.get(1), legacy);
        }
    }

    @Test
    public void testReplacementAtSameAddressInGossipMode() throws Throwable
    {
        try (Cluster cluster = legacyCluster("HCD_2");
             WithProperties properties = new WithProperties().set(REPLACE_ADDRESS_FIRST_BOOT, "127.0.0.2"))
        {
            IInvokableInstance node = cluster.get(2);
            node.shutdown().get();
            wipe(node);
            node.config().set("auto_bootstrap", true);
            node.config().set("initial_location_provider", StandardNames.class.getName());
            assertThatThrownBy(node::startup).hasMessageContaining(REFUSED);
            node.shutdown().get();
            assertThat(ClusterUtils.ring(cluster.get(1))).anyMatch(n -> n.getAddress().equals("127.0.0.2"));

            wipe(node);
            node.config().set("initial_location_provider", LegacyNames.class.getName());
            node.startup();
            awaitRingJoin(cluster.get(1), node);
        }
    }

    private static Cluster legacyCluster(String mode) throws Throwable
    {
        return Cluster.build(2)
                      .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(4))
                      .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(4, "us-east", "1a"))
                      .withConfig(c -> c.with(GOSSIP, NETWORK)
                                        .set("storage_compatibility_mode", mode)
                                        .set("initial_location_provider", LegacyNames.class.getName())
                                        .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false))
                      .start();
    }

    private static IInvokableInstance addNode(Cluster cluster, Class<? extends InitialLocationProvider> provider)
    {
        return cluster.bootstrap(cluster.newInstanceConfig()
                                        .set("auto_bootstrap", true)
                                        .set("initial_location_provider", provider.getName()));
    }

    private static void wipe(IInvokableInstance node)
    {
        for (File directory : ClusterUtils.getDirectories(node))
        {
            if (directory.exists())
                directory.deleteRecursive();
        }
        File metadata = ClusterUtils.getMetadataDirectory(node);
        if (metadata.exists())
            metadata.deleteRecursive();
    }

    /**
     * The names of us-east-1a in the legacy scheme
     */
    public static class LegacyNames implements InitialLocationProvider
    {
        @Override
        public Location initialLocation()
        {
            return new Location("us-east", "1a");
        }

        @Override
        public void validate(ClusterMetadata metadata)
        {
            validateScheme("legacy", metadata);
        }
    }

    /**
     * The names of us-east-1a in the standard scheme
     */
    public static class StandardNames implements InitialLocationProvider
    {
        @Override
        public Location initialLocation()
        {
            return new Location("us-east-1", "us-east-1a");
        }

        @Override
        public void validate(ClusterMetadata metadata)
        {
            validateScheme("standard", metadata);
        }
    }

    private static void validateScheme(String scheme, ClusterMetadata metadata)
    {
        try
        {
            new Ec2LocationProvider(new SnitchProperties(create("ec2_naming_scheme", scheme))).validate(metadata);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }
}
