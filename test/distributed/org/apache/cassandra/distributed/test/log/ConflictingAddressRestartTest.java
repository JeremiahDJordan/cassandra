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

import java.io.IOException;
import java.util.concurrent.ExecutionException;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.TokenSupplier;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

@RequiresClusterMetadataService
public class ConflictingAddressRestartTest extends TestBaseImpl
{
    @Test
    public void testRegisterWithConflictingAddress() throws IOException, ExecutionException, InterruptedException
    {
        try (Cluster cluster = init(builder()
                                    .withTokenSupplier(TokenSupplier.evenlyDistributedTokens(3))
                                    .withNodeIdTopology(NetworkTopology.singleDcNetworkTopology(3, "dc0", "rack0"))
                                    .withConfig(config -> config.with(GOSSIP))
                                    .withNodes(2).start()))
        {
            cluster.get(2).shutdown().get();

            IInstanceConfig config = cluster.newInstanceConfig();
            setNativeAddress(config, cluster.get(2).config());
            IInvokableInstance newInstance = cluster.bootstrap(config);
            try
            {
                newInstance.startup();
                fail("The node should not start");
            }
            catch (Exception e)
            {
                assertTrue(String.format("Message " + e.getMessage()),
                           e.getMessage().contains("conflicts with existing node"));
            }
        }
    }

    @Test
    public void testStartupWithConflictingAddress() throws IOException, ExecutionException, InterruptedException
    {
        try (Cluster cluster = init(builder()
                                    .withConfig(config -> config.with(GOSSIP))
                                    .withNodes(2).start()))
        {
            cluster.get(2).shutdown().get();
            setNativeAddress(cluster.get(2).config(), cluster.get(1).config());
            try
            {
                cluster.get(2).startup();
                fail("The node should not start");
            }
            catch (Exception e)
            {
                assertTrue(e.getMessage().contains("conflicts with existing node"));
            }
        }
    }

    private static void setNativeAddress(IInstanceConfig config, IInstanceConfig other)
    {
        for (String option : new String[]{ "broadcast_rpc_address", "native_transport_port" })
            config.set(option, other.get(option));
    }
}
