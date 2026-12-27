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

package org.apache.cassandra.distributed.test.tcm;

import java.util.Collections;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.config.ParameterizedClass;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.locator.SimpleSeedProvider;
import org.apache.cassandra.tcm.ClusterMetadata;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.junit.Assert.assertEquals;

public class FreshClusterElectionTest extends TestBaseImpl
{
    @Test
    public void testNodesStartTogether() throws Exception
    {
        try (Cluster cluster = builder().withNodes(3)
                                        .withConfig(config -> config.with(NETWORK, GOSSIP)
                                                                    .set("seed_provider", new ParameterizedClass(SimpleSeedProvider.class.getName(),
                                                                                                                 Collections.singletonMap("seeds", "127.0.0.1,127.0.0.2,127.0.0.3"))))
                                        .createWithoutStarting())
        {
            cluster.parallelForEach(IInvokableInstance::startup, 5, TimeUnit.MINUTES);
            for (IInvokableInstance node : cluster)
            {
                assertEquals(3, (int) node.callOnInstance(() -> ClusterMetadata.current().directory.allJoinedEndpoints().size()));
                assertEquals(1, (int) node.callOnInstance(() -> ClusterMetadata.current().fullCMSMembers().size()));
            }
        }
    }
}
