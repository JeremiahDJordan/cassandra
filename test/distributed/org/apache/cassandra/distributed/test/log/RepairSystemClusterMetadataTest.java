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

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.PrintStream;
import java.util.Collections;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import javax.management.NotificationListener;

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.repair.messages.RepairOption;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tools.RepairRunner;
import org.apache.cassandra.tools.RepairRunner.RepairCmd;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.progress.ProgressEventType;

import static org.apache.cassandra.config.CassandraRelevantProperties.NODETOOL_JMX_NOTIFICATION_POLL_INTERVAL_SECONDS;
import static org.apache.cassandra.schema.SchemaConstants.METADATA_KEYSPACE_NAME;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.assertj.core.api.Assertions.assertThat;

@RequiresClusterMetadataService
public class RepairSystemClusterMetadataTest extends TestBaseImpl
{
    @Test
    public void testGlobalRepair() throws IOException
    {
        try (Cluster cluster = init(builder().withNodes(6).withConfig(c -> c.with(Feature.NETWORK, Feature.GOSSIP))
                                             .start()))
        {
            cluster.get(1).nodetoolResult("cms", "reconfigure", "3");
            cluster.get(4).nodetoolResult("repair", "-force", "-st", "-1", "-et", "3074457345618258601", "system_cluster_metadata").asserts().success();
        }
    }

    @Test
    public void testHostTargetedRepair() throws IOException, ExecutionException, InterruptedException
    {
        try (Cluster cluster = init(builder().withNodes(6).withConfig(c -> c.with(Feature.NETWORK, Feature.GOSSIP))
                                             .start()))
        {
            cluster.get(1).nodetoolResult("cms", "reconfigure", "3").asserts().success();
            cluster.get(2).shutdown().get();
            cluster.get(3).nodetoolResult("repair", "-force", "-hosts", "127.0.0.3", "-hosts", "127.0.0.4", "system_cluster_metadata").asserts().success();
        }
    }

    @Test
    public void testRepairEndsBeforeItsNumberIsKnown() throws IOException
    {
        try (Cluster cluster = init(builder().withNodes(4).withConfig(c -> c.with(Feature.NETWORK, Feature.GOSSIP))
                                             .start()))
        {
            cluster.get(1).nodetoolResult("cms", "reconfigure", "3").asserts().success();
            // the node that isn't a CMS member has nothing to repair
            cluster.stream()
                   .filter(i -> !i.callOnInstance(() -> ClusterMetadata.current().isCMSMember(FBUtilities.getBroadcastAddressAndPort())))
                   .forEach(i -> i.runOnInstance(RepairSystemClusterMetadataTest::repairThatEndsBeforeItsNumberIsKnown));
        }
    }

    private static void repairThatEndsBeforeItsNumberIsKnown()
    {
        StorageService storageService = StorageService.instance;
        RepairCmd repair = new RepairCmd(METADATA_KEYSPACE_NAME)
        {
            @Override
            public Integer start()
            {
                CountDownLatch completed = new CountDownLatch(1);
                NotificationListener listener = (notification, handback) -> {
                    if (((Map<?, ?>) notification.getUserData()).get("type").equals(ProgressEventType.COMPLETE.ordinal()))
                        completed.countDown();
                };
                storageService.addNotificationListener(listener, null, null);
                int cmd = storageService.repairAsync(METADATA_KEYSPACE_NAME, Collections.singletonMap(RepairOption.PRIMARY_RANGE_KEY, "true"));
                assertThat(cmd).isPositive();
                assertThat(Uninterruptibles.awaitUninterruptibly(completed, 1, TimeUnit.MINUTES)).isTrue();
                return cmd;
            }
        };
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        try (RepairRunner runner = new RepairRunner(new PrintStream(output, true), null, storageService, repair))
        {
            long startNanos = nanoTime();
            runner.start();
            runner.run();
            assertThat(nanoTime() - startNanos).isLessThan(TimeUnit.SECONDS.toNanos(NODETOOL_JMX_NOTIFICATION_POLL_INTERVAL_SECONDS.getLong()));
            assertThat(output.toString()).containsOnlyOnce("discovered repair completed");
        }
        catch (Exception e)
        {
            throw new RuntimeException(e);
        }
    }
}
