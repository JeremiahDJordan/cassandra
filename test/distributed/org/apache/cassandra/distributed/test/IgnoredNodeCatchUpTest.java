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

import java.util.concurrent.atomic.AtomicInteger;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.locator.SimpleLocationProvider;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.FetchCMSLog;
import org.apache.cassandra.tcm.log.LogState;

import static java.util.concurrent.TimeUnit.MINUTES;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.test.FreshNodeAdmissionTest.assertStartupRefused;
import static org.apache.cassandra.distributed.test.GossipModeClusterTest.awaitPeersUp;
import static org.apache.cassandra.distributed.test.GossipModeClusterTest.restartInNone;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;

public class IgnoredNodeCatchUpTest extends TestBaseImpl
{
    /**
     * An ignored node without a metadata log cannot restart in HCD_2. It catches up when started in NONE, and takes its
     * data center from the metadata whatever its configuration names.
     */
    @Test
    public void testIgnoredNodeRefusedInSourceMode() throws Throwable
    {
        try (Cluster cluster = init(Cluster.build(3).withConfig(c -> c.with(GOSSIP, NETWORK)
                                                                      .set("storage_compatibility_mode", "HCD_2")
                                                                      .set("accord.enabled", false)
                                                                      .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false))
                                           .start()))
        {
            cluster.setUncaughtExceptionsFilter(t -> t.getMessage() != null && t.getMessage().contains(StartupException.class.getName()));
            IInvokableInstance ignored = cluster.get(3);
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.before_init (k int PRIMARY KEY)"));
            cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.before_init (k) VALUES (1)"), ConsistencyLevel.ALL);
            ignored.shutdown().get();
            restartInNone(cluster, 1, 2);
            cluster.get(1).nodetoolResult("cms", "initialize", "--ignore", "127.0.0.3").asserts().success();

            assertStartupRefused(ignored, "The cluster metadata service is initialized (seen on",
                                 "so this node can't start with storage_compatibility_mode: HCD_2; set it to NONE");

            cluster.coordinator(1).execute(withKeyspace("CREATE TABLE %s.after_init (k int PRIMARY KEY)"), ConsistencyLevel.ONE);
            // Only the returning node has restarted since initialization. Its peers still have Accord disabled.
            ignored.config().set("storage_compatibility_mode", "NONE").set("accord.enabled", true)
                            .set("initial_location_provider", SimpleLocationProvider.class.getName());
            ignored.startup();
            awaitPeersUp(cluster);
            assertEquals("datacenter0", ignored.callOnInstance(() -> ClusterMetadata.current().locator.local().datacenter));
            assertRows(cluster.coordinator(3).execute(withKeyspace("SELECT k FROM %s.before_init"), ConsistencyLevel.ALL), row(1));
            cluster.coordinator(3).execute(withKeyspace("INSERT INTO %s.after_init (k) VALUES (2)"), ConsistencyLevel.ALL);
            assertRows(cluster.coordinator(2).execute(withKeyspace("SELECT k FROM %s.after_init"), ConsistencyLevel.ALL), row(2));
        }
    }

    @Test
    public void testIgnoredNodeRemovedWhileDown() throws Throwable
    {
        try (Cluster cluster = ignoredNodeCluster())
        {
            IInvokableInstance ignored = cluster.get(3);
            int id = ClusterUtils.getNodeId(ignored, cluster.get(1));
            // The system keyspaces can have RF 3 and only two nodes remain.
            cluster.get(1).nodetoolResult("removenode", Integer.toString(id), "--force").asserts().success();
            assertStartupRefused(ignored, "was removed", "empty data directories");
            // The next start has a local log.
            assertStartupRefused(ignored, "was removed", "empty data directories");
        }
    }

    @Test
    public void testIgnoredNodeRetriesConsistentFetch() throws Throwable
    {
        try (Cluster cluster = ignoredNodeCluster())
        {
            cluster.get(1).runOnInstance(() -> {
                AtomicInteger attempts = new AtomicInteger();
                MessagingService messaging = MessagingService.instance();
                messaging.inboundSink.add(message -> {
                    if (message.verb() != Verb.TCM_FETCH_CMS_LOG_REQ || !message.from().getHostAddress(false).equals("127.0.0.3"))
                        return true;
                    int attempt = attempts.incrementAndGet();
                    if (attempt == 1 || !((FetchCMSLog) message.payload).consistentFetch)
                        messaging.respondWithFailure(RequestFailure.UNKNOWN, message);
                    else if (attempt == 2)
                        messaging.send(message.responseWith(LogState.EMPTY), message.from());
                    else
                        return true;
                    return false;
                });
            });
            // A failure response must advance to the next attempt without waiting for the request timeout.
            cluster.get(3).config().set("request_timeout", "60s").set("cms_await_timeout", "15s");
            cluster.get(3).startup();
            awaitPeersUp(cluster);
        }
    }

    @Test
    public void testIgnoredNodeCannotReachService() throws Throwable
    {
        try (Cluster cluster = ignoredNodeCluster())
        {
            IInvokableInstance ignored = cluster.get(3);
            cluster.get(1).shutdown().get();
            ClusterUtils.awaitRingStatus(cluster.get(2), cluster.get(1), "Down");
            ignored.config().set("cms_await_timeout", "10s");
            assertStartupRefused(ignored, "none of its members answered");
            cluster.get(1).startup();
            ignored.startup();
            awaitPeersUp(cluster);
        }
    }

    private static Cluster ignoredNodeCluster() throws Throwable
    {
        Cluster cluster = init(Cluster.build(3).withConfig(c -> c.with(GOSSIP, NETWORK)
                                                               .set("storage_compatibility_mode", "HCD_2")
                                                               .set("accord.enabled", false)
                                                               .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false))
                                      .start());
        try
        {
            cluster.setUncaughtExceptionsFilter(t -> t.getMessage() != null && t.getMessage().contains(StartupException.class.getName()));
            restartInNone(cluster, 1, 2, 3);
            cluster.get(3).shutdown().get();
            for (int i = 1; i <= 2; i++)
                ClusterUtils.awaitRingStatus(cluster.get(i), cluster.get(3), "Down");
            cluster.get(1).nodetoolResult("cms", "initialize", "--ignore", "127.0.0.3").asserts().success();
            await().atMost(1, MINUTES).until(() -> cluster.get(2).callOnInstance(() -> ClusterMetadata.current().epoch.isAfter(Epoch.FIRST)));
            return cluster;
        }
        catch (Throwable t)
        {
            cluster.close();
            throw t;
        }
    }
}
