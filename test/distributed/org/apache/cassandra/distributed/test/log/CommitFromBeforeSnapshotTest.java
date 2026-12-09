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

import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

import org.junit.Test;

import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageFlag;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.RequestCallbackWithFailure;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Commit;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.tcm.log.Entry;
import org.apache.cassandra.tcm.log.LogReader;
import org.apache.cassandra.tcm.log.LogState;
import org.apache.cassandra.tcm.log.LogStorage;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.transformations.CancelInProgressSequence;
import org.apache.cassandra.tcm.transformations.TriggerSnapshot;
import org.apache.cassandra.utils.concurrent.AsyncPromise;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

@RequiresClusterMetadataService
public class CommitFromBeforeSnapshotTest extends TestBaseImpl
{
    private static final long ENTRY_ID = 424242;

    @Test
    public void testCommitWithLastKnownBeforeCatchUpSnapshot() throws Throwable
    {
        try (Cluster cluster = builder().withNodes(3)
                                        .withConfig(c -> c.with(Feature.NETWORK, Feature.GOSSIP))
                                        .createWithoutStarting())
        {
            cluster.get(1).startup();
            cluster.get(2).startup();
            cluster.get(1).runOnInstance(() -> {
                ClusterMetadataService.instance().triggerSnapshot();
                ClusterMetadataService.instance().triggerSnapshot();
            });
            cluster.get(3).startup();
            cluster.get(1).nodetoolResult("cms", "reconfigure", "3").asserts().success();
            ClusterUtils.waitForCMSToQuiesce(cluster, cluster.get(1));
            // node3 caught up through a snapshot, so its log has a gap after epoch 1
            assertFalse(cluster.get(3).callOnInstance(() -> isContinuousSince(Epoch.create(1))));

            long before = cluster.get(3).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
            InetSocketAddress node3 = cluster.get(3).config().broadcastAddress();
            String committed = cluster.get(2).callOnInstance(() -> commitOn(node3, ENTRY_ID, false));
            assertTrue(committed, committed.startsWith("success at "));
            assertEquals(1, (int) cluster.get(3).callOnInstance(() -> committedEntriesSince(before)));
            // a retry of the committed entry that is now rejected reports the earlier commit
            assertEquals(committed, cluster.get(2).callOnInstance(() -> commitOn(node3, ENTRY_ID, true)));
            assertEquals("rejected", cluster.get(2).callOnInstance(() -> commitOn(node3, ENTRY_ID + 1, true)));
        }
    }

    private static String commitOn(InetSocketAddress node, long entryId, boolean reject)
    {
        AsyncPromise<String> responded = new AsyncPromise<>();
        Transformation transform = reject ? new CancelInProgressSequence(new NodeId(1)) : TriggerSnapshot.instance;
        Commit commit = new Commit(new Entry.Id(entryId), transform, Epoch.create(1));
        Message<Commit> request = Message.outWithFlag(Verb.TCM_COMMIT_REQ, commit, MessageFlag.CALL_BACK_ON_FAILURE);
        MessagingService.instance().sendWithCallback(request, InetAddressAndPort.getByAddress(node), new RequestCallbackWithFailure<Commit.Result>()
        {
            @Override
            public void onResponse(Message<Commit.Result> msg)
            {
                responded.trySuccess(describe(msg.payload));
            }

            @Override
            public void onFailure(InetAddressAndPort from, RequestFailure failure)
            {
                responded.trySuccess("request failure " + failure.reason + " " + failure.failure);
            }
        });
        if (!responded.awaitUninterruptibly(2, TimeUnit.MINUTES))
            return "no response";
        return responded.getNow();
    }

    private static String describe(Commit.Result result)
    {
        if (!result.isSuccess() && !result.failure().rejected)
            return "failure " + result.failure().message;
        LogState logState = result.isSuccess() ? result.success().logState : result.failure().logState;
        // the requester is at epoch 1, so the response must bridge node3's gap with a snapshot
        if (logState.baseState == null)
            return "no snapshot in " + logState;
        if (!result.isSuccess())
            return "rejected";
        Epoch epoch = result.success().epoch;
        return logState.latestEpoch().isBefore(epoch) ? "response ends before " + epoch : "success at " + epoch.getEpoch();
    }

    private static boolean isContinuousSince(Epoch since)
    {
        try
        {
            LogStorage.SystemKeyspace.getLogState(since, false);
            return true;
        }
        catch (LogReader.NonContinuousLogException e)
        {
            return false;
        }
    }

    private static int committedEntriesSince(long since)
    {
        int count = 0;
        for (Entry entry : LogStorage.SystemKeyspace.getLogState(Epoch.create(since), false).entries)
            count += entry.id.equals(new Entry.Id(ENTRY_ID)) ? 1 : 0;
        return count;
    }
}
