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

package org.apache.cassandra.simulator.cluster;

import java.util.function.Function;

import accord.topology.EpochReady;

import org.apache.cassandra.distributed.api.IIsolatedExecutor;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.simulator.Action;
import org.apache.cassandra.simulator.ActionList;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.utils.concurrent.Future;

import static java.util.concurrent.TimeUnit.MINUTES;

/**
 * Waits for a node to be fully caught up with the latest changes known to CMS, and optionally for Accord to be ready
 * on the epoch it reached
 */
public class Quiesce extends ClusterReliableAction
{
    Quiesce(ClusterActions actions, int on, boolean accordReady)
    {
        super("Quiesce " + on, actions, on, invokableQuiesce(accordReady));
    }

    public static ActionList all(ClusterActions actions)
    {
        return actions.onAll(Quiesce.factory(actions));
    }

    /**
     * Also waits for Accord, at the end of a topology change, so the bootstraps it started finish while clock
     * discontinuities are forbidden
     */
    public static ActionList allAccordReady(ClusterActions actions)
    {
        return actions.onAll(on -> new Quiesce(actions, on, true));
    }

    public static Function<Integer, Action> factory(ClusterActions actions)
    {
        return (on) -> new Quiesce(actions, on, false);
    }

    private static IIsolatedExecutor.SerializableRunnable invokableQuiesce(boolean accordReady)
    {
        return () -> {
            ClusterMetadataService.instance().processor().fetchLogAndWait();
            ClusterMetadataService.instance().log().waitForHighestConsecutive();
            ClusterMetadata metadata = ClusterMetadata.current();
            // nodes that left, were replaced or have not joined have nothing to bootstrap
            if (accordReady && AccordService.isSetup() && metadata.myNodeState() == NodeState.JOINED)
            {
                Future<Void> ready = AccordService.instance().epochReadyFor(metadata, EpochReady::coordinateAndReads);
                if (!ready.awaitUninterruptibly(30, MINUTES))
                    throw new IllegalStateException("Accord is not ready on " + metadata.epoch + " after 30 minutes");
                ready.rethrowIfFailed();
            }
        };
    }
}
