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

package org.apache.cassandra.tcm.listeners;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.utils.Pair;

import static org.apache.cassandra.tcm.listeners.ClientNotificationListener.ChangeType.LEAVE;
import static org.apache.cassandra.tcm.membership.NodeState.BOOTSTRAPPING;
import static org.apache.cassandra.tcm.membership.NodeState.JOINED;
import static org.apache.cassandra.tcm.membership.NodeState.LEAVING;
import static org.apache.cassandra.tcm.membership.NodeState.MOVING;
import static org.apache.cassandra.tcm.membership.NodeState.REGISTERED;

public class ClientNotificationListener implements ChangeListener
{
    private static final Logger logger = LoggerFactory.getLogger(ClientNotificationListener.class);

    /**
     * notify clients when node JOIN/MOVE/LEAVE
     *
     * note that we don't register any listeners in StorageService until starting the native protocol
     * so we won't send any notifications during startup replay (todo: should we start native before doing the background catchup?)
     */
    @Override
    public void notifyPostCommit(ClusterMetadata prev, ClusterMetadata next, boolean fromSnapshot)
    {
        boolean gossipMode = next.epoch.is(Epoch.UPGRADE_GOSSIP);
        List<Pair<InetAddressAndPort, ChangeType>> diff = gossipMode
                                                          ? gossipModeDiff(prev.directory, next.directory)
                                                          : diff(prev.directory, next.directory);
        logger.debug("Maybe notify listeners about {}", diff);

        for (Pair<InetAddressAndPort, ChangeType> change : diff)
        {
            InetAddressAndPort endpoint = change.left;
            switch (change.right)
            {
                case JOIN:
                    StorageService.instance.notifyJoined(endpoint);
                    // the node's RPC_READY is ignored when it arrives before the derivation that adds the node
                    if (gossipMode)
                        StorageService.instance.notifyUp(endpoint);
                    break;
                case MOVE:
                    StorageService.instance.notifyMoved(endpoint);
                    break;
                case LEAVE:
                    StorageService.instance.notifyLeft(endpoint);
                    break;
            }
        }
    }

    enum ChangeType
    {
        MOVE,
        JOIN,
        LEAVE
    }

    @Override
    public boolean followsGossipMode()
    {
        return true;
    }

    private static List<Pair<InetAddressAndPort, ChangeType>> diff(Directory prev, Directory next)
    {
        if (!prev.lastModified().equals(next.lastModified()))
        {
            List<Pair<InetAddressAndPort, ChangeType>> changes = new ArrayList<>();
            for (NodeId node : next.peerIds())
            {
                NodeState prevState = prev.peerState(node);
                NodeState nextState = next.peerState(node);
                ChangeType ct = fromNodeStateTransition(prevState, nextState);
                if (ct != null)
                    changes.add(Pair.create(next.endpoint(node), ct));
            }
            return changes;
        }
        return Collections.emptyList();
    }

    /**
     * Before the first epoch, node ids are assigned again by every publication, so nodes are compared by endpoint, and
     * as DataStax 5.0 notifies: a node joins when it becomes normal, moves when a move completes, and leaves when it
     * leaves the ring or is removed from it.
     */
    private static List<Pair<InetAddressAndPort, ChangeType>> gossipModeDiff(Directory prev, Directory next)
    {
        List<Pair<InetAddressAndPort, ChangeType>> changes = new ArrayList<>();
        for (NodeId node : next.peerIds())
        {
            InetAddressAndPort endpoint = next.endpoint(node);
            NodeId prevNode = prev.peerId(endpoint);
            NodeState prevState = prevNode == null ? null : prev.peerState(prevNode);
            NodeState nextState = next.peerState(node);
            boolean wasInRing = prevState == JOINED || prevState == LEAVING || prevState == MOVING;
            if (nextState == JOINED && prevState == MOVING)
                changes.add(Pair.create(endpoint, ChangeType.MOVE));
            else if (nextState == JOINED && !wasInRing)
                changes.add(Pair.create(endpoint, ChangeType.JOIN));
            else if (nextState == NodeState.LEFT && wasInRing)
                changes.add(Pair.create(endpoint, LEAVE));
        }
        return changes;
    }

    static ChangeType fromNodeStateTransition(NodeState prev, NodeState next)
    {
        if (next == null)
            return LEAVE;
        if (prev == next)
            return null;
        switch (next)
        {
            case MOVING:
            case LEAVING:
                // if we see this NodeState but the previous state was null, it means we must have missed the JOINED state
                if (prev == null || prev == BOOTSTRAPPING || prev == REGISTERED)
                    return ChangeType.JOIN;
                return null;
            case JOINED:
                if (prev == MOVING)
                    return ChangeType.MOVE;
                return ChangeType.JOIN;
            case LEFT:
                return LEAVE;
            case BOOTSTRAPPING:
            case BOOT_REPLACING:
            case REGISTERED:
                return null;
            default:
                throw new IllegalStateException("Unknown NodeState: " + next);
        }
    }
}
