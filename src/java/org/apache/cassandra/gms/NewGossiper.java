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

package org.apache.cassandra.gms;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.DsePeers;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageDelivery;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.compatibility.GossipHelper;
import org.apache.cassandra.utils.concurrent.Condition;
import org.apache.cassandra.utils.concurrent.UncheckedInterruptedException;

import static org.apache.cassandra.config.DatabaseDescriptor.getClusterName;
import static org.apache.cassandra.config.DatabaseDescriptor.getPartitionerName;
import static org.apache.cassandra.net.Verb.GOSSIP_DIGEST_SYN;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.FBUtilities.getBroadcastAddressAndPort;
import static org.apache.cassandra.utils.concurrent.Condition.newOneTimeCondition;

public class NewGossiper
{
    private static final Logger logger = LoggerFactory.getLogger(NewGossiper.class);
    public static final NewGossiper instance = new NewGossiper();

    private volatile ShadowRoundHandler handler;
    private volatile boolean inFirstBootDiscovery;
    private volatile boolean withoutGossip;

    /**
     * The peers a shadow round contacts: the stored peers and the seeds, without this node.
     */
    public static Set<InetAddressAndPort> shadowRoundPeers()
    {
        Set<InetAddressAndPort> peers = new HashSet<>(SystemKeyspace.loadHostIds().keySet());
        peers.addAll(DatabaseDescriptor.getSeeds());
        peers.remove(getBroadcastAddressAndPort());
        return peers;
    }

    /**
     * Asks the peers for their gossip states until {@code enough} accepts the answers, which it is asked after each
     * answer and at least once a second, or until the bounded retry runs out.
     */
    public ShadowRound doShadowRound(Set<InetAddressAndPort> peers, Predicate<ShadowRound> enough)
    {
        ShadowRoundHandler shadowRoundHandler = new ShadowRoundHandler(peers);
        handler = shadowRoundHandler;
        try
        {
            int maxTries = CassandraRelevantProperties.TCM_SHADOW_ROUND_MAX_ATTEMPTS.getInt();
            long timeoutNanos = TimeUnit.MILLISECONDS.toNanos(CassandraRelevantProperties.TCM_SHADOW_ROUND_TIMEOUT.getLong());
            for (int tries = 0; tries < maxTries; tries++)
            {
                if (tries > 0)
                    logger.warn("The shadow round's answers aren't enough yet to decide how to start, retrying; answers from {}", shadowRoundHandler.snapshot(false).answered);
                shadowRoundHandler.doShadowRound();
                long deadline = nanoTime() + timeoutNanos;
                while (true)
                {
                    ShadowRound round = shadowRoundHandler.snapshot(false);
                    if (enough.test(round))
                        return round;
                    long remaining = deadline - nanoTime();
                    if (remaining <= 0)
                        break;
                    // a peer that wasn't listening yet answers a later syn
                    if (!shadowRoundHandler.awaitAnswer(round.version, Math.min(remaining, TimeUnit.SECONDS.toNanos(1))))
                        shadowRoundHandler.resendToUnanswered();
                }
            }
            logger.warn("The shadow round ended without enough answers to decide how to start; answers from {}", shadowRoundHandler.snapshot(false).answered);
            return shadowRoundHandler.snapshot(true);
        }
        finally
        {
            // future gossip messages aren't routed to the shadow round handler (see GossipDigestSynVerbHandler &
            // GossipDigestAckVerbHandler)
            shadowRoundHandler.markDone();
            handler = null;
        }
    }

    public boolean isInShadowRound()
    {
        ShadowRoundHandler srh = handler;
        return srh != null && !srh.isDone();
    }

    /**
     * Whether this node answers shadow rounds with an empty acknowledgement, as it does during its own: while it is in
     * one, while it waits in the discovery of its first boot, or if it runs without gossip (in-JVM tests) and doesn't
     * {@link #answersShadowRoundsWithStates answer with its gossip states}.
     */
    public boolean answersShadowRounds()
    {
        return isInShadowRound() || inFirstBootDiscovery || (withoutGossip && !answersShadowRoundsWithStates());
    }

    /**
     * Whether this node runs without gossip (in-JVM tests) and answers shadow rounds with its gossip states as a running
     * gossiper would: once it is a member of a gossip-mode ring.
     */
    public boolean answersShadowRoundsWithStates()
    {
        if (!withoutGossip || isInShadowRound() || inFirstBootDiscovery)
            return false;
        ClusterMetadata metadata = ClusterMetadata.currentNullable();
        EndpointState self = Gossiper.instance.getEndpointStateForEndpoint(getBroadcastAddressAndPort());
        return metadata != null && metadata.epoch.is(Epoch.UPGRADE_GOSSIP) && self != null && !self.getStatus().isEmpty();
    }

    @VisibleForTesting
    public void runWithoutGossip()
    {
        withoutGossip = true;
    }

    public void setInFirstBootDiscovery(boolean inFirstBootDiscovery)
    {
        this.inFirstBootDiscovery = inFirstBootDiscovery;
    }

    void onAck(InetAddressAndPort from, Map<InetAddressAndPort, EndpointState> epStateMap)
    {
        ShadowRoundHandler srh = handler;
        if (srh == null || srh.isDone())
            return;
        // as Gossiper#applyStateLocally does with the states of gossip
        if (DseCompat.isDse6())
            for (Map.Entry<InetAddressAndPort, EndpointState> state : epStateMap.entrySet())
                DseGossipStates.deriveAddressesAndPorts(state.getKey(), state.getValue(), null);
        srh.onAck(from, epStateMap);
    }

    /**
     * The answers of a shadow round: the gossip states the peers sent, merged, and the peers that answered, with states
     * or with an empty acknowledgement, as a peer does that is in its own shadow round.
     */
    public static class ShadowRound
    {
        public final Map<InetAddressAndPort, EndpointState> states;
        public final Set<InetAddressAndPort> answered;
        /** Whether the bounded retry has run out. */
        public final boolean exhausted;
        /** The number of answers the handler had received when it took this snapshot. */
        final long version;

        public ShadowRound(Map<InetAddressAndPort, EndpointState> states, Set<InetAddressAndPort> answered, boolean exhausted)
        {
            this(states, answered, exhausted, 0);
        }

        private ShadowRound(Map<InetAddressAndPort, EndpointState> states, Set<InetAddressAndPort> answered, boolean exhausted, long version)
        {
            this.states = states;
            this.answered = answered;
            this.exhausted = exhausted;
            this.version = version;
        }
    }

    public static class ShadowRoundHandler
    {
        private volatile boolean isDone = false;
        private final Set<InetAddressAndPort> peers;
        // the answers by peer, empty for an empty acknowledgement, and their count; both guarded by this handler
        private final Map<InetAddressAndPort, Map<InetAddressAndPort, EndpointState>> answers = new HashMap<>();
        private long version;
        // signalled and replaced at each answer; guarded by this handler
        private Condition nextAnswer = newOneTimeCondition();
        private final MessageDelivery messageDelivery;

        public ShadowRoundHandler(Set<InetAddressAndPort> peers)
        {
            this(peers, MessagingService.instance());
        }

        public ShadowRoundHandler(Set<InetAddressAndPort> peers, MessageDelivery messageDelivery)
        {
            this.peers = ConcurrentHashMap.newKeySet();
            this.peers.addAll(peers);
            this.messageDelivery = messageDelivery;
        }

        public void markDone()
        {
            logger.info("Marking NewGossiper shadow round done");
            isDone = true;
        }

        public boolean isDone()
        {
            return isDone;
        }

        public void doShadowRound()
        {
            send(new HashSet<>(peers));
        }

        /** Sends the syn again to the peers that haven't answered. */
        public void resendToUnanswered()
        {
            Set<InetAddressAndPort> unanswered = new HashSet<>(peers);
            synchronized (this)
            {
                unanswered.removeAll(answers.keySet());
            }
            send(unanswered);
        }

        private void send(Set<InetAddressAndPort> to)
        {
            // send a completely empty syn
            GossipDigestSyn digestSynMessage = new GossipDigestSyn(getClusterName(),
                                                                   getPartitionerName(),
                                                                   ClusterMetadata.current().metadataIdentifier,
                                                                   new ArrayList<>());
            Message<GossipDigestSyn> message = Message.out(GOSSIP_DIGEST_SYN, digestSynMessage);

            logger.info("Sending shadow round GOSSIP DIGEST SYN to known peers {}", to);
            for (InetAddressAndPort peer : to)
            {
                if (!peer.equals(getBroadcastAddressAndPort()))
                    messageDelivery.send(message, peer);
            }
        }

        public void onAck(InetAddressAndPort from, Map<InetAddressAndPort, EndpointState> epStateMap)
        {
            Condition answered;
            synchronized (this)
            {
                if (isDone)
                    return;
                // a peer that answered with states and then empty, as one restarting, keeps the states
                answers.merge(from, epStateMap, (previous, next) -> next.isEmpty() ? previous : next);
                peers.addAll(epStateMap.keySet()); // when retrying we should query the endpoints we learned about in the previous round
                version++;
                logger.debug("Received {} answers", answers.size());
                answered = nextAnswer;
                nextAnswer = newOneTimeCondition();
            }
            answered.signalAll();
        }

        /**
         * Waits until an answer arrives after the snapshot of the given version, or the time runs out.
         *
         * @return whether an answer arrived
         */
        boolean awaitAnswer(long sinceVersion, long nanos)
        {
            Condition answer;
            synchronized (this)
            {
                if (version != sinceVersion)
                    return true;
                answer = nextAnswer;
            }
            try
            {
                return answer.await(nanos, TimeUnit.NANOSECONDS);
            }
            catch (InterruptedException e)
            {
                Thread.currentThread().interrupt();
                throw new UncheckedInterruptedException(e);
            }
        }

        /** The answers so far: the merged states and the peers that answered, taken together. */
        public ShadowRound snapshot(boolean exhausted)
        {
            Map<InetAddressAndPort, Map<InetAddressAndPort, EndpointState>> copy;
            long snapshotVersion;
            synchronized (this)
            {
                copy = new HashMap<>(answers);
                snapshotVersion = version;
            }
            return new ShadowRound(merge(copy.values()), new HashSet<>(copy.keySet()), exhausted, snapshotVersion);
        }

        private Map<InetAddressAndPort, EndpointState> merge(Collection<Map<InetAddressAndPort, EndpointState>> snapshot)
        {
            Map<InetAddressAndPort, EndpointState> mergedStates = new HashMap<>();
            for (Map<InetAddressAndPort, EndpointState> states : snapshot)
            {
                for (Map.Entry<InetAddressAndPort, EndpointState> entry : states.entrySet())
                {
                    InetAddressAndPort endpoint = entry.getKey();
                    EndpointState state = entry.getValue();
                    if (!mergedStates.containsKey(entry.getKey()) || supersedes(state, mergedStates.get(endpoint)))
                        mergedStates.put(endpoint, state);
                }
            }
            return mergedStates;
        }

        /** A peer of an earlier release can have only some of the states of a generation. */
        private static boolean supersedes(EndpointState state, EndpointState other)
        {
            boolean isUsable = GossipHelper.hasNodeStates(state) || DsePeers.hasLeftTheRing(state);
            boolean isOtherUsable = GossipHelper.hasNodeStates(other) || DsePeers.hasLeftTheRing(other);
            if (isUsable != isOtherUsable && state.getHeartBeatState().getGeneration() == other.getHeartBeatState().getGeneration())
                return isUsable;
            return other.isSupersededBy(state);
        }
    }
}
