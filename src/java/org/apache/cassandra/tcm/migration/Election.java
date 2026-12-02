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

package org.apache.cassandra.tcm.migration;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

import com.google.common.collect.MapDifference;
import com.google.common.collect.Maps;
import com.google.common.collect.Sets;
import com.google.common.util.concurrent.Uninterruptibles;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.concurrent.ScheduledExecutors;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.RequestFailure;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.IVerbHandler;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.MessageDelivery;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.RequestCallbackWithFailure;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.DistributedMetadataLogKeyspace;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaKeyspace;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.Startup;
import org.apache.cassandra.tcm.log.LocalLog;
import org.apache.cassandra.tcm.membership.Directory;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.concurrent.CountDownLatch;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static org.apache.cassandra.config.CassandraRelevantProperties.MIGRATION_DELAY;
import static org.apache.cassandra.config.CassandraRelevantProperties.SCHEMA_PULL_INTERVAL_MS;
import static org.apache.cassandra.tcm.membership.NodeState.JOINED;
import static org.apache.cassandra.tcm.membership.NodeState.LEFT;
import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import static org.apache.cassandra.utils.TimeUUID.Generator.nextTimeUUID;

/**
 * Election process establishes initial CMS leader, from which you can further evolve cluster metadata.
 */
public class Election
{
    private static final Logger logger = LoggerFactory.getLogger(Election.class);
    private static final CMSInitializationRequest.Initiator MIGRATING = new CMSInitializationRequest.Initiator(null, null);
    private static final CMSInitializationRequest.Initiator MIGRATED = new CMSInitializationRequest.Initiator(null, null);

    // whole initialization attempts when the schema changes during one, and notifications of the initialization
    private static final int ATTEMPTS = 3;
    private static final long DRIFT_OBSERVATION_MILLIS = 5_000;

    private final AtomicReference<CMSInitializationRequest.Initiator> initiator = new AtomicReference<>();

    public static Election instance = new Election();

    public final PrepareHandler prepareHandler;
    public final AbortHandler abortHandler;

    private final MessageDelivery messaging;

    private Election()
    {
        this(MessagingService.instance());
    }

    private Election(MessageDelivery messaging)
    {
        this.messaging = messaging;
        this.prepareHandler = new PrepareHandler();
        this.abortHandler = new AbortHandler();
    }

    /**
     * The election of a new cluster's first metadata service member, among nodes that have no metadata yet.
     */
    public void nominateSelf(Set<InetAddressAndPort> candidates, Set<InetAddressAndPort> ignoredEndpoints, ClusterMetadata metadata, boolean verifyAllPeersMetadata)
    {
        Set<InetAddressAndPort> sendTo = new HashSet<>(candidates);
        sendTo.removeAll(ignoredEndpoints);
        sendTo.remove(FBUtilities.getBroadcastAddressAndPort());
        CMSInitializationRequest initializationRequest = new CMSInitializationRequest(FBUtilities.getBroadcastAddressAndPort(), UUID.randomUUID(), metadata);
        if (!updateInitiator(null, initializationRequest.initiator))
            throw new IllegalStateException("Migration already initiated by " + initiator.get());
        try
        {
            Prepared prepared = prepare(initializationRequest, sendTo);
            prepared.check(verifyAllPeersMetadata);
        }
        catch (Throwable e)
        {
            logger.error("Got error nominating self", e);
            abort(initializationRequest.initiator, sendTo);
            throw e;
        }
        finish(initializationRequest.initiator, sendTo, () -> abort(initializationRequest.initiator, sendTo));
    }

    /**
     * Initializes the metadata service of a cluster in gossip mode from this node. Every node that isn't ignored must
     * run in storage compatibility mode NONE and agree with this node on the ring and the schema, and no ring change
     * may be in flight. This node and every node it prepares stop changing the schema and the ring, fenced, until the
     * metadata service is initialized or the attempt is aborted; a schema change between this node's capture and a
     * node's prepare makes the attempt start again, a bounded number of times.
     */
    public void initializeFromGossip(Set<InetAddressAndPort> ignored)
    {
        Attempt prepared = null;
        Set<InetAddressAndPort> drifted = new HashSet<>();
        for (int attempt = 1; prepared == null; attempt++)
        {
            checkCanInitialize(ClusterMetadata.current(), ignored);
            awaitSchemaAgreement(ClusterMetadata.current(), ignored);
            Attempt current = GossipMetadataPublisher.instance.runBlocking(publisher -> fence(publisher, ignored));
            try
            {
                Set<InetAddressAndPort> differing = awaitCapturedSchema(current.request.schemaVersion, current.roster);
                if (!differing.isEmpty())
                {
                    logger.info("The schema versions of {} differ from the one captured for the initialization of the metadata service, {}",
                                differing, current.request.schemaVersion);
                    drifted.addAll(differing);
                    abortFromGossip(current);
                }
                else
                {
                    Prepared answers = prepare(current.request, current.roster);
                    if (answers.missing.isEmpty() && answers.refused.isEmpty() && answers.mismatching.isEmpty())
                    {
                        prepared = current;
                        continue;
                    }
                    abortFromGossip(current);
                    // a node's schema change between the capture and its prepare can be gossiped after its answer
                    if (!answers.missing.isEmpty() || !answers.refused.isEmpty())
                        answers.check(true);
                    Set<InetAddressAndPort> changed = observeSchemaDrift(current.request.schemaVersion, current.roster);
                    if (changed.isEmpty())
                        answers.check(true);
                    drifted.addAll(changed);
                }
            }
            catch (Throwable t)
            {
                if (Objects.equals(initiator(), current.request.initiator))
                    abortFromGossip(current);
                throw t;
            }
            if (attempt >= ATTEMPTS)
                throw new IllegalStateException(String.format("The schema of %s kept changing during the initialization of the metadata service; pause schema changes and retry",
                                                              drifted));
            logger.info("The schema changed during the initialization of the metadata service; starting again (attempt {} of {})", attempt + 1, ATTEMPTS);
        }
        Attempt finished = prepared;
        finish(prepared.request.initiator, prepared.roster, () -> abortFromGossip(finished));
    }

    /**
     * Refuses to initialize the metadata service when this node doesn't run in storage compatibility mode NONE, was
     * started without the check for older peers, an ignored node is alive or a ring change is in flight.
     */
    public static void checkCanInitialize(ClusterMetadata metadata, Set<InetAddressAndPort> ignored)
    {
        String refusal = refusal(metadata);
        if (refusal != null)
            throw new IllegalStateException(refusal);
        for (InetAddressAndPort endpoint : ignored)
        {
            if (FailureDetector.instance.isAlive(endpoint))
                throw new IllegalStateException(String.format("Can't initialize the metadata service while ignored node %s is alive; remove or replace it, or stop it, before initializing", endpoint));
        }
    }

    // why this node can't initialize the metadata service of its gossip mode cluster or take part in it, or null
    private static String refusal(ClusterMetadata metadata)
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        if (mode != StorageCompatibilityMode.NONE)
            return String.format("Can't initialize the metadata service while storage_compatibility_mode is %s on %s; restart every node with storage_compatibility_mode: NONE first",
                                 mode, FBUtilities.getBroadcastAddressAndPort());
        if (!Admission.skippedOlderPeers().isEmpty())
            return String.format("Can't initialize the metadata service with %s, which was started with %s=true next to %s; restart it without that property first",
                                 FBUtilities.getBroadcastAddressAndPort(), CassandraRelevantProperties.SKIP_OLDER_PEERS_CHECK.getKey(), Admission.skippedOlderPeers());
        List<String> ringChanges = ringChanges(metadata);
        if (!ringChanges.isEmpty())
            return String.format("Can't initialize the metadata service while nodes join, leave or move: %s; retry once they have completed", ringChanges);
        return null;
    }

    private static List<String> ringChanges(ClusterMetadata metadata)
    {
        List<String> changes = new ArrayList<>();
        for (Map.Entry<NodeId, NodeState> entry : metadata.directory.states.entrySet())
        {
            switch (entry.getValue())
            {
                case BOOTSTRAPPING:
                case BOOT_REPLACING:
                case LEAVING:
                case MOVING:
                    changes.add(metadata.directory.endpoint(entry.getKey()) + " " + entry.getValue());
            }
        }
        return changes;
    }

    /**
     * How long an attempt waits for schema agreement before it fences: a node that dropped a change pushed while an
     * earlier attempt fenced it gets it by a pull, after the migration delay, or by the periodic pull if it was still
     * fenced then. About two minutes with the defaults.
     */
    private static long schemaAgreementTimeoutMillis()
    {
        return MIGRATION_DELAY.getLong() + SCHEMA_PULL_INTERVAL_MS.getLong() + 10_000;
    }

    /**
     * Waits, a bounded time, until every live node to prepare gossips this node's schema version: once fenced, a node
     * applies no schema change and couldn't agree later.
     */
    private static void awaitSchemaAgreement(ClusterMetadata metadata, Set<InetAddressAndPort> ignored)
    {
        Set<InetAddressAndPort> roster = roster(metadata, ignored);
        long deadline = nanoTime() + MILLISECONDS.toNanos(schemaAgreementTimeoutMillis());
        while (true)
        {
            Set<InetAddressAndPort> differing = new HashSet<>(schemaDiffering(Schema.instance.getVersion(), roster));
            differing.removeIf(endpoint -> !FailureDetector.instance.isAlive(endpoint));
            if (differing.isEmpty())
                return;
            if (nanoTime() > deadline)
                throw new IllegalStateException(String.format("The schema versions of %s differ from this node's, %s; pause schema changes and retry once they agree",
                                                              differing, Schema.instance.getVersion()));
            Uninterruptibles.sleepUninterruptibly(100, MILLISECONDS);
        }
    }

    // the nodes whose gossiped schema version differs from the given one, this node included
    private static Set<InetAddressAndPort> schemaDiffering(UUID version, Set<InetAddressAndPort> endpoints)
    {
        Set<InetAddressAndPort> differing = new HashSet<>();
        if (!Schema.instance.getVersion().equals(version))
            differing.add(FBUtilities.getBroadcastAddressAndPort());
        for (InetAddressAndPort endpoint : endpoints)
        {
            EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(endpoint);
            VersionedValue schema = state == null ? null : state.getApplicationState(ApplicationState.SCHEMA);
            if (schema == null || !version.equals(UUID.fromString(schema.value)))
                differing.add(endpoint);
        }
        return differing;
    }

    /**
     * Waits, a bounded time, until every live node to prepare gossips the captured schema version, as a change this
     * node made right before its fence reaches them.
     *
     * @return the nodes, this one included, whose version still differs
     */
    private static Set<InetAddressAndPort> awaitCapturedSchema(UUID captured, Set<InetAddressAndPort> roster)
    {
        long deadline = nanoTime() + MILLISECONDS.toNanos(DRIFT_OBSERVATION_MILLIS);
        while (true)
        {
            Set<InetAddressAndPort> differing = schemaDiffering(captured, roster);
            differing.removeIf(endpoint -> !endpoint.equals(FBUtilities.getBroadcastAddressAndPort()) && !FailureDetector.instance.isAlive(endpoint));
            if (differing.isEmpty() || nanoTime() > deadline)
                return differing;
            Uninterruptibles.sleepUninterruptibly(100, MILLISECONDS);
        }
    }

    /**
     * The live nodes, this one included, that changed their schema after the attempt's capture: the gossiped schema
     * versions are watched for a while, since a node's prepare response can come before it gossips the change.
     */
    private static Set<InetAddressAndPort> observeSchemaDrift(UUID captured, Set<InetAddressAndPort> roster)
    {
        long deadline = nanoTime() + MILLISECONDS.toNanos(DRIFT_OBSERVATION_MILLIS);
        while (true)
        {
            Set<InetAddressAndPort> differing = schemaDiffering(captured, roster);
            differing.removeIf(endpoint -> !endpoint.equals(FBUtilities.getBroadcastAddressAndPort()) && !FailureDetector.instance.isAlive(endpoint));
            if (!differing.isEmpty())
            {
                logger.info("The schema versions of {} changed from the one captured for the initialization of the metadata service, {}", differing, captured);
                return differing;
            }
            if (nanoTime() > deadline)
                return differing;
            Uninterruptibles.sleepUninterruptibly(100, MILLISECONDS);
        }
    }

    /**
     * The nodes that must take part in the initialization: every node of the directory that hasn't left and isn't
     * ignored, other than this one, whether joined or only registered.
     */
    private static Set<InetAddressAndPort> roster(ClusterMetadata metadata, Set<InetAddressAndPort> ignored)
    {
        Set<InetAddressAndPort> roster = new HashSet<>();
        for (Map.Entry<NodeId, NodeState> entry : metadata.directory.states.entrySet())
        {
            InetAddressAndPort endpoint = metadata.directory.endpoint(entry.getKey());
            if (entry.getValue() != LEFT && !ignored.contains(endpoint) && !endpoint.equals(FBUtilities.getBroadcastAddressAndPort()))
                roster.add(endpoint);
        }
        return roster;
    }

    private static class Attempt
    {
        final CMSInitializationRequest request;
        final Set<InetAddressAndPort> roster;

        Attempt(CMSInitializationRequest request, Set<InetAddressAndPort> roster)
        {
            this.request = request;
            this.roster = roster;
        }
    }

    /**
     * Checks again on the publisher's current metadata, then installs the fence, freezes the publisher and captures
     * the ring and the schema digest the nodes compare: the queue orders this against every schema change and ring
     * change admission of this node.
     */
    private Attempt fence(GossipMetadataPublisher publisher, Set<InetAddressAndPort> ignored)
    {
        ClusterMetadata metadata = ClusterMetadata.current();
        if (ClusterMetadataService.state(metadata) != ClusterMetadataService.State.GOSSIP)
            throw new IllegalStateException("Can't upgrade from gossip since CMS is already initialized");
        checkCanInitialize(metadata, ignored);
        // time ordered, so that a node prepared for an earlier attempt of this node can tell the later one
        CMSInitializationRequest request = new CMSInitializationRequest(FBUtilities.getBroadcastAddressAndPort(), nextTimeUUID().asUUID(), metadata);
        if (!updateInitiator(null, request.initiator))
            throw new IllegalStateException("Migration already initiated by " + initiator.get());
        publisher.freeze();
        Set<InetAddressAndPort> roster = roster(metadata, ignored);
        logger.info("Initializing the metadata service with {}: schema and ring changes wait until it is initialized", roster);
        return new Attempt(request, roster);
    }

    /**
     * Aborts an attempt that hasn't started the metadata log: clears the fence, unfreezes the publisher and derives
     * the metadata from the gossip states current now, then asks the prepared nodes to do the same.
     */
    private void abortFromGossip(Attempt attempt)
    {
        GossipMetadataPublisher.instance.runBlocking(publisher -> clearFence(publisher, attempt.request.initiator));
        logger.info("Aborting the initialization of the metadata service, sending abort message to {}", attempt.roster);
        for (InetAddressAndPort endpoint : attempt.roster)
            messaging.send(Message.out(Verb.TCM_ABORT_MIG, attempt.request.initiator), endpoint);
    }

    private boolean clearFence(GossipMetadataPublisher publisher, CMSInitializationRequest.Initiator expected)
    {
        if (!updateInitiator(expected, null))
            return false;
        publisher.unfreeze();
        publisher.gossipChanged();
        return true;
    }

    private static class Prepared
    {
        final Set<InetAddressAndPort> missing = ConcurrentHashMap.newKeySet();
        final Set<InetAddressAndPort> refused = ConcurrentHashMap.newKeySet();
        final Set<InetAddressAndPort> mismatching = ConcurrentHashMap.newKeySet();

        void check(boolean verifyAllPeersMetadata)
        {
            if (!refused.isEmpty())
            {
                String msg = String.format("%s refused the initialization of the metadata service; check their logs for the reason", refused);
                logger.warn(msg);
                throw new IllegalStateException(msg);
            }
            if (!missing.isEmpty())
            {
                String msg = String.format("Did not get response from %s - not continuing with migration. Ignore down hosts with --ignore <host>", missing);
                logger.warn(msg);
                throw new IllegalStateException(msg);
            }
            if (verifyAllPeersMetadata && !mismatching.isEmpty())
                throw new IllegalStateException(String.format("Got mismatching cluster metadatas. Check logs on peers (%s) for details of mismatches. Aborting migration.", mismatching));
        }
    }

    private Prepared prepare(CMSInitializationRequest request, Set<InetAddressAndPort> sendTo)
    {
        logger.info("No previous migration detected, initiating");
        Prepared prepared = new Prepared();
        prepared.missing.addAll(sendTo);
        Set<InetAddressAndPort> pending = ConcurrentHashMap.newKeySet();
        pending.addAll(sendTo);
        CountDownLatch answered = CountDownLatch.newCountDownLatch(sendTo.size());
        RequestCallbackWithFailure<CMSInitializationResponse> callback = new RequestCallbackWithFailure<>()
        {
            @Override
            public void onResponse(Message<CMSInitializationResponse> msg)
            {
                if (!pending.remove(msg.from()))
                    return;
                prepared.missing.remove(msg.from());
                if (!msg.payload.metadataMatches)
                    prepared.mismatching.add(msg.from());
                answered.decrement();
            }

            @Override
            public void onFailure(InetAddressAndPort from, RequestFailure failure)
            {
                if (!pending.remove(from))
                    return;
                // a node that refused answers with a failure; one whose answer didn't come stays missing
                if (failure.reason != RequestFailureReason.TIMEOUT)
                {
                    prepared.missing.remove(from);
                    prepared.refused.add(from);
                }
                answered.decrement();
            }
        };
        for (InetAddressAndPort endpoint : sendTo)
            messaging.sendWithCallback(Message.out(Verb.TCM_INIT_MIG_REQ, request), endpoint, callback);
        answered.awaitUninterruptibly(DatabaseDescriptor.getCmsAwaitTimeout().to(MILLISECONDS), MILLISECONDS);
        return prepared;
    }

    /**
     * Initializes the metadata service once every node is prepared. A failure before the first metadata log entry is
     * stored aborts the attempt; after the initialization was enacted it is committed, and only the notification is
     * retried; in between, nothing is undone, since the initialization may have committed: this node keeps its fence
     * and is restarted, which finds the outcome.
     */
    private void finish(CMSInitializationRequest.Initiator expected, Set<InetAddressAndPort> sendTo, Runnable abort)
    {
        if (expected == null || !Objects.equals(expected.endpoint, FBUtilities.getBroadcastAddressAndPort()) || !initiator.compareAndSet(expected, MIGRATING))
            throw new IllegalStateException("Can't finish migration, initiator=" + initiator.get());
        try
        {
            Startup.initializeAsFirstCMSNode();
        }
        catch (Throwable t)
        {
            LocalLog log = ClusterMetadataService.instance().log();
            // the entry is stored before it is enacted, and a failure enacting it is swallowed
            if (log.waitForHighestConsecutive().epoch.isBefore(Epoch.FIRST) && !log.highestPending().isPresent()
                && log.storage().getPersistedLogState().latestEpoch().isBefore(Epoch.FIRST))
            {
                logger.error("The initialization of the metadata service failed before its first metadata log entry", t);
                initiator.compareAndSet(MIGRATING, expected);
                abort.run();
                throw t;
            }
            if (!ClusterMetadata.current().epoch.isAfter(Epoch.FIRST))
            {
                logger.error("The initialization of the metadata service stopped between its two metadata log entries", t);
                throw new IllegalStateException("The initialization of the metadata service stopped between its two metadata log entries; " +
                                                "restart this node and follow the steps it logs", t);
            }
            logger.warn("The initialization of the metadata service was enacted, but a later step failed", t);
        }
        updateInitiator(MIGRATING, MIGRATED);
        notify(sendTo);
    }

    // members reach the log through this notification, or a fetch for a later epoch from a node that has it
    private void notify(Set<InetAddressAndPort> sendTo)
    {
        Set<InetAddressAndPort> remaining = new HashSet<>(sendTo);
        for (int attempt = 1; attempt <= ATTEMPTS && !remaining.isEmpty(); attempt++)
        {
            Collection<Pair<InetAddressAndPort, Epoch>> notified = MessageDelivery.fanoutAndWait(messaging, remaining, Verb.TCM_NOTIFY_REQ,
                                                                                                  DistributedMetadataLogKeyspace.getLogState(Epoch.EMPTY, false));
            notified.forEach(p -> remaining.remove(p.left));
        }
        if (!remaining.isEmpty())
            logger.warn("Could not notify {} of the initialization of the metadata service; they catch up from the nodes that have the metadata log", remaining);
    }

    private void abort(CMSInitializationRequest.Initiator init, Set<InetAddressAndPort> sendTo)
    {
        logger.info("Aborting migration");
        CMSInitializationRequest.Initiator previous = initiator.getAndSet(null);
        logger.info("Reset local initiator state (was {}), sending abort message to peers", previous);
        for (InetAddressAndPort ep : sendTo)
            messaging.send(Message.out(Verb.TCM_ABORT_MIG, init), ep);
    }

    public CMSInitializationRequest.Initiator initiator()
    {
        return initiator.get();
    }

    public void migrated()
    {
        initiator.set(MIGRATED);
    }

    private boolean updateInitiator(CMSInitializationRequest.Initiator expected, CMSInitializationRequest.Initiator newInitiator)
    {
        CMSInitializationRequest.Initiator current = initiator.get();
        return Objects.equals(current, expected) && initiator.compareAndSet(current, newInitiator);
    }

    public boolean isMigrating()
    {
        CMSInitializationRequest.Initiator initiator = initiator();
        return initiator != null && initiator != MIGRATED;
    }

    /**
     * Whether the metadata is a gossip mode one in which the endpoint isn't a joined node: such an endpoint can't
     * initialize the metadata service of the gossip mode cluster.
     */
    public static boolean isGossipModeNonMember(ClusterMetadata metadata, InetAddressAndPort endpoint)
    {
        if (ClusterMetadataService.state(metadata) != ClusterMetadataService.State.GOSSIP)
            return false;
        NodeId nodeId = metadata.directory.peerId(endpoint);
        return nodeId == null || metadata.directory.peerState(nodeId) != JOINED;
    }

    /**
     * Whether the metadata is a gossip mode one in which the endpoint isn't a joined node, or the endpoint's own
     * directory doesn't list it with the host id that the metadata has for it, as for a new node at a joined node's
     * address.
     */
    private static boolean isGossipModeNonMember(ClusterMetadata metadata, InetAddressAndPort endpoint, Directory endpointDirectory)
    {
        if (ClusterMetadataService.state(metadata) != ClusterMetadataService.State.GOSSIP)
            return false;
        if (isGossipModeNonMember(metadata, endpoint))
            return true;
        NodeId endpointId = endpointDirectory.peerId(endpoint);
        return endpointId == null || !metadata.directory.hostId(metadata.directory.peerId(endpoint)).equals(endpointDirectory.hostId(endpointId));
    }

    /**
     * The nodes only one side has and, for each node both have, the fields that differ, with only the differing tokens.
     */
    private static String describeDifference(Map<UUID, GossipRingIdentity.Node> initiatorNodes, Map<UUID, GossipRingIdentity.Node> nodes)
    {
        MapDifference<UUID, GossipRingIdentity.Node> difference = Maps.difference(initiatorNodes, nodes);
        StringBuilder description = new StringBuilder();
        if (!difference.entriesOnlyOnLeft().isEmpty())
            description.append("only the initiator has ").append(difference.entriesOnlyOnLeft().keySet()).append("; ");
        if (!difference.entriesOnlyOnRight().isEmpty())
            description.append("only we have ").append(difference.entriesOnlyOnRight().keySet()).append("; ");
        for (Map.Entry<UUID, MapDifference.ValueDifference<GossipRingIdentity.Node>> entry : difference.entriesDiffering().entrySet())
        {
            GossipRingIdentity.Node theirs = entry.getValue().leftValue();
            GossipRingIdentity.Node ours = entry.getValue().rightValue();
            description.append(entry.getKey()).append(':');
            if (!Objects.equals(theirs.addresses, ours.addresses))
                description.append(" addresses ").append(theirs.addresses).append(" != ").append(ours.addresses);
            if (!Objects.equals(theirs.location, ours.location))
                description.append(" location ").append(theirs.location).append(" != ").append(ours.location);
            if (theirs.state != ours.state)
                description.append(" state ").append(theirs.state).append(" != ").append(ours.state);
            if (!Objects.equals(theirs.version, ours.version))
                description.append(" version ").append(theirs.version).append(" != ").append(ours.version);
            if (!Objects.equals(theirs.tokens, ours.tokens))
                description.append(" tokens only the initiator has ").append(Sets.difference(theirs.tokens, ours.tokens))
                           .append(", only we have ").append(Sets.difference(ours.tokens, theirs.tokens));
            description.append("; ");
        }
        return description.toString();
    }

    /**
     * Clears this node's state of the given initiator's attempt and asks every other node that hasn't left to do the
     * same, for an attempt whose abort message didn't reach every node.
     */
    public void abortInitialization(String initiatorEp)
    {
        InetAddressAndPort expectedInitiator = InetAddressAndPort.getByNameUnchecked(initiatorEp);
        // as one publisher task, after any prepare queued before it
        CMSInitializationRequest.Initiator currentInitiator = GossipMetadataPublisher.instance.runBlocking(publisher -> {
            CMSInitializationRequest.Initiator current = initiator.get();
            if (current != null && Objects.equals(current.endpoint, expectedInitiator) && clearFence(publisher, current))
                return current;
            return null;
        });
        if (currentInitiator == null)
            throw new IllegalStateException("Current initiator [" + initiator.get() +"] does not match provided " + expectedInitiator +
                                            " - run this command on a node where initialization has not yet been cleared, with the correct expected initiator");

        ClusterMetadata metadata = ClusterMetadata.current();
        for (Map.Entry<NodeId, NodeState> entry : metadata.directory.states.entrySet())
        {
            NodeId nodeId = entry.getKey();
            if (!Objects.equals(metadata.myNodeId(), nodeId) && entry.getValue() != LEFT)
                messaging.send(Message.out(Verb.TCM_ABORT_MIG, currentInitiator), metadata.directory.endpoint(nodeId));
        }
    }

    public class PrepareHandler implements IVerbHandler<CMSInitializationRequest>
    {
        @Override
        public void doVerb(Message<CMSInitializationRequest> message) throws IOException
        {
            logger.info("Received election initiation message {} from {}", message.payload, message.from());
            if (isGossipModeNonMember(ClusterMetadata.current(), message.from(), message.payload.directory))
            {
                logger.warn("Refusing election initiation message from {}, which is not a joined node of this cluster's directory " +
                            "with the same host id", message.from());
                messaging.respondWithFailure(RequestFailureReason.UNKNOWN, message);
                return;
            }
            if (ClusterMetadataService.state() != ClusterMetadataService.State.GOSSIP)
            {
                if (!updateInitiator(null, message.payload.initiator))
                    throw new IllegalStateException(String.format("Got duplicate initiate migration message from %s, migration is already started by %s", message.from(), initiator()));
                respond(message, ClusterMetadata.current());
                return;
            }
            // after every schema change and ring change admission queued before it, and before any queued after it
            GossipMetadataPublisher.instance.submit(publisher -> prepareFromGossip(publisher, message))
                                            .addCallback((ignored, failure) -> {
                                                if (failure != null)
                                                {
                                                    logger.error("Could not answer election initiation message from {}", message.from(), failure);
                                                    messaging.respondWithFailure(RequestFailureReason.UNKNOWN, message);
                                                }
                                            });
        }

        private Void prepareFromGossip(GossipMetadataPublisher publisher, Message<CMSInitializationRequest> message)
        {
            // its initiator has given up on it
            if (nanoTime() > message.expiresAtNanos())
            {
                logger.info("Dropping expired election initiation message {} from {}", message.payload, message.from());
                return null;
            }
            ClusterMetadata metadata = ClusterMetadata.current();
            String refusal = ClusterMetadataService.state(metadata) == ClusterMetadataService.State.GOSSIP
                             ? refusal(metadata)
                             : "the metadata service is initialized";
            CMSInitializationRequest.Initiator current = initiator();
            if (refusal == null && !updateInitiator(null, message.payload.initiator)
                && !(supersedes(message.payload.initiator, current) && initiator.compareAndSet(current, message.payload.initiator)))
                refusal = String.format("the initialization of the metadata service is already started by %s", initiator());
            if (refusal != null)
            {
                logger.warn("Refusing election initiation message from {}: {}", message.from(), refusal);
                messaging.respondWithFailure(RequestFailureReason.UNKNOWN, message);
                return null;
            }
            publisher.freeze();
            scheduleLongFenceWarning(message.payload.initiator);
            respond(message, metadata);
            return null;
        }

        private void respond(Message<CMSInitializationRequest> message, ClusterMetadata metadata)
        {
            logger.info("Sending initiation response");
            UUID initiatorSchemaVersion = message.payload.schemaVersion;
            boolean match = true;
            Map<UUID, GossipRingIdentity.Node> initiatorNodes = GossipRingIdentity.nodes(message.payload.directory, message.payload.tokenMap);
            Map<UUID, GossipRingIdentity.Node> nodes = GossipRingIdentity.nodes(metadata.directory, metadata.tokenMap);
            if (!initiatorNodes.equals(nodes))
            {
                match = false;
                logger.warn("Initiator nodes different from ours: {}", describeDifference(initiatorNodes, nodes));
            }
            UUID schemaDigest = SchemaKeyspace.calculateSchemaDigest();
            if (!initiatorSchemaVersion.equals(schemaDigest))
            {
                match = false;
                logger.warn("Initiator schema different from our: {} != {}", initiatorSchemaVersion, schemaDigest);
            }
            messaging.send(message.responseWith(new CMSInitializationResponse(message.payload.initiator, match)), message.from());
        }
    }

    /**
     * Whether the attempt is a later one of the initiator of the current attempt, which aborted the current one before
     * it started the later one: its abort message can arrive after the later attempt's prepare.
     */
    private static boolean supersedes(CMSInitializationRequest.Initiator attempt, CMSInitializationRequest.Initiator current)
    {
        return current != null && current.endpoint != null && current.endpoint.equals(attempt.endpoint)
               && current.initToken.version() == 1 && attempt.initToken.version() == 1
               && attempt.initToken.timestamp() > current.initToken.timestamp();
    }

    /**
     * Warns, for as long as this node stays fenced by the given attempt beyond the time the attempt can take, how to
     * clear the fence; it isn't cleared automatically, since the initiator may have appended the initialization.
     */
    private void scheduleLongFenceWarning(CMSInitializationRequest.Initiator fencedBy)
    {
        long delay = 3 * DatabaseDescriptor.getCmsAwaitTimeout().to(MILLISECONDS);
        ScheduledExecutors.scheduledTasks.schedule(() -> {
            if (!Objects.equals(initiator(), fencedBy) || ClusterMetadataService.state() != ClusterMetadataService.State.GOSSIP)
                return;
            logger.warn("Schema and ring changes on this node have waited for the initialization of the metadata service by {} for longer than it can take. " +
                        "Run nodetool cms abortinitialization --initiator {} only after {} has restarted and either started without a cluster metadata log, " +
                        "or been refused with the incomplete-log error and been started with -D{}=true (or is gone for good, and every other node answers " +
                        "nodetool cms describe with no epoch after 1); while {} is still running, " +
                        "restart it first",
                        fencedBy.endpoint, fencedBy.endpoint, fencedBy.endpoint, CassandraRelevantProperties.DISCARD_INCOMPLETE_CMS_INITIALIZATION.getKey(), fencedBy.endpoint);
            scheduleLongFenceWarning(fencedBy);
        }, delay, MILLISECONDS);
    }

    public class AbortHandler implements IVerbHandler<CMSInitializationRequest.Initiator>
    {
        @Override
        public void doVerb(Message<CMSInitializationRequest.Initiator> message) throws IOException
        {
            logger.info("Received election abort message {} from {}", message.payload, message.from());
            CMSInitializationRequest.Initiator remoteInitiator = message.payload;
            if (ClusterMetadataService.state() != ClusterMetadataService.State.GOSSIP)
            {
                CMSInitializationRequest.Initiator current = initiator();
                if (current == null)
                    logger.info("Initiator already cleared, ignoring abort message from {}: {}", message.from(), remoteInitiator);
                else if (!remoteInitiator.endpoint.equals(current.endpoint) || !updateInitiator(remoteInitiator, null))
                    logger.error("Could not clear initiator - initiator is set to {}, abort message received from {}: {}", current, message.from(), remoteInitiator);
                return;
            }
            // after the prepare of the same attempt, which may still be queued
            GossipMetadataPublisher.instance.submit(publisher -> {
                CMSInitializationRequest.Initiator current = initiator();
                if (current == null)
                    logger.info("Initiator already cleared, ignoring abort message from {}: {}", message.from(), remoteInitiator);
                else if (!clearFence(publisher, remoteInitiator))
                {
                    // the abort of an attempt that a later attempt of the same initiator replaced can arrive after it
                    if (remoteInitiator.endpoint.equals(current.endpoint))
                        logger.info("Ignoring abort message from {} for {}, as this node is fenced by its attempt {}", message.from(), remoteInitiator, current);
                    else
                        logger.error("Could not clear initiator - initiator is set to {}, abort message received from {}: {}", current, message.from(), remoteInitiator);
                }
                return null;
            });
        }
    }
}
