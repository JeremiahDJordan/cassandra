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
package org.apache.cassandra.tcm.migration;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import javax.annotation.Nullable;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.commitlog.CommitLogDescriptor;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.DsePeers;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.DseStartupChecks;
import org.apache.cassandra.service.DseUpgradeMarker;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.utils.StorageCompatibilityMode.CASSANDRA_4;
import static org.apache.cassandra.utils.StorageCompatibilityMode.CASSANDRA_5;
import static org.apache.cassandra.utils.StorageCompatibilityMode.CASSANDRA_6;
import static org.apache.cassandra.utils.StorageCompatibilityMode.NONE;
import static org.apache.cassandra.utils.StorageCompatibilityMode.UPGRADING;

/**
 * Decides how a node starts from its local state and from what its peers show: the gossip states of the shadow round,
 * the discovery answers and the stored peers. {@link #checkLocal} needs the local state only; {@link #decide} also
 * needs the peers, and asks for more evidence ({@link Outcome#WAIT}) until it can decide.
 */
public class StartupAdmission
{
    private static final int MAJOR_6 = 6;

    public enum LocalLog
    {
        NONE,
        COMPLETE,
        /** A lone {@code PRE_INITIALIZE_CMS}, or entries after {@code FIRST} without {@code FIRST} and without a snapshot. */
        INCOMPLETE
    }

    public enum Outcome
    {
        /** Start from the local metadata log. */
        NORMAL,
        /** Start a previously booted node in gossip mode. */
        UPGRADE,
        /** Start a previously booted node without a log from the cluster's metadata log. */
        CATCH_UP,
        /** Join the cluster's metadata service as a new node. */
        JOIN_CMS,
        VOTE,
        FIRST_CMS,
        /** Join a gossip-mode ring as a new node. */
        GOSSIP_JOIN,
        /** Found a gossip-mode ring as a seed. */
        GOSSIP_FOUND,
        /** Resume the bootstrap of a node in a gossip-mode ring. */
        RESUME_BOOTSTRAP,
        /** Decide again with more evidence, or once the bounded wait has run out. */
        WAIT,
        REFUSED
    }

    public enum Refusal
    {
        INCOMPLETE_LOG,
        PRE_6_MODE_WITH_LOG,
        NO_SOURCE_RECORD,
        OTHER_SOURCE_MODE,
        INITIALIZATION_IN_PROGRESS,
        PRE_6_MODE_WITH_CMS,
        APACHE_GOSSIP_MODE,
        APACHE_6_WITHOUT_CMS,
        PEERS_AT_VERSION_12,
        OLDER_PEERS,
        UNKNOWN_EVIDENCE,
        FRESH_INTO_GOSSIP_RING,
        FRESH_UPGRADING_CLUSTER,
        NO_SEEDS,
        DSE_PEERS,
        DSE_DATA
    }

    /**
     * What a gossip state shows about its node. {@code UUID(0, e)} is the schema version of a node at epoch {@code e};
     * nodes in gossip mode gossip a name-based digest, or, for Apache Cassandra 6.0, the version of
     * {@link Epoch#UPGRADE_GOSSIP}.
     */
    public enum PeerKind
    {
        CMS,
        INITIALIZING,
        APACHE_GOSSIP_MODE,
        GOSSIP_MODE,
        UNKNOWN
    }

    public static class LocalState
    {
        public final LocalLog log;
        @Nullable
        public final UUID hostId;
        public final boolean bootstrapInProgress;
        /** Whether the bootstrap state is COMPLETED: a node can save its host id before it joins. */
        public final boolean bootstrapCompleted;
        /** The mode recorded for the release this node upgrades from, if any. */
        @Nullable
        public final StorageCompatibilityMode sourceMode;
        /** The address of the node this node replaces, until its bootstrap completes. */
        @Nullable
        public final InetAddressAndPort replacing;
        /** The release {@code system.local} names: the one the node ran before this start. */
        @Nullable
        public final String releaseVersion;

        public LocalState(LocalLog log, @Nullable UUID hostId, boolean bootstrapInProgress, @Nullable StorageCompatibilityMode sourceMode)
        {
            this(log, hostId, bootstrapInProgress, sourceMode, null, null);
        }

        /** A node with a host id whose bootstrap isn't in progress completed it. */
        public LocalState(LocalLog log, @Nullable UUID hostId, boolean bootstrapInProgress, @Nullable StorageCompatibilityMode sourceMode,
                          @Nullable InetAddressAndPort replacing, @Nullable String releaseVersion)
        {
            this(log, hostId, bootstrapInProgress, hostId != null && !bootstrapInProgress, sourceMode, replacing, releaseVersion);
        }

        public LocalState(LocalLog log, @Nullable UUID hostId, boolean bootstrapInProgress, boolean bootstrapCompleted,
                          @Nullable StorageCompatibilityMode sourceMode, @Nullable InetAddressAndPort replacing, @Nullable String releaseVersion)
        {
            this.log = log;
            this.hostId = hostId;
            this.bootstrapInProgress = bootstrapInProgress;
            this.bootstrapCompleted = bootstrapCompleted;
            this.sourceMode = sourceMode;
            this.replacing = replacing;
            this.releaseVersion = releaseVersion;
        }

        public boolean bootedBefore()
        {
            return hostId != null;
        }
    }

    /** A row of {@code system.peers_v2}. */
    public static class StoredPeer
    {
        public final InetAddressAndPort endpoint;
        @Nullable
        public final UUID hostId;
        @Nullable
        public final String releaseVersion;

        public StoredPeer(InetAddressAndPort endpoint, @Nullable UUID hostId, @Nullable String releaseVersion)
        {
            this.endpoint = endpoint;
            this.hostId = hostId;
            this.releaseVersion = releaseVersion;
        }
    }

    public static class Evidence
    {
        /** The gossip states the shadow round returned. */
        public final Map<InetAddressAndPort, EndpointState> states;
        /** The seeds other than this node. */
        public final Set<InetAddressAndPort> seeds;
        /** The seeds that answered the shadow round, with states or with an empty acknowledgement. */
        public final Set<InetAddressAndPort> answeredSeeds;
        /** The peers whose discovery answer named the members of a metadata service. */
        public final Set<InetAddressAndPort> cmsAnswers;
        public final Collection<StoredPeer> storedPeers;
        /** Whether the bounded retry has run out. */
        public final boolean exhausted;

        public Evidence(Map<InetAddressAndPort, EndpointState> states,
                        Set<InetAddressAndPort> seeds,
                        Set<InetAddressAndPort> answeredSeeds,
                        Set<InetAddressAndPort> cmsAnswers,
                        Collection<StoredPeer> storedPeers,
                        boolean exhausted)
        {
            this.states = states;
            this.seeds = seeds;
            this.answeredSeeds = answeredSeeds;
            this.cmsAnswers = cmsAnswers;
            this.storedPeers = storedPeers;
            this.exhausted = exhausted;
        }

        boolean covered()
        {
            return exhausted || answeredSeeds.containsAll(seeds);
        }
    }

    public static class Decision
    {
        public final Outcome outcome;
        @Nullable
        public final Refusal refusal;
        @Nullable
        public final String message;
        /** The nodes of an earlier release that {@code cassandra.skip_older_peers_check} let this start ignore. */
        public final List<String> skippedOlderPeers;
        /**
         * Whether the decision rests on the stored peers: the peers' states hold no members, so the node starts from its
         * stored peers, or a refusal names stored peers only.
         */
        public final boolean fromStoredPeers;

        private Decision(Outcome outcome, @Nullable Refusal refusal, @Nullable String message, List<String> skippedOlderPeers, boolean fromStoredPeers)
        {
            this.outcome = outcome;
            this.refusal = refusal;
            this.message = message;
            this.skippedOlderPeers = skippedOlderPeers;
            this.fromStoredPeers = fromStoredPeers;
        }

        static Decision of(Outcome outcome)
        {
            return new Decision(outcome, null, null, Collections.emptyList(), false);
        }

        static Decision refused(Refusal refusal, String format, Object... args)
        {
            return new Decision(Outcome.REFUSED, refusal, String.format(format, args), Collections.emptyList(), false);
        }

        @Override
        public String toString()
        {
            return refusal == null ? outcome.name() : outcome + " " + refusal + ": " + message;
        }
    }

    private final StorageCompatibilityMode mode;
    private final InetAddressAndPort self;
    private final boolean isSeed;
    private final boolean isOnlySeed;
    private final boolean skipOlderPeersCheck;

    /**
     * @param isOnlySeed whether this node is the only seed and its address is a loopback address (local clusters)
     */
    public StartupAdmission(StorageCompatibilityMode mode, InetAddressAndPort self, boolean isSeed, boolean isOnlySeed, boolean skipOlderPeersCheck)
    {
        this.mode = mode;
        this.self = self;
        this.isSeed = isSeed;
        this.isOnlySeed = isOnlySeed;
        this.skipOlderPeersCheck = skipOlderPeersCheck;
    }

    /**
     * @return the decision that needs the local state only, or null if it needs the peers' evidence
     */
    @Nullable
    public Decision checkLocal(LocalState local)
    {
        if (local.log == LocalLog.INCOMPLETE)
            return Decision.refused(Refusal.INCOMPLETE_LOG,
                                    "The local cluster metadata log holds no complete initialization of the cluster metadata service");
        if (local.log == LocalLog.COMPLETE)
        {
            if (isSourceMode(mode))
                return Decision.refused(Refusal.PRE_6_MODE_WITH_LOG,
                                        "This node has a cluster metadata log, so it can't start with storage_compatibility_mode: %s; set it to NONE or, when upgrading from Apache Cassandra 6.0, CASSANDRA_6",
                                        mode);
            return Decision.of(Outcome.NORMAL);
        }
        CassandraVersion release = releaseVersion(local.releaseVersion);
        StorageCompatibilityMode dseMode = DseCompat.dseMode(release);
        if (dseMode != null && dseMode != mode)
            return Decision.refused(Refusal.DSE_DATA,
                                    "system.local names DSE release %s: start this node in storage_compatibility_mode %s, not %s%s",
                                    local.releaseVersion, dseMode, mode, filesToRemove(dseMode));
        if (dseMode == null && DseCompat.isDse6ReleaseVersion(release))
            return Decision.refused(Refusal.DSE_DATA,
                                    "system.local names DSE release %s: this release upgrades in place only from DSE 5.1, 6.8 and 6.9",
                                    local.releaseVersion);
        if (local.bootedBefore())
        {
            if (mode == CASSANDRA_6)
                return Decision.refused(Refusal.APACHE_6_WITHOUT_CMS,
                                        "This node has no cluster metadata log. Initialize the cluster metadata service on Apache Cassandra 6.0 " +
                                        "with nodetool cms initialize before upgrading in CASSANDRA_6");
            // the first start from DSE finds DSE's release in system.local, that of 6.0 comes from an earlier start
            if (local.sourceMode == null && (!isSourceMode(mode) || (mode.isDse() && release != null && release.major >= 6)))
                return Decision.refused(Refusal.NO_SOURCE_RECORD,
                                        "This node has no record of the release it upgrades from and no cluster metadata log, so it " +
                                        "can't start with storage_compatibility_mode: %s. If the cluster metadata service isn't " +
                                        "initialized, start it once in the mode of the release it upgraded from (HCD_2 from DataStax 5.0, " +
                                        "HCD_1 from DataStax 4.0); on a node that upgraded from DSE, set metadata_directory to the one it " +
                                        "ran with, or put the file " + UpgradeSourceRecord.FILE + " back in it, instead; " +
                                        "a node that upgraded from Apache Cassandra can't go back to that release " +
                                        "after this start: replace it with the replacement procedure. " +
                                        "If the service was initialized while this node was ignored (nodetool cms initialize --ignore), replace " +
                                        "this node with the replacement procedure, or remove it with nodetool removenode and bootstrap it " +
                                        "with empty data directories",
                                        mode);
            if (isInOtherDse6Mode(local, mode))
                return Decision.refused(Refusal.OTHER_SOURCE_MODE, "This node upgrades from %s; start it in %s", local.sourceMode, local.sourceMode);
            if (local.sourceMode != null && isSourceMode(mode) && local.sourceMode != mode)
                return Decision.refused(Refusal.OTHER_SOURCE_MODE,
                                        "This node upgrades from %s; start it in %sUPGRADING or NONE",
                                        local.sourceMode,
                                        isDseSource(local) || (isApacheSource(local) && mode.major > local.sourceMode.major) ? "" : local.sourceMode + ", ");
        }
        return null;
    }

    /** The end of a refusal on the data of a DSE node: what this start may have written that the node's own mode refuses. */
    private String filesToRemove(StorageCompatibilityMode dseMode)
    {
        List<String> files = new ArrayList<>();
        if (mode.isDse() && mode.isDse6() != dseMode.isDse6())
            files.add("the DSE upgrade marker " + DseUpgradeMarker.path());
        int segmentVersion = CommitLogDescriptor.storageVersion(mode);
        if (segmentVersion > CommitLogDescriptor.VERSION_40)
            files.add(String.format("the commit log segments CommitLog-%d-<id>.log", segmentVersion));
        // those at a version the DSE release writes can be DSE's own
        SSTableFormat<?, ?> format = DatabaseDescriptor.getSelectedSSTableFormat();
        if (DseStartupChecks.isSSTableVersionRefused(format.name(), format.getLatestVersion().version, dseMode))
            files.add(String.format("the files %s-<id>-%s-* of system/IndexInfo-<id>", format.getLatestVersion(), format.name()));
        if (files.isEmpty())
            return "";
        return ". First remove what this start may have written: " + String.join(", ", files) +
               ". Keep every other file: DSE's commit log segments hold writes not replayed yet";
    }

    public Decision decide(LocalState local, Evidence evidence)
    {
        Decision decision = checkLocal(local);
        if (decision != null)
            return decision;

        Decision dsePeers = dsePeers(local, evidence);
        if (dsePeers != null)
            return dsePeers;

        Map<PeerKind, Map<InetAddressAndPort, EndpointState>> members = members(local, evidence);
        Map<InetAddressAndPort, EndpointState> initializing = members.get(PeerKind.INITIALIZING);
        if (!initializing.isEmpty())
        {
            if (!evidence.exhausted)
                return Decision.of(Outcome.WAIT);
            return Decision.refused(Refusal.INITIALIZATION_IN_PROGRESS,
                                    "Initialization of the cluster metadata service is in progress on %s; retry",
                                    initializing.keySet());
        }

        Set<InetAddressAndPort> cms = new HashSet<>(members.get(PeerKind.CMS).keySet());
        cms.addAll(evidence.cmsAnswers);
        if (!cms.isEmpty())
        {
            if (isSourceMode(mode))
                return Decision.refused(Refusal.PRE_6_MODE_WITH_CMS,
                                        "The cluster metadata service is initialized (seen on %s), so this node can't start with " +
                                        "storage_compatibility_mode: %s; set it to NONE or, when upgrading from Apache Cassandra 6.0, CASSANDRA_6",
                                        cms, mode);
            return Decision.of(local.bootedBefore() ? Outcome.CATCH_UP : Outcome.JOIN_CMS);
        }

        Map<InetAddressAndPort, EndpointState> apache = members.get(PeerKind.APACHE_GOSSIP_MODE);
        if (!apache.isEmpty())
            return Decision.refused(Refusal.APACHE_GOSSIP_MODE,
                                    "Apache Cassandra 6.0 nodes whose cluster metadata service isn't initialized are in the cluster: %s; " +
                                    "this node can't start next to them until the cluster metadata service is initialized on them " +
                                    "(nodetool cms initialize)",
                                    describe(apache));

        if (mode == CASSANDRA_6)
        {
            if (!evidence.covered())
                return Decision.of(Outcome.WAIT);
            return Decision.refused(Refusal.APACHE_6_WITHOUT_CMS,
                                    "A new node in CASSANDRA_6 must join an initialized Apache Cassandra 6.0 cluster. " +
                                    "Check that the metadata service is initialized and reachable");
        }

        Map<InetAddressAndPort, EndpointState> gossipMode = members.get(PeerKind.GOSSIP_MODE);
        // only Apache nodes speak 12: Apache Cassandra 4.x, or 5.0 in CASSANDRA_4
        if (mode == CASSANDRA_5)
        {
            Map<InetAddressAndPort, EndpointState> atVersion12 = new HashMap<>();
            for (Map.Entry<InetAddressAndPort, EndpointState> entry : gossipMode.entrySet())
            {
                if (Integer.valueOf(MessagingService.VERSION_40).equals(messagingVersion(entry.getValue())))
                    atVersion12.put(entry.getKey(), entry.getValue());
            }
            if (!atVersion12.isEmpty())
                return Decision.refused(Refusal.PEERS_AT_VERSION_12,
                                        "Nodes at messaging version 12 are in the cluster: %s; storage_compatibility_mode CASSANDRA_5 " +
                                        "starts from Apache Cassandra 5.0.9 or later in storage_compatibility_mode NONE",
                                        describe(atVersion12));
        }

        Map<InetAddressAndPort, EndpointState> ring = gossipMode.entrySet()
                                                                .stream()
                                                                .filter(e -> isRingMember(e.getValue()))
                                                                .collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
        Map<InetAddressAndPort, EndpointState> unknown = new HashMap<>(members.get(PeerKind.UNKNOWN));
        if (ring.isEmpty())
            unknown.putAll(gossipMode);

        if (local.bootedBefore())
        {
            if (!ring.isEmpty())
                return gossipMode(local.bootstrapInProgress ? Outcome.RESUME_BOOTSTRAP : Outcome.UPGRADE, local, evidence, false);
            if (!evidence.covered())
                return Decision.of(Outcome.WAIT);
            if (!unknown.isEmpty())
                return unknown(unknown);
            return gossipMode(local.bootstrapInProgress ? Outcome.RESUME_BOOTSTRAP : Outcome.UPGRADE, local, evidence, true);
        }

        if (!ring.isEmpty())
        {
            // Apache 5.0 and nodes in CASSANDRA_5 both advertise version 13. Once all nodes have
            // reached UPGRADING their gossip states no longer identify the release they upgraded from.
            if (mode != CASSANDRA_5 && hasApache50Peer(ring.values()))
                return Decision.refused(Refusal.FRESH_INTO_GOSSIP_RING,
                                        "This node is new to a cluster upgrading from Apache Cassandra 5.0 (seen on %s). " +
                                        "Start it in CASSANDRA_5 until the cluster metadata service is initialized",
                                        ring.keySet());
            if (isSourceMode(mode))
                return Decision.of(Outcome.GOSSIP_JOIN);
            return Decision.refused(Refusal.FRESH_INTO_GOSSIP_RING,
                                    "This node is new to a cluster whose cluster metadata service isn't initialized (seen on %s), so it " +
                                    "can't join it with storage_compatibility_mode: %s. Start it in the mode the cluster upgrades from " +
                                    "(CASSANDRA_4, CASSANDRA_5, HCD_2 or HCD_1) until the cluster metadata service is initialized; " +
                                    "in an upgrade from DSE no node joins or is replaced until then (nodetool cms initialize)",
                                    ring.keySet(), mode);
        }
        if (!unknown.isEmpty())
            return evidence.exhausted ? unknown(unknown) : Decision.of(Outcome.WAIT);
        if (!evidence.covered())
            return Decision.of(Outcome.WAIT);
        if (mode == NONE)
            return Decision.of(isOnlySeed ? Outcome.FIRST_CMS : Outcome.VOTE);
        if (mode == UPGRADING)
            return Decision.refused(Refusal.FRESH_UPGRADING_CLUSTER,
                                    "No other node of the cluster was found, and a new cluster can't start with " +
                                    "storage_compatibility_mode: UPGRADING; start a new cluster in NONE, or in HCD_2");
        if (isSeed)
            return Decision.of(Outcome.GOSSIP_FOUND);
        if (!evidence.exhausted)
            return Decision.of(Outcome.WAIT);
        return Decision.refused(Refusal.NO_SEEDS, "Unable to contact any seeds: %s", evidence.seeds);
    }

    /**
     * The refusal of a start next to DSE nodes ({@link DsePeers#isDseNode}) or nodes in a DSE mode
     * ({@link DsePeers#isNodeInDseMode}), among the peers' gossip states that haven't left or been removed and the
     * stored peers of a DSE release; null when the start may go on. A node whose bootstrap completed starts next to DSE
     * nodes and nodes of this release in a DSE mode in a DSE mode, and next to nodes of this release in a DSE mode once
     * it upgrades from one; a new node, a replacement and a node whose bootstrap isn't complete start next to neither,
     * and no node next to nodes of an earlier release in a DSE mode. The state of the node a node replaces is not its
     * own, whatever address or host id they share. A state is left out when a state of another node with its host id, a
     * later generation and a release of neither kind is in the evidence: that is the node's old address. A stored row
     * counts unless a gossip state with its host id (its address for a row without one) shows its release or that the
     * node left or was removed.
     */
    @Nullable
    private Decision dsePeers(LocalState local, Evidence evidence)
    {
        List<String> dse = new ArrayList<>();
        List<String> dseMode = new ArrayList<>();
        List<String> earlierInDseMode = new ArrayList<>();
        Set<UUID> seenHostIds = new HashSet<>();
        Set<InetAddressAndPort> seenEndpoints = new HashSet<>();
        Map<UUID, Integer> otherGenerations = new HashMap<>();
        for (EndpointState state : evidence.states.values())
        {
            UUID hostId = hostId(state);
            if (hostId != null && showsRelease(state) && !hasLeft(state) && !DsePeers.isDseNode(state) && !DsePeers.isNodeInDseMode(state))
                otherGenerations.merge(hostId, state.getHeartBeatState().getGeneration(), Math::max);
        }
        for (Map.Entry<InetAddressAndPort, EndpointState> entry : evidence.states.entrySet())
        {
            EndpointState state = entry.getValue();
            UUID hostId = hostId(state);
            if (hasLeft(state) || showsRelease(state))
            {
                seenEndpoints.add(entry.getKey());
                if (hostId != null)
                    seenHostIds.add(hostId);
            }
            Integer otherGeneration = hostId == null ? null : otherGenerations.get(hostId);
            boolean oldAddress = otherGeneration != null && otherGeneration > state.getHeartBeatState().getGeneration();
            if (isOwnState(entry.getKey(), hostId, local) || hasLeft(state) || oldAddress)
                continue;
            if (DsePeers.isDseNode(state))
                dse.add(describe(entry.getKey(), state));
            else if (DsePeers.isNodeInDseMode(state))
                (isOlder(state) ? earlierInDseMode : dseMode).add(describe(entry.getKey(), state));
        }
        List<String> stored = new ArrayList<>();
        for (StoredPeer peer : evidence.storedPeers)
        {
            if (isOwnState(peer.endpoint, peer.hostId, local)
                || (peer.hostId != null ? seenHostIds.contains(peer.hostId) : seenEndpoints.contains(peer.endpoint)))
                continue;
            CassandraVersion release = releaseVersion(peer.releaseVersion);
            if (DseCompat.isDse6ReleaseVersion(release) || DseCompat.isDse51ReleaseVersion(release))
                stored.add(peer.hostId == null ? String.format("%s (release %s, stored)", peer.endpoint, peer.releaseVersion)
                                               : String.format("%s (release %s, host id %s, stored)", peer.endpoint, peer.releaseVersion, peer.hostId));
        }

        boolean booted = local.bootstrapCompleted && local.replacing == null;
        List<String> refused = new ArrayList<>(earlierInDseMode);
        if (!booted || !mode.isDse())
        {
            refused.addAll(dse);
            if (!booted || !isDseSource(local))
                refused.addAll(dseMode);
            refused.addAll(stored);
        }
        if (refused.isEmpty())
            return null;
        // a refusal on stored rows alone waits, as a start from the stored peers does, for answers that supersede them
        boolean fromStoredPeers = !stored.isEmpty() && refused.size() == stored.size();
        String message;
        if (booted && isDseSource(local) && refused.size() > earlierInDseMode.size())
            message = String.format("DSE nodes are in the cluster: %s. Upgrade them to this release in storage_compatibility_mode " +
                                    "%s first; this node can't go back to DSE after this start, so start it again in UPGRADING " +
                                    "once they run this release",
                                    refused, local.sourceMode);
        else if (earlierInDseMode.isEmpty())
            message = String.format("DSE nodes, or nodes in a DSE storage_compatibility_mode, are in the cluster: %s; this node " +
                                    "can't start next to them. A DSE 5.1, 6.8 or 6.9 node upgrades on its own data in " +
                                    "storage_compatibility_mode DSE_5_1, DSE_6_8 or DSE_6_9 (from DSE 6, with DSE's " +
                                    "metadata_directory), and no node joins or is replaced until every node runs this release " +
                                    "and the cluster metadata service is initialized (nodetool cms initialize)",
                                    refused);
        else
            message = String.format("DSE nodes, or nodes in a DSE storage_compatibility_mode, are in the cluster: %s; this " +
                                    "release doesn't start next to them. Finish the upgrade from DSE on HCD 2.0 (DataStax 5.0), " +
                                    "then upgrade to this release in storage_compatibility_mode HCD_2",
                                    refused);
        if (fromStoredPeers)
            message += ". A stored node that is gone for good is removed with nodetool assassinate <address> on a live node whose " +
                       "nodetool gossipinfo shows its host id for that address" +
                       // a node that upgrades from DSE is past its way back here
                       (isDseSource(local) ? "" : "; if none shows the address, remove the stale row on this node: run that command on this node on the " +
                                                  "release it upgrades from, while the cluster can still roll back to it, then start " +
                                                  "it on this release again");
        return new Decision(Outcome.REFUSED, Refusal.DSE_PEERS, message, Collections.emptyList(), fromStoredPeers);
    }

    /**
     * Whether the gossip state or stored row is this node's own: never that of the node it replaces, or before its
     * bootstrap completes.
     */
    private boolean isOwnState(InetAddressAndPort endpoint, @Nullable UUID hostId, LocalState local)
    {
        return local.bootstrapCompleted && !endpoint.equals(local.replacing) && isSelf(endpoint, hostId, local);
    }

    /**
     * Whether the state shows its node's release: a release, or a messaging version other than the 12 that Apache
     * releases and the DataStax releases in a DSE 6 mode both gossip.
     */
    private static boolean showsRelease(EndpointState state)
    {
        Integer messagingVersion = messagingVersion(state);
        return releaseVersion(state) != null || (messagingVersion != null && messagingVersion != DseCompat.NET_VERSION_PUBLISHED);
    }

    private static boolean hasApache50Peer(Collection<EndpointState> states)
    {
        for (EndpointState state : states)
        {
            if (Integer.valueOf(MessagingService.VERSION_50).equals(messagingVersion(state)))
                return true;
        }
        return false;
    }

    private Decision gossipMode(Outcome outcome, LocalState local, Evidence evidence, boolean fromStoredPeers)
    {
        List<String> storedOlder = new ArrayList<>();
        List<String> older = isSourceMode(mode) ? Collections.emptyList() : olderPeers(local, evidence, storedOlder);
        // a refusal on stored rows alone waits, as a start from the stored peers does, for answers that supersede them
        if (!older.isEmpty() && !skipOlderPeersCheck)
            return new Decision(Outcome.REFUSED,
                                Refusal.OLDER_PEERS,
                                String.format("Nodes of an earlier release are in the cluster: %s; this node can't start with " +
                                              "storage_compatibility_mode: %s until they are upgraded. Start it%s for this start only, " +
                                              "with -D%s=true",
                                              older, mode, isApacheSource(local) || isDseSource(local) ? "," : " in the mode of the release the cluster upgrades from, or,",
                                              CassandraRelevantProperties.SKIP_OLDER_PEERS_CHECK.getKey()),
                                Collections.emptyList(),
                                fromStoredPeers || storedOlder.size() == older.size());
        return new Decision(outcome, null, null, older, fromStoredPeers);
    }

    private static boolean isApacheSource(LocalState local)
    {
        return local.sourceMode == CASSANDRA_4 || local.sourceMode == CASSANDRA_5;
    }

    /** Whether the node upgrades from one DSE 6 release and starts in the mode of the other: either mode takes the files of both. */
    static boolean isInOtherDse6Mode(LocalState local, StorageCompatibilityMode mode)
    {
        return local.sourceMode != null && local.sourceMode.isDse6() && mode.isDse6() && local.sourceMode != mode;
    }

    /** Whether the node upgrades from DSE: the files of a start outside the DSE modes are refused by them. */
    static boolean isDseSource(LocalState local)
    {
        return local.sourceMode != null && local.sourceMode.isDse();
    }

    private static Decision unknown(Map<InetAddressAndPort, EndpointState> unknown)
    {
        return Decision.refused(Refusal.UNKNOWN_EVIDENCE,
                                "Can't tell from the gossip states of its peers what this node starts next to: %s",
                                describe(unknown));
    }

    /**
     * The members among the peers' gossip states by kind: the nodes with a host id and a ring status that haven't left
     * or been removed, other than this node.
     */
    private Map<PeerKind, Map<InetAddressAndPort, EndpointState>> members(LocalState local, Evidence evidence)
    {
        Map<PeerKind, Map<InetAddressAndPort, EndpointState>> members = new HashMap<>();
        for (PeerKind kind : PeerKind.values())
            members.put(kind, new HashMap<>());
        for (Map.Entry<InetAddressAndPort, EndpointState> entry : evidence.states.entrySet())
        {
            if (isSelf(entry.getKey(), hostId(entry.getValue()), local) || !isMember(entry.getValue()))
                continue;
            members.get(classify(entry.getValue())).put(entry.getKey(), entry.getValue());
        }
        return members;
    }

    public static PeerKind classify(EndpointState state)
    {
        UUID schemaVersion = schemaVersion(state);
        Integer messagingVersion = messagingVersion(state);
        if (schemaVersion != null && schemaVersion.getMostSignificantBits() == 0)
        {
            long epoch = schemaVersion.getLeastSignificantBits();
            if (epoch > Epoch.FIRST.getEpoch())
                return PeerKind.CMS;
            if (epoch == Epoch.FIRST.getEpoch())
                return PeerKind.INITIALIZING;
            if (epoch == Epoch.UPGRADE_GOSSIP.getEpoch() && (messagingVersion == null || messagingVersion < MessagingService.VERSION_DS_10))
                return PeerKind.APACHE_GOSSIP_MODE;
            return PeerKind.UNKNOWN;
        }
        if (messagingVersion != null && messagingVersion == MessagingService.VERSION_60)
            return PeerKind.UNKNOWN;
        if ((schemaVersion != null && schemaVersion.version() == 3) || (messagingVersion != null && !MessagingService.isVersion60OrLater(messagingVersion)))
            return PeerKind.GOSSIP_MODE;
        return PeerKind.UNKNOWN;
    }

    /**
     * The nodes of an earlier release: members whose gossip state announces a messaging version without cluster
     * metadata, or without one a release before 6.0, and stored peers of a release before 6.0, unless a gossip state
     * with the same host id (the same address for a stored row without one) shows that the node left or was removed,
     * or is a member and shows its version, or shows a version of 6.0 or later whether or not it is a member, its
     * release distinguishing CASSANDRA_5 from an Apache Cassandra 5.0 node at messaging version 13. A member is left
     * out when another gossip state with its host id shows a version of 6.0 or later and a later generation: that is
     * the node's old address. The stored peers among them are also added to {@code stored}.
     */
    private List<String> olderPeers(LocalState local, Evidence evidence, List<String> stored)
    {
        List<String> older = new ArrayList<>();
        Set<UUID> seenHostIds = new HashSet<>();
        Set<InetAddressAndPort> seenEndpoints = new HashSet<>();
        Map<UUID, Integer> newerGenerations = new HashMap<>();
        for (EndpointState state : evidence.states.values())
        {
            UUID hostId = hostId(state);
            if (hostId != null && showsVersion(state) && !hasLeft(state) && !isOlder(state))
                newerGenerations.merge(hostId, state.getHeartBeatState().getGeneration(), Math::max);
        }
        for (Map.Entry<InetAddressAndPort, EndpointState> entry : evidence.states.entrySet())
        {
            EndpointState state = entry.getValue();
            UUID hostId = hostId(state);
            if (isSelf(entry.getKey(), hostId, local))
                continue;
            if (hasLeft(state) || (showsVersion(state) && (isMember(state) || !isOlder(state))))
            {
                seenEndpoints.add(entry.getKey());
                if (hostId != null)
                    seenHostIds.add(hostId);
            }
            Integer newerGeneration = hostId == null ? null : newerGenerations.get(hostId);
            boolean oldAddress = newerGeneration != null && newerGeneration > state.getHeartBeatState().getGeneration();
            if (isMember(state) && isOlder(state) && !oldAddress)
                older.add(describe(entry.getKey(), state));
        }
        for (StoredPeer peer : evidence.storedPeers)
        {
            if (isSelf(peer.endpoint, peer.hostId, local)
                || (peer.hostId != null ? seenHostIds.contains(peer.hostId) : seenEndpoints.contains(peer.endpoint)))
                continue;
            CassandraVersion release = releaseVersion(peer.releaseVersion);
            if (release != null && release.major < MAJOR_6)
            {
                String described = String.format("%s (release %s, stored)", peer.endpoint, peer.releaseVersion);
                older.add(described);
                stored.add(described);
            }
        }
        return older;
    }

    private static boolean showsVersion(EndpointState state)
    {
        return messagingVersion(state) != null || releaseVersion(state) != null;
    }

    private static boolean isOlder(EndpointState state)
    {
        Integer messagingVersion = messagingVersion(state);
        if (messagingVersion != null)
        {
            // A node still in CASSANDRA_5 announces 13 throughout the roll to UPGRADING, one still in a DSE 6 mode 12, or
            // the DSE version it sent its DSE peers when it drained.
            if (messagingVersion == MessagingService.VERSION_50 || messagingVersion == MessagingService.VERSION_40
                || MessagingService.isDseHandshakeVersion(messagingVersion))
            {
                CassandraVersion release = releaseVersion(state);
                return release == null || release.major < MAJOR_6;
            }
            return !MessagingService.isVersion60OrLater(messagingVersion);
        }
        CassandraVersion release = releaseVersion(state);
        return release != null && release.major < MAJOR_6;
    }

    private static boolean isSourceMode(StorageCompatibilityMode mode)
    {
        return mode.isBefore(MAJOR_6);
    }

    private boolean isSelf(InetAddressAndPort endpoint, @Nullable UUID hostId, LocalState local)
    {
        return endpoint.equals(self) || (hostId != null && hostId.equals(local.hostId));
    }

    private static boolean isMember(EndpointState state)
    {
        return hostId(state) != null && !state.getStatus().isEmpty() && !hasLeft(state);
    }

    static boolean hasLeft(EndpointState state)
    {
        String status = state.getStatus();
        return status.equals(VersionedValue.STATUS_LEFT) || status.equals(VersionedValue.REMOVED_TOKEN);
    }

    private static boolean isRingMember(EndpointState state)
    {
        String status = state.getStatus();
        return (status.equals(VersionedValue.STATUS_NORMAL)
                || status.equals(VersionedValue.STATUS_LEAVING)
                || status.equals(VersionedValue.STATUS_MOVING)
                || status.equals(VersionedValue.SHUTDOWN))
               && state.getApplicationState(ApplicationState.TOKENS) != null;
    }

    /**
     * The node's host id, or the one a removal notice names: DataStax 5.0 announces {@code removed,<host id>,<expiry>}
     * for a node whose own states it may not have.
     */
    @Nullable
    private static UUID hostId(EndpointState state)
    {
        VersionedValue value = state.getApplicationState(ApplicationState.HOST_ID);
        String status = state.getStatus();
        String hostId = value != null ? value.value : null;
        if (hostId == null && status.equals(VersionedValue.REMOVED_TOKEN))
        {
            VersionedValue statusValue = state.getApplicationState(ApplicationState.STATUS_WITH_PORT);
            if (statusValue == null)
                statusValue = state.getApplicationState(ApplicationState.STATUS);
            String[] pieces = statusValue.splitValue();
            hostId = pieces.length > 1 ? pieces[1] : null;
        }
        try
        {
            return hostId == null ? null : UUID.fromString(hostId);
        }
        catch (IllegalArgumentException e)
        {
            return null;
        }
    }

    @Nullable
    private static UUID schemaVersion(EndpointState state)
    {
        VersionedValue value = state.getApplicationState(ApplicationState.SCHEMA);
        try
        {
            return value == null ? null : UUID.fromString(value.value);
        }
        catch (IllegalArgumentException e)
        {
            return null;
        }
    }

    @Nullable
    private static Integer messagingVersion(EndpointState state)
    {
        VersionedValue value = state.getApplicationState(ApplicationState.NET_VERSION);
        try
        {
            return value == null ? null : Integer.parseInt(value.value);
        }
        catch (NumberFormatException e)
        {
            return null;
        }
    }

    @Nullable
    private static CassandraVersion releaseVersion(EndpointState state)
    {
        VersionedValue value = state.getApplicationState(ApplicationState.RELEASE_VERSION);
        return releaseVersion(value == null ? null : value.value);
    }

    @Nullable
    private static CassandraVersion releaseVersion(@Nullable String version)
    {
        try
        {
            return version == null ? null : new CassandraVersion(version);
        }
        catch (IllegalArgumentException e)
        {
            return null;
        }
    }

    private static List<String> describe(Map<InetAddressAndPort, EndpointState> states)
    {
        return states.entrySet()
                     .stream()
                     .sorted(Map.Entry.comparingByKey())
                     .map(e -> describe(e.getKey(), e.getValue()))
                     .collect(Collectors.toList());
    }

    private static String describe(InetAddressAndPort endpoint, EndpointState state)
    {
        VersionedValue schema = state.getApplicationState(ApplicationState.SCHEMA);
        VersionedValue messaging = state.getApplicationState(ApplicationState.NET_VERSION);
        VersionedValue release = state.getApplicationState(ApplicationState.RELEASE_VERSION);
        return String.format("%s (status %s, schema version %s, messaging version %s, release %s)",
                             endpoint,
                             state.getStatus().isEmpty() ? "none" : state.getStatus(),
                             schema == null ? "none" : schema.value,
                             messaging == null ? "none" : messaging.value,
                             release == null ? "none" : release.value);
    }
}
