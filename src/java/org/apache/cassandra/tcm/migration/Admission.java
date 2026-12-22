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
import java.util.EnumSet;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.gms.NewGossiper;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.tcm.discovery.Discovery;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Admits a starting node: the decisions of {@link StartupAdmission} on the local state, then on the answers of the
 * shadow round, of the discovery for a new node in {@code NONE} or {@code CASSANDRA_6} and on the stored peers.
 */
public final class Admission
{
    private static final Logger logger = LoggerFactory.getLogger(Admission.class);

    public static final String APACHE_6_ROLLBACK = " Before returning to Apache Cassandra 6.0, start once in CASSANDRA_6 " +
                                                    "to replay and remove this start's commit log segments, then run nodetool drain.";

    /** The refusals of a node started in a mode it can't start in, after which its commit log needs a start in another. */
    private static final Set<StartupAdmission.Refusal> WRONG_MODE = EnumSet.of(StartupAdmission.Refusal.NO_SOURCE_RECORD,
                                                                               StartupAdmission.Refusal.OTHER_SOURCE_MODE,
                                                                               StartupAdmission.Refusal.OLDER_PEERS);

    private static volatile List<String> skippedOlderPeers = Collections.emptyList();

    /** What admission saw: the decision, the shadow round's answers and the stored peers it was decided on. */
    public static class Admitted
    {
        public final StartupAdmission.Decision decision;
        public final NewGossiper.ShadowRound round;
        public final Set<InetAddressAndPort> cmsAnswers;

        Admitted(StartupAdmission.Decision decision, NewGossiper.ShadowRound round, Set<InetAddressAndPort> cmsAnswers)
        {
            this.decision = decision;
            this.round = round;
            this.cmsAnswers = cmsAnswers;
        }

        /** The peers whose gossip state or discovery answer showed an initialized metadata service. */
        public Set<InetAddressAndPort> metadataServiceMembers()
        {
            Set<InetAddressAndPort> members = new TreeSet<>(cmsAnswers);
            round.states.forEach((endpoint, state) -> {
                if (StartupAdmission.hasLeft(state))
                    members.remove(endpoint);
                else if (StartupAdmission.classify(state) == StartupAdmission.PeerKind.CMS)
                    members.add(endpoint);
            });
            members.remove(FBUtilities.getBroadcastAddressAndPort());
            return members;
        }
    }

    private Admission()
    {
    }

    /**
     * The nodes of an earlier release that {@code cassandra.skip_older_peers_check} let this start ignore; a node
     * that ignored them can't initialize the metadata service or take part in its initialization.
     */
    public static List<String> skippedOlderPeers()
    {
        return skippedOlderPeers;
    }

    public static StartupAdmission admission()
    {
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        Set<InetAddressAndPort> seeds = DatabaseDescriptor.getSeeds();
        boolean isOnlySeed = seeds.size() == 1 && seeds.contains(self) && self.getAddress().isLoopbackAddress();
        return new StartupAdmission(DatabaseDescriptor.getStorageCompatibilityMode(),
                                    self,
                                    seeds.contains(self),
                                    isOnlySeed,
                                    CassandraRelevantProperties.SKIP_OLDER_PEERS_CHECK.getBoolean());
    }

    public static StartupAdmission.LocalState localState(StartupAdmission.LocalLog log)
    {
        // the atomic long processor keeps the log in memory only, so a restarted node starts as a new one
        UUID hostId = CassandraRelevantProperties.TCM_USE_ATOMIC_LONG_PROCESSOR.getBoolean() ? null : SystemKeyspace.getLocalHostId();
        return new StartupAdmission.LocalState(log,
                                               hostId,
                                               SystemKeyspace.getBootstrapState() == SystemKeyspace.BootstrapState.IN_PROGRESS,
                                               hostId != null && SystemKeyspace.bootstrapComplete(),
                                               UpgradeSourceRecord.atStartup(),
                                               SystemKeyspace.bootstrapComplete() ? null : DatabaseDescriptor.getReplaceAddress(),
                                               localReleaseVersion());
    }

    @Nullable
    private static String localReleaseVersion()
    {
        CassandraVersion release = Nodes.local().get().getReleaseVersion();
        return release == null ? null : release.toString();
    }

    /**
     * The rows of {@code system.peers_v2}, read as they are stored, or, while that table is empty, those of the legacy
     * {@code system.peers}, which {@code SystemKeyspaceMigrator41} copies to it after the start's admission: the only
     * stored peers of a node upgraded from DSE 5.1. In {@code DSE_5_1} {@code Nodes} loads them from the right table.
     */
    public static List<StartupAdmission.StoredPeer> storedPeers()
    {
        List<StartupAdmission.StoredPeer> stored = new ArrayList<>(Nodes.peers()
                                                                        .get()
                                                                        .map(peer -> new StartupAdmission.StoredPeer(peer.getPeerAddressAndPort(),
                                                                                                                     peer.getHostId(),
                                                                                                                     peer.getReleaseVersion() == null ? null : peer.getReleaseVersion().toString()))
                                                                        .collect(Collectors.toList()));
        if (DseCompat.isDse51() || !Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(SystemKeyspace.PEERS_V2).isEmpty())
            return stored;
        String legacy = String.format("SELECT peer, host_id, release_version FROM %s.%s",
                                      SchemaConstants.SYSTEM_KEYSPACE_NAME, SystemKeyspace.LEGACY_PEERS);
        for (UntypedResultSet.Row row : QueryProcessor.executeInternal(legacy))
        {
            InetAddressAndPort endpoint = InetAddressAndPort.getByAddressOverrideDefaults(row.getInetAddress("peer"),
                                                                                         DatabaseDescriptor.getStoragePort());
            stored.add(new StartupAdmission.StoredPeer(endpoint,
                                                       row.has("host_id") ? row.getUUID("host_id") : null,
                                                       row.has("release_version") ? row.getString("release_version") : null));
        }
        return stored;
    }

    /**
     * Refuses a start that the local state alone refuses, other than an incomplete local log, which
     * {@link IncompleteLocalLog} refuses with its steps.
     */
    public static void checkLocal(StartupAdmission admission, StartupAdmission.LocalState local) throws StartupException
    {
        StartupAdmission.Decision decision = admission.checkLocal(local);
        if (decision != null && decision.outcome == StartupAdmission.Outcome.REFUSED)
            throw refusal(decision, local);
    }

    /**
     * Runs the shadow round, and the discovery for a new node in {@code NONE} or {@code CASSANDRA_6}, until the classifier decides, and
     * refuses the start it refuses.
     */
    public static Admitted admit(StartupAdmission admission, StartupAdmission.LocalState local) throws StartupException
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        boolean discovery = !local.bootedBefore() && (mode == StorageCompatibilityMode.NONE || mode == StorageCompatibilityMode.CASSANDRA_6);
        Set<InetAddressAndPort> seeds = new HashSet<>(DatabaseDescriptor.getSeeds());
        seeds.remove(FBUtilities.getBroadcastAddressAndPort());
        Set<InetAddressAndPort> peers = NewGossiper.shadowRoundPeers();
        List<StartupAdmission.StoredPeer> stored = storedPeers();
        Set<InetAddressAndPort> cmsAnswers = Collections.synchronizedSet(new HashSet<>());

        NewGossiper.ShadowRound round;
        if (peers.isEmpty())
        {
            round = new NewGossiper.ShadowRound(Collections.emptyMap(), Collections.emptySet(), true);
        }
        else
        {
            long[] lastDiscovery = { 0 };
            round = NewGossiper.instance.doShadowRound(peers, answers -> {
                if (discovery && nanoTime() - lastDiscovery[0] >= TimeUnit.SECONDS.toNanos(1))
                {
                    lastDiscovery[0] = nanoTime();
                    Discovery.DiscoveredNodes discovered = Discovery.instance.discoverOnce(false, null, 1, TimeUnit.SECONDS);
                    if (discovered.kind() == Discovery.DiscoveredNodes.Kind.CMS_ONLY)
                        cmsAnswers.addAll(discovered.nodes());
                }
                return isDecided(admission, local, evidence(answers, seeds, cmsAnswers, stored), answers.answered.containsAll(peers));
            });
        }
        StartupAdmission.Decision decision = admission.decide(local, evidence(round, seeds, cmsAnswers, stored));
        logger.info("Admission decided {} on the gossip states of {}, answers from {}, discovery answers {}, stored peers {}",
                    decision, round.states.keySet(), round.answered, cmsAnswers, describe(stored));
        return admitted(decision, local, round, cmsAnswers);
    }

    /**
     * Decides again on the answers admission had and the stored peers as they are now, after the commit log replay.
     */
    public static Admitted reclassify(StartupAdmission admission, StartupAdmission.LocalState local, Admitted admitted) throws StartupException
    {
        Set<InetAddressAndPort> seeds = new HashSet<>(DatabaseDescriptor.getSeeds());
        seeds.remove(FBUtilities.getBroadcastAddressAndPort());
        StartupAdmission.Evidence evidence = new StartupAdmission.Evidence(admitted.round.states,
                                                                           seeds,
                                                                           admitted.round.answered,
                                                                           admitted.cmsAnswers,
                                                                           storedPeers(),
                                                                           true);
        StartupAdmission.Decision decision = admission.decide(local, evidence);
        logger.info("Admission decided {} again after the commit log replay, stored peers {}", decision, describe(evidence.storedPeers));
        return admitted(decision, local, admitted.round, admitted.cmsAnswers);
    }

    private static List<String> describe(Collection<StartupAdmission.StoredPeer> stored)
    {
        return stored.stream().map(peer -> peer.endpoint + " " + peer.hostId + " " + peer.releaseVersion).collect(Collectors.toList());
    }

    private static Admitted admitted(StartupAdmission.Decision decision,
                                     StartupAdmission.LocalState local,
                                     NewGossiper.ShadowRound round,
                                     Set<InetAddressAndPort> cmsAnswers) throws StartupException
    {
        if (decision.outcome == StartupAdmission.Outcome.REFUSED)
            throw refusal(decision, local);
        if (!decision.skippedOlderPeers.isEmpty())
        {
            logger.warn("Starting with -D{}=true although nodes of an earlier release are in the cluster: {}; this node can't " +
                        "initialize the cluster metadata service or take part in its initialization until it restarts " +
                        "without the property",
                        CassandraRelevantProperties.SKIP_OLDER_PEERS_CHECK.getKey(), decision.skippedOlderPeers);
            skippedOlderPeers = decision.skippedOlderPeers;
        }
        return new Admitted(decision, round, new HashSet<>(cmsAnswers));
    }

    private static StartupAdmission.Evidence evidence(NewGossiper.ShadowRound round,
                                                      Set<InetAddressAndPort> seeds,
                                                      Set<InetAddressAndPort> cmsAnswers,
                                                      Collection<StartupAdmission.StoredPeer> stored)
    {
        Set<InetAddressAndPort> answered;
        synchronized (cmsAnswers)
        {
            answered = new HashSet<>(cmsAnswers);
        }
        return new StartupAdmission.Evidence(round.states, seeds, round.answered, answered, stored, round.exhausted);
    }

    /**
     * Whether the evidence decides the start. A decision on the stored peers, a start or a refusal, waits for every peer
     * the shadow round contacts, not only the seeds, until the retry runs out: a seed that restarts alone has no other
     * seed to wait for.
     */
    @VisibleForTesting
    static boolean isDecided(StartupAdmission admission, StartupAdmission.LocalState local, StartupAdmission.Evidence evidence, boolean allAnswered)
    {
        StartupAdmission.Decision decision = admission.decide(local, evidence);
        if (decision.fromStoredPeers)
            return allAnswered || evidence.exhausted;
        return decision.outcome != StartupAdmission.Outcome.WAIT;
    }

    @VisibleForTesting
    static StartupException refusal(StartupAdmission.Decision decision, StartupAdmission.LocalState local)
    {
        String message = decision.message;
        // An initialized service may belong to an Apache Cassandra 6.0 cluster.
        if (local.bootedBefore() && (decision.refusal == StartupAdmission.Refusal.PRE_6_MODE_WITH_LOG ||
                                     decision.refusal == StartupAdmission.Refusal.PRE_6_MODE_WITH_CMS))
            return new StartupException(StartupException.ERR_WRONG_CONFIG, message + "." + APACHE_6_ROLLBACK);

        boolean rollback = local.bootedBefore() && WRONG_MODE.contains(decision.refusal)
                           && !StartupAdmission.isInOtherDse6Mode(local, DatabaseDescriptor.getStorageCompatibilityMode());
        @Nullable StorageCompatibilityMode source = local.sourceMode;
        // the formats of a later major version, which the Apache Cassandra release and its mode don't read
        if (rollback && (source == StorageCompatibilityMode.CASSANDRA_4 || source == StorageCompatibilityMode.CASSANDRA_5)
            && DatabaseDescriptor.getStorageCompatibilityMode().major > source.major)
            message += String.format(". This start wrote commit log segments in the %s format and may have flushed tables in that " +
                                     "format, which Apache Cassandra %s can't read, so this node can't go back to that release; replace " +
                                     "it with the replacement procedure",
                                     DatabaseDescriptor.getStorageCompatibilityMode(), source == StorageCompatibilityMode.CASSANDRA_4 ? "4.x" : "5.0");
        else if (rollback && StartupAdmission.isDseSource(local))
            message += String.format(". This start may have written files in the %s format, which storage_compatibility_mode %s " +
                                     "refuses, so this node can't go back to DSE; fix the cause and start it again in UPGRADING",
                                     DatabaseDescriptor.getStorageCompatibilityMode(), source);
        else if (rollback && source == null)
            message += String.format(". This start wrote commit log segments in the %s format and may have flushed tables in that " +
                                     "format; a start in the mode of the release the node upgraded from, other than DSE, replays and " +
                                     "then removes the segments: in it, run nodetool upgradesstables -a (it rewrites the sstables in " +
                                     "that mode's formats) and drain the node before starting that release",
                                     DatabaseDescriptor.getStorageCompatibilityMode());
        else if (rollback)
            message += String.format(". This start wrote commit log segments in the %s format and may have flushed tables in that " +
                                     "format; start the node once in %s (it replays and then removes the segments), run nodetool " +
                                     "upgradesstables -a (it rewrites the sstables in that mode's formats) and drain it before " +
                                     "starting the source release",
                                     DatabaseDescriptor.getStorageCompatibilityMode(), source);
        return new StartupException(WRONG_MODE.contains(decision.refusal) ? StartupException.ERR_WRONG_CONFIG : StartupException.ERR_WRONG_MACHINE_STATE,
                                    message);
    }

    @VisibleForTesting
    public static void resetForTesting()
    {
        skippedOlderPeers = Collections.emptyList();
    }
}
