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
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.gms.NewGossiper;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.nodes.CC4UpgradeNodesPersistence;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.tcm.discovery.Discovery;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;

/**
 * Admits a starting node: the decisions of {@link StartupAdmission} on the local state, then on the answers of the
 * shadow round, of the discovery for a new node in {@code NONE} and on the stored peers.
 * <p>
 * Until the gossip-era topology changes and the founding of a gossip-mode ring are switched on, the outcomes that lead
 * to them, and the refusals of pre-6.0 modes next to a cluster metadata service and of a new cluster in
 * {@code UPGRADING}, start the node as it started before: in gossip mode if it booted before, otherwise through the
 * vote for the first metadata service.
 */
public final class Admission
{
    private static final Logger logger = LoggerFactory.getLogger(Admission.class);

    /** The outcomes that start the node as before until they are switched on: founding a new gossip-mode ring. */
    private static final Set<StartupAdmission.Outcome> NOT_SWITCHED_ON = EnumSet.of(StartupAdmission.Outcome.GOSSIP_FOUND);
    private static final Set<StartupAdmission.Refusal> REFUSALS_NOT_SWITCHED_ON = EnumSet.of(StartupAdmission.Refusal.PRE_6_MODE_WITH_LOG,
                                                                                             StartupAdmission.Refusal.PRE_6_MODE_WITH_CMS,
                                                                                             StartupAdmission.Refusal.FRESH_UPGRADING_CLUSTER,
                                                                                             StartupAdmission.Refusal.NO_SEEDS);
    /** The refusals of a node started in a mode it can't start in, after which its commit log needs a start in another. */
    private static final Set<StartupAdmission.Refusal> WRONG_MODE = EnumSet.of(StartupAdmission.Refusal.PRE_6_MODE_WITH_LOG,
                                                                               StartupAdmission.Refusal.PRE_6_MODE_WITH_CMS,
                                                                               StartupAdmission.Refusal.NO_SOURCE_RECORD,
                                                                               StartupAdmission.Refusal.OTHER_SOURCE_MODE,
                                                                               StartupAdmission.Refusal.OLDER_PEERS);

    private static volatile List<String> skippedOlderPeers = Collections.emptyList();
    private static boolean flushesDeferred;
    private static final Set<String> deferredFlushes = new HashSet<>();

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
                if (StartupAdmission.classify(state) == StartupAdmission.PeerKind.CMS)
                    members.add(endpoint);
            });
            return members;
        }
    }

    private Admission()
    {
    }

    /**
     * The nodes of an earlier release that {@code cassandra.skip_older_peers_check} let this start ignore; a node
     * started so can't initialize the metadata service or vote for it.
     */
    public static List<String> skippedOlderPeers()
    {
        return skippedOlderPeers;
    }

    /**
     * Defers the system table flushes that {@link SystemKeyspace#forceBlockingFlush} asks for until the node is
     * admitted: what they would flush is in the commit log, and an sstable this start wrote in its mode's formats could
     * keep the release the node upgrades from from starting after a refused start.
     */
    public static synchronized void deferSystemFlushes()
    {
        flushesDeferred = true;
    }

    /**
     * @return whether the flush of the system table waits for the node's admission, after which the table is flushed
     */
    public static synchronized boolean deferFlush(String table)
    {
        if (!flushesDeferred)
            return false;
        deferredFlushes.add(table);
        return true;
    }

    /**
     * Ends the deferral of the system table flushes, flushing the tables whose flushes waited, and archives the
     * DataStax 4.0 nodes directory if this start's mode asked for it.
     */
    public static void admitted()
    {
        String[] tables;
        synchronized (Admission.class)
        {
            tables = deferredFlushes.toArray(new String[0]);
            deferredFlushes.clear();
            flushesDeferred = false;
        }
        SystemKeyspace.forceBlockingFlush(tables);
        CC4UpgradeNodesPersistence.archiveIfDue();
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
                                               UpgradeSourceRecord.atStartup());
    }

    /**
     * The rows of {@code system.peers_v2}, read as they are stored.
     */
    public static List<StartupAdmission.StoredPeer> storedPeers()
    {
        return Nodes.peers()
                    .get()
                    .map(peer -> new StartupAdmission.StoredPeer(peer.getPeerAddressAndPort(),
                                                                 peer.getHostId(),
                                                                 peer.getReleaseVersion() == null ? null : peer.getReleaseVersion().toString()))
                    .collect(Collectors.toList());
    }

    /**
     * Refuses a start that the local state alone refuses, other than an incomplete local log, which
     * {@link IncompleteLocalLog} refuses with its steps.
     */
    public static void checkLocal(StartupAdmission admission, StartupAdmission.LocalState local) throws StartupException
    {
        StartupAdmission.Decision decision = admission.checkLocal(local);
        if (decision != null && decision.outcome == StartupAdmission.Outcome.REFUSED && isSwitchedOn(decision))
            throw refusal(decision, local);
    }

    /**
     * Runs the shadow round, and the discovery for a new node in {@code NONE}, until the classifier decides, and
     * refuses the start it refuses.
     */
    public static Admitted admit(StartupAdmission admission, StartupAdmission.LocalState local) throws StartupException
    {
        return admit(admission, local, false);
    }

    /**
     * @param afterReplay whether the commit log replay has run, which may have flushed tables in this start's formats
     */
    public static Admitted admit(StartupAdmission admission, StartupAdmission.LocalState local, boolean afterReplay) throws StartupException
    {
        boolean discovery = !local.bootedBefore() && DatabaseDescriptor.getStorageCompatibilityMode() == StorageCompatibilityMode.NONE;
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
        return admitted(decision, local, round, cmsAnswers, afterReplay);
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
        return admitted(decision, local, admitted.round, admitted.cmsAnswers, true);
    }

    private static List<String> describe(Collection<StartupAdmission.StoredPeer> stored)
    {
        return stored.stream().map(peer -> peer.endpoint + " " + peer.hostId + " " + peer.releaseVersion).collect(Collectors.toList());
    }

    private static Admitted admitted(StartupAdmission.Decision decision,
                                     StartupAdmission.LocalState local,
                                     NewGossiper.ShadowRound round,
                                     Set<InetAddressAndPort> cmsAnswers,
                                     boolean afterReplay) throws StartupException
    {
        if (decision.outcome == StartupAdmission.Outcome.REFUSED && isSwitchedOn(decision))
            throw refusal(decision, local, afterReplay);
        if (!decision.skippedOlderPeers.isEmpty())
        {
            logger.warn("Starting with -D{}=true although nodes of an earlier release are in the cluster: {}; this node can't " +
                        "initialize the cluster metadata service or vote for it",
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
     * Whether the evidence decides the start: the classifier decides, or for a new node whose seeds have all answered,
     * the decision once the retry runs out would start it as before. A decision on the stored peers, a start or a
     * refusal, waits for every peer the shadow round contacts, not only the seeds, until the retry runs out: a seed that
     * restarts alone has no other seed to wait for.
     */
    @VisibleForTesting
    static boolean isDecided(StartupAdmission admission, StartupAdmission.LocalState local, StartupAdmission.Evidence evidence, boolean allAnswered)
    {
        StartupAdmission.Decision decision = admission.decide(local, evidence);
        if (decision.fromStoredPeers)
            return allAnswered || evidence.exhausted;
        if (decision.outcome != StartupAdmission.Outcome.WAIT)
            return true;
        StartupAdmission.Evidence exhausted = new StartupAdmission.Evidence(evidence.states, evidence.seeds, evidence.answeredSeeds,
                                                                            evidence.cmsAnswers, evidence.storedPeers, true);
        return !local.bootedBefore() && evidence.covered() && !isSwitchedOn(admission.decide(local, exhausted));
    }

    /**
     * Whether the decision applies now, or the node starts as it started before the decision's row is switched on.
     */
    public static boolean isSwitchedOn(StartupAdmission.Decision decision)
    {
        if (decision.outcome == StartupAdmission.Outcome.REFUSED)
            return !REFUSALS_NOT_SWITCHED_ON.contains(decision.refusal);
        return !NOT_SWITCHED_ON.contains(decision.outcome);
    }

    @VisibleForTesting
    static StartupException refusal(StartupAdmission.Decision decision, StartupAdmission.LocalState local)
    {
        return refusal(decision, local, false);
    }

    /**
     * @param afterReplay whether the commit log replay has run: a flush that memory pressure forced during it may have
     *                    written tables in this start's formats
     */
    @VisibleForTesting
    static StartupException refusal(StartupAdmission.Decision decision, StartupAdmission.LocalState local, boolean afterReplay)
    {
        String message = decision.message;
        if (local.bootedBefore() && WRONG_MODE.contains(decision.refusal) && afterReplay)
            message += String.format(". This start wrote commit log segments in the %s format, and its commit log replay may have " +
                                     "flushed tables in that format; start the node once in %s (it replays and then removes the " +
                                     "segments), run nodetool upgradesstables -a (it rewrites the sstables in that mode's formats) " +
                                     "and drain it before starting the source release",
                                     DatabaseDescriptor.getStorageCompatibilityMode(), admittedMode(decision, local));
        else if (local.bootedBefore() && WRONG_MODE.contains(decision.refusal))
            message += String.format(". This start wrote commit log segments in the %s format; start the node once in %s " +
                                     "(it replays and then removes them) and drain it before starting the source release",
                                     DatabaseDescriptor.getStorageCompatibilityMode(), admittedMode(decision, local));
        return new StartupException(WRONG_MODE.contains(decision.refusal) ? StartupException.ERR_WRONG_CONFIG : StartupException.ERR_WRONG_MACHINE_STATE,
                                    message);
    }

    /** The mode in which the node refused for being started in the wrong mode starts. */
    private static String admittedMode(StartupAdmission.Decision decision, StartupAdmission.LocalState local)
    {
        if (decision.refusal == StartupAdmission.Refusal.PRE_6_MODE_WITH_LOG || decision.refusal == StartupAdmission.Refusal.PRE_6_MODE_WITH_CMS)
            return StorageCompatibilityMode.NONE.name();
        @Nullable StorageCompatibilityMode source = local.sourceMode;
        if (source != null)
            return source.name();
        return "the mode this node upgraded from (HCD_2 from DataStax 5.0, HCD_1 from DataStax 4.0, CASSANDRA_5 from " +
               "Apache Cassandra 5.0, CASSANDRA_4 from Apache Cassandra 4.0)";
    }

    @VisibleForTesting
    public static void resetForTesting()
    {
        skippedOlderPeers = Collections.emptyList();
    }
}
