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

package org.apache.cassandra.service;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import org.apache.cassandra.concurrent.Stage;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.IEndpointStateChangeSubscriber;
import org.apache.cassandra.gms.PeerCheckCache;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaCompatibility;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.utils.StorageCompatibilityMode.CASSANDRA_5;
import static org.apache.cassandra.utils.StorageCompatibilityMode.DSE_5_1;
import static org.apache.cassandra.utils.StorageCompatibilityMode.NONE;
import static org.apache.cassandra.utils.StorageCompatibilityMode.UPGRADING;

/**
 * The upgrade of a cluster from Apache Cassandra 5.0, through storage_compatibility_mode CASSANDRA_5, then UPGRADING,
 * then NONE.
 * <p>
 * A node is on the path, refusing schema changes Apache doesn't accept and keeping off the features it doesn't have,
 * while it runs in CASSANDRA_5, or runs in UPGRADING after CASSANDRA_5 and a ring member runs Apache Cassandra 5.0 or
 * CASSANDRA_5 at messaging version 13 (see {@link #isApacheAt13}) or has an unknown version. While it is on the path
 * or such a member runs, it computes its schema version over Apache's schema columns and writes none of the
 * DataStax-only ones, so that every node agrees on it.
 * <p>
 * Each node records in {@link #FILE} of its metadata directory the last mode other than UPGRADING and NONE it
 * started in, keeps it in UPGRADING and removes it in NONE. A node in DSE_5_1, DSE_6_8 or DSE_6_9, or in UPGRADING after
 * one of them, is on the DSE upgrade path (see {@link #isOnDsePath()}). It advertises its mode and that record in
 * {@link #GOSSIP_STATE} as {@code mode=<mode>;compat=<mode or none>}. In DSE_6_8 and DSE_6_9 it also advertises DSE's
 * schema compatibility version in {@link #DSE_SCHEMA_COMPATIBILITY_STATE}, without which DSE nodes neither take its
 * schema pushes nor push theirs to it.
 */
public final class ApacheUpgradePath implements IEndpointStateChangeSubscriber
{
    /** The file of the metadata directory that holds the last compatibility mode the node started in. */
    public static final String FILE = "last_compatibility_mode";

    /**
     * The gossip state that holds the node's modes, a padding state that Apache Cassandra 5.0 ignores. Peers at
     * messaging version 12 don't get it, as Apache Cassandra 4.0 and 4.1 can't deserialize it.
     */
    public static final ApplicationState GOSSIP_STATE = ApplicationState.X10;

    /** The padding state that carries DSE 6's SCHEMA_COMPATIBILITY_VERSION (its state 20) to and from DSE nodes. */
    public static final ApplicationState DSE_SCHEMA_COMPATIBILITY_STATE = ApplicationState.X6;

    // the schema compatibility version of DSE 6.8 and 6.9 (SchemaManager#isSchemaCompatibleWith)
    private static final String DSE_SCHEMA_COMPATIBILITY_VERSION = "2";

    /** The Apache Cassandra major release this line's path is compatible with. */
    private static final String TARGET = "5";

    private static final String NO_MODE = "none";

    /**
     * The modes a node advertises: its storage_compatibility_mode and the last compatibility mode it started in.
     */
    @VisibleForTesting
    static final class Modes
    {
        @Nullable
        final String mode;
        @Nullable
        final String compat;

        Modes(@Nullable String mode, @Nullable String compat)
        {
            this.mode = mode;
            this.compat = compat;
        }

        /**
         * The modes in {@code value}, or null if there is none. Unknown keys are ignored.
         */
        @Nullable
        static Modes parse(@Nullable String value)
        {
            if (value == null)
                return null;

            Map<String, String> entries = new HashMap<>();
            for (String entry : value.split(";"))
            {
                int separator = entry.indexOf('=');
                if (separator > 0)
                    entries.put(entry.substring(0, separator).trim(), entry.substring(separator + 1).trim());
            }
            return new Modes(entries.get("mode"), entries.get("compat"));
        }

        String value()
        {
            return "mode=" + mode + ";compat=" + compat;
        }
    }

    public static final ApacheUpgradePath instance = new ApacheUpgradePath();

    @Nullable
    private volatile StorageCompatibilityMode lastCompatibilityMode;
    private volatile boolean recordChanged;

    // the DSE mode this node runs in or its record named at its start
    @Nullable
    private volatile StorageCompatibilityMode dseModeRecorded;

    // whether a ring member runs Apache Cassandra 5.0 or CASSANDRA_5 at messaging version 13
    private volatile boolean apachePeer;

    // whether a ring member runs Apache Cassandra 5.0 or CASSANDRA_5 at 13, or has an unknown version
    private volatile boolean apacheOrUnknownPeer;

    // whether a ring member runs in a DSE mode, or doesn't advertise its mode
    private volatile boolean dseOrUnknownPeer;

    private ApacheUpgradePath()
    {
    }

    /**
     * Whether this node is on the path: it runs in CASSANDRA_5, or in UPGRADING after CASSANDRA_5 beside a ring member
     * that runs Apache Cassandra 5.0 or CASSANDRA_5 at messaging version 13, or has an unknown version.
     */
    public static boolean isActive()
    {
        StorageCompatibilityMode mode = mode();
        return mode == CASSANDRA_5 || (mode == UPGRADING && instance.lastCompatibilityMode == CASSANDRA_5 && instance.apacheOrUnknownPeer);
    }

    /**
     * Whether this node runs in UPGRADING after CASSANDRA_5.
     */
    public static boolean isUpgradingAfterCassandra5()
    {
        return mode() == UPGRADING && instance.lastCompatibilityMode == CASSANDRA_5;
    }

    /**
     * Whether this node computes its schema version over Apache's schema columns and writes none of the DataStax-only
     * ones: it is on the path, or a ring member runs Apache Cassandra 5.0 or CASSANDRA_5 at messaging version 13.
     */
    public static boolean usesApacheSchemaColumns()
    {
        return isActive() || instance.apachePeer;
    }

    /**
     * Whether this node runs in DSE_5_1, DSE_6_8 or DSE_6_9, or in UPGRADING after one of them: until it runs in NONE,
     * it keeps DSE's definitions of the replicated system keyspaces.
     */
    public static boolean isOnDsePath()
    {
        StorageCompatibilityMode mode = mode();
        StorageCompatibilityMode last = instance.lastCompatibilityMode;
        return mode.isAnyDse() || (mode == UPGRADING && last != null && last.isAnyDse());
    }

    /**
     * The DSE mode this node runs in or, at its start, ran in last: in UPGRADING after a DSE mode and at the first start
     * in NONE after it; null otherwise.
     */
    @Nullable
    public static StorageCompatibilityMode dseModeRecorded()
    {
        return instance.dseModeRecorded;
    }

    /**
     * {@link #isOnDsePath()} by the record on disk, for what this node sets up before {@link #initialize()} reads it,
     * such as its internode listeners.
     */
    public static boolean isOnDsePathByRecord()
    {
        StorageCompatibilityMode mode = mode();
        if (mode != UPGRADING)
            return mode.isAnyDse();
        File file = file();
        StorageCompatibilityMode recorded = file.exists() ? read(file) : null;
        return recorded != null && recorded.isAnyDse();
    }

    /**
     * Throws if this node is on the DSE upgrade path (see {@link #isOnDsePath()}), where the identities and the network
     * and CIDR restrictions of roles don't have their tables until NONE.
     *
     * @param changes what is refused, such as "ADD IDENTITY is"
     */
    public static void refuseOnDsePath(String changes)
    {
        if (isOnDsePath())
            throw new InvalidRequestException(refusalOnDsePath(changes));
    }

    /**
     * Why this node doesn't take part in an incremental repair, as coordinator or participant: it is on the DSE upgrade
     * path (see {@link #isOnDsePath()}); null if it does.
     */
    @Nullable
    public static String incrementalRepairRefusal()
    {
        return isOnDsePath() ? refusalOnDsePath("Incremental repair is") + "; run a full repair (nodetool repair --full)" : null;
    }

    private static String refusalOnDsePath(String changes)
    {
        return String.format("%s refused in %s until every node runs in storage_compatibility_mode %s",
                             changes, dsePathDescription(), NONE);
    }

    /**
     * The mode of a node on the DSE upgrade path: "storage_compatibility_mode DSE_6_8", or
     * "storage_compatibility_mode UPGRADING after DSE_6_8".
     */
    public static String dsePathDescription()
    {
        StorageCompatibilityMode mode = mode();
        return "storage_compatibility_mode " + mode + (mode.isAnyDse() ? "" : " after " + instance.lastCompatibilityMode);
    }

    /**
     * Whether a node in DSE_6_8 or DSE_6_9 may be in the ring: this node runs in one of them, or in UPGRADING after one
     * of them beside a ring member that runs in a DSE mode or doesn't advertise its mode. While one may, this node
     * agrees with it as DSE 6.8 and 6.9 do: it computes its schema version over the schema tables and columns they
     * hash and digests frozen UDT values (see {@link org.apache.cassandra.db.marshal.UserType#padWithNullFields}) as
     * they do, and checks schema changes against the DSE release that nodes in that mode can go back to (see
     * {@link #dseSchemaTarget()}).
     */
    public static boolean mayHaveDseModeNodes()
    {
        StorageCompatibilityMode dseMode = dseMode();
        return dseMode != null && dseMode.isDse() && mayHaveAnyDseModeNodes();
    }

    /**
     * Whether a node in a DSE mode may be in the ring: this node runs in one, or in UPGRADING after one beside a ring
     * member that runs in one or doesn't advertise its mode. While one may, this node's memtable reads keep the cells
     * of a not queried complex column that are older than their row's liveness info, as sstable reads do, and it writes
     * no column masks, which DSE's schema tables don't have.
     */
    public static boolean mayHaveAnyDseModeNodes()
    {
        return mode().isAnyDse() || (isOnDsePath() && instance.dseOrUnknownPeer);
    }

    /**
     * Whether a node in DSE_5_1 may be in the ring: this node runs in it, or in UPGRADING after it beside a ring member
     * that runs in a DSE mode or doesn't advertise its mode. While one may, this node computes its schema version over
     * the schema tables and columns DSE 5.1 hashes.
     */
    public static boolean mayHaveDse51ModeNodes()
    {
        return dseMode() == DSE_5_1 && mayHaveAnyDseModeNodes();
    }

    /**
     * Whether this node runs in DSE_5_1, or in UPGRADING after it.
     */
    public static boolean isOnDse51Path()
    {
        return dseMode() == DSE_5_1;
    }

    /**
     * The DSE mode this node runs in, or ran in before UPGRADING; null if it is not on the DSE upgrade path.
     */
    @Nullable
    private static StorageCompatibilityMode dseMode()
    {
        StorageCompatibilityMode mode = mode();
        return mode.isAnyDse() ? mode : isOnDsePath() ? instance.lastCompatibilityMode : null;
    }

    /**
     * The DSE release schema changes are checked against while {@link #mayHaveDseModeNodes()}: that of this node's
     * DSE mode, or of the one it ran in before UPGRADING.
     */
    public static SchemaCompatibility.Target dseSchemaTarget()
    {
        return SchemaCompatibility.Target.dse(dseMode());
    }

    /**
     * The ring members that are down or whose messaging version this node doesn't know, if it runs in DSE_6_8 or
     * DSE_6_9: DSE nodes never answer the schema pulls of a node of this release, so one that misses a schema change
     * gets it only from another node of this release.
     */
    public static List<InetAddressAndPort> membersMissingSchemaChanges()
    {
        if (!mode().isDse())
            return Collections.emptyList();

        List<InetAddressAndPort> members = new ArrayList<>();
        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        for (InetAddressAndPort endpoint : StorageService.instance.getTokenMetadata().getAllEndpoints())
        {
            if (!endpoint.equals(local) && (!FailureDetector.instance.isAlive(endpoint) || !MessagingService.instance().versions.knows(endpoint)))
                members.add(endpoint);
        }
        return members;
    }

    /**
     * Whether this node exchanges schema and repairs with {@code endpoint}, which speaks {@code version}, across
     * messaging versions 13 and 110 (see {@link #bridgesVersion}): at 13, the peer runs in CASSANDRA_5, or is an Apache
     * Cassandra 5.0 node, without modes in gossip and of a 5.x release; above 13, it runs in UPGRADING after
     * CASSANDRA_5.
     */
    public static boolean bridges(InetAddressAndPort endpoint, int version)
    {
        if (!bridgesVersion(version))
            return false;

        EndpointState peer = Gossiper.instance.getEndpointStateForEndpoint(endpoint);
        if (peer == null)
            return false;

        if (version == MessagingService.VERSION_50)
            return isApacheAt13(peer);
        Modes modes = Modes.parse(value(peer, GOSSIP_STATE));
        return modes != null && UPGRADING.name().equals(modes.mode) && CASSANDRA_5.name().equals(modes.compat);
    }

    /**
     * Whether a message at {@code version} crosses messaging versions 13 and 110 while the path is active on this
     * node. Schema mutations and repair messages serialize alike at both.
     */
    public static boolean bridgesVersion(int version)
    {
        int local = MessagingService.serializationVersion(MessagingService.current_version);
        int remote = MessagingService.serializationVersion(version);
        return isActive() && local != remote && isBridgedVersion(local) && isBridgedVersion(remote);
    }

    private static boolean isBridgedVersion(int version)
    {
        return version == MessagingService.VERSION_50 || version == MessagingService.VERSION_DS_20;
    }

    /**
     * Why this node doesn't repair with {@code endpoint}: in DSE_5_1, the peer is a DSE 5.1 node, whose repair messages
     * this release doesn't have, or its messaging version isn't known; on the Apache path, the peer's messaging version isn't known, or differs from this
     * node's and isn't bridged (see {@link #bridges}); null if it does.
     */
    @Nullable
    public static String repairRefusal(InetAddressAndPort endpoint)
    {
        if (endpoint.equals(FBUtilities.getBroadcastAddressAndPort()))
            return null;
        if (mode() == DSE_5_1)
        {
            if (!MessagingService.instance().versions.knows(endpoint))
                return String.format("%s has an unknown messaging version, and may be a DSE 5.1 node", endpoint);
            return MessagingService.instance().isDse51Node(endpoint)
                   ? String.format("%s is a DSE 5.1 node, with which this release doesn't repair; repair once every node runs this release", endpoint)
                   : null;
        }
        if (!isActive())
            return null;
        Integer version = MessagingService.instance().versions.getRawIfKnown(endpoint);
        if (version == null)
            return String.format("%s has an unknown messaging version on the Apache upgrade path", endpoint);
        if (MessagingService.isCurrentSerializationVersion(version) || bridges(endpoint, version))
            return null;
        return String.format("%s runs messaging version %d and isn't identified as a node on the Apache upgrade path", endpoint, version);
    }

    /**
     * Whether schema changes are checked against Apache Cassandra 5.0: this node is on the path, or a ring member runs
     * Apache Cassandra 5.0 or CASSANDRA_5 at messaging version 13, whatever this node's mode.
     */
    public static boolean checksSchemaChanges()
    {
        return isActive() || instance.apachePeer;
    }

    /**
     * The ring members that don't advertise their modes in gossip, if this node is outside CASSANDRA_5 and on the path.
     * It doesn't coordinate schema changes beside them: they may be Apache Cassandra nodes, which pull schema only from
     * nodes at messaging version 13.
     */
    public static List<InetAddressAndPort> membersWithoutModes()
    {
        if (!isActive() || mode() == CASSANDRA_5)
            return Collections.emptyList();

        List<InetAddressAndPort> members = new ArrayList<>();
        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        for (InetAddressAndPort endpoint : StorageService.instance.getTokenMetadata().getAllEndpoints())
        {
            EndpointState peer = Gossiper.instance.getEndpointStateForEndpoint(endpoint);
            if (!endpoint.equals(local) && (peer == null || peer.getApplicationState(GOSSIP_STATE) == null))
                members.add(endpoint);
        }
        return members;
    }

    @Nullable
    private static StorageCompatibilityMode recordAfterStart(StorageCompatibilityMode mode, @Nullable StorageCompatibilityMode previous)
    {
        switch (mode)
        {
            case UPGRADING:
                return previous;
            case NONE:
                return null;
            default:
                return mode;
        }
    }

    /**
     * Reads the record of the last compatibility mode at startup, before the schema loads. A node in CASSANDRA_5 doesn't
     * start if its release isn't a 5.x one, which Apache Cassandra 5.0 nodes don't pull schema from.
     */
    public synchronized void initialize()
    {
        StorageCompatibilityMode mode = mode();
        if (mode == CASSANDRA_5 && !FBUtilities.getReleaseVersionString().startsWith(TARGET + '.'))
            throw new ConfigurationException(String.format("storage_compatibility_mode %s needs a release version starting with %s., which " +
                                                           "Apache Cassandra 5.0 nodes pull schema from; this release is %s",
                                                           CASSANDRA_5, TARGET, FBUtilities.getReleaseVersionString()),
                                             false);

        File file = file();
        StorageCompatibilityMode recorded = file.exists() ? read(file) : null;
        // read in NONE too, whose first start deletes the record
        dseModeRecorded = mode.isDse() ? mode : recorded != null && recorded.isDse() ? recorded : null;
        StorageCompatibilityMode previous = mode == NONE ? null : recorded;
        lastCompatibilityMode = recordAfterStart(mode, previous);
        recordChanged = lastCompatibilityMode != previous || (lastCompatibilityMode == null && file.exists());
        // the versions of the ring members are unknown until gossip starts, so a node in UPGRADING after CASSANDRA_5
        // loads its schema with Apache's schema columns, and one after a DSE mode with DSE's
        apacheOrUnknownPeer = true;
        dseOrUnknownPeer = true;
    }

    private static File file()
    {
        return new File(DatabaseDescriptor.getMetadataDirectory(), FILE);
    }

    private static StorageCompatibilityMode read(File file)
    {
        String value = String.join("", FileUtils.readLines(file)).trim();
        try
        {
            return StorageCompatibilityMode.valueOf(value);
        }
        catch (IllegalArgumentException e)
        {
            throw new ConfigurationException(String.format("%s holds '%s', not a storage_compatibility_mode", file, value), false);
        }
    }

    /**
     * Checks the nodes seen in the shadow round of a starting node in CASSANDRA_5, apart from those that have left or
     * been removed. It doesn't start beside a peer above messaging version 13 that doesn't run in UPGRADING after
     * CASSANDRA_5, beside a peer of a 4.x release that speaks 13, beside a peer at 12 (Apache Cassandra 4.x, or 5.0 in
     * CASSANDRA_4), or when nodes run above 13 and none, this node's last start included, runs Apache Cassandra 5.0 or
     * CASSANDRA_5 at 13: the path has ended.
     */
    public void onShadowRound(Map<InetAddressAndPort, EndpointState> peers)
    {
        if (mode() != CASSANDRA_5)
            return;

        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        List<String> refusals = new ArrayList<>();
        boolean above13 = false;
        boolean apache = false;
        for (Map.Entry<InetAddressAndPort, EndpointState> entry : peers.entrySet())
        {
            EndpointState peer = entry.getValue();
            String status = Gossiper.getGossipStatus(peer);
            if (status.equals(VersionedValue.STATUS_LEFT) || status.equals(VersionedValue.REMOVED_TOKEN))
                continue;

            Integer version = messagingVersion(peer);
            String release = value(peer, ApplicationState.RELEASE_VERSION);
            if (version != null && version == MessagingService.VERSION_50 && isApacheAt13(peer))
                apache = true;
            if (entry.getKey().equals(local))
                continue;

            Modes modes = Modes.parse(value(peer, GOSSIP_STATE));
            if (version != null && version > MessagingService.VERSION_50)
            {
                above13 = true;
                if (modes == null || !UPGRADING.name().equals(modes.mode) || !CASSANDRA_5.name().equals(modes.compat))
                    refusals.add(String.format("%s runs messaging version %d in storage_compatibility_mode %s, last compatibility mode %s",
                                               entry.getKey(), version, modes == null ? "unknown" : modes.mode, modes == null ? "unknown" : modes.compat));
            }
            else if (version != null && version == MessagingService.VERSION_50 && release != null && release.startsWith("4."))
            {
                refusals.add(entry.getKey() + " runs release " + release);
            }
            else if (version != null && version == MessagingService.VERSION_40)
            {
                refusals.add(String.format("%s runs release %s at messaging version %d, but the path starts from Apache Cassandra 5.0.9 or later in storage_compatibility_mode %s",
                                           entry.getKey(), release == null ? "unknown" : release, version, NONE));
            }
        }
        if (above13 && !apache)
            refusals.add("the Apache upgrade path has ended, as no node runs at messaging version " + MessagingService.VERSION_50 + "; start this node in " + UPGRADING);

        if (!refusals.isEmpty())
            throw new ConfigurationException(String.format("storage_compatibility_mode %s can't join this cluster: %s",
                                                           CASSANDRA_5, String.join("; ", refusals)),
                                             false);
    }

    /**
     * Writes the record of the last compatibility mode, once the start refusals have passed, adds this node's modes,
     * and in the DSE modes DSE's schema compatibility version, to the gossip states it starts with, and decides the path
     * from the ring it has loaded.
     */
    public void beforeGossipStart(Map<ApplicationState, VersionedValue> states)
    {
        StorageCompatibilityMode compat = lastCompatibilityMode;
        if (recordChanged)
        {
            if (compat == null)
                file().deleteIfExists();
            else
                FileUtils.writeAtomically(file(), Collections.singletonList(compat.name()));
            recordChanged = false;
        }
        Modes modes = new Modes(mode().name(), compat == null ? NO_MODE : compat.name());
        states.put(GOSSIP_STATE, StorageService.instance.valueFactory.compatibilityModes(modes.value()));
        if (mode().isDse())
            states.put(DSE_SCHEMA_COMPATIBILITY_STATE, StorageService.instance.valueFactory.dseSchemaCompatibilityVersion(DSE_SCHEMA_COMPATIBILITY_VERSION));
        refresh(null);
    }

    @Override
    public void onJoin(InetAddressAndPort endpoint, EndpointState epState)
    {
        refresh(null);
    }

    @Override
    public void onChange(InetAddressAndPort endpoint, ApplicationState state, VersionedValue value)
    {
        switch (state)
        {
            case NET_VERSION:
            case RELEASE_VERSION:
            case STATUS:
            case STATUS_WITH_PORT:
                refresh(null);
                break;
            default:
                // the modes of the members decide the schema columns on the DSE upgrade path
                if (state == GOSSIP_STATE && isOnDsePath())
                    refresh(null);
        }
    }

    @Override
    public void onRemove(InetAddressAndPort endpoint)
    {
        // gossip removes an endpoint before the ring does
        refresh(endpoint);
    }

    /**
     * Decides the path again (see {@link #decide}). A change of the schema columns recomputes the schema version, off the
     * gossip stage; a change of the path makes the feature checks of requests look at the nodes again.
     */
    private synchronized void refresh(@Nullable InetAddressAndPort removed)
    {
        boolean wasActive = isActive();
        boolean usedApacheSchemaColumns = usesApacheSchemaColumns();
        boolean hadDseModeNodes = mayHaveAnyDseModeNodes();
        decide(removed);
        if (wasActive != isActive())
            PeerCheckCache.peersChanged();
        if (usedApacheSchemaColumns != usesApacheSchemaColumns() || hadDseModeNodes != mayHaveAnyDseModeNodes())
            Stage.MIGRATION.execute(Schema.instance::reloadSchemaAndAnnounceVersion);
    }

    /**
     * Decides, from the versions of the ring members other than {@code removed}, whether a member runs Apache
     * Cassandra 5.0 or CASSANDRA_5 at messaging version 13, and whether one does or has an unknown version; and, from
     * their modes, whether one runs in a DSE mode or doesn't advertise its mode.
     */
    private void decide(@Nullable InetAddressAndPort removed)
    {
        boolean apache = false;
        boolean unknown = false;
        boolean dse = false;
        boolean onDsePath = isOnDsePath();
        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        for (InetAddressAndPort endpoint : StorageService.instance.getTokenMetadata().getAllEndpoints())
        {
            if (endpoint.equals(local) || endpoint.equals(removed))
                continue;

            EndpointState peer = Gossiper.instance.getEndpointStateForEndpoint(endpoint);
            Integer version = peer == null ? null : messagingVersion(peer);
            String release = peer == null ? null : value(peer, ApplicationState.RELEASE_VERSION);
            if (version == null || release == null)
                unknown = true;
            else if (version == MessagingService.VERSION_50 && isApacheAt13(peer))
                apache = true;

            if (onDsePath && !dse)
            {
                Modes modes = peer == null ? null : Modes.parse(value(peer, GOSSIP_STATE));
                dse = modes == null || modes.mode == null || isDseMode(modes.mode);
            }
        }
        apachePeer = apache;
        apacheOrUnknownPeer = apache || unknown;
        dseOrUnknownPeer = dse;
    }

    private static boolean isDseMode(String mode)
    {
        return StorageCompatibilityMode.DSE_5_1.name().equals(mode) || StorageCompatibilityMode.DSE_6_8.name().equals(mode)
               || StorageCompatibilityMode.DSE_6_9.name().equals(mode);
    }

    /**
     * Whether {@code peer}, at messaging version 13, runs Apache Cassandra 5.0, with no modes in gossip and a 5.x
     * release, or runs in CASSANDRA_5; a node of this version pinned to 13 outside the mode doesn't.
     */
    private static boolean isApacheAt13(EndpointState peer)
    {
        Modes modes = Modes.parse(value(peer, GOSSIP_STATE));
        if (modes != null)
            return CASSANDRA_5.name().equals(modes.mode);
        String release = value(peer, ApplicationState.RELEASE_VERSION);
        return release != null && release.startsWith(TARGET + '.');
    }

    private static StorageCompatibilityMode mode()
    {
        return DatabaseDescriptor.getStorageCompatibilityMode();
    }

    @Nullable
    private static Integer messagingVersion(EndpointState peer)
    {
        String version = value(peer, ApplicationState.NET_VERSION);
        try
        {
            return version == null ? null : Integer.valueOf(version);
        }
        catch (NumberFormatException e)
        {
            return null;
        }
    }

    @Nullable
    private static String value(EndpointState peer, ApplicationState applicationState)
    {
        VersionedValue value = peer.getApplicationState(applicationState);
        return value == null ? null : value.value;
    }
}
