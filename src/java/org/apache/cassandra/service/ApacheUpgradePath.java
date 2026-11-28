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
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.IEndpointStateChangeSubscriber;
import org.apache.cassandra.gms.PeerCheckCache;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.utils.StorageCompatibilityMode.CASSANDRA_4;
import static org.apache.cassandra.utils.StorageCompatibilityMode.NONE;
import static org.apache.cassandra.utils.StorageCompatibilityMode.UPGRADING;

/**
 * The upgrade of a cluster from Apache Cassandra 4.0, through storage_compatibility_mode CASSANDRA_4, then UPGRADING,
 * then NONE.
 * <p>
 * A node is on the path, keeping the sstable format, default compaction and features of Apache Cassandra 4.0, while it
 * runs in CASSANDRA_4, or runs in UPGRADING after CASSANDRA_4 and a ring member at messaging version 12 runs
 * Apache Cassandra 4.0 or CASSANDRA_4, or a ring member has an unknown version. While it is on the path or a ring
 * member at 12 runs Apache Cassandra 4.0 or CASSANDRA_4, it refuses schema changes Apache doesn't accept, computes its
 * schema version over Apache's schema columns and writes none of the DataStax-only ones, so that all nodes agree on it.
 * <p>
 * Each node records in {@link #FILE} of its metadata directory that it started in CASSANDRA_4, keeps the record in
 * UPGRADING and removes it in NONE. It advertises its mode and that record in {@link #GOSSIP_STATE} as
 * {@code mode=<mode>;compat=<mode or none>}.
 */
public final class ApacheUpgradePath implements IEndpointStateChangeSubscriber
{
    /** The file of the metadata directory that holds the last compatibility mode the node started in. */
    public static final String FILE = "last_compatibility_mode";

    /** The gossip state that holds the node's modes, a padding state that no release reads. */
    public static final ApplicationState GOSSIP_STATE = ApplicationState.X10;

    /** The Apache Cassandra release this line's path is compatible with. */
    private static final String TARGET = "4.0";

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

    // whether a ring member at messaging version 12 runs Apache Cassandra 4.0 or CASSANDRA_4 (see isApacheAt12)
    private volatile boolean apachePeer;

    // whether a ring member at 12 runs Apache Cassandra 4.0 or CASSANDRA_4, or has an unknown version
    private volatile boolean apacheOrUnknownPeer;

    private ApacheUpgradePath()
    {
    }

    /**
     * Whether this node is on the path: it runs in CASSANDRA_4, or in UPGRADING after CASSANDRA_4 beside a ring member
     * at messaging version 12 that runs Apache Cassandra 4.0 or CASSANDRA_4, or a ring member of unknown version.
     */
    public static boolean isActive()
    {
        StorageCompatibilityMode mode = mode();
        return mode == CASSANDRA_4 || (mode == UPGRADING && instance.lastCompatibilityMode == CASSANDRA_4 && instance.apacheOrUnknownPeer);
    }

    /**
     * Whether this node runs in CASSANDRA_4, or in UPGRADING with the record that it started in CASSANDRA_4.
     */
    public static boolean hasRecord()
    {
        StorageCompatibilityMode mode = mode();
        return mode == CASSANDRA_4 || (mode == UPGRADING && instance.lastCompatibilityMode == CASSANDRA_4);
    }

    /**
     * Whether this node computes its schema version over Apache's schema columns and writes none of the DataStax-only
     * ones: it is on the path, or a ring member at messaging version 12 runs Apache Cassandra 4.0 or CASSANDRA_4.
     */
    public static boolean usesApacheSchemaColumns()
    {
        return isActive() || instance.apachePeer;
    }

    /**
     * Whether schema changes are checked against Apache Cassandra 4.0: this node is on the path, or a ring member at
     * messaging version 12 runs Apache Cassandra 4.0 or CASSANDRA_4, whatever this node's mode.
     */
    public static boolean checksSchemaChanges()
    {
        return isActive() || instance.apachePeer;
    }

    /**
     * Whether this node exchanges schema and repairs with {@code endpoint}, which speaks {@code version}, across
     * messaging versions 12 and 102 (see {@link #bridgesVersion}): at 12, the peer runs in CASSANDRA_4, or is an Apache
     * Cassandra 4.0 node, without modes in gossip and of a 4.0.x release; above 12, it runs in UPGRADING after
     * CASSANDRA_4.
     */
    public static boolean bridges(InetAddressAndPort endpoint, int version)
    {
        if (!bridgesVersion(version))
            return false;

        EndpointState peer = Gossiper.instance.getEndpointStateForEndpoint(endpoint);
        if (peer == null)
            return false;

        if (version == MessagingService.VERSION_40)
            return isApacheAt12(peer);
        Modes modes = Modes.parse(value(peer, GOSSIP_STATE));
        return modes != null && UPGRADING.name().equals(modes.mode) && CASSANDRA_4.name().equals(modes.compat);
    }

    /**
     * Whether a message at {@code version} crosses messaging versions 12 and 102 while the path is active on this
     * node. Schema mutations and repair messages serialize alike at both.
     */
    public static boolean bridgesVersion(int version)
    {
        int local = MessagingService.current_version;
        return isActive() && local != version && isBridgedVersion(local) && isBridgedVersion(version);
    }

    private static boolean isBridgedVersion(int version)
    {
        return version == MessagingService.VERSION_40 || version == MessagingService.VERSION_DS_12;
    }

    /**
     * Why this node, on the path, doesn't repair with {@code endpoint}: the peer's messaging version isn't known, or
     * differs from this node's and isn't bridged (see {@link #bridges}); null if it does, and always off the path.
     */
    @Nullable
    public static String repairRefusal(InetAddressAndPort endpoint)
    {
        if (!isActive() || endpoint.equals(FBUtilities.getBroadcastAddressAndPort()))
            return null;
        Integer version = MessagingService.instance().versions.getRawIfKnown(endpoint);
        if (version == null)
            return String.format("%s has an unknown messaging version on the Apache upgrade path", endpoint);
        if (version == MessagingService.current_version || bridges(endpoint, version))
            return null;
        return String.format("%s runs messaging version %d and isn't identified as a node on the Apache upgrade path", endpoint, version);
    }

    /**
     * The ring members that don't advertise their modes in gossip, if this node is outside CASSANDRA_4 and on the path.
     * It doesn't coordinate schema changes beside them: they may be Apache Cassandra nodes, which pull schema only from
     * nodes at messaging version 12.
     */
    public static List<InetAddressAndPort> membersWithoutModes()
    {
        if (!isActive() || mode() == CASSANDRA_4)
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
     * Reads the record of the last compatibility mode at startup, before the startup checks, and writes it in
     * CASSANDRA_4.
     * A node in CASSANDRA_4 doesn't start if its release isn't a 4.x one, which Apache Cassandra 4.0 nodes don't pull
     * schema from, or if it has node files and no record: it ran this version outside the mode, writing DataStax-only
     * columns to the schema tables, which the mode doesn't read.
     */
    public synchronized void initialize()
    {
        StorageCompatibilityMode mode = mode();
        if (mode == CASSANDRA_4 && !FBUtilities.getReleaseVersionString().startsWith("4."))
            throw new ConfigurationException(String.format("storage_compatibility_mode %s needs a release version starting with 4., which " +
                                                           "Apache Cassandra 4.0 nodes pull schema from; this release is %s",
                                                           CASSANDRA_4, FBUtilities.getReleaseVersionString()),
                                             false);

        File file = file();
        StorageCompatibilityMode previous = mode == NONE || !file.exists() ? null : read(file);
        if (mode == CASSANDRA_4 && previous == null && Nodes.localFileExists())
            throw new ConfigurationException(String.format("This node has run outside storage_compatibility_mode %s, as it has node files and no %s, " +
                                                           "and can't start in it: replace it with a node started in %s",
                                                           CASSANDRA_4, file, CASSANDRA_4),
                                             false);

        lastCompatibilityMode = recordAfterStart(mode, previous);
        recordChanged = lastCompatibilityMode != previous || (lastCompatibilityMode == null && file.exists());
        // the refusal above needs the record of a node that stopped after writing its node files
        if (mode == CASSANDRA_4)
            writeRecordIfChanged();
        // the versions of the ring members are unknown until gossip starts, so a node in UPGRADING after CASSANDRA_4
        // loads its schema with Apache's schema columns
        apacheOrUnknownPeer = true;
    }

    /**
     * Reads the record of the last compatibility mode for an offline tool, which doesn't change it: a tool in
     * UPGRADING after CASSANDRA_4 writes what Apache Cassandra 4.0 reads.
     */
    public synchronized void initializeTool()
    {
        File file = file();
        lastCompatibilityMode = recordAfterStart(mode(), mode() == NONE || !file.exists() ? null : read(file));
        apacheOrUnknownPeer = true;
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
     * Checks the nodes seen in the shadow round of a starting node in CASSANDRA_4, apart from those that have left or
     * been removed. It doesn't start beside a peer above messaging version 12 that doesn't run in UPGRADING after
     * CASSANDRA_4, beside a peer of another release than 4.0.x that speaks 12, beside a node of this version pinned to
     * 12 outside CASSANDRA_4, or when nodes run above 12 and none at 12, this node's last start included, runs Apache
     * Cassandra 4.0 or CASSANDRA_4: the path has ended.
     */
    public void onShadowRound(Map<InetAddressAndPort, EndpointState> peers)
    {
        if (mode() != CASSANDRA_4)
            return;

        InetAddressAndPort local = FBUtilities.getBroadcastAddressAndPort();
        List<String> refusals = new ArrayList<>();
        boolean above12 = false;
        boolean apache = false;
        for (Map.Entry<InetAddressAndPort, EndpointState> entry : peers.entrySet())
        {
            EndpointState peer = entry.getValue();
            String status = Gossiper.getGossipStatus(peer);
            if (status.equals(VersionedValue.STATUS_LEFT) || status.equals(VersionedValue.REMOVED_TOKEN))
                continue;

            Integer version = messagingVersion(peer);
            String release = value(peer, ApplicationState.RELEASE_VERSION);
            if (version != null && version == MessagingService.VERSION_40 && isApacheAt12(peer))
                apache = true;
            if (entry.getKey().equals(local))
                continue;

            Modes modes = Modes.parse(value(peer, GOSSIP_STATE));
            if (version != null && version > MessagingService.VERSION_40)
            {
                above12 = true;
                if (modes == null || !UPGRADING.name().equals(modes.mode) || !CASSANDRA_4.name().equals(modes.compat))
                    refusals.add(String.format("%s runs messaging version %d in storage_compatibility_mode %s, last compatibility mode %s",
                                               entry.getKey(), version, modes == null ? "unknown" : modes.mode, modes == null ? "unknown" : modes.compat));
            }
            else if (version != null && version == MessagingService.VERSION_40 && release != null && !release.startsWith(TARGET + '.'))
            {
                refusals.add(entry.getKey() + " runs release " + release);
            }
            else if (version != null && version == MessagingService.VERSION_40 && modes != null && !CASSANDRA_4.name().equals(modes.mode))
            {
                refusals.add(String.format("%s runs messaging version %d in storage_compatibility_mode %s", entry.getKey(), version, modes.mode));
            }
        }
        if (above12 && !apache)
            refusals.add("the Apache upgrade path has ended, as no node at messaging version " + MessagingService.VERSION_40 +
                         " runs Apache Cassandra 4.0 or " + CASSANDRA_4 + "; start this node in " + UPGRADING);

        if (!refusals.isEmpty())
            throw new ConfigurationException(String.format("storage_compatibility_mode %s can't join this cluster: %s",
                                                           CASSANDRA_4, String.join("; ", refusals)),
                                             false);
    }

    private void writeRecordIfChanged()
    {
        if (!recordChanged)
            return;
        if (lastCompatibilityMode == null)
            file().deleteIfExists();
        else
            FileUtils.writeAtomically(file(), Collections.singletonList(lastCompatibilityMode.name()));
        recordChanged = false;
    }

    /**
     * Writes the record of the last compatibility mode, once the start refusals have passed, unless a start in
     * CASSANDRA_4 wrote it already, adds this node's modes to the gossip states it starts with, and decides the path
     * from the ring it has loaded.
     */
    public void beforeGossipStart(Map<ApplicationState, VersionedValue> states)
    {
        writeRecordIfChanged();
        StorageCompatibilityMode compat = lastCompatibilityMode;
        Modes modes = new Modes(mode().name(), compat == null ? NO_MODE : compat.name());
        states.put(GOSSIP_STATE, StorageService.instance.valueFactory.compatibilityModes(modes.value()));
        refresh(null);
    }

    @Override
    public void onJoin(InetAddressAndPort endpoint, EndpointState epState)
    {
        if (needsDecide(epState))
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
                if (needsDecide(Gossiper.instance.getEndpointStateForEndpoint(endpoint)))
                    refresh(null);
        }
    }

    @Override
    public void onRemove(InetAddressAndPort endpoint)
    {
        // gossip removes an endpoint before the ring does
        if (mode() != NONE || apachePeer)
            refresh(endpoint);
    }

    /**
     * Whether a change of {@code peer} needs the path decided again. In NONE only the Apache member matters, and while
     * there is none, only a peer at messaging version 12 can be one.
     */
    private boolean needsDecide(@Nullable EndpointState peer)
    {
        if (mode() != NONE || apachePeer)
            return true;
        Integer version = peer == null ? null : messagingVersion(peer);
        return version != null && version == MessagingService.VERSION_40;
    }

    /**
     * Decides the path again (see {@link #decide}). A change of the schema columns recomputes the schema version, off the
     * gossip stage; a change of the path makes the feature checks of requests look at the nodes again.
     */
    private synchronized void refresh(@Nullable InetAddressAndPort removed)
    {
        boolean wasActive = isActive();
        boolean usedApacheSchemaColumns = usesApacheSchemaColumns();
        decide(removed);
        if (wasActive != isActive())
            PeerCheckCache.peersChanged();
        if (usedApacheSchemaColumns != usesApacheSchemaColumns())
            Stage.MIGRATION.execute(Schema.instance::reloadSchemaAndAnnounceVersion);
    }

    /**
     * Decides, from the versions of the ring members other than {@code removed}, whether a member at messaging version
     * 12 runs Apache Cassandra 4.0 or CASSANDRA_4 (see {@link #isApacheAt12}), and whether one does or has an unknown
     * version.
     */
    private void decide(@Nullable InetAddressAndPort removed)
    {
        boolean apache = false;
        boolean unknown = false;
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
            else if (version == MessagingService.VERSION_40 && isApacheAt12(peer))
                apache = true;
        }
        apachePeer = apache;
        apacheOrUnknownPeer = apache || unknown;
    }

    /**
     * Whether {@code peer}, at messaging version 12, runs Apache Cassandra 4.0, with no modes in gossip and a 4.0.x
     * release, or runs in CASSANDRA_4; a node of this version pinned to 12 outside the mode doesn't.
     */
    private static boolean isApacheAt12(EndpointState peer)
    {
        Modes modes = Modes.parse(value(peer, GOSSIP_STATE));
        if (modes != null)
            return CASSANDRA_4.name().equals(modes.mode);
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
