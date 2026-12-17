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

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.net.InetAddress;
import java.net.UnknownHostException;
import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.UnaryOperator;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.annotation.Nonnull;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;

import com.google.common.base.Function;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.CassandraRelevantProperties;
import com.google.common.base.Preconditions;

import net.openhft.chronicle.core.util.ThrowingConsumer;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.IndexStatusFormat;
import org.apache.cassandra.io.IVersionedSerializer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.nodes.LocalInfo;
import org.apache.cassandra.nodes.NodeInfo;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.NullableSerializer;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.utils.Clock.Global.nanoTime;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Throwables;

import static org.apache.cassandra.gms.ApplicationState.SCHEMA;
import static org.apache.cassandra.gms.ApplicationState.TOKENS;

/**
 * This abstraction represents both the HeartBeatState and the ApplicationState in an EndpointState
 * instance. Any state for a given endpoint can be retrieved from this instance.
 */
public class EndpointState
{
    protected static final Logger logger = LoggerFactory.getLogger(EndpointState.class);

    static volatile boolean LOOSE_DEF_OF_EMPTY_ENABLED = CassandraRelevantProperties.LOOSE_DEF_OF_EMPTY_ENABLED.getBoolean();

    public final static IVersionedSerializer<EndpointState> serializer = new EndpointStateSerializer();
    public final static IVersionedSerializer<EndpointState> nullableSerializer = NullableSerializer.wrap(serializer);

    private static class View
    {
        final HeartBeatState hbState;
        final Map<ApplicationState, VersionedValue> applicationState;

        private View(HeartBeatState hbState, Map<ApplicationState, VersionedValue> applicationState)
        {
            this.hbState = hbState;
            this.applicationState = applicationState;
        }
    }

    private final AtomicReference<View> ref;

    /* fields below do not get serialized */
    private volatile long updateTimestamp;
    private volatile boolean isAlive;
    private volatile Consumer<UnaryOperator<NodeInfo<?>>> updater;
    // the application states in DSE 6's ordinals, made once for the size and the serialization of a message to DSE 6
    private volatile Pair<Map<ApplicationState, VersionedValue>, Set<Map.Entry<ApplicationState, VersionedValue>>> dseStates;

    public EndpointState(HeartBeatState initialHbState)
    {
        this(initialHbState, new EnumMap<>(ApplicationState.class));
    }

    public EndpointState(EndpointState other)
    {
        ref = new AtomicReference<>(other.ref.get());
        updateTimestamp = nanoTime();
        isAlive = true;
    }

    @VisibleForTesting
    public EndpointState(HeartBeatState initialHbState, Map<ApplicationState, VersionedValue> states)
    {
        ref = new AtomicReference<>(new View(initialHbState, new EnumMap<>(states)));
        updateTimestamp = nanoTime();
        isAlive = true;
    }

    @VisibleForTesting
    public HeartBeatState getHeartBeatState()
    {
        return ref.get().hbState;
    }

    public synchronized void maybeSetUpdater(Consumer<UnaryOperator<NodeInfo<?>>> updater)
    {
        Preconditions.checkNotNull(updater);
        if (this.updater == null)
            this.updater = updater;
    }

    public synchronized void maybeUpdate()
    {
        if (this.updater != null)
            update(states());
    }

    public synchronized void maybeRemoveUpdater()
    {
        this.updater = null;
    }

    public void update(Set<Map.Entry<ApplicationState, VersionedValue>> entries)
    {
        Consumer<UnaryOperator<NodeInfo<?>>> updater = this.updater;
        if (updater == null)
            return;

        List<ThrowingConsumer<NodeInfo<?>, UnknownHostException>> allUpdates = entries.stream()
                                                                                      .map(e -> updateNodeInfo(e.getKey(), e.getValue()))
                                                                                      .filter(Objects::nonNull)
                                                                                      .collect(Collectors.toList());

        if (!allUpdates.isEmpty())
        {
            updater.accept(info -> {
                allUpdates.forEach(update -> {
                    try
                    {
                        update.accept(info);
                    }
                    catch (UnknownHostException e)
                    {
                        throw Throwables.cleaned(e);
                    }
                });
                return info;
            });
        }
    }

    void updateHeartBeat()
    {
        updateHeartBeat(HeartBeatState::updateHeartBeat);
    }

    public void forceNewerGenerationUnsafe()
    {
        updateHeartBeat(HeartBeatState::forceNewerGenerationUnsafe);
    }

    @VisibleForTesting
    public void forceHighestPossibleVersionUnsafe()
    {
        updateHeartBeat(HeartBeatState::forceHighestPossibleVersionUnsafe);
    }

    void unsafeSetEmptyHeartBeatState()
    {
        updateHeartBeat(ignore -> HeartBeatState.empty());
    }

    private void updateHeartBeat(Function<HeartBeatState, HeartBeatState> fn)
    {
        HeartBeatState previous = null;
        HeartBeatState update = null;
        while (true)
        {
            View view = ref.get();
            if (previous == null || view.hbState != previous) // if this races with updating states then can avoid bumping versions
                update = fn.apply(view.hbState);
            if (ref.compareAndSet(view, new View(update, view.applicationState)))
                return;
            previous = view.hbState;
        }
    }

    public VersionedValue getApplicationState(ApplicationState key)
    {
        return ref.get().applicationState.get(key);
    }

    public boolean containsApplicationState(ApplicationState key)
    {
        return ref.get().applicationState.containsKey(key);
    }

    public Set<Map.Entry<ApplicationState, VersionedValue>> states()
    {
        return ref.get().applicationState.entrySet();
    }

    Set<Map.Entry<ApplicationState, VersionedValue>> dseStates()
    {
        Map<ApplicationState, VersionedValue> applicationState = ref.get().applicationState;
        Pair<Map<ApplicationState, VersionedValue>, Set<Map.Entry<ApplicationState, VersionedValue>>> states = dseStates;
        if (states == null || states.left != applicationState)
            dseStates = states = Pair.create(applicationState, EndpointStateSerializer.toDseStates(applicationState.entrySet()));
        return states.right;
    }

    public void addApplicationState(ApplicationState key, VersionedValue value)
    {
        addApplicationStates(Collections.singletonMap(key, value));
    }

    public void addApplicationStates(Map<ApplicationState, VersionedValue> values)
    {
        addApplicationStates(values.entrySet());
    }

    public synchronized void addApplicationStates(Set<Map.Entry<ApplicationState, VersionedValue>> values)
    {
        addApplicationStates(values, null);
    }

    public void addApplicationStates(Set<Map.Entry<ApplicationState, VersionedValue>> values, @Nullable HeartBeatState hbState)
    {
        while (true)
        {
            View view = this.ref.get();
            Map<ApplicationState, VersionedValue> orig = view.applicationState;
            Map<ApplicationState, VersionedValue> copy = new EnumMap<>(orig);

            for (Map.Entry<ApplicationState, VersionedValue> value : values)
                copy.put(value.getKey(), value.getValue());

            if (this.ref.compareAndSet(view, new View(hbState == null ? view.hbState : hbState, copy)))
            {

                EnumMap<ApplicationState, VersionedValue> diff = new EnumMap<>(copy);
                for (Map.Entry<ApplicationState, VersionedValue> entry : copy.entrySet())
                {
                    if (Objects.equals(entry.getValue(), orig.get(entry.getKey())))
                        diff.remove(entry.getKey());
                }
                update(diff.entrySet());
                return;
            }
        }
    }

    void removeMajorVersion3LegacyApplicationStates()
    {
        while (hasLegacyFields())
        {
            View view = ref.get();
            Map<ApplicationState, VersionedValue> orig = view.applicationState;
            Map<ApplicationState, VersionedValue> updatedStates = filterMajorVersion3LegacyApplicationStates(orig);
            // avoid updating if no state is removed
            if (orig.size() == updatedStates.size()
                || ref.compareAndSet(view, new View(view.hbState, updatedStates)))
                return;
        }
    }

    private boolean hasLegacyFields()
    {
        Set<ApplicationState> statesPresent = ref.get().applicationState.keySet();
        if (statesPresent.isEmpty())
            return false;
        return (statesPresent.contains(ApplicationState.STATUS) && statesPresent.contains(ApplicationState.STATUS_WITH_PORT))
               || (statesPresent.contains(ApplicationState.INTERNAL_IP) && statesPresent.contains(ApplicationState.INTERNAL_ADDRESS_AND_PORT))
               || (statesPresent.contains(ApplicationState.RPC_ADDRESS) && statesPresent.contains(ApplicationState.NATIVE_ADDRESS_AND_PORT));
    }

    private static Map<ApplicationState, VersionedValue> filterMajorVersion3LegacyApplicationStates(Map<ApplicationState, VersionedValue> states)
    {
        return states.entrySet().stream().filter(entry -> {
            // Filter out pre-4.0 versions of data for more complete 4.0 versions
            switch (entry.getKey())
            {
                case INTERNAL_IP:
                    return !states.containsKey(ApplicationState.INTERNAL_ADDRESS_AND_PORT);
                case STATUS:
                    return !states.containsKey(ApplicationState.STATUS_WITH_PORT);
                case RPC_ADDRESS:
                    return !states.containsKey(ApplicationState.NATIVE_ADDRESS_AND_PORT);
                default:
                    return true;
            }
        }).collect(Collectors.toMap(Map.Entry::getKey, Map.Entry::getValue));
    }

    /* getters and setters */

    /**
     * @return System.nanoTime() when state was updated last time.
     */
    public long getUpdateTimestamp()
    {
        return updateTimestamp;
    }

    void updateTimestamp()
    {
        updateTimestamp = nanoTime();
    }

    @VisibleForTesting
    public void unsafeSetUpdateTimestamp(long value)
    {
        updateTimestamp = value;
    }

    public boolean isAlive()
    {
        return isAlive;
    }

    @VisibleForTesting
    public void markAlive()
    {
        boolean wasAlive = isAlive;
        isAlive = true;
        if (!wasAlive)
            PeerCheckCache.peersChanged();
    }

    @VisibleForTesting
    public void markDead()
    {
        boolean wasAlive = isAlive;
        isAlive = false;
        if (wasAlive)
            PeerCheckCache.peersChanged();
    }

    public boolean isStateEmpty()
    {
        return ref.get().applicationState.isEmpty();
    }

    /**
     * @return true if {@link HeartBeatState#isEmpty()} is true and no STATUS application state exists
     */
    public boolean isEmptyWithoutStatus()
    {
        View view = ref.get();
        Map<ApplicationState, VersionedValue> state = view.applicationState;
        boolean hasStatus = state.containsKey(ApplicationState.STATUS_WITH_PORT) || state.containsKey(ApplicationState.STATUS);
        return view.hbState.isEmpty() && !hasStatus
               // In the very specific case where hbState.isEmpty and STATUS is missing, this is known to be safe to "fake"
               // the data, as this happens when the gossip state isn't coming from the node but instead from a peer who
               // restarted and is missing the node's state.
               //
               // When hbState is not empty, then the node gossiped an empty STATUS; this happens during bootstrap, and it's not
               // possible to tell if this is ok or not (we can't really tell if the node is dead or having networking issues).
               // For these cases allow an external actor to verify and inform Cassandra that it is safe - this is done by
               // updating the LOOSE_DEF_OF_EMPTY_ENABLED field.
               || (LOOSE_DEF_OF_EMPTY_ENABLED && !hasStatus);
    }

    public boolean isRpcReady()
    {
        VersionedValue rpcState = getApplicationState(ApplicationState.RPC_READY);
        return rpcState != null && Boolean.parseBoolean(rpcState.value);
    }

    public boolean isNormalState()
    {
        return getStatus().equals(VersionedValue.STATUS_NORMAL);
    }

    public String getStatus()
    {
        VersionedValue status = getApplicationState(ApplicationState.STATUS_WITH_PORT);
        if (status == null)
        {
            status = getApplicationState(ApplicationState.STATUS);
        }
        if (status == null)
        {
            return "";
        }

        String[] pieces = status.value.split(VersionedValue.DELIMITER_STR, -1);
        assert (pieces.length > 0);
        return pieces[0];
    }

    @Nullable
    public UUID getSchemaVersion()
    {
        VersionedValue applicationState = getApplicationState(SCHEMA);
        return applicationState != null
               ? UUID.fromString(applicationState.value)
               : null;
    }

    @Nullable
    public Collection<Token> getTokens(IPartitioner partitioner)
    {
        VersionedValue value = getApplicationState(TOKENS);
        return value != null ? getTokens(partitioner, value) : null;
    }

    @Nonnull
    private static Collection<Token> getTokens(IPartitioner partitioner, @Nonnull VersionedValue value)
    {
        try
        {
            return TokenSerializer.deserialize(partitioner, new DataInputStream(new ByteArrayInputStream(value.toBytes())));
        }
        catch (IOException e)
        {
            throw Throwables.unchecked(e);
        }
    }

    private static ThrowingConsumer<NodeInfo<?>, UnknownHostException> updateNodeInfo(ApplicationState state, VersionedValue value)
    {
        switch (state)
        {
            case TOKENS:
                return info -> info.setTokens(getTokens(DatabaseDescriptor.getPartitioner(), value));
            case HOST_ID:
                return info -> info.setHostId(UUID.fromString(value.value));
            case RELEASE_VERSION:
                return info -> info.setReleaseVersion(new CassandraVersion(value.value));
            case DC:
                return info -> info.setDataCenter(value.value);
            case RACK:
                return info -> info.setRack(value.value);
            case SCHEMA:
                return info -> info.setSchemaVersion(UUID.fromString(value.value));
            case INTERNAL_IP:
                return info -> {
                    if (info instanceof LocalInfo)
                        ((LocalInfo) info).setListenAddressOnly(InetAddress.getByName(value.value), FBUtilities.getLocalAddressAndPort().getPort());
                };
            case INTERNAL_ADDRESS_AND_PORT:
                return info -> {
                    if (info instanceof LocalInfo)
                        ((LocalInfo) info).setListenAddressAndPort(InetAddressAndPort.getByName(value.value));
                };
            case RPC_ADDRESS:
                return info -> info.setNativeTransportAddressOnly(InetAddress.getByName(value.value), DatabaseDescriptor.getNativeTransportPort());
            case NATIVE_ADDRESS_AND_PORT:
                return info -> info.setNativeTransportAddressAndPort(InetAddressAndPort.getByName(value.value));
            default:
                return null;
        }
    }

    public String toString()
    {
        View view = ref.get();
        return "EndpointState: HeartBeatState = " + view.hbState + ", AppStateMap = " + view.applicationState;
    }

    public boolean isSupersededBy(EndpointState that)
    {
        int thisGeneration = this.getHeartBeatState().getGeneration();
        int thatGeneration = that.getHeartBeatState().getGeneration();

        if (thatGeneration > thisGeneration)
            return true;

        if (thisGeneration > thatGeneration)
            return false;

        return Gossiper.getMaxEndpointStateVersion(that) > Gossiper.getMaxEndpointStateVersion(this);
    }

    @VisibleForTesting // delegates package-protected static access for tests to EndpointStateSerializer.filterValue
    static VersionedValue serializerFilterValue(ApplicationState state, VersionedValue value, int version)
    {
        return EndpointStateSerializer.filterValue(state, value, version);
    }
}

class EndpointStateSerializer implements IVersionedSerializer<EndpointState>
{
    private static final Logger logger = LoggerFactory.getLogger(EndpointStateSerializer.class);

    private static final int APACHE_40_STATES = 29;

    public void serialize(EndpointState epState, DataOutputPlus out, int version) throws IOException
    {
        /* serialize the HeartBeatState */
        HeartBeatState hbState = epState.getHeartBeatState();
        HeartBeatState.serializer.serialize(hbState, out, version);

        /* serialize the map of ApplicationState objects */
        Set<Map.Entry<ApplicationState, VersionedValue>> states = filterOutgoingStates(epState, version);
        out.writeInt(states.size());
        for (Map.Entry<ApplicationState, VersionedValue> state : states)
        {
            out.writeInt(state.getKey().ordinal());
            VersionedValue.serializer.serialize(state.getValue(), out, version);
        }
    }

    public EndpointState deserialize(DataInputPlus in, int version) throws IOException
    {
        HeartBeatState hbState = HeartBeatState.serializer.deserialize(in, version);

        int appStateSize = in.readInt();
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        Map<Integer, VersionedValue> dseStates = version < MessagingService.VERSION_40 ? new HashMap<>() : null;
        for (int i = 0; i < appStateSize; ++i)
        {
            int key = in.readInt();
            VersionedValue value = VersionedValue.serializer.deserialize(in, version);
            if (dseStates != null)
                dseStates.put(key, value);
            else
                states.put(Gossiper.STATES[key], value);
        }

        return new EndpointState(hbState, dseStates != null ? fromDseStates(dseStates) : states);
    }

    public long serializedSize(EndpointState epState, int version)
    {
        long size = HeartBeatState.serializer.serializedSize(epState.getHeartBeatState(), version);
        Set<Map.Entry<ApplicationState, VersionedValue>> states = filterOutgoingStates(epState, version);
        size += TypeSizes.sizeof(states.size());
        for (Map.Entry<ApplicationState, VersionedValue> state : states)
        {
            size += TypeSizes.sizeof(state.getKey().ordinal());
            size += VersionedValue.serializer.serializedSize(state.getValue(), version);
        }
        return size;
    }

    @VisibleForTesting
    static VersionedValue filterValue(ApplicationState state, VersionedValue value, int version)
    {
        // CC versions come with a sha suffix that C* 3.x nodes cannot parse
        return version < MessagingService.VERSION_40 && ApplicationState.RELEASE_VERSION == state
                ? VersionedValue.unsafeMakeVersionedValue(value.value.replaceFirst("-[0-9a-f]{7,40}$", ""), value.version)
                : value;
    }

    private static Set<Map.Entry<ApplicationState, VersionedValue>> filterOutgoingStates(EndpointState epState, int version)
    {
        if (version < MessagingService.VERSION_40)
            return epState.dseStates();
        Set<Map.Entry<ApplicationState, VersionedValue>> states = epState.states();
        if (version == MessagingService.VERSION_40)
            states = withApache40States(states);
        if (version < MessagingService.VERSION_DS_20)
            return withLegacyIndexStatus(states);
        return states;
    }

    /**
     * Apache Cassandra 4.0 knows {@link #APACHE_40_STATES} states and 4.1 one more, and their gossip fails on a state
     * past those, so the later padding states are left out at {@link MessagingService#VERSION_40}.
     */
    private static Set<Map.Entry<ApplicationState, VersionedValue>> withApache40States(Set<Map.Entry<ApplicationState, VersionedValue>> states)
    {
        Set<Map.Entry<ApplicationState, VersionedValue>> filteredStates = new HashSet<>();
        for (Map.Entry<ApplicationState, VersionedValue> state : states)
        {
            if (state.getKey().ordinal() < APACHE_40_STATES)
                filteredStates.add(state);
        }
        return filteredStates;
    }

    /**
     * Peers older than {@link MessagingService#VERSION_DS_20} (HCD 1.2) can only parse the legacy index status
     * format ("keyspace.index" -> status name), so the compact format is rewritten for them. The version of the
     * value is kept: both formats carry the same statuses, so whichever reaches a node first is equally valid.
     * <p>
     * This includes {@link MessagingService#VERSION_40} and {@link MessagingService#VERSION_50}: the latter is also
     * used by Apache Cassandra 5.0.3+, which parses the compact format, but it has the same value as the HCD 1.2
     * VERSION_41, which HCD 1.2 nodes use when their current messaging version is lowered with
     * {@code -Dds.current_messaging_version}. The legacy format is
     * understood by every version that knows INDEX_STATUS, so it is the safe choice when the peer is ambiguous.
     */
    private static Set<Map.Entry<ApplicationState, VersionedValue>> withLegacyIndexStatus(Set<Map.Entry<ApplicationState, VersionedValue>> states)
    {
        for (Map.Entry<ApplicationState, VersionedValue> state : states)
        {
            if (state.getKey() != ApplicationState.INDEX_STATUS)
                continue;

            // there is at most one INDEX_STATUS entry, so we are done whether or not it needs rewriting
            VersionedValue vv = state.getValue();
            String legacy = IndexStatusFormat.toLegacySerializedFormat(vv.value);
            if (legacy.equals(vv.value))
                return states;

            Set<Map.Entry<ApplicationState, VersionedValue>> filteredStates = new HashSet<>(states);
            filteredStates.remove(state);
            filteredStates.add(new AbstractMap.SimpleImmutableEntry<>(ApplicationState.INDEX_STATUS,
                                                                      VersionedValue.unsafeMakeVersionedValue(legacy, vv.version)));
            return filteredStates;
        }
        return states;
    }

    /*
     * Below messaging version 4.0 the peer is a DSE 6 node: application states are exchanged by the ordinals of DSE 6,
     * which are ours up to RPC_READY (14), with DSE's native address at 8 (our RPC_ADDRESS) and DSE_GOSSIP_STATE at 9
     * (our X_11_PADDING). DSE 6 then has NATIVE_TRANSPORT_PORT, NATIVE_TRANSPORT_PORT_SSL, STORAGE_PORT,
     * STORAGE_PORT_SSL, JMX_PORT, SCHEMA_COMPATIBILITY_VERSION (15 to 20), which we keep in our padding states X1 to X6
     * to relay them to other DSE nodes, DISK_USAGE (21), and padding states (22 to 31), which DSE 6 doesn't use: our
     * states that DSE 6 doesn't define travel there, so that nodes of this software learn them about each other through
     * DSE nodes and over connections at 11.
     */

    private static final int DSE_NATIVE_TRANSPORT_PORT = 15;
    private static final int DSE_STORAGE_PORT = 17;
    private static final int DSE_DISK_USAGE = 21;
    private static final int DSE_PADDING = 22;
    private static final ApplicationState[] CARRIED_STATES = { ApplicationState.STATUS_WITH_PORT, ApplicationState.INTERNAL_ADDRESS_AND_PORT,
                                                               ApplicationState.NATIVE_ADDRESS_AND_PORT, ApplicationState.SSTABLE_VERSIONS,
                                                               ApplicationState.INDEX_STATUS, ApplicationState.X7, ApplicationState.X8,
                                                               ApplicationState.X9, ApplicationState.X10 };
    private static final int DSE_STATUS_WITH_PORT = DSE_PADDING;
    private static final int DSE_INTERNAL_ADDRESS_AND_PORT = DSE_PADDING + 1;
    private static final int DSE_NATIVE_ADDRESS_AND_PORT = DSE_PADDING + 2;
    private static final ApplicationState[] DSE_ONLY_STATES = { ApplicationState.X1, ApplicationState.X2, ApplicationState.X3,
                                                                ApplicationState.X4, ApplicationState.X5, ApplicationState.X6 };

    static Set<Map.Entry<ApplicationState, VersionedValue>> toDseStates(Set<Map.Entry<ApplicationState, VersionedValue>> states)
    {
        if (DatabaseDescriptor.getStorageCompatibilityMode() == StorageCompatibilityMode.DSE_5_1)
            return toDse51States(states);

        Map<Integer, VersionedValue> dseStates = new HashMap<>();
        // the state of a DSE node, whose address and port states we derived from the ones it gave us
        boolean dseNode = false;
        // nodes in the DSE modes also advertise DSE's schema compatibility version, the last of DSE's own states
        for (Map.Entry<ApplicationState, VersionedValue> state : states)
            dseNode |= state.getKey() == ApplicationState.X_11_PADDING
                       || (Arrays.asList(DSE_ONLY_STATES).contains(state.getKey()) && state.getKey() != ApplicationState.X6);

        // our own states first, then DSE-format ones, which take precedence unless older than ours
        for (Map.Entry<ApplicationState, VersionedValue> state : states)
        {
            VersionedValue vv = state.getValue();
            switch (state.getKey())
            {
                case INTERNAL_ADDRESS_AND_PORT:
                    putAddressAndPort(dseStates, ApplicationState.INTERNAL_IP.ordinal(), DSE_STORAGE_PORT, vv);
                    break;
                case NATIVE_ADDRESS_AND_PORT:
                    putAddressAndPort(dseStates, ApplicationState.RPC_ADDRESS.ordinal(), DSE_NATIVE_TRANSPORT_PORT, vv);
                    break;
                case STATUS_WITH_PORT:
                    dseStates.put(ApplicationState.STATUS.ordinal(), VersionedValue.unsafeMakeVersionedValue(withoutPorts(vv.value), vv.version));
                    break;
                case DISK_USAGE:
                    dseStates.put(DSE_DISK_USAGE, vv);
                    break;
                case RELEASE_VERSION:
                    dseStates.put(ApplicationState.RELEASE_VERSION.ordinal(), filterValue(state.getKey(), vv, MessagingService.VERSION_3014));
                    break;
                default:
                    if (state.getKey().ordinal() <= ApplicationState.RPC_READY.ordinal()
                        && state.getKey() != ApplicationState.STATUS && state.getKey() != ApplicationState.INTERNAL_IP
                        && state.getKey() != ApplicationState.RPC_ADDRESS && state.getKey() != ApplicationState.X_11_PADDING)
                        dseStates.put(state.getKey().ordinal(), vv);
            }
        }
        for (Map.Entry<ApplicationState, VersionedValue> state : states)
        {
            ApplicationState key = state.getKey();
            if (key == ApplicationState.STATUS || key == ApplicationState.INTERNAL_IP || key == ApplicationState.RPC_ADDRESS || key == ApplicationState.X_11_PADDING)
                putIfNewer(dseStates, key.ordinal(), state.getValue(), dseNode);
            else if (key.ordinal() >= ApplicationState.X1.ordinal() && key.ordinal() < ApplicationState.X1.ordinal() + DSE_ONLY_STATES.length)
                putIfNewer(dseStates, DSE_NATIVE_TRANSPORT_PORT + key.ordinal() - ApplicationState.X1.ordinal(), state.getValue(), dseNode);

            int carried = Arrays.asList(CARRIED_STATES).indexOf(key);
            boolean derived = dseNode && (key == ApplicationState.STATUS_WITH_PORT || key == ApplicationState.INTERNAL_ADDRESS_AND_PORT
                                          || key == ApplicationState.NATIVE_ADDRESS_AND_PORT);
            if (carried >= 0 && !derived)
                dseStates.put(DSE_PADDING + carried, state.getValue());
        }

        Set<Map.Entry<ApplicationState, VersionedValue>> filteredStates = new HashSet<>();
        for (Map.Entry<Integer, VersionedValue> state : dseStates.entrySet())
            filteredStates.add(new AbstractMap.SimpleImmutableEntry<>(Gossiper.STATES[state.getKey()], state.getValue()));
        return filteredStates;
    }

    private static void putIfNewer(Map<Integer, VersionedValue> dseStates, int key, VersionedValue vv, boolean dseNode)
    {
        VersionedValue current = dseStates.get(key);
        if (dseNode || current == null || vv.version >= current.version)
            dseStates.put(key, vv);
    }

    private static void putAddressAndPort(Map<Integer, VersionedValue> dseStates, int addressState, int portState, VersionedValue vv)
    {
        try
        {
            InetAddressAndPort address = InetAddressAndPort.getByName(vv.value);
            dseStates.put(addressState, VersionedValue.unsafeMakeVersionedValue(address.getHostAddress(false), vv.version));
            dseStates.put(portState, VersionedValue.unsafeMakeVersionedValue(Integer.toString(address.getPort()), vv.version));
        }
        catch (UnknownHostException e)
        {
            logger.debug("Not sending {} to DSE nodes: it is not an address and port", vv.value);
        }
    }

    private static final Pattern ADDRESS_AND_PORT = Pattern.compile("^\\[?([0-9a-fA-F.:]+?)\\]?:[0-9]+$");

    /** A status with the ports of its addresses removed: the STATUS of DSE nodes has none. */
    private static String withoutPorts(String status)
    {
        String[] pieces = status.split(VersionedValue.DELIMITER_STR, -1);
        for (int i = 1; i < pieces.length; i++)
            pieces[i] = ADDRESS_AND_PORT.matcher(pieces[i]).replaceFirst("$1");
        return String.join(VersionedValue.DELIMITER_STR, pieces);
    }

    private static Map<ApplicationState, VersionedValue> fromDseStates(Map<Integer, VersionedValue> dseStates)
    {
        if (DatabaseDescriptor.getStorageCompatibilityMode() == StorageCompatibilityMode.DSE_5_1)
            return fromDse51States(dseStates);

        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        for (Map.Entry<Integer, VersionedValue> state : dseStates.entrySet())
        {
            int key = state.getKey();
            if (isDerivedFromCarriedState(key, dseStates))
                continue;
            if (key >= 0 && key <= ApplicationState.RPC_READY.ordinal())
                states.put(Gossiper.STATES[key], state.getValue());
            else if (key >= DSE_NATIVE_TRANSPORT_PORT && key < DSE_NATIVE_TRANSPORT_PORT + DSE_ONLY_STATES.length)
                states.put(DSE_ONLY_STATES[key - DSE_NATIVE_TRANSPORT_PORT], state.getValue());
            else if (key == DSE_DISK_USAGE)
                states.put(ApplicationState.DISK_USAGE, state.getValue());
            else if (key >= DSE_PADDING && key < DSE_PADDING + CARRIED_STATES.length)
                states.put(CARRIED_STATES[key - DSE_PADDING], state.getValue());
        }
        // a status DSE wrote, such as the shutdown of a node it relays, has no port, and is the newer one
        VersionedValue status = states.get(ApplicationState.STATUS);
        if (status != null)
            states.put(ApplicationState.STATUS_WITH_PORT, status);
        if (!states.containsKey(ApplicationState.INTERNAL_ADDRESS_AND_PORT))
            withAddressAndPort(states, dseStates, ApplicationState.INTERNAL_IP, DSE_STORAGE_PORT, ApplicationState.INTERNAL_ADDRESS_AND_PORT);
        if (!states.containsKey(ApplicationState.NATIVE_ADDRESS_AND_PORT))
            withAddressAndPort(states, dseStates, ApplicationState.RPC_ADDRESS, DSE_NATIVE_TRANSPORT_PORT, ApplicationState.NATIVE_ADDRESS_AND_PORT);
        return states;
    }

    /** Whether a DSE-format state was made from one of our states that travels with it, so it isn't kept. */
    private static boolean isDerivedFromCarriedState(int key, Map<Integer, VersionedValue> dseStates)
    {
        if (key == ApplicationState.STATUS.ordinal())
        {
            VersionedValue carried = dseStates.get(DSE_STATUS_WITH_PORT);
            return carried != null && carried.version >= dseStates.get(key).version;
        }
        if (key == ApplicationState.INTERNAL_IP.ordinal() || key == DSE_STORAGE_PORT)
            return dseStates.containsKey(DSE_INTERNAL_ADDRESS_AND_PORT);
        if (key == ApplicationState.RPC_ADDRESS.ordinal() || key == DSE_NATIVE_TRANSPORT_PORT)
            return dseStates.containsKey(DSE_NATIVE_ADDRESS_AND_PORT);
        return false;
    }

    private static void withAddressAndPort(Map<ApplicationState, VersionedValue> states, Map<Integer, VersionedValue> dseStates,
                                           ApplicationState addressState, int portState, ApplicationState addressAndPortState)
    {
        VersionedValue address = dseStates.get(addressState.ordinal());
        VersionedValue port = dseStates.get(portState);
        if (address == null || port == null)
            return;

        try
        {
            InetAddressAndPort addressAndPort = InetAddressAndPort.getByNameOverrideDefaults(address.value, Integer.parseInt(port.value));
            states.put(addressAndPortState, VersionedValue.unsafeMakeVersionedValue(addressAndPort.getHostAddressAndPort(),
                                                                                    Math.max(address.version, port.version)));
        }
        catch (UnknownHostException | NumberFormatException e)
        {
            logger.debug("Ignoring the {} {} and port {} of a DSE node", addressState, address.value, port.value);
        }
    }

    /*
     * In DSE_5_1 the peers below messaging version 4.0 are DSE 5.1 nodes, which have Apache Cassandra 3.11's 25 states
     * and close the connection on any other. Our states up to INDEX_STATUS (20) travel at their own ordinals, DSE 5.1's
     * padding states X1 to X6 from 15 on, which it stores and relays unread; STATUS, INTERNAL_IP and RPC_ADDRESS are made
     * from their replacements where those are newer, and our modes (ApacheUpgradePath#GOSSIP_STATE) travel at X7. A
     * NET_VERSION of 4.0 or later goes as 3.0.14's, the version DSE 5.1 exchanges schema at, with the real one at X8 under
     * the same version, so that the two travel together and nodes of this software read the real one back from DSE 5.1's
     * relays.
     */

    private static final int DSE_51_MODES = 21;
    private static final int DSE_51_NET_VERSION = 22;

    private static Set<Map.Entry<ApplicationState, VersionedValue>> toDse51States(Set<Map.Entry<ApplicationState, VersionedValue>> states)
    {
        Map<Integer, VersionedValue> dseStates = new HashMap<>();
        for (Map.Entry<ApplicationState, VersionedValue> state : states)
        {
            ApplicationState key = state.getKey();
            VersionedValue vv = state.getValue();
            if (key == ApplicationState.NET_VERSION && isAtLeast40(vv))
            {
                dseStates.put(key.ordinal(), VersionedValue.unsafeMakeVersionedValue(Integer.toString(MessagingService.VERSION_3014), vv.version));
                dseStates.put(DSE_51_NET_VERSION, vv);
            }
            else if (key.ordinal() <= ApplicationState.INDEX_STATUS.ordinal())
            {
                dseStates.put(key.ordinal(), filterValue(key, vv, MessagingService.VERSION_3014));
            }
            else if (key == ApplicationState.X10)
            {
                dseStates.put(DSE_51_MODES, vv);
            }
        }
        toLegacyState(dseStates, ApplicationState.STATUS, ApplicationState.STATUS_WITH_PORT, EndpointStateSerializer::withoutPorts);
        toLegacyState(dseStates, ApplicationState.INTERNAL_IP, ApplicationState.INTERNAL_ADDRESS_AND_PORT, EndpointStateSerializer::withoutPort);
        toLegacyState(dseStates, ApplicationState.RPC_ADDRESS, ApplicationState.NATIVE_ADDRESS_AND_PORT, EndpointStateSerializer::withoutPort);

        Set<Map.Entry<ApplicationState, VersionedValue>> filteredStates = new HashSet<>();
        for (Map.Entry<Integer, VersionedValue> state : dseStates.entrySet())
            filteredStates.add(new AbstractMap.SimpleImmutableEntry<>(Gossiper.STATES[state.getKey()], state.getValue()));
        return filteredStates;
    }

    private static Map<ApplicationState, VersionedValue> fromDse51States(Map<Integer, VersionedValue> dseStates)
    {
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        for (Map.Entry<Integer, VersionedValue> state : dseStates.entrySet())
        {
            int key = state.getKey();
            if (key >= 0 && key <= ApplicationState.INDEX_STATUS.ordinal())
                states.put(Gossiper.STATES[key], state.getValue());
            else if (key == DSE_51_MODES)
                states.put(ApplicationState.X10, state.getValue());
        }
        if (dseStates.containsKey(DSE_51_NET_VERSION))
            states.put(ApplicationState.NET_VERSION, dseStates.get(DSE_51_NET_VERSION));
        fromLegacyState(states, ApplicationState.STATUS, ApplicationState.STATUS_WITH_PORT, status -> status);
        fromLegacyState(states, ApplicationState.INTERNAL_IP, ApplicationState.INTERNAL_ADDRESS_AND_PORT,
                        address -> withPort(address, DatabaseDescriptor.getStoragePort()));
        fromLegacyState(states, ApplicationState.RPC_ADDRESS, ApplicationState.NATIVE_ADDRESS_AND_PORT,
                        address -> withPort(address, DatabaseDescriptor.getNativeTransportPort()));
        return states;
    }

    private static boolean isAtLeast40(VersionedValue netVersion)
    {
        try
        {
            return Integer.parseInt(netVersion.value) >= MessagingService.VERSION_40;
        }
        catch (NumberFormatException e)
        {
            return false;
        }
    }

    /** Puts the legacy state made from its replacement, unless the legacy state is as new. */
    private static void toLegacyState(Map<Integer, VersionedValue> dseStates, ApplicationState legacy, ApplicationState replacement,
                                      UnaryOperator<String> toLegacy)
    {
        VersionedValue value = dseStates.get(replacement.ordinal());
        VersionedValue current = dseStates.get(legacy.ordinal());
        if (value == null || current != null && current.version >= value.version)
            return;
        String legacyValue = toLegacy.apply(value.value);
        if (legacyValue != null)
            dseStates.put(legacy.ordinal(), VersionedValue.unsafeMakeVersionedValue(legacyValue, value.version));
    }

    /**
     * Puts the replacement made from a newer legacy state, which DSE 5.1 wrote, as for the shutdown of a node it relays;
     * drops a legacy state made from its replacement.
     */
    private static void fromLegacyState(Map<ApplicationState, VersionedValue> states, ApplicationState legacy, ApplicationState replacement,
                                        UnaryOperator<String> toReplacement)
    {
        VersionedValue value = states.get(legacy);
        if (value == null)
            return;
        VersionedValue current = states.get(replacement);
        String replacementValue = current != null && current.version >= value.version ? null : toReplacement.apply(value.value);
        if (replacementValue != null)
            states.put(replacement, VersionedValue.unsafeMakeVersionedValue(replacementValue, value.version));
        else if (current != null)
            states.remove(legacy);
    }

    @Nullable
    private static String withoutPort(String addressAndPort)
    {
        try
        {
            return InetAddressAndPort.getByName(addressAndPort).getHostAddress(false);
        }
        catch (UnknownHostException e)
        {
            return null;
        }
    }

    @Nullable
    private static String withPort(String address, int port)
    {
        try
        {
            return InetAddressAndPort.getByNameOverrideDefaults(address, port).getHostAddressAndPort();
        }
        catch (UnknownHostException e)
        {
            return null;
        }
    }
}
