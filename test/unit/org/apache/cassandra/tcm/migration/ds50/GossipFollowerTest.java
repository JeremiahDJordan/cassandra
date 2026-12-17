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
package org.apache.cassandra.tcm.migration.ds50;

import java.net.UnknownHostException;
import java.util.Collection;
import java.util.Collections;
import java.util.EnumMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;

import com.google.common.collect.ImmutableMap;
import com.google.common.collect.ImmutableSet;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.gms.ApplicationState;
import org.apache.cassandra.gms.VersionedValue;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.schema.ReplicationParams;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class GossipFollowerTest
{
    private static final String KEYSPACE = "ks";
    private static final VersionedValue.VersionedValueFactory values = new VersionedValue.VersionedValueFactory(Murmur3Partitioner.instance);

    private static final InetAddressAndPort NODE1 = peer(1);
    private static final InetAddressAndPort NODE2 = peer(2);
    private static final InetAddressAndPort NODE3 = peer(3);
    private static final InetAddressAndPort NODE4 = peer(4);
    private static final InetAddressAndPort JOINER = peer(5);
    private static final InetAddressAndPort OLD_OWNER = peer(6);
    private static final InetAddressAndPort NEW_OWNER = peer(7);

    private final Set<InetAddressAndPort> alive = new HashSet<>();
    private final Map<InetAddressAndPort, UUID> hostIds = ImmutableMap.<InetAddressAndPort, UUID>builder()
                                                                      .put(NODE1, UUID.randomUUID())
                                                                      .put(NODE2, UUID.randomUUID())
                                                                      .put(NODE3, UUID.randomUUID())
                                                                      .put(NODE4, UUID.randomUUID())
                                                                      .put(JOINER, UUID.randomUUID())
                                                                      .put(OLD_OWNER, UUID.randomUUID())
                                                                      .put(NEW_OWNER, UUID.randomUUID())
                                                                      .build();

    @BeforeClass
    public static void beforeClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testBootstrap()
    {
        GossipFollower follower = ring();
        follower.apply(JOINER, 1, withStatus(identity(JOINER), tokens(250), values.bootstrapping(tokens(250))));

        assertPending(follower, 150, JOINER);
        assertPending(follower, 250, JOINER);
        assertPending(follower, 300);
        assertNatural(follower, 150, NODE2, NODE3);

        follower.apply(JOINER, 1, withStatus(new EnumMap<>(ApplicationState.class), tokens(250), values.normal(tokens(250))));

        assertPending(follower, 150);
        assertNatural(follower, 150, NODE2, JOINER);
        assertNatural(follower, 250, JOINER, NODE3);
    }

    @Test
    public void testRemoval()
    {
        GossipFollower follower = ring();
        alive.remove(NODE4);

        VersionedValue coordinator = values.removalCoordinator(hostIds.get(NODE2));
        Map<ApplicationState, VersionedValue> removing = withStatus(identity(NODE4), tokens(400), values.removingNonlocal(hostIds.get(NODE4)));
        removing.put(ApplicationState.REMOVAL_COORDINATOR, coordinator);
        follower.apply(NODE4, 2, removing);

        assertPending(follower, 250, NODE1);
        assertPending(follower, 350, NODE2);
        assertEquals(1, follower.removals().size());
        GossipFollower.Removal removal = follower.removals().get(0);
        assertEquals(NODE4, removal.removed);
        assertEquals(NODE2, removal.coordinator);
        Set<String> gained = new HashSet<>();
        for (Map.Entry<Replica, Replica> entry : removal.changedReplicas.get(KEYSPACE).flattenEntries())
            gained.add(entry.getKey().range() + "->" + entry.getValue().endpoint());
        assertEquals(ImmutableSet.of(new Range<>(token(200), token(300)) + "->" + NODE1,
                                     new Range<>(token(300), token(400)) + "->" + NODE2),
                     gained);

        Map<ApplicationState, VersionedValue> removed = withStatus(identity(NODE4), tokens(400), values.removedNonlocal(hostIds.get(NODE4), Long.MAX_VALUE));
        removed.put(ApplicationState.REMOVAL_COORDINATOR, coordinator);
        follower.apply(NODE4, 3, removed);

        assertPending(follower, 250);
        assertNatural(follower, 250, NODE3, NODE1);
        assertNatural(follower, 350, NODE1, NODE2);
    }

    @Test
    public void testNewNodeTakingAllVnodeTokensRemovesOldOwner()
    {
        GossipFollower follower = ring();
        Set<Token> tokens = new HashSet<>();
        for (int i = 0; i < 8; i++)
            tokens.add(token(1000 + 10 * i));
        follower.apply(OLD_OWNER, 1, withStatus(identity(OLD_OWNER), tokens, values.normal(tokens)));
        assertEquals(tokens, new HashSet<>(follower.tokenMetadata().getTokens(OLD_OWNER)));

        // a node that started later announces the same tokens, without replacing the old owner
        follower.apply(NEW_OWNER, 2, withStatus(identity(NEW_OWNER), tokens, values.normal(tokens)));

        assertEquals(tokens, new HashSet<>(follower.tokenMetadata().getTokens(NEW_OWNER)));
        // the old owner is removed, not only left without tokens
        assertNull(follower.tokenMetadata().getHostId(OLD_OWNER));
        assertFalse(follower.tokenMetadata().getAllEndpoints().contains(OLD_OWNER));
    }

    /** Four nodes at tokens 100 to 400 and a SimpleStrategy keyspace with two replicas. */
    private GossipFollower ring()
    {
        GossipFollower follower = new GossipFollower(NODE1, Murmur3Partitioner.instance, alive::contains);
        follower.setKeyspace(KEYSPACE, ReplicationParams.simple(2));
        InetAddressAndPort[] nodes = { NODE1, NODE2, NODE3, NODE4 };
        for (int i = 0; i < nodes.length; i++)
        {
            Collection<Token> tokens = tokens(100 * (i + 1));
            follower.apply(nodes[i], 1, withStatus(identity(nodes[i]), tokens, values.normal(tokens)));
            alive.add(nodes[i]);
        }
        return follower;
    }

    private Map<ApplicationState, VersionedValue> identity(InetAddressAndPort endpoint)
    {
        Map<ApplicationState, VersionedValue> states = new EnumMap<>(ApplicationState.class);
        states.put(ApplicationState.DC, values.datacenter("dc1"));
        states.put(ApplicationState.RACK, values.rack("rack1"));
        states.put(ApplicationState.HOST_ID, values.hostId(hostIds.get(endpoint)));
        return states;
    }

    private static Map<ApplicationState, VersionedValue> withStatus(Map<ApplicationState, VersionedValue> states, Collection<Token> tokens, VersionedValue status)
    {
        if (tokens != null)
            states.put(ApplicationState.TOKENS, values.tokens(tokens));
        states.put(ApplicationState.STATUS_WITH_PORT, status);
        states.put(ApplicationState.STATUS, status);
        return states;
    }

    private static void assertNatural(GossipFollower follower, long token, InetAddressAndPort... expected)
    {
        assertEquals(ImmutableSet.copyOf(expected), follower.naturalReplicas(KEYSPACE, token(token)).endpoints());
    }

    private static void assertPending(GossipFollower follower, long token, InetAddressAndPort... expected)
    {
        EndpointsForToken pending = follower.pendingReplicas(KEYSPACE, token(token));
        assertEquals(ImmutableSet.copyOf(expected), pending.endpoints());
        for (Replica replica : pending)
            assertTrue(replica.isFull());
    }

    private static Collection<Token> tokens(long token)
    {
        return Collections.singleton(token(token));
    }

    private static Token token(long token)
    {
        return new Murmur3Partitioner.LongToken(token);
    }

    private static InetAddressAndPort peer(int addressSuffix)
    {
        try
        {
            return InetAddressAndPort.getByAddress(new byte[]{ 127, 0, 0, (byte) addressSuffix });
        }
        catch (UnknownHostException e)
        {
            throw new RuntimeException(e);
        }
    }
}
