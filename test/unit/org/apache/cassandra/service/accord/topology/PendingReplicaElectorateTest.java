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

package org.apache.cassandra.service.accord.topology;

import java.util.Collections;

import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import accord.local.Node;
import accord.topology.Shard;
import accord.topology.Topology;
import accord.utils.SortedArrays.SortedArrayList;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Tables;
import org.apache.cassandra.service.accord.topology.AccordNodeInfos.AccordNodeInfo.Delta;
import org.apache.cassandra.service.accord.topology.AccordNodeInfos.Status;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.serialization.Version;
import org.apache.cassandra.tcm.transformations.AccordChangeNodeInfo;
import org.apache.cassandra.tcm.transformations.CancelInProgressSequence;

import static org.apache.cassandra.cql3.statements.schema.CreateTableStatement.parse;
import static org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper.addr;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * A replica that an operation has added has no vote on the fast path until it serves reads
 */
public class PendingReplicaElectorateTest
{
    @BeforeClass
    public static void beforeClass()
    {
        ServerTestUtils.daemonInitialization();
        DatabaseDescriptor.setPartitionerUnsafe(Murmur3Partitioner.instance);
        ServerTestUtils.prepareServerNoRegister();
    }

    @Before
    public void before()
    {
        ServerTestUtils.resetCMS();
    }

    @Test
    public void testJoin() throws Throwable
    {
        Topology before = start(3, 4);
        ClusterMetadataTestHelper.register(5);
        ClusterMetadataTestHelper.JoinProcess join = ClusterMetadataTestHelper.lazyJoin(5, 1500);
        join.prepareJoin().startJoin();
        assertElectorate(before, true);
        join.midJoin();
        assertElectorate(before, false);
        join.finishJoin();
        assertElectorate(topology(), false);
    }

    @Test
    public void testReplace() throws Throwable
    {
        Topology before = start(3, 4);
        ClusterMetadataTestHelper.register(5);
        ClusterMetadataTestHelper.ReplaceProcess replace = ClusterMetadataTestHelper.lazyReplace(2, 5);
        replace.prepareReplace().startReplace();
        assertElectorate(before, true);
        replace.midReplace();
        assertElectorate(before, false);
    }

    @Test
    public void testLeave() throws Throwable
    {
        Topology before = start(3, 5);
        ClusterMetadataTestHelper.LeaveProcess leave = ClusterMetadataTestHelper.lazyLeave(2);
        leave.prepareLeave().startLeave();
        assertElectorate(before, true);
        leave.midLeave();
        assertElectorate(before, false);
    }

    @Test
    public void testMove() throws Throwable
    {
        Topology before = start(3, 5);
        ClusterMetadataTestHelper.MoveProcess move = ClusterMetadataTestHelper.lazyMove(addr(1), Collections.singleton(token(3500)));
        move.prepareMove().startMove();
        assertElectorate(before, true);
        move.midMove();
        assertElectorate(before, false);
    }

    @Test
    public void testCancelledMove() throws Throwable
    {
        Topology before = start(3, 5);
        ClusterMetadataTestHelper.lazyMove(addr(1), Collections.singleton(token(3500))).prepareMove().startMove();
        ClusterMetadataTestHelper.commit(new CancelInProgressSequence(ClusterMetadata.current().directory.peerId(addr(1))));
        Topology after = topology();
        assertEquals(before.ranges(), after.ranges());
        for (Shard shard : after.shards())
        {
            assertEquals(3, shard.rf());
            assertTrue(shard.notInFastPath.isEmpty());
        }
    }

    /**
     * With one replica the electorate would be smaller than the slow quorum
     */
    @Test
    public void testJoinWithOneReplica() throws Throwable
    {
        Topology before = start(1, 2);
        ClusterMetadataTestHelper.register(3);
        ClusterMetadataTestHelper.lazyJoin(3, 500).prepareJoin().startJoin();
        assertElectorate(before, false);
    }

    /**
     * A node without this rule can have calculated the electorate of the epoch, also one with the same release version
     */
    @Test
    public void testJoinWithOlderVersionInCluster() throws Throwable
    {
        Topology before = start(3, 4);
        ClusterMetadataTestHelper.register(addr(5), "dc0", "rack0", new NodeVersion(NodeVersion.CURRENT.cassandraVersion, Version.V10));
        ClusterMetadataTestHelper.lazyJoin(5, 1500).prepareJoin().startJoin();
        assertElectorate(before, false);
    }

    @Test
    public void testJoinWithFirstVersionOfTheRuleInCluster() throws Throwable
    {
        Topology before = start(3, 4);
        ClusterMetadataTestHelper.register(addr(5), "dc0", "rack0", new NodeVersion(NodeVersion.CURRENT.cassandraVersion, Version.V128));
        ClusterMetadataTestHelper.lazyJoin(5, 1500).prepareJoin().startJoin();
        assertElectorate(before, true);
    }

    /**
     * The established replica that is down has a vote then, and not the pending one
     */
    @Test
    public void testUpWithUnavailableReplica() throws Throwable
    {
        Topology before = start(3, 4, "'up'");
        markDown(1);
        ClusterMetadataTestHelper.register(5);
        ClusterMetadataTestHelper.lazyJoin(5, 1500).prepareJoin().startJoin();
        int withPending = 0;
        for (Shard shard : topology().shards())
        {
            if (shard.rf() == 3)
                continue;
            withPending++;
            assertEquals(shard.toString(), addedTo(shard, before), shard.notInFastPath);
        }
        assertTrue(withPending > 0);
    }

    /**
     * Four of six replicas need a vote, although three were asked for
     */
    @Test
    public void testSizeWithUnavailableReplica() throws Throwable
    {
        start(5, 6, "{'size': '3'}");
        markDown(1);
        ClusterMetadataTestHelper.register(7);
        ClusterMetadataTestHelper.lazyJoin(7, 1500).prepareJoin().startJoin();
        int withPendingAndDown = 0;
        for (Shard shard : topology().shards())
        {
            if (shard.rf() == 5 || !shard.contains(id(1)))
                continue;
            withPendingAndDown++;
            assertEquals(shard.toString(), 4, shard.fastPathElectorateSize);
            assertTrue(shard.toString(), shard.notInFastPath.contains(id(1)));
        }
        assertTrue(withPendingAndDown > 0);
    }

    private static void markDown(int node) throws Exception
    {
        ClusterMetadataTestHelper.commit(new AccordChangeNodeInfo(id(node), Delta.status(Status.MAYBE_DOWN), 1));
        assertEquals(SortedArrayList.ofSorted(id(node)), ClusterMetadata.current().accordNodeInfos.excludedFromFastQuorum());
    }

    private static Node.Id id(int node)
    {
        return AccordTopology.tcmIdToAccord(ClusterMetadata.current().directory.peerId(addr(node)));
    }

    private static Topology start(int replicationFactor, int nodes) throws Throwable
    {
        return start(replicationFactor, nodes, "'simple'");
    }

    private static Topology start(int replicationFactor, int nodes, String fastPath) throws Throwable
    {
        for (int i = 1; i <= nodes; i++)
        {
            ClusterMetadataTestHelper.register(i);
            ClusterMetadataTestHelper.join(i, i * 1000L);
        }
        ClusterMetadataTestHelper.addOrUpdateKeyspace(KeyspaceMetadata.create("ks", KeyspaceParams.simple(replicationFactor),
                                                                              Tables.of(parse("CREATE TABLE tbl (k int PRIMARY KEY) WITH transactional_mode='full' AND fast_path=" + fastPath, "ks").build())));
        return topology();
    }

    private static Topology topology()
    {
        return AccordTopology.createAccordTopology(ClusterMetadata.current());
    }

    /**
     * Checks that some ranges have an additional replica, and whether exactly these replicas aren't in the electorate
     */
    private static void assertElectorate(Topology before, boolean withoutAdded)
    {
        int added = 0;
        for (Shard shard : topology().shards())
        {
            SortedArrayList<Node.Id> addedToShard = addedTo(shard, before);
            added += addedToShard.size();
            assertEquals(shard.toString(), withoutAdded ? addedToShard : SortedArrayList.<Node.Id>ofSorted(), shard.notInFastPath);
        }
        if (withoutAdded)
            assertTrue(added > 0);
    }

    private static SortedArrayList<Node.Id> addedTo(Shard shard, Topology before)
    {
        SortedArrayList<Node.Id> added = shard.nodes;
        for (Shard earlier : before.shards())
        {
            if (earlier.range.compareIntersecting(shard.range) == 0)
                added = added.without(earlier.nodes);
        }
        return added;
    }

    private static Token token(long token)
    {
        return new Murmur3Partitioner.LongToken(token);
    }
}
