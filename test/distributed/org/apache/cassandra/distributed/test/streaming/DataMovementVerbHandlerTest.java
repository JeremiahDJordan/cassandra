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

package org.apache.cassandra.distributed.test.streaming;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.Feature;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.locator.EndpointsByReplica;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.ReplicationParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.streaming.DataMovement;
import org.apache.cassandra.streaming.DataMovementVerbHandler;
import org.apache.cassandra.streaming.StreamManager;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.ownership.MovementMap;
import org.apache.cassandra.utils.FBUtilities;

import static org.apache.cassandra.distributed.impl.Instance.deserializeMessage;
import static org.assertj.core.api.Assertions.assertThat;

@RequiresClusterMetadataService
public class DataMovementVerbHandlerTest extends TestBaseImpl
{
    @BeforeClass
    public static void setup()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testRangeWithoutLiveSource() throws IOException
    {
        try (Cluster cluster = init(builder().withNodes(3)
                                             .withConfig(c -> c.with(Feature.NETWORK, Feature.GOSSIP))
                                             .start()))
        {
            List<Boolean> statuses = new CopyOnWriteArrayList<>();
            cluster.filters().outbound().verbs(Verb.DATA_MOVEMENT_EXECUTED_REQ.id).from(1).messagesMatching((from, to, message) -> {
                statuses.add(((DataMovement.Status) deserializeMessage(message).payload).success);
                return true;
            }).drop();
            ClusterUtils.stopUnchecked(cluster.get(3));
            ClusterUtils.awaitRingStatus(cluster.get(1), cluster.get(3), "Down");

            cluster.get(1).runOnInstance(() -> {
                ClusterMetadata metadata = ClusterMetadata.current();
                InetAddressAndPort coordinator = metadata.directory.endpoint(new NodeId(2));
                InetAddressAndPort source = metadata.directory.endpoint(new NodeId(3));
                Range<Token> unsourced = new Range<>(new LongToken(0), new LongToken(100));
                Range<Token> sourced = new Range<>(new LongToken(100), new LongToken(200));
                EndpointsByReplica.Builder movements = new EndpointsByReplica.Builder();
                movements.put(Replica.fullReplica(FBUtilities.getBroadcastAddressAndPort(), unsourced), Replica.fullReplica(source, unsourced));
                movements.put(Replica.fullReplica(FBUtilities.getBroadcastAddressAndPort(), sourced), Replica.fullReplica(coordinator, sourced));
                ReplicationParams params = Schema.instance.getKeyspaceMetadata(KEYSPACE).params.replication;
                DataMovement movement = new DataMovement("test",
                                                         StreamOperation.RESTORE_REPLICA_COUNT.name(),
                                                         MovementMap.builder().put(params, movements.build()).build());
                try
                {
                    DataMovementVerbHandler.instance.doVerb(Message.builder(Verb.INITIATE_DATA_MOVEMENTS_REQ, movement).from(coordinator).build());
                }
                catch (IOException e)
                {
                    throw new UncheckedIOException(e);
                }
            });

            assertThat(statuses).containsExactly(false);
            assertThat(cluster.get(1).callOnInstance(() -> StreamManager.instance.getStreamingStates().isEmpty())).isTrue();
        }
    }
}
