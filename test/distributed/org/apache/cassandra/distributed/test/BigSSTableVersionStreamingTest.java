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

package org.apache.cassandra.distributed.test;

import java.net.InetSocketAddress;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.NodeToolResult;
import org.apache.cassandra.distributed.test.sai.SAIUtil;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.RangesAtEndpoint;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamPlan;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A big "pa" sstable, which UPGRADING and NONE write, streamed to a node in a mode that writes an earlier version.
 */
public class BigSSTableVersionStreamingTest extends TestBaseImpl
{
    private static final String NEWER_VERSIONS_WARNING = "sstables of versions newer than a release of storage_compatibility_mode";

    /**
     * A node in HCD_2 streams a "pa" sstable it reads by partitions, so the receiver writes "oa", which DataStax 5.0
     * reads, and starts again without the warning about newer versions.
     */
    @Test
    public void testNewerSSTableStreamedByPartitions() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(GOSSIP, NETWORK)
                                                                       .set("storage_compatibility_mode", StorageCompatibilityMode.HCD_2.toString())
                                                                       .set("sstable", Map.of("selected_format", "big")))
                                           .start()))
        {
            IInvokableInstance sender = cluster.get(1);
            IInvokableInstance receiver = cluster.get(2);
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));

            restart(sender, StorageCompatibilityMode.NONE);
            sender.executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (1, 1)"));
            sender.flush(KEYSPACE);
            assertThat(liveVersions(sender)).containsExactly("big-pa");
            restart(sender, StorageCompatibilityMode.HCD_2);
            assertThat(liveVersions(sender)).containsExactly("big-pa");

            NodeToolResult repair = sender.nodetoolResult("repair", "--full", KEYSPACE, "tbl");
            repair.asserts().success();
            assertThat(liveVersions(receiver)).containsExactly("big-oa");

            long mark = receiver.logs().mark();
            restart(receiver, StorageCompatibilityMode.HCD_2);
            assertThat(receiver.logs().grep(mark, NEWER_VERSIONS_WARNING).getResult()).isEmpty();
            assertRows(receiver.executeInternal(withKeyspace("SELECT pk, v FROM %s.tbl")), row(1, 1));
        }
    }

    /**
     * A node in NONE streams a "pa" sstable by partitions to a peer of the Apache Cassandra 5.0 messaging version, which
     * doesn't read it entire, here a node in CASSANDRA_5, which would refuse it entire.
     */
    @Test
    public void testNewerSSTableToPeerBelowVersion60ByPartitions() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withInstanceInitializer(SAIUtil.pinMessagingVersion(MessagingService.VERSION_50, 2))
                                           .withConfig(config -> config.with(GOSSIP, NETWORK)
                                                                       .set("storage_compatibility_mode", config.num() == 1
                                                                                                          ? StorageCompatibilityMode.NONE.toString()
                                                                                                          : StorageCompatibilityMode.CASSANDRA_5.toString())
                                                                       .set("sstable", Map.of("selected_format", "big")))
                                           .start()))
        {
            IInvokableInstance sender = cluster.get(1);
            IInvokableInstance receiver = cluster.get(2);
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));

            sender.executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (1, 1)"));
            sender.flush(KEYSPACE);
            assertThat(liveVersions(sender)).containsExactly("big-pa");

            InetSocketAddress to = receiver.broadcastAddress();
            sender.runOnInstance(() -> {
                Token min = DatabaseDescriptor.getPartitioner().getMinimumToken();
                RangesAtEndpoint ranges = RangesAtEndpoint.toDummyList(Collections.singleton(new Range<>(min, min)));
                FBUtilities.waitOnFuture(new StreamPlan(StreamOperation.OTHER).transferRanges(InetAddressAndPort.getByAddress(to), KEYSPACE, ranges, "tbl")
                                                                              .execute());
            });
            assertThat(liveVersions(receiver)).containsExactly("big-oa");
            assertRows(receiver.executeInternal(withKeyspace("SELECT pk, v FROM %s.tbl")), row(1, 1));
        }
    }

    /**
     * A node in CASSANDRA_5, which doesn't read "pa", refuses an entire "pa" sstable streamed from a node in NONE, so
     * the transfer fails and the node starts again.
     */
    @Test
    public void testNewerEntireSSTableRefusedByReceiver() throws Exception
    {
        try (Cluster cluster = init(Cluster.build(2)
                                           .withConfig(config -> config.with(GOSSIP, NETWORK)
                                                                       .set("storage_compatibility_mode", config.num() == 1
                                                                                                          ? StorageCompatibilityMode.NONE.toString()
                                                                                                          : StorageCompatibilityMode.CASSANDRA_5.toString())
                                                                       .set("sstable", Map.of("selected_format", "big")))
                                           .start()))
        {
            IInvokableInstance sender = cluster.get(1);
            IInvokableInstance receiver = cluster.get(2);
            cluster.schemaChange(withKeyspace("CREATE KEYSPACE IF NOT EXISTS %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}"));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));

            sender.executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (1, 1)"));
            sender.flush(KEYSPACE);
            assertThat(liveVersions(sender)).containsExactly("big-pa");

            long mark = receiver.logs().mark();
            sender.nodetoolResult("repair", "--full", KEYSPACE, "tbl").asserts().failure();
            assertThat(receiver.logs().grep(mark, "Refused an entire sstable of version pa").getResult()).isNotEmpty();
            assertThat(liveVersions(receiver)).isEmpty();

            restart(receiver, StorageCompatibilityMode.CASSANDRA_5);
            assertThat(liveVersions(receiver)).isEmpty();
        }
    }

    private static void restart(IInvokableInstance node, StorageCompatibilityMode mode) throws Exception
    {
        node.shutdown().get();
        node.config().set("storage_compatibility_mode", mode.toString());
        node.startup();
    }

    private static List<String> liveVersions(IInvokableInstance node)
    {
        return node.callOnInstance(() -> Keyspace.open(KEYSPACE)
                                                 .getColumnFamilyStore("tbl")
                                                 .getLiveSSTables()
                                                 .stream()
                                                 .map(sstable -> sstable.descriptor.version.toFormatAndVersionString())
                                                 .collect(Collectors.toList()));
    }
}
