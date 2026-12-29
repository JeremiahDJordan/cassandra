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
import java.util.UUID;
import java.util.stream.Collectors;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.commitlog.CommitLogDescriptor;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.locator.RangesAtEndpoint;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaTransformation;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.streaming.StreamOperation;
import org.apache.cassandra.streaming.StreamPlan;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.impl.DistributedTestSnitch.toCassandraInetAddressAndPort;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.shared.FutureUtils.waitOn;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Nodes in storage_compatibility_mode CASSANDRA_4 and NONE in one JVM each use the messaging version and sstables of
 * their mode.
 */
public class Cassandra4ModeTest extends TestBaseImpl
{
    private static final String CREATE_KEYSPACE = "CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}";

    private static SecurityManager originalSecurityManager;

    @BeforeClass
    public static void beforeClass() throws Throwable
    {
        TestBaseImpl.beforeClass();

        originalSecurityManager = System.getSecurityManager();
        // a refused start exits, which the test asserts
        ClusterUtils.preventSystemExit();
    }

    @AfterClass
    public static void afterClass()
    {
        System.setSecurityManager(originalSecurityManager);
    }

    @Test
    public void testVersionsAndSSTablesPerNode() throws Throwable
    {
        try (Cluster cluster = Cluster.build(2)
                                      .withConfig(config -> config.set("storage_compatibility_mode", config.num() == 1 ? "CASSANDRA_4" : "NONE"))
                                      .start())
        {
            assertThat(versions(cluster.get(1))).containsExactly(MessagingService.VERSION_40, 7);
            assertThat(versions(cluster.get(2))).containsExactly(MessagingService.VERSION_DS_12, MessagingService.VERSION_DS_12);

            for (IInvokableInstance instance : cluster)
            {
                instance.schemaChangeInternal(withKeyspace(CREATE_KEYSPACE));
                instance.schemaChangeInternal(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));
                for (int i = 0; i < 2; i++)
                {
                    instance.executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (?, ?)"), i, i);
                    instance.flush(KEYSPACE);
                }
            }
            assertThat(sstables(cluster.get(1))).containsExactly("big-nb-sequence", "big-nb-sequence");
            assertThat(sstables(cluster.get(2))).containsOnly("bti-cc-uuid");

            for (IInvokableInstance instance : cluster)
                instance.forceCompact(KEYSPACE, "tbl");
            assertThat(sstables(cluster.get(1))).containsExactly("big-nb-sequence");
            assertThat(sstables(cluster.get(2))).containsExactly("bti-cc-uuid");
        }
    }

    @Test
    public void testSASIIndexesRefused() throws Throwable
    {
        try (Cluster cluster = Cluster.build(1)
                                      .withConfig(config -> config.set("storage_compatibility_mode", "CASSANDRA_4")
                                                                  .set("enable_sasi_indexes", true)
                                                                  // shut down by close() after the refused start
                                                                  .set(Constants.KEY_DTEST_API_STARTUP_FAILURE_AS_SHUTDOWN, false))
                                      .start())
        {
            cluster.get(1).schemaChangeInternal(withKeyspace(CREATE_KEYSPACE));
            cluster.get(1).schemaChangeInternal(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int)"));
            // installed as a schema pull would, without the checks of CREATE INDEX
            String createIndex = withKeyspace("CREATE CUSTOM INDEX v_sasi ON %s.tbl (v) USING 'org.apache.cassandra.index.sasi.SASIIndex'");
            cluster.get(1).runOnInstance(() -> Schema.instance.transform((SchemaTransformation) QueryProcessor.getStatement(createIndex, ClientState.forInternalCalls()), true));

            waitOn(cluster.get(1).shutdown());
            assertThatThrownBy(() -> cluster.get(1).startup())
            .hasStackTraceContaining("storage_compatibility_mode CASSANDRA_4 doesn't support SASI indexes, as this node doesn't update them on writes; " +
                                     "drop them on the Apache Cassandra 4.0 nodes first: " +
                                     KEYSPACE + ".v_sasi");
        }
    }

    @Test
    public void testStreamsFromNodeInUpgrading() throws Throwable
    {
        try (Cluster cluster = Cluster.build(2)
                                      .withConfig(config -> config.with(NETWORK, GOSSIP).set("storage_compatibility_mode", "CASSANDRA_4"))
                                      .start())
        {
            waitOn(cluster.get(2).shutdown());
            cluster.get(2).config().set("storage_compatibility_mode", "UPGRADING");
            cluster.get(2).startup();

            UUID id = UUID.randomUUID();
            for (IInvokableInstance instance : cluster)
            {
                instance.schemaChangeInternal(withKeyspace(CREATE_KEYSPACE));
                instance.schemaChangeInternal(withKeyspace("CREATE TABLE %s.tbl (pk int PRIMARY KEY, v int) WITH id = " + id));
            }
            cluster.get(2).executeInternal(withKeyspace("INSERT INTO %s.tbl (pk, v) VALUES (1, 1)"));
            cluster.get(2).flush(KEYSPACE);

            // whole sstables, then by partitions
            InetSocketAddress target = cluster.get(1).broadcastAddress();
            for (boolean entireSSTables : new boolean[]{ true, false })
            {
                cluster.get(2).runOnInstance(() -> DatabaseDescriptor.getRawConfig().stream_entire_sstables = entireSSTables);
                streamAll(cluster.get(2), target);
                assertThat(sstables(cluster.get(1))).containsExactly("big-nb-sequence");
                assertRows(cluster.get(1).executeInternal(withKeyspace("SELECT pk, v FROM %s.tbl")), row(1, 1));
                cluster.get(1).runOnInstance(() -> ColumnFamilyStore.getIfExists(KEYSPACE, "tbl").truncateBlocking());
            }
        }
    }

    private static void streamAll(IInvokableInstance source, InetSocketAddress target)
    {
        source.runOnInstance(() -> {
            Token minimum = DatabaseDescriptor.getPartitioner().getMinimumToken();
            RangesAtEndpoint ranges = RangesAtEndpoint.toDummyList(Collections.singleton(new Range<>(minimum, minimum)));
            try
            {
                new StreamPlan(StreamOperation.OTHER).transferRanges(toCassandraInetAddressAndPort(target), KEYSPACE, ranges, "tbl").execute().get();
            }
            catch (Exception e)
            {
                throw new RuntimeException(e);
            }
        });
    }

    private static int[] versions(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> new int[]{ MessagingService.current_version, CommitLogDescriptor.CURRENT_VERSION });
    }

    private static List<String> sstables(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> ColumnFamilyStore.getIfExists(KEYSPACE, "tbl")
                                                              .getLiveSSTables()
                                                              .stream()
                                                              .map(sstable -> sstable.descriptor.formatType.name + '-' + sstable.descriptor.version + '-' +
                                                                              (sstable.descriptor.id instanceof SequenceBasedSSTableId ? "sequence" : "uuid"))
                                                              .collect(Collectors.toList()));
    }
}
