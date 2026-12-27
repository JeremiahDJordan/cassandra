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

package org.apache.cassandra.distributed.test.log;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import org.apache.commons.io.FileUtils;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.Constants;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.distributed.test.RequiresClusterMetadataService;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.io.util.FileOutputStreamPlus;
import org.apache.cassandra.io.util.PathUtils;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.service.accord.AccordService;
import org.apache.cassandra.tcm.CMSOperations;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.serialization.VerboseMetadataSerializer;
import org.apache.cassandra.tools.ToolRunner;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.shared.ClusterUtils.start;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.psjava.util.AssertStatus.assertTrue;

@RequiresClusterMetadataService
public class BootWithMetadataTest extends TestBaseImpl
{
    @Test
    public void resetTest() throws IOException, ExecutionException, InterruptedException
    {
        try (Cluster cluster = init(builder().withNodes(3)
                                             // Accord tracks epochs, and if the expose no longer exist it is not able to process anything, causing it to crash...
                                             .withConfig(c -> c.set("accord.enabled", false))
                                             .start()))
        {
            long epoch = 0;
            for (int i = 0; i < 10; i++)
            {
                cluster.schemaChange(withKeyspace("create table %s.x" + i + " (id int primary key)"));
                // later we reset to `epoch` - only tables x0 .. x5 should exist
                if (i == 5)
                    epoch = cluster.get(1).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
            }

            long resetEpoch = epoch;
            String filename = cluster.get(1).callOnInstance(() -> {
                try
                {
                    return CMSOperations.instance.dumpClusterMetadata(resetEpoch, 1000, "V2");
                }
                catch (IOException e)
                {
                    throw new RuntimeException(e);
                }
            });
            cluster.get(1).shutdown().get();

            start(cluster.get(1), (props) -> props.set(CassandraRelevantProperties.TCM_UNSAFE_BOOT_WITH_CLUSTERMETADATA, filename));

            cluster.schemaChange(withKeyspace("create table %s.yy (id int primary key)"));
            cluster.forEach(() -> {
                assertEquals(1, ClusterMetadata.current().fullCMSMembers().size());
                assertTrue(ClusterMetadata.current().fullCMSMembers().contains(InetAddressAndPort.getByNameUnchecked("127.0.0.1")));
                Keyspace ks = Keyspace.open(KEYSPACE);
                assertEquals(7, ks.getColumnFamilyStores().size());
                for (int i = 0; i < 6; i++)
                    assertTrue(ks.getColumnFamilyStore("x"+i) != null); // getColumnFamilyStore throws
                assertTrue(ks.getColumnFamilyStore("yy") != null);
            });
        }
    }

    @Test
    public void newCMSTest() throws IOException, ExecutionException, InterruptedException
    {
        try (Cluster cluster = init(builder().withNodes(4)
                                             // Accord tracks epochs, and if the expose no longer exist it is not able to process anything, causing it to crash...
                                             .withConfig(c -> c.set("accord.enabled", false))
                                             .start()))
        {
            for (int i = 0; i < 10; i++)
                cluster.schemaChange(withKeyspace("create table %s.x" + i + " (id int primary key)"));

            String filename = cluster.get(1).callOnInstance(() -> {
                try
                {
                    ClusterMetadata metadata = ClusterMetadata.current();
                    NodeId oldCMS = metadata.directory.peerId(InetAddressAndPort.getByNameUnchecked("127.0.0.1"));
                    NodeId newCMS = metadata.directory.peerId(InetAddressAndPort.getByNameUnchecked("127.0.0.2"));
                    ClusterMetadata.Transformer transformer = metadata.transformer();
                    transformer.leaveCMS(oldCMS).startJoiningCMS(newCMS).finishJoiningCMS(newCMS);
                    ClusterMetadata toDump = transformer.build().metadata.forceEpoch(Epoch.create(1000));
                    Path p = Files.createTempFile("clustermetadata", "dump");
                    try (FileOutputStreamPlus out = new FileOutputStreamPlus(p))
                    {
                        VerboseMetadataSerializer.serialize(ClusterMetadata.serializer, toDump, out, NodeVersion.CURRENT_METADATA_VERSION);
                    }
                    return p.toString();
                }
                catch (IOException e)
                {
                    throw new RuntimeException(e);
                }
            });
            cluster.get(1).shutdown().get();
            cluster.get(2).shutdown().get();
            start(cluster.get(2), (props) -> props.set(CassandraRelevantProperties.TCM_UNSAFE_BOOT_WITH_CLUSTERMETADATA, filename));
            for (int i = 2; i <= 4; i++)
                cluster.get(i).runOnInstance(() -> {
                    assertEquals(1, ClusterMetadata.current().fullCMSMembers().size());
                    assertTrue(ClusterMetadata.current().fullCMSMembers().contains(InetAddressAndPort.getByNameUnchecked("127.0.0.2")));
                });

            cluster.coordinator(3).execute(withKeyspace("create table %s.yy (id int primary key)"), ConsistencyLevel.ONE);
        }
    }

    /**
     * The other nodes learn of the new CMS although no member of the old one ever comes back
     */
    @Test
    public void newCMSWithoutOldMembersTest() throws Exception
    {
        try (Cluster cluster = init(builder().withNodes(3)
                                             .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                               .set("accord.enabled", false)
                                                               // the start of the test framework waits for the old CMS
                                                               .set(Constants.KEY_DTEST_FULL_STARTUP, true))
                                             .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY)"));
            String filename = dump(cluster.get(2));
            String resetFilename = filename + ".reset";
            String address = cluster.get(2).config().broadcastAddress().getHostString() + ':' + cluster.get(2).config().broadcastAddress().getPort();
            ToolRunner.invoke("tools/bin/cmsofflinetool", "resetcms", "-f", filename, "-ip", address, "-o", resetFilename)
                      .assertOnExitCode();
            for (int i = 3; i >= 1; i--)
                cluster.get(i).shutdown().get();

            startAll(cluster, resetFilename, 3);
            for (int i = 2; i <= 3; i++)
            {
                cluster.get(i).runOnInstance(() -> assertEquals(Collections.singleton(InetAddressAndPort.getByNameUnchecked("127.0.0.2")),
                                                                ClusterMetadata.current().fullCMSMembers()));
                cluster.get(i).schemaChangeInternal(withKeyspace("CREATE TABLE %s.t" + i + " (k int PRIMARY KEY)"));
            }
        }
    }

    /**
     * The node says that Accord doesn't follow the cluster metadata if it keeps its state
     */
    @Test
    public void bootWithAccordStateWarnsTest() throws Exception
    {
        try (Cluster cluster = init(builder().withNodes(1)
                                             .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                               .set("accord.enabled", true)
                                                               .set("accord.catchup_on_start_fail_latency", "5s"))
                                             .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'"));
            String filename = dump(cluster.get(1));
            long mark = cluster.get(1).logs().mark();
            cluster.get(1).shutdown().get();
            start(cluster.get(1), (props) -> props.set(CassandraRelevantProperties.TCM_UNSAFE_BOOT_WITH_CLUSTERMETADATA, filename));
            assertFalse(cluster.get(1).logs().grep(mark, "After this start, Accord doesn't follow changes").getResult().isEmpty());
        }
    }

    /**
     * The recovery with Accord tables as documented, in which another node becomes the only member of the CMS
     */
    @Test
    public void newCMSWithAccordTableTest() throws Exception
    {
        try (Cluster cluster = init(builder().withNodes(3)
                                             .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                               .set("accord.enabled", true)
                                                               .set("accord.catchup_on_start_fail_latency", "20s")
                                                               .set("accord.journal.stop_marker_failure_policy", "ALLOW_UNSAFE_STARTUP"))
                                             .start()))
        {
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'"));
            // a node that keeps its state asks for each epoch between its own and those of the file, and logs each failure
            String filename = dump(cluster.get(2), 10);
            int nodeId = cluster.get(2).callOnInstance(() -> ClusterMetadata.current().myNodeId().id());
            String resetFilename = filename + ".reset";
            ToolRunner.invoke("tools/bin/cmsofflinetool", "resetcms", "-f", filename, "-id", String.valueOf(nodeId), "-o", resetFilename)
                      .assertOnExitCode();
            for (int k = 0; k < 20; k++)
                cluster.coordinator(1).execute(withKeyspace("INSERT INTO %s.t (k, v) VALUES (?, ?)"), ConsistencyLevel.ALL, k, k);

            // the journal of Accord has the only copy of the writes that weren't flushed
            cluster.forEach(i -> i.runOnInstance(() -> assertTrue(Keyspace.open(KEYSPACE).getColumnFamilyStore("t").getLiveSSTables().isEmpty())));
            for (int i = 1; i <= 3; i++)
                kill(cluster.get(i));

            startAll(cluster, resetFilename, 1, 3);
            for (int k = 0; k < 20; k++)
                assertRows(cluster.coordinator(1 + k % 3).execute(withKeyspace("SELECT k, v FROM %s.t WHERE k = ?"), ConsistencyLevel.SERIAL, k), row(k, k));

            for (int i = 1; i <= 3; i++)
                restartUntilCaughtUp(cluster.get(i));

            long mark = cluster.get(3).logs().mark();
            for (int i = 1; i <= 3; i++)
                cluster.get(i).shutdown().get();
            for (int i = 1; i <= 2; i++)
                removeAccordState(cluster.get(i));
            startAll(cluster, null, 1);
            // A node that kept its state says so. It has other epochs than the other nodes, so requests between them would fail.
            int[] requests = Arrays.stream(Verb.values())
                                   .filter(verb -> verb.name().startsWith("ACCORD_") && !verb.name().startsWith("ACCORD_FETCH_TOPOLOGY"))
                                   .mapToInt(verb -> verb.id)
                                   .toArray();
            cluster.filters().verbs(requests).from(3).drop();
            cluster.filters().verbs(requests).to(3).drop();
            cluster.get(3).startup();
            assertFalse(cluster.get(3).logs().grep(mark, "If it was removed on all other nodes, it has to be removed on this one too").getResult().isEmpty());
            cluster.get(3).shutdown().get();
            cluster.filters().reset();
            removeAccordState(cluster.get(3));
            cluster.get(3).startup();

            for (int k = 0; k < 20; k++)
                assertRows(cluster.coordinator(1 + k % 3).execute(withKeyspace("SELECT k, v FROM %s.t WHERE k = ?"), ConsistencyLevel.SERIAL, k), row(k, k));

            cluster.schemaChange(withKeyspace("CREATE TABLE %s.later (k int PRIMARY KEY) WITH transactional_mode = 'full'"));
            cluster.coordinator(3).execute(withKeyspace("INSERT INTO %s.later (k) VALUES (1)"), ConsistencyLevel.QUORUM);
            cluster.forEach(i -> i.runOnInstance(() -> {
                assertTrue(ClusterMetadata.current().fullCMSMembers().contains(InetAddressAndPort.getByNameUnchecked("127.0.0.2")));
                long epoch = ClusterMetadata.current().epoch.getEpoch();
                await().atMost(1, TimeUnit.MINUTES).until(() -> AccordService.instance().currentEpoch() >= epoch);
            }));
        }
    }

    @Test
    public void bootWithDumpThatLacksAccordTableTest() throws Exception
    {
        try (Cluster cluster = init(builder().withNodes(1)
                                             .withConfig(c -> c.with(NETWORK, GOSSIP)
                                                               .set("accord.enabled", true)
                                                               .set("accord.catchup_on_start_fail_latency", "5s"))
                                             .start()))
        {
            String filename = dump(cluster.get(1));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'"));
            cluster.get(1).shutdown().get();

            // without the state of Accord nothing needs the table
            removeAccordState(cluster.get(1));
            start(cluster.get(1), props -> props.set(CassandraRelevantProperties.TCM_UNSAFE_BOOT_WITH_CLUSTERMETADATA, filename));

            String later = dump(cluster.get(1));
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t2 (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'"));
            cluster.get(1).shutdown().get();
            assertThatThrownBy(() -> start(cluster.get(1), props -> props.set(CassandraRelevantProperties.TCM_UNSAFE_BOOT_WITH_CLUSTERMETADATA, later)))
            .hasStackTraceContaining("lacks the Accord tables [" + withKeyspace("%s.t2 ("));
        }
    }

    @Test
    public void bootTwiceWithSameDumpTest() throws Exception
    {
        try (Cluster cluster = init(builder().withNodes(1)
                                             .withConfig(c -> c.with(NETWORK, GOSSIP).set("accord.enabled", false))
                                             .start()))
        {
            String filename = dump(cluster.get(1));
            cluster.get(1).shutdown().get();
            start(cluster.get(1), props -> props.set(CassandraRelevantProperties.TCM_UNSAFE_BOOT_WITH_CLUSTERMETADATA, filename));

            // a second recovery needs a new dump, which can be at the epoch of the node
            String later = dump(cluster.get(1), 0);
            cluster.get(1).shutdown().get();
            start(cluster.get(1), props -> props.set(CassandraRelevantProperties.TCM_UNSAFE_BOOT_WITH_CLUSTERMETADATA, later));
            cluster.get(1).shutdown().get();
            assertThatThrownBy(() -> start(cluster.get(1), props -> props.set(CassandraRelevantProperties.TCM_UNSAFE_BOOT_WITH_CLUSTERMETADATA, later)))
            .hasStackTraceContaining("is earlier than the epoch");
        }
    }

    @Test
    public void bootWithDumpOneEpochBehindTest() throws Exception
    {
        try (Cluster cluster = init(builder().withNodes(1)
                                             .withConfig(c -> c.with(NETWORK, GOSSIP).set("accord.enabled", false))
                                             .start()))
        {
            String filename = dump(cluster.get(1), 0);
            long epoch = cluster.get(1).callOnInstance(() -> ClusterMetadata.current().epoch.getEpoch());
            cluster.schemaChange(withKeyspace("CREATE TABLE %s.t (k int PRIMARY KEY)"));
            cluster.get(1).runOnInstance(() -> assertEquals(epoch + 1, ClusterMetadata.current().epoch.getEpoch()));
            cluster.get(1).shutdown().get();
            assertThatThrownBy(() -> start(cluster.get(1), props -> props.set(CassandraRelevantProperties.TCM_UNSAFE_BOOT_WITH_CLUSTERMETADATA, filename)))
            .hasStackTraceContaining("is earlier than the epoch");
        }
    }

    /**
     * Starts node 2, with the given cluster metadata if there is a file, and the others without waiting for it
     */
    private static void startAll(Cluster cluster, String filename, int... others) throws Exception
    {
        ExecutorService executor = Executors.newFixedThreadPool(3);
        try
        {
            List<Future<?>> starts = new ArrayList<>();
            try (WithProperties properties = new WithProperties())
            {
                if (filename != null)
                    properties.set(CassandraRelevantProperties.TCM_UNSAFE_BOOT_WITH_CLUSTERMETADATA, filename);
                Future<?> first = executor.submit(() -> cluster.get(2).startup());
                starts.add(first);
                // all instances see the property, so wait until node 2 has read and reset it
                await().atMost(1, TimeUnit.MINUTES)
                       .until(() -> first.isDone() || !CassandraRelevantProperties.TCM_UNSAFE_BOOT_WITH_CLUSTERMETADATA.isPresent());
            }
            for (int node : others)
                starts.add(executor.submit(() -> cluster.get(node).startup()));
            for (Future<?> future : starts)
                future.get(5, TimeUnit.MINUTES);
        }
        finally
        {
            executor.shutdownNow();
        }
    }

    /**
     * A restart can end without the line that says that Accord has caught up. As documented, the node is then restarted again.
     */
    private static void restartUntilCaughtUp(IInvokableInstance instance) throws Exception
    {
        Object latency = instance.config().get("accord.catchup_on_start_fail_latency");
        instance.config().set("accord.catchup_on_start_fail_latency", "2m");
        boolean caughtUp = false;
        for (int attempt = 1; attempt <= 3 && !caughtUp; attempt++)
        {
            long mark = instance.logs().mark();
            instance.shutdown().get();
            instance.startup();
            caughtUp = !instance.logs().grep(mark, "Finished catchup with all quorums").getResult().isEmpty();
        }
        assertTrue(caughtUp);
        instance.config().set("accord.catchup_on_start_fail_latency", latency);
    }

    /**
     * The stop of an instance flushes its tables, so the files are copied before it and put back after it
     */
    private static void kill(IInvokableInstance instance) throws Exception
    {
        Path journal = Path.of(instance.config().getString("accord.journal_directory"));
        Path root = journal.getParent();
        Path copy = root.resolveSibling(root.getFileName() + ".killed");
        // files can be removed during the copy
        await().atMost(1, TimeUnit.MINUTES).ignoreExceptionsInstanceOf(IOException.class).until(() -> {
            FileUtils.deleteDirectory(copy.toFile());
            // the journal last, because it is never behind the tables
            FileUtils.copyDirectory(root.toFile(), copy.toFile(), file -> !file.toPath().equals(journal));
            FileUtils.copyDirectory(journal.toFile(), copy.resolve(root.relativize(journal)).toFile());
            return true;
        });
        instance.shutdown().get();
        PathUtils.deleteRecursive(root);
        Files.move(copy, root);
    }

    private static String dump(IInvokableInstance instance)
    {
        return instance.callOnInstance(() -> {
            try
            {
                return CMSOperations.instance.dumpClusterMetadata();
            }
            catch (IOException e)
            {
                throw new RuntimeException(e);
            }
        });
    }

    private static String dump(IInvokableInstance instance, int epochsAhead)
    {
        return instance.callOnInstance(() -> {
            try
            {
                long epoch = ClusterMetadata.current().epoch.getEpoch();
                return CMSOperations.instance.dumpClusterMetadata(epoch, epoch + epochsAhead, NodeVersion.CURRENT_METADATA_VERSION.toString());
            }
            catch (IOException e)
            {
                throw new RuntimeException(e);
            }
        });
    }

    private static void removeAccordState(IInvokableInstance instance)
    {
        Path journal = Path.of(instance.config().getString("accord.journal_directory"));
        PathUtils.deleteRecursive(journal);
        PathUtils.createDirectoryIfNotExists(journal);
        for (String directory : (String[]) instance.config().get("data_file_directories"))
        {
            Path state = Path.of(directory, SchemaConstants.ACCORD_KEYSPACE_NAME);
            if (Files.exists(state))
                PathUtils.deleteRecursive(state);
        }
    }
}
