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
package org.apache.cassandra.distributed.upgrade;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableSet;
import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.AfterClass;
import org.junit.BeforeClass;

import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.NetworkTopology;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.UnavailableException;
import org.apache.cassandra.exceptions.WriteFailureException;
import org.apache.cassandra.exceptions.WriteTimeoutException;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.ownership.ReplicaGroups;

import static org.apache.cassandra.config.CassandraRelevantProperties.BROADCAST_INTERVAL_MS;
import static org.apache.cassandra.config.CassandraRelevantProperties.RING_DELAY;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Ring changes that nodes of this release drive before the metadata service is initialized, with a QUORUM workload
 * running through node 1 meanwhile; every write acknowledged is then read on each node that replicates it.
 */
public abstract class TopologyDriveTestBase extends DataStaxUpgradeTestBase
{
    static final String TABLE = KEYSPACE + ".t";

    private static WithProperties properties;

    @BeforeClass
    public static void shortenDelays()
    {
        properties = new WithProperties().set(RING_DELAY, 5000).set(BROADCAST_INTERVAL_MS, 5000);
    }

    @AfterClass
    public static void restoreDelays()
    {
        if (properties != null)
            properties.close();
    }

    static void createTable(UpgradeableCluster cluster)
    {
        cluster.schemaChange("CREATE KEYSPACE " + KEYSPACE + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
        cluster.schemaChange("CREATE TABLE " + TABLE + " (k int PRIMARY KEY, v int)");
    }

    /** The config of a new node of this release in the given mode, which bootstraps. */
    static IInstanceConfig newNode(UpgradeableCluster cluster, String mode)
    {
        IInstanceConfig config = cluster.newInstanceConfig();
        config.networkTopology().put(config.broadcastAddress(), NetworkTopology.dcAndRack(cluster.get(1).config().localDatacenter(),
                                                                                        cluster.get(1).config().localRack()));
        config.set("storage_compatibility_mode", mode).set("auto_bootstrap", true);
        return config;
    }

    static IUpgradeableInstance bootstrap(UpgradeableCluster cluster, IInstanceConfig config)
    {
        IUpgradeableInstance node = cluster.bootstrap(config, CURRENT_VERSION);
        node.startup();
        ClusterUtils.recordOwnMessagingVersions(cluster);
        return node;
    }

    /** Waits until the node's ring shows the node at the address with the token. */
    static void awaitToken(IUpgradeableInstance node, String address, String token)
    {
        await().atMost(1, TimeUnit.MINUTES)
               .untilAsserted(() -> assertThat(ClusterUtils.ring(node)).anyMatch(n -> n.getAddress().equals(address) && n.getToken().equals(token)));
    }

    // the state of the node at the address in the cluster metadata of the given node of this release
    static String peerState(IUpgradeableInstance node, String address)
    {
        return ((IInvokableInstance) node).callOnInstance(() -> {
            ClusterMetadata metadata = ClusterMetadata.current();
            NodeId id = metadata.directory.peerId(InetAddressAndPort.getByNameUnchecked(address));
            return id == null ? null : metadata.directory.peerState(id).name();
        });
    }

    static String location(IUpgradeableInstance node, String address)
    {
        return ((IInvokableInstance) node).callOnInstance(() -> {
            ClusterMetadata metadata = ClusterMetadata.current();
            return metadata.directory.location(metadata.directory.peerId(InetAddressAndPort.getByNameUnchecked(address))).toString();
        });
    }

    static String hostId(IUpgradeableInstance node)
    {
        return (String) node.executeInternal("SELECT host_id FROM system.local")[0][0].toString();
    }

    /** Deletes the directories of the stopped node, its metadata directory included, as for a node that lost its data. */
    static void wipe(IUpgradeableInstance node)
    {
        List<File> directories = new ArrayList<>(ClusterUtils.getDirectories(node));
        directories.add(ClusterUtils.getMetadataDirectory(node));
        for (File directory : directories)
        {
            if (directory.exists())
                directory.deleteRecursive();
        }
    }

    /**
     * Writes at QUORUM through node 1 until stopped, from key {@code first}, keeping the keys whose writes were
     * acknowledged. The constructor returns once a first write is acknowledged.
     */
    static class Workload implements AutoCloseable
    {
        private static final Set<String> WRITE_FAILURES = ImmutableSet.of(WriteTimeoutException.class.getName(),
                                                                          WriteFailureException.class.getName(),
                                                                          UnavailableException.class.getName());

        private final List<Integer> acknowledged = Collections.synchronizedList(new ArrayList<>());
        private final AtomicBoolean stop = new AtomicBoolean();
        private final AtomicReference<Throwable> error = new AtomicReference<>();
        private final Thread thread;

        Workload(UpgradeableCluster cluster, int first)
        {
            AtomicInteger next = new AtomicInteger(first);
            thread = new Thread(() -> {
                while (!stop.get())
                {
                    int k = next.getAndIncrement();
                    try
                    {
                        cluster.coordinator(1).execute("INSERT INTO " + TABLE + " (k, v) VALUES (?, ?)", ConsistencyLevel.QUORUM, k, k);
                        acknowledged.add(k);
                    }
                    catch (Throwable t)
                    {
                        // a write that times out, misses replicas, fails on them or whose replicas change isn't acknowledged
                        if (!isRequestFailure(t))
                        {
                            error.set(t);
                            return;
                        }
                    }
                    // a few hundred writes a second: enough to cross every step, few enough to read them all back
                    Uninterruptibles.sleepUninterruptibly(5, TimeUnit.MILLISECONDS);
                }
            }, "workload");
            thread.start();
            try
            {
                await().atMost(1, TimeUnit.MINUTES).until(() -> !acknowledged.isEmpty() || error.get() != null);
                checkError();
            }
            catch (RuntimeException | Error e)
            {
                stop.set(true);
                throw e;
            }
        }

        /** Stops the writes and returns the keys whose writes were acknowledged. */
        List<Integer> stop() throws InterruptedException
        {
            close();
            checkError();
            return new ArrayList<>(acknowledged);
        }

        private void checkError()
        {
            if (error.get() != null)
                throw new AssertionError("A write failed unexpectedly", error.get());
        }

        @Override
        public void close() throws InterruptedException
        {
            stop.set(true);
            thread.join();
        }

        // by class name, as the classes of a node of an earlier build have the same names
        private static boolean isRequestFailure(Throwable t)
        {
            for (Throwable cause : Throwables.getCausalChain(t))
            {
                // refused by ReplicaPlan.ForWrite#stillAppliesTo as the replicas changed
                if (cause.getClass().getName().equals(IllegalStateException.class.getName())
                    && String.valueOf(cause.getMessage()).contains("the ring has changed")
                    && String.valueOf(cause.getMessage()).contains("would make responses violate the consistency level"))
                    return true;
                for (Class<?> c = cause.getClass(); c != null; c = c.getSuperclass())
                {
                    if (WRITE_FAILURES.contains(c.getName()))
                        return true;
                }
            }
            return false;
        }
    }

    static List<Integer> write(UpgradeableCluster cluster, int first, int count)
    {
        List<Integer> keys = new ArrayList<>();
        for (int k = first; k < first + count; k++)
        {
            cluster.coordinator(1).execute("INSERT INTO " + TABLE + " (k, v) VALUES (?, ?)", ConsistencyLevel.ALL, k, k);
            keys.add(k);
        }
        return keys;
    }

    /**
     * Checks that every key is on each node that replicates it, as node 1, of this release, places the keys, read
     * locally on each node.
     */
    static void assertOnReplicas(UpgradeableCluster cluster, List<Integer> keys)
    {
        int[] all = keys.stream().mapToInt(Integer::intValue).toArray();
        Map<String, List<Integer>> byReplica = ((IInvokableInstance) cluster.get(1)).callOnInstance(() -> {
            ClusterMetadata metadata = ClusterMetadata.current();
            ReplicaGroups reads = metadata.placements().get(metadata.schema.getKeyspaceMetadata(KEYSPACE).params.replication).reads;
            Map<String, List<Integer>> replicas = new HashMap<>();
            for (int k : all)
            {
                Token token = metadata.partitioner.getToken(Int32Type.instance.decompose(k));
                for (InetAddressAndPort replica : reads.forToken(token).get().endpoints())
                    replicas.computeIfAbsent(replica.getAddress().getHostAddress(), r -> new ArrayList<>()).add(k);
            }
            return replicas;
        });
        for (Map.Entry<String, List<Integer>> entry : byReplica.entrySet())
        {
            Set<Integer> present = new HashSet<>();
            for (Object[] row : instance(cluster, entry.getKey()).executeInternal("SELECT k FROM " + TABLE))
                present.add((Integer) row[0]);
            List<Integer> missing = entry.getValue().stream().filter(k -> !present.contains(k)).collect(Collectors.toList());
            assertThat(missing).describedAs("keys missing on %s, of %s it replicates", entry.getKey(), entry.getValue().size()).isEmpty();
        }
    }

    private static IUpgradeableInstance instance(UpgradeableCluster cluster, String address)
    {
        for (IUpgradeableInstance node : cluster)
        {
            if (!node.isShutdown() && node.config().broadcastAddress().getAddress().getHostAddress().equals(address))
                return node;
        }
        throw new AssertionError("No running node at " + address);
    }
}
