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

package org.apache.cassandra.distributed.test.sai;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.stream.Collectors;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.Argument;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.SimpleQueryResult;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.memory.TrieMemoryIndex;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.Message;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.AbstractWriteResponseHandler;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.ReplicaWarnings;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.paxos.Paxos;
import org.apache.cassandra.utils.FBUtilities;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static net.bytebuddy.matcher.ElementMatchers.takesArguments;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.index.sai.NotIndexedValues.NGRAM_ANALYZER;
import static org.apache.cassandra.index.sai.NotIndexedValues.NGRAM_VALUE;
import static org.apache.cassandra.index.sai.NotIndexedValues.letters;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Tests that the client warnings that replicas raise while applying a write, LWT commits included, reach the client,
 * here those of SAI values that aren't indexed. In-JVM dtests have no authentication, so the coordinator doesn't check
 * the values.
 * <p>
 * The cluster has two datacenters: nodes 1 and 2 in datacenter1, nodes 3 and 4 in datacenter2.
 */
public class ReplicaWriteWarningsTest extends TestBaseImpl
{
    private static final String KS_ONE = "ks_one";
    private static final String KS_THREE = "ks_three";
    private static final String KS_FOUR = "ks_four";

    private static final AtomicInteger seq = new AtomicInteger();

    private static Cluster cluster;

    @BeforeClass
    public static void setupCluster() throws IOException
    {
        cluster = Cluster.build(4)
                         .withDCs(2)
                         .withConfig(config -> config.with(GOSSIP, NETWORK)
                                                     .set("hinted_handoff_enabled", false))
                         .withInstanceInitializer(BBHelper::install)
                         .start();

        cluster.schemaChange("CREATE KEYSPACE " + KS_ONE + " WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 1}");
        cluster.schemaChange("CREATE KEYSPACE " + KS_THREE + " WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 2, 'datacenter2': 1}");
        cluster.schemaChange("CREATE KEYSPACE " + KS_FOUR + " WITH replication = {'class': 'NetworkTopologyStrategy', 'datacenter1': 2, 'datacenter2': 2}");
    }

    @AfterClass
    public static void closeCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    @After
    public void after()
    {
        cluster.filters().reset();
        cluster.forEach(node -> node.runOnInstance(() -> BBHelper.warnings = null));
    }

    @Test
    public void testRemoteAndLocalReplica()
    {
        String table = createTable(KS_ONE);
        List<Integer> keys = keys(KS_ONE, table, 2, 2);
        String warning = notIndexedWarning(KS_ONE, table);

        // through a coordinator that isn't a replica
        assertThat(write(1, KS_ONE, table, keys.get(0), NGRAM_VALUE, ConsistencyLevel.ALL)).containsExactly(warning);

        // through the replica, which gives its warnings to the response handler
        assertThat(write(2, KS_ONE, table, keys.get(1), NGRAM_VALUE, ConsistencyLevel.ALL)).containsExactly(warning);

        for (int key : keys)
            assertEquals(1, cluster.get(2).executeInternal(String.format("SELECT k FROM %s.%s WHERE k = ?", KS_ONE, table), key).length);
        assertEquals(0, cluster.coordinator(1).execute(String.format("SELECT k FROM %s.%s WHERE v : 'ab'", KS_ONE, table), ConsistencyLevel.ALL).length);
    }

    @Test
    public void testSeveralReplicas()
    {
        String table = createTable(KS_THREE);
        String warning = notIndexedWarning(KS_THREE, table);

        assertThat(write(1, KS_THREE, table, 0, NGRAM_VALUE, ConsistencyLevel.ALL)).containsExactly(warning);
        assertThat(write(4, KS_THREE, table, 1, NGRAM_VALUE, ConsistencyLevel.ALL)).containsExactly(warning);
    }

    @Test
    public void testBatches()
    {
        String table1 = createTable(KS_ONE);
        String table2 = createTable(KS_ONE);
        List<Integer> keysOn1 = keys(KS_ONE, table1, 2, 1);
        List<Integer> keysOn2 = keys(KS_ONE, table1, 4, 2);
        String warning1 = notIndexedWarning(KS_ONE, table1);
        String warning2 = notIndexedWarning(KS_ONE, table2);

        int i = 0;
        for (String type : new String[]{ "", "UNLOGGED " })
        {
            // two partitions of one index, both remote
            String batch = "BEGIN " + type + "BATCH " +
                           insert(KS_ONE, table1, keysOn2.get(2 * i)) +
                           insert(KS_ONE, table1, keysOn2.get(2 * i + 1)) +
                           "APPLY BATCH";
            assertThat(execute(1, batch, ConsistencyLevel.ALL)).as("BEGIN " + type + "BATCH").containsExactly(warning1);

            // a partition of each table, one local and one remote
            batch = "BEGIN " + type + "BATCH " +
                    insert(KS_ONE, table1, keysOn1.get(i)) +
                    insert(KS_ONE, table2, keysOn2.get(i)) +
                    "APPLY BATCH";
            assertThat(execute(1, batch, ConsistencyLevel.ALL)).as("BEGIN " + type + "BATCH").containsExactlyInAnyOrder(warning1, warning2);
            i++;
        }
    }

    @Test
    public void testConsistencyLevel()
    {
        String table = createTable(KS_FOUR);
        cluster.get(3).runOnInstance(() -> BBHelper.warnings = List.of("datacenter2"));
        cluster.get(4).runOnInstance(() -> BBHelper.warnings = List.of("datacenter2"));

        assertThat(write(1, KS_FOUR, table, 0, "abc", ConsistencyLevel.ALL)).containsExactly("datacenter2");

        // the datacenter1 replica answers once a datacenter2 reply was processed, which doesn't count
        int remoteHookCalls = cluster.get(1).callOnInstance(() -> BBHelper.remoteDcHookCalls.get());
        hold(Verb.MUTATION_RSP, 2, 1, () -> cluster.get(1).callOnInstance(() -> BBHelper.remoteDcHookCalls.get()) > remoteHookCalls);
        assertThat(write(1, KS_FOUR, table, 1, "abc", ConsistencyLevel.LOCAL_QUORUM)).isEmpty();
    }

    @Test
    public void testOversizedTerm()
    {
        String table = "t_" + seq.getAndIncrement();
        cluster.schemaChange(String.format("CREATE TABLE %s.%s (k int PRIMARY KEY, v text)", KS_ONE, table));
        cluster.schemaChange(String.format("CREATE INDEX %s_idx ON %s.%s (v) USING 'sai'", table, KS_ONE, table));
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, KS_ONE);
        int key = keys(KS_ONE, table, 1, 2).get(0);

        // over the default max term size of 8KiB
        assertThat(write(1, KS_ONE, table, key, "b".repeat(9000), ConsistencyLevel.ALL))
        .containsExactly(String.format(IndexContext.TERM_NOT_INDEXED_WARNING, "v", KS_ONE, table + "_idx"));
    }

    @Test
    public void testLwt()
    {
        for (String variant : new String[]{ "v1", "v2" })
        {
            setPaxosVariant(variant);
            String table = createTable(KS_ONE);
            List<Integer> keys = keys(KS_ONE, table, 2, 2);
            String warning = notIndexedWarning(KS_ONE, table);

            // through a coordinator that isn't a replica, then through the replica, whose commit gives its warnings to
            // the response handler
            for (int i = 0; i < 2; i++)
            {
                int coordinator = i + 1;
                String insert = String.format("INSERT INTO %s.%s (k, v) VALUES (?, ?) IF NOT EXISTS", KS_ONE, table);
                assertThat(cas(coordinator, insert, ConsistencyLevel.SERIAL, ConsistencyLevel.ALL, keys.get(i), NGRAM_VALUE))
                .as(variant + " insert through node " + coordinator).containsExactly(warning);

                String update = String.format("UPDATE %s.%s SET v = ? WHERE k = ? IF EXISTS", KS_ONE, table);
                assertThat(cas(coordinator, update, ConsistencyLevel.SERIAL, ConsistencyLevel.ALL, letters(512, 1), keys.get(i)))
                .as(variant + " update through node " + coordinator).containsExactly(warning);
            }
        }
    }

    @Test
    public void testLwtRecoveredProposal()
    {
        for (String variant : new String[]{ "v1", "v2" })
        {
            setPaxosVariant(variant);
            String table = createTable(KS_THREE);
            int key = keys(KS_THREE, table, 1, 1, 2, 3).get(0);

            // client A's commit doesn't reach the replicas
            cluster.filters().verbs(Verb.PAXOS_COMMIT_REQ.id, Verb.PAXOS2_COMMIT_REMOTE_REQ.id).from(4).to(1, 2, 3).drop();
            String insert = String.format("INSERT INTO %s.%s (k, v) VALUES (?, ?) IF NOT EXISTS", KS_THREE, table);
            assertThatThrownBy(() -> cas(4, insert, ConsistencyLevel.SERIAL, ConsistencyLevel.QUORUM, key, NGRAM_VALUE))
            .as(variant).satisfies(e -> assertThat(e.getClass().getSimpleName()).contains("Timeout"));
            cluster.filters().reset();
            String select = String.format("SELECT k FROM %s.%s WHERE k = ?", KS_THREE, table);
            for (int node = 1; node <= 3; node++)
                assertEquals(variant, 0, cluster.get(node).executeInternal(select, key).length);

            // client B's read finishes A's proposal, whose warnings aren't B's
            int captured = capturedNotIndexedWarnings();
            SimpleQueryResult result = cluster.coordinator(1).executeWithResult(select, ConsistencyLevel.SERIAL, key);
            assertThat(result.warnings()).as(variant).isEmpty();
            assertTrue(variant, result.hasNext());
            assertThat(capturedNotIndexedWarnings()).as(variant).isGreaterThan(captured);
        }
    }

    // creates a table with an n-gram index on v, named <table>_idx
    private static String createTable(String keyspace)
    {
        String table = "t_" + seq.getAndIncrement();
        cluster.schemaChange(String.format("CREATE TABLE %s.%s (k int PRIMARY KEY, v text)", keyspace, table));
        cluster.schemaChange(String.format("CREATE CUSTOM INDEX %s_idx ON %s.%s (v) USING 'StorageAttachedIndex' WITH OPTIONS = %s",
                                           table, keyspace, table, NGRAM_ANALYZER));
        SAIUtil.waitForIndexQueryableOnAllNodes(cluster, keyspace);
        return table;
    }

    private static String notIndexedWarning(String keyspace, String table)
    {
        return String.format(IndexContext.ANALYZED_VALUE_NOT_INDEXED_WARNING, "v", keyspace, table + "_idx");
    }

    private static List<String> write(int coordinator, String keyspace, String table, int key, String value, ConsistencyLevel cl)
    {
        return cluster.coordinator(coordinator)
                      .executeWithResult(String.format("INSERT INTO %s.%s (k, v) VALUES (?, ?)", keyspace, table), cl, key, value)
                      .warnings();
    }

    private static List<String> cas(int coordinator, String query, ConsistencyLevel serial, ConsistencyLevel commit, Object... values)
    {
        return cluster.coordinator(coordinator).executeWithResult(query, serial, commit, values).warnings();
    }

    private static void setPaxosVariant(String variant)
    {
        cluster.forEach(node -> node.runOnInstance(() -> Paxos.setPaxosVariant(Config.PaxosVariant.valueOf(variant))));
    }

    private static int capturedNotIndexedWarnings()
    {
        int captured = 0;
        for (int node = 1; node <= 4; node++)
            captured += cluster.get(node).callOnInstance(() -> BBHelper.capturedNotIndexedWarnings.get());
        return captured;
    }

    private static List<String> execute(int coordinator, String query, ConsistencyLevel cl)
    {
        return cluster.coordinator(coordinator).executeWithResult(query, cl).warnings();
    }

    private static String insert(String keyspace, String table, int key)
    {
        return String.format("INSERT INTO %s.%s (k, v) VALUES (%d, '%s'); ", keyspace, table, key, NGRAM_VALUE);
    }

    // the first keys whose replicas are exactly the given nodes
    private static List<Integer> keys(String keyspace, String table, int count, int... nodes)
    {
        List<InetSocketAddress> addresses = Arrays.stream(nodes).mapToObj(n -> cluster.get(n).broadcastAddress()).collect(Collectors.toList());
        List<Integer> keys = cluster.get(1).callOnInstance(() -> {
            Set<InetAddressAndPort> replicas = addresses.stream()
                                                        .map(a -> InetAddressAndPort.getByAddressOverrideDefaults(a.getAddress(), a.getPort()))
                                                        .collect(Collectors.toSet());
            List<Integer> found = new ArrayList<>();
            for (int key = 0; found.size() < count; key++)
            {
                if (StorageService.instance.getNaturalReplicasForToken(keyspace, table, String.valueOf(key)).endpoints().equals(replicas))
                    found.add(key);
            }
            return found;
        });
        return keys;
    }

    // holds the messages of the verb from a node to another until the condition holds, for 10 seconds at most
    private static void hold(Verb verb, int from, int to, BooleanSupplier release)
    {
        cluster.filters().verbs(verb.id).from(from).to(to).messagesMatching((f, t, message) -> {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (!release.getAsBoolean())
            {
                assertTrue("message held for too long", System.nanoTime() < deadline);
                FBUtilities.sleepQuietly(10);
            }
            return false;
        }).drop();
    }

    public static class BBHelper
    {
        // the warnings this node raises whenever it adds a value to an SAI memtable index
        public static volatile List<String> warnings;
        public static final AtomicInteger remoteDcHookCalls = new AtomicInteger();
        public static final AtomicInteger capturedNotIndexedWarnings = new AtomicInteger();

        @SuppressWarnings("resource")
        public static void install(ClassLoader classLoader, Integer node)
        {
            new ByteBuddy().rebase(TrieMemoryIndex.class)
                           .method(named("add"))
                           .intercept(MethodDelegation.to(AddWarning.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);

            new ByteBuddy().rebase(AbstractWriteResponseHandler.class)
                           .method(named("addReplicaWarnings").and(takesArguments(Message.class)))
                           .intercept(MethodDelegation.to(RemoteHook.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);

            new ByteBuddy().rebase(IndexContext.class)
                           .method(named("warnNotIndexed"))
                           .intercept(MethodDelegation.to(NotIndexedHook.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }
    }

    public static class AddWarning
    {
        @SuppressWarnings("unused")
        public static void add(@SuperCall Callable<?> zuper) throws Exception
        {
            zuper.call();
            List<String> warnings = BBHelper.warnings;
            if (warnings != null)
                warnings.forEach(ClientWarn.instance::warn);
        }
    }

    public static class RemoteHook
    {
        // counts the replies from another datacenter
        @SuppressWarnings("unused")
        public static void addReplicaWarnings(@Argument(0) Message<?> response, @SuperCall Callable<?> zuper) throws Exception
        {
            zuper.call();
            String datacenter = DatabaseDescriptor.getEndpointSnitch().getDatacenter(response.from());
            if (!datacenter.equals(DatabaseDescriptor.getLocalDataCenter()))
                BBHelper.remoteDcHookCalls.incrementAndGet();
        }
    }

    public static class NotIndexedHook
    {
        @SuppressWarnings("unused")
        public static void warnNotIndexed(@SuperCall Callable<?> zuper) throws Exception
        {
            if (ReplicaWarnings.isCapturing())
                BBHelper.capturedNotIndexedWarnings.incrementAndGet();
            zuper.call();
        }
    }
}
