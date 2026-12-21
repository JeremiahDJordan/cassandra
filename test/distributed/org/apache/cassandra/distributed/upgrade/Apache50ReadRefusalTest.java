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

import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.assertj.core.api.Assertions;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.api.SimpleQueryResult;
import org.apache.cassandra.distributed.impl.AbstractCluster;
import org.apache.cassandra.distributed.shared.ClusterUtils;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.distributed.test.sai.SAIUtil;
import org.apache.cassandra.gms.DataStaxFeatureSupport;
import org.apache.cassandra.gms.PeerCheckCache;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.metrics.ClientRequestsMetricsProvider;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.OutboundConnections;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.ClientWarn;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.reads.range.EndpointGroupingRangeCommandIterator;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Shared;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NATIVE_PROTOCOL;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;

/**
 * During the roll to UPGRADING, nodes 1 and 2 speak the current messaging version and node 3 still speaks
 * Apache Cassandra 5.0's version in CASSANDRA_5. When the coordinator on node 1 doesn't know the version of
 * node 3, serialization for node 3 refuses what that version doesn't read. The read fails right away for that
 * replica or the coordinator reads again in a form the replica reads.
 */
public class Apache50ReadRefusalTest extends UpgradeTestBase
{
    static final String KS = "ks";
    private static final int GROUP_PARTITIONS = 30;
    private static final int GROUPING_ROWS = 30;

    private static UpgradeableCluster cluster;

    @BeforeClass
    public static void setUpCluster() throws Throwable
    {
        cluster = startCluster();
        restart(cluster, 3, CURRENT_VERSION, "CASSANDRA_5");
        for (int node = 1; node <= 2; node++)
            restart(cluster, node, CURRENT_VERSION, "UPGRADING");
        assertKnownVersion(cluster, 1, 3, MessagingService.VERSION_50);
        // The in-JVM dtest outbound sink serializes every message on the caller thread, which production doesn't:
        // remove it, so that the real outbound connection of node 1 to node 3 serializes the read commands.
        coordinator().runOnInstance(() -> MessagingService.instance().outboundSink.clear());
    }

    @AfterClass
    public static void tearDownCluster()
    {
        if (cluster != null)
            cluster.close();
    }

    @After
    public void showPeers()
    {
        Hiding.reset();
        checkPeersAgain();
    }

    private static void hidePeers()
    {
        Hiding.hidePeers.set(true);
        checkPeersAgain();
    }

    /** Drops the cached checks of the peers, which can come from before a change of {@link Hiding}. */
    private static void checkPeersAgain()
    {
        coordinator().runOnInstance(() -> PeerCheckCache.peersChanged());
    }

    /**
     * Without its check of the nodes the query can contact, the coordinator sends the DataStax-only parts of a filter;
     * the serialization for the replica in CASSANDRA_5 refuses them, the read fails right away, with the reason
     * in the log, and the connection keeps working for other queries.
     */
    @Test
    public void testSerializationBackstop() throws Throwable
    {
        Hiding.skipPeerChecks.set(true);
        long mark = coordinator().logs().mark();
        for (String query : Arrays.asList("SELECT k FROM %s.t WHERE n = 1 OR n = 2",
                                          "SELECT k FROM %s.t WHERE s NOT CONTAINS 7 ALLOW FILTERING",
                                          "SELECT k FROM %s.t WHERE k = " + keyWithReplicas(cluster, 1, 3) + " AND s NOT CONTAINS 7 ALLOW FILTERING",
                                          "SELECT k FROM %s.t WHERE m['a'] > 0",
                                          "SELECT k FROM %s.t WHERE n >= 0 AND n != 1 ALLOW FILTERING"))
        {
            long start = System.nanoTime();
            Assertions.assertThatThrownBy(() -> cluster.coordinator(1).execute(String.format(query, KS), ConsistencyLevel.ALL))
                      .as(query)
                      .hasMessageContaining("Operation failed");
            Assertions.assertThat(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start)).as(query).isLessThan(10);

            start = System.nanoTime();
            Assertions.assertThat(cluster.coordinator(1).execute(String.format("SELECT k FROM %s.t WHERE n = 1", KS), ConsistencyLevel.ALL).length)
                      .as(query)
                      .isEqualTo(1);
            Assertions.assertThat(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start)).as(query).isLessThan(10);
        }
        Assertions.assertThat(coordinator().logs().grep(mark, "Cannot serialize a row filter for messaging version " +
                                                              MessagingService.VERSION_50).getResult()).isNotEmpty();
    }

    /**
     * The coordinator makes a filter of several regular columns strict; the serialization for the replica in
     * CASSANDRA_5 refuses it, and the coordinator reads again with a filter that replicas
     * can relax, which it builds for the reads of the keyspace for a second. At SERIAL, the Paxos prepare carries the
     * single-partition read.
     */
    @Test
    public void testStrictFilterRefused() throws Throwable
    {
        hidePeers();
        int key = keyWithReplicas(cluster, 1, 3);
        String query = "SELECT k FROM %s.t WHERE n = 1 AND a = 'APPLE'";
        String singlePartitionQuery = "SELECT k FROM %s.t WHERE k = " + key + " AND n = 5 AND a = 'APPLE'";
        for (String strictQuery : Arrays.asList(query, singlePartitionQuery))
        {
            List<Integer> expected = Collections.singletonList(strictQuery.equals(query) ? 1 : key);
            for (ConsistencyLevel consistency : Arrays.asList(ConsistencyLevel.ALL, ConsistencyLevel.SERIAL))
            {
                if (consistency == ConsistencyLevel.SERIAL && strictQuery.equals(query))
                    continue;

                for (boolean paged : new boolean[]{ false, true })
                {
                    String what = strictQuery + " at " + consistency + (paged ? ", paged" : "");
                    waitForMarkExpiry();
                    Assertions.assertThat(SAIUtil.isStrict(coordinator(), String.format(strictQuery, KS), ConsistencyLevel.ALL)).as(what).isTrue();

                    long refusals = refusals();
                    long paxosReadFailures = paxosReadFailures();
                    Assertions.assertThat(execute(strictQuery, consistency, paged)).as(what).isEqualTo(expected);
                    Assertions.assertThat(refusals()).as(what).isGreaterThan(refusals);
                    if (consistency == ConsistencyLevel.SERIAL)
                        Assertions.assertThat(paxosReadFailures()).as(what).isGreaterThan(paxosReadFailures);

                    refusals = refusals();
                    Assertions.assertThat(SAIUtil.isStrict(coordinator(), String.format(strictQuery, KS), ConsistencyLevel.ALL)).as(what).isFalse();
                    Assertions.assertThat(execute(strictQuery, consistency, paged)).as(what).isEqualTo(expected);
                    Assertions.assertThat(refusals()).as(what).isEqualTo(refusals);
                }
            }
        }
        // from the start of the log, as an earlier refusal of a strict filter may hide this one's message
        Assertions.assertThat(coordinator().logs().grep("Cannot serialize a row filter for messaging version " +
                                                        MessagingService.VERSION_50 + ": nodes on that version don't apply it strictly")
                                           .getResult()).isNotEmpty();
    }

    /**
     * Aggregates and GROUP BY keep their results when the replica in CASSANDRA_5 refuses a strict filter after
     * the coordinator has processed rows: the range read gets the rows of some token ranges from nodes 1 and 2 before
     * node 3 refuses a range.
     */
    @Test
    public void testAggregatesReadAgainAfterRefusal() throws Throwable
    {
        hidePeers();
        String where = " FROM %s.groups WHERE n >= 0 AND a = 'APPLE'";
        List<String> groups = new ArrayList<>();
        for (int k = 0; k < GROUP_PARTITIONS; k++)
            groups.add("[" + k + ", 3]");
        Map<String, List<String>> queries = new LinkedHashMap<>();
        queries.put("SELECT count(*)" + where, Collections.singletonList("[" + GROUP_PARTITIONS * 3 + ']'));
        queries.put("SELECT sum(n)" + where, Collections.singletonList("[4005]"));
        queries.put("SELECT k, count(*)" + where + " GROUP BY k", groups);
        for (Map.Entry<String, List<String>> query : queries.entrySet())
        {
            for (int pageSize : new int[]{ 0, 7, 5000 })
            {
                String what = query.getKey() + (pageSize > 0 ? ", paged by " + pageSize : "");
                waitForMarkExpiry();
                long refusals = refusals();
                List<String> rows = new ArrayList<>();
                String cql = String.format(query.getKey(), KS);
                if (pageSize == 0)
                {
                    SimpleQueryResult result = cluster.coordinator(1).executeWithResult(cql, ConsistencyLevel.ALL);
                    for (Object[] row : result.toObjectArrays())
                        rows.add(Arrays.toString(row));
                    Assertions.assertThat(result.warnings()).as(what).containsOnlyOnce("Aggregation query used without partition key");
                }
                else
                {
                    cluster.coordinator(1).executeWithPaging(cql, ConsistencyLevel.ALL, pageSize)
                           .forEachRemaining(row -> rows.add(Arrays.toString(row)));
                }
                Assertions.assertThat(rows).as(what).containsExactlyInAnyOrderElementsOf(query.getValue());
                Assertions.assertThat(refusals()).as(what).isGreaterThan(refusals);
            }
        }
    }

    /**
     * When the replica in CASSANDRA_5 refuses a read, the client gets only the read size warnings of the read
     * that follows, one per token range, each from both replicas.
     */
    @Test
    public void testReadSizeWarningsOfRefusedRead() throws Throwable
    {
        hidePeers();
        for (String query : Arrays.asList("SELECT count(*) FROM %s.groups WHERE n >= 0 AND a = 'APPLE'",
                                          "SELECT k FROM %s.groups WHERE n >= 0 AND a = 'APPLE'"))
        {
            waitForMarkExpiry();
            long refusals = refusals();
            SimpleQueryResult result = cluster.coordinator(1).executeWithResult(String.format(query, KS), ConsistencyLevel.ALL);
            Assertions.assertThat(refusals()).as(query).isGreaterThan(refusals);

            List<String> ranges = new ArrayList<>();
            for (String warning : result.warnings())
            {
                if (!warning.contains("local read size warnings"))
                    continue;
                Assertions.assertThat(warning).as(query).startsWith("2 nodes loaded");
                ranges.add(warning.substring(warning.indexOf("with token range: ")));
            }
            Assertions.assertThat(ranges).as(query).isNotEmpty().doesNotHaveDuplicates();
        }
    }

    /**
     * When the replica in CASSANDRA_5 refuses a paged read, the client gets the page size warning once.
     */
    @Test
    public void testPageSizeWarningOfRefusedRead() throws Throwable
    {
        hidePeers();
        String query = String.format("SELECT k FROM %s.groups WHERE n >= 0 AND a = 'APPLE'", KS);
        waitForMarkExpiry();
        long refusals = refusals();
        List<String> warnings = coordinator().callOnInstance(() -> {
            int warn = Guardrails.instance.getPageSizeWarnThreshold();
            int fail = Guardrails.instance.getPageSizeFailThreshold();
            Guardrails.instance.setPageSizeThreshold(5, fail);
            try
            {
                return executeAsClient(query, PageSize.inRows(100), rows -> {});
            }
            finally
            {
                Guardrails.instance.setPageSizeThreshold(warn, fail);
            }
        });
        Assertions.assertThat(refusals()).isGreaterThan(refusals);
        Assertions.assertThat(warnings).filteredOn(warning -> warning.contains("page size")).hasSize(1);
    }

    /**
     * When the replica in CASSANDRA_5 refuses a read paged by bytes that the coordinator sent before it knew of
     * that replica, the read again pages by rows, with the warning once.
     */
    @Test
    public void testRowPagingOfRefusedBytePagedRead() throws Throwable
    {
        hidePeers();
        String query = String.format("SELECT k FROM %s.groups WHERE n >= 0 AND a = 'APPLE'", KS);
        waitForMarkExpiry();
        long refusals = refusals();
        // the byte page holds the 90 rows, the row pages instead of it are capped by the page_size fail threshold
        List<String> warnings = coordinator().callOnInstance(() -> {
            int warn = Guardrails.instance.getPageSizeWarnThreshold();
            int fail = Guardrails.instance.getPageSizeFailThreshold();
            Guardrails.instance.setPageSizeThreshold(warn, 50);
            Hiding.hideBytePagingPeersOnce.set(true);
            try
            {
                return executeAsClient(query, PageSize.inBytes(1 << 20), rows -> Assertions.assertThat(rows.result.size()).isEqualTo(50));
            }
            finally
            {
                Guardrails.instance.setPageSizeThreshold(warn, fail);
            }
        });
        Assertions.assertThat(refusals()).isGreaterThan(refusals);
        Assertions.assertThat(warnings).filteredOn(warning -> warning.contains("Paging in bytes")).hasSize(1);
    }

    /**
     * The coordinator sends the replica in CASSANDRA_5 a multi-range read, which its serialization refuses,
     * before writing anything, also for a read larger than the large message threshold. The read fails right away,
     * with the reason in the log, and the coordinator doesn't reconnect to that replica.
     */
    @Test
    public void testMultiRangeReadRefused() throws Throwable
    {
        long mark = coordinator().logs().mark();
        // a range read without index of more than the large message threshold, for the large message connection
        String value = "x".repeat(40 * 1024);
        String unindexed = String.format("SELECT k FROM %s.g WHERE w = ? AND w2 = ? ALLOW FILTERING", KS);
        cluster.coordinator(1).execute(unindexed, ConsistencyLevel.ALL, value, value);
        long connections = successfulConnections();

        Hiding.multiRangeReadsToAll.set(true);
        String large = String.format("SELECT k FROM %s.g WHERE s = ? AND u = ?", KS);
        for (Object[] query : new Object[][]{ { String.format("SELECT k FROM %s.g WHERE v = 0", KS) }, { large, value, value } })
        {
            long start = System.nanoTime();
            Object[] values = Arrays.copyOfRange(query, 1, query.length);
            Assertions.assertThatThrownBy(() -> cluster.coordinator(1).execute((String) query[0], ConsistencyLevel.ALL, values))
                      .hasMessageContaining("Operation failed");
            Assertions.assertThat(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start)).isLessThan(10);
        }
        Hiding.multiRangeReadsToAll.set(false);

        long start = System.nanoTime();
        Assertions.assertThat(cluster.coordinator(1).execute(String.format("SELECT * FROM %s.g", KS), ConsistencyLevel.ALL).length).isEqualTo(GROUPING_ROWS);
        Assertions.assertThat(TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - start)).isLessThan(10);
        cluster.coordinator(1).execute(unindexed, ConsistencyLevel.ALL, value, value);
        Assertions.assertThat(successfulConnections()).isEqualTo(connections);

        Assertions.assertThat(coordinator().logs().grep(mark, "Cannot serialize a multi-range read command for messaging version " +
                                                              MessagingService.VERSION_50).getResult()).isNotEmpty();
    }

    /**
     * Starts three Apache Cassandra 5.0 nodes, creates the schema, and moves nodes 1 and 2 to this release in
     * CASSANDRA_5.
     */
    static UpgradeableCluster startCluster() throws Throwable
    {
        Version apache = ApacheMixedClusterTestBase.apacheVersion();
        UpgradeableCluster cluster = UpgradeableCluster.build(3)
                                                       .withVersion(apache)
                                                       // Apache Cassandra 5.0 refuses ANN indexes on several data directories
                                                       .withDataDirCount(1)
                                                       .withInstanceInitializer(Hiding::install)
                                                       .withConfig(config -> config.with(NETWORK, GOSSIP, NATIVE_PROTOCOL)
                                                                                   .set("storage_compatibility_mode", "NONE")
                                                                                   .set("paxos_variant", "v2")
                                                                                   .set("read_request_timeout", "60s")
                                                                                   .set("range_request_timeout", "60s")
                                                                                   .set("read_thresholds_enabled", true)
                                                                                   .set("local_read_size_warn_threshold", "1KiB"))
                                                       // Apache Cassandra 5.0's NativeLibrary classes have other method signatures than this build's
                                                       .withSharedClasses(name -> !name.startsWith("org.apache.cassandra.utils.NativeLibrary") && AbstractCluster.SHARED_PREDICATE.test(name))
                                                       .start();
        cluster.schemaChange("CREATE KEYSPACE " + KS + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
        cluster.schemaChange("CREATE TABLE " + KS + ".t (k int PRIMARY KEY, n int, s set<int>, a text, m map<text, int>, vec vector<float, 2>)");
        cluster.schemaChange("CREATE CUSTOM INDEX n_idx ON " + KS + ".t(n) USING 'StorageAttachedIndex'");
        cluster.schemaChange("CREATE CUSTOM INDEX a_idx ON " + KS + ".t(a) USING 'StorageAttachedIndex' WITH OPTIONS = { 'case_sensitive': 'false' }");
        cluster.schemaChange("CREATE CUSTOM INDEX m_idx ON " + KS + ".t(entries(m)) USING 'StorageAttachedIndex'");
        cluster.schemaChange("CREATE CUSTOM INDEX vec_idx ON " + KS + ".t(vec) USING 'StorageAttachedIndex'");
        for (int k = 0; k < 3; k++)
            cluster.coordinator(3).execute("INSERT INTO " + KS + ".t (k, n, s, a, m, vec) VALUES (?, ?, {1, 2}, 'Apple', {'a': 1}, [1, " + (2 - k) + "])",
                                           ConsistencyLevel.ALL, k, k);
        // a row on nodes 1 and 3, which the single-partition reads find
        cluster.coordinator(3).execute("INSERT INTO " + KS + ".t (k, n, s, a, m, vec) VALUES (?, 5, {1, 2}, 'Apple', {'a': 1}, [0, 1])",
                                       ConsistencyLevel.ALL, keyWithReplicas(cluster, 1, 3));

        cluster.schemaChange("CREATE TABLE " + KS + ".groups (k int, c int, n int, a text, PRIMARY KEY (k, c))");
        cluster.schemaChange("CREATE CUSTOM INDEX groups_n_idx ON " + KS + ".groups(n) USING 'StorageAttachedIndex'");
        cluster.schemaChange("CREATE CUSTOM INDEX groups_a_idx ON " + KS + ".groups(a) USING 'StorageAttachedIndex' WITH OPTIONS = { 'case_sensitive': 'false' }");
        for (int k = 0; k < GROUP_PARTITIONS; k++)
            for (int c = 0; c < 3; c++)
                cluster.coordinator(3).execute("INSERT INTO " + KS + ".groups (k, c, n, a) VALUES (?, ?, ?, 'Apple')", ConsistencyLevel.ALL, k, c, k * 3 + c);

        cluster.schemaChange("CREATE TABLE " + KS + ".g (k int PRIMARY KEY, v int, s text, u text, w text, w2 text)");
        cluster.schemaChange("CREATE CUSTOM INDEX g_v_idx ON " + KS + ".g(v) USING 'StorageAttachedIndex'");
        cluster.schemaChange("CREATE CUSTOM INDEX g_s_idx ON " + KS + ".g(s) USING 'StorageAttachedIndex'");
        cluster.schemaChange("CREATE CUSTOM INDEX g_u_idx ON " + KS + ".g(u) USING 'StorageAttachedIndex'");
        for (int k = 0; k < GROUPING_ROWS; k++)
            cluster.coordinator(3).execute("INSERT INTO " + KS + ".g (k, v) VALUES (?, ?)", ConsistencyLevel.ALL, k, k % 3);

        for (int node = 1; node <= 2; node++)
            restart(cluster, node, CURRENT_VERSION, "CASSANDRA_5");
        // a read of every range at ALL, so that node 1 has a connection to every node and knows its version
        cluster.coordinator(1).execute("SELECT * FROM " + KS + ".g", ConsistencyLevel.ALL);
        return cluster;
    }

    /**
     * Restarts the node on the given version in the given storage compatibility mode, and waits until it's up and the
     * indexes of a node of this release are queryable.
     */
    static void restart(UpgradeableCluster cluster, int node, Version version, String mode) throws Exception
    {
        IUpgradeableInstance instance = cluster.get(node);
        instance.shutdown().get();
        instance.config().set("storage_compatibility_mode", mode);
        // a node going back to Apache Cassandra 5.0 reads the sstables that this release wrote with UUID identifiers
        if (version != CURRENT_VERSION)
            instance.config().set("uuid_sstable_identifiers_enabled", true);
        instance.setVersion(version);
        instance.startup();
        cluster.forEach(ClusterUtils::awaitRingHealthy);
        if (version == CURRENT_VERSION)
        {
            for (String[] index : new String[][]{ { "t", "n_idx" }, { "t", "a_idx" }, { "t", "m_idx" }, { "t", "vec_idx" },
                                                  { "groups", "groups_n_idx" }, { "groups", "groups_a_idx" },
                                                  { "g", "g_v_idx" }, { "g", "g_s_idx" }, { "g", "g_u_idx" } })
                SAIUtil.awaitIndexQueryableQuietly((IInvokableInstance) instance, KS, index[0], index[1]);
        }
    }

    static void assertKnownVersion(UpgradeableCluster cluster, int observer, int node, int version)
    {
        InetSocketAddress address = cluster.get(node).broadcastAddress();
        org.awaitility.Awaitility.await().atMost(1, TimeUnit.MINUTES).until(() -> ((IInvokableInstance) cluster.get(observer)).callOnInstance(() -> {
            Integer known = MessagingService.instance().versions.getRawIfKnown(InetAddressAndPort.getByAddress(address));
            return known != null && known == version;
        }));
    }

    private static IInvokableInstance coordinator()
    {
        return (IInvokableInstance) cluster.get(1);
    }

    private static List<Integer> execute(String query, ConsistencyLevel consistency, boolean paged)
    {
        List<Integer> keys = new ArrayList<>();
        String cql = String.format(query, KS);
        if (paged)
            cluster.coordinator(1).executeWithPaging(cql, consistency, 1).forEachRemaining(row -> keys.add((Integer) row[0]));
        else
            for (Object[] row : cluster.coordinator(1).execute(cql, consistency))
                keys.add((Integer) row[0]);
        return keys;
    }

    /** The reads at SERIAL coordinated by node 1 that failed, such as one whose Paxos prepare node 3 refused. */
    private static long paxosReadFailures()
    {
        return coordinator().callOnInstance(() -> ClientRequestsMetricsProvider.instance.metrics(KS).casReadMetrics.failures.getCount());
    }

    static List<Object> keys(Object[][] rows)
    {
        List<Object> keys = new ArrayList<>();
        for (Object[] row : rows)
            keys.add(row[0]);
        return keys;
    }

    /** The first key of table t whose replicas are the given nodes. */
    static int keyWithReplicas(UpgradeableCluster cluster, int... nodes)
    {
        Set<String> expected = new java.util.TreeSet<>();
        for (int node : nodes)
            expected.add(cluster.get(node).broadcastAddress().getAddress().getHostAddress());
        for (int k = 0; ; k++)
        {
            Set<String> endpoints = new java.util.TreeSet<>();
            for (String endpoint : cluster.get(1).nodetoolResult("getendpoints", KS, "t", String.valueOf(k)).getStdout().trim().split("\\s+"))
                endpoints.add(endpoint.replaceFirst("^/", "").replaceFirst(":\\d+$", ""));
            if (endpoints.equals(expected))
                return k;
        }
    }

    /** Waits past the mark of the last refusal, so that the coordinator makes filters strict again. */
    private static void waitForMarkExpiry() throws InterruptedException
    {
        TimeUnit.MILLISECONDS.sleep(1100);
    }

    /** The messages that node 1 couldn't serialize for node 3. */
    private static long refusals()
    {
        InetSocketAddress address = cluster.get(3).broadcastAddress();
        return coordinator().callOnInstance(() -> {
            InetAddressAndPort node = InetAddressAndPort.getByAddressOverrideDefaults(address.getAddress(), address.getPort());
            OutboundConnections connections = MessagingService.instance().channelManagers.get(node);
            return connections == null ? 0L : connections.small.errorCount() + connections.large.errorCount() + connections.urgent.errorCount();
        });
    }

    /** The connections that node 1 has established to node 3, over all connection types. */
    private static long successfulConnections()
    {
        InetAddress address = cluster.get(3).broadcastAddress().getAddress();
        long connections = 0;
        for (Object[] row : cluster.get(1).executeInternal("SELECT address, successful_connection_attempts FROM system_views.internode_outbound"))
        {
            if (address.equals(row[0]))
                connections += (Long) row[1];
        }
        return connections;
    }

    /**
     * Reads the first page of the given query as a client, for the guardrails, checks its rows and returns the client
     * warnings.
     */
    private static List<String> executeAsClient(String query, PageSize pageSize, Consumer<ResultMessage.Rows> check)
    {
        ClientState state = ClientState.forExternalCalls(new InetSocketAddress(FBUtilities.getJustLocalAddress(), 9042));
        CQLStatement statement = QueryProcessor.getStatement(query, state);
        statement.validate(state);
        QueryOptions options = QueryOptions.create(org.apache.cassandra.db.ConsistencyLevel.ALL, Collections.emptyList(), false,
                                                   pageSize, null, null, ProtocolVersion.CURRENT, null);
        ClientWarn.instance.captureWarnings();
        CoordinatorWarnings.init();
        try
        {
            check.accept((ResultMessage.Rows) statement.execute(new QueryState(state), options, Dispatcher.RequestTime.forImmediateExecution()));
            CoordinatorWarnings.done();
            List<String> warnings = ClientWarn.instance.getWarnings();
            return warnings == null ? Collections.emptyList() : new ArrayList<>(warnings);
        }
        finally
        {
            CoordinatorWarnings.reset();
            ClientWarn.instance.resetWarnings();
        }
    }

    /**
     * Hides from node 1 what it knows of the versions of the other nodes, while the switches are set.
     */
    @Shared
    public static class Hiding
    {
        /** Skips the check of the nodes a query can contact for the DataStax-only parts of its filter. */
        public static final AtomicBoolean skipPeerChecks = new AtomicBoolean();
        /** Makes the check of the nodes a query can contact see no node below DS 10. */
        public static final AtomicBoolean hidePeers = new AtomicBoolean();
        /** Lets the next check for paging in bytes see no node that doesn't support it. */
        public static final AtomicBoolean hideBytePagingPeersOnce = new AtomicBoolean();
        /** Sends multi-range reads to every node. */
        public static final AtomicBoolean multiRangeReadsToAll = new AtomicBoolean();

        static void reset()
        {
            skipPeerChecks.set(false);
            hidePeers.set(false);
            hideBytePagingPeersOnce.set(false);
            multiRangeReadsToAll.set(false);
        }

        public static void install(ClassLoader classLoader, Integer node)
        {
            // only node 1 runs this release with the injections; the Apache nodes don't have these classes
            if (node != 1 || classLoader.getResource("org/apache/cassandra/gms/DataStaxFeatureSupport.class") == null)
                return;
            new ByteBuddy().rebase(RowFilter.class)
                           .method(named("validateForPeers"))
                           .intercept(MethodDelegation.to(ValidateForPeers.class))
                           .method(named("computePeerVersions"))
                           .intercept(MethodDelegation.to(ComputePeerVersions.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(DataStaxFeatureSupport.class)
                           .method(named("supportsBytePaging"))
                           .intercept(MethodDelegation.to(SupportsBytePaging.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
            new ByteBuddy().rebase(EndpointGroupingRangeCommandIterator.class)
                           .method(named("canSendMultiRangeRead"))
                           .intercept(MethodDelegation.to(CanSendMultiRangeRead.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }
    }

    public static class ValidateForPeers
    {
        @SuppressWarnings("unused")
        public static void validateForPeers(String keyspace, org.apache.cassandra.db.ConsistencyLevel consistency, boolean filteredBySAI,
                                            @SuperCall Callable<Void> zuper) throws Exception
        {
            if (!Hiding.skipPeerChecks.get())
                zuper.call();
        }
    }

    public static class ComputePeerVersions
    {
        @SuppressWarnings("unused")
        public static Set<Integer> computePeerVersions(String keyspace, String datacenter, @SuperCall Callable<Set<Integer>> zuper) throws Exception
        {
            return Hiding.hidePeers.get() ? Collections.emptySet() : zuper.call();
        }
    }

    public static class SupportsBytePaging
    {
        @SuppressWarnings("unused")
        public static boolean supportsBytePaging(org.apache.cassandra.db.ConsistencyLevel consistency,
                                                 @SuperCall Callable<Boolean> zuper) throws Exception
        {
            return Hiding.hideBytePagingPeersOnce.getAndSet(false) || zuper.call();
        }
    }

    public static class CanSendMultiRangeRead
    {
        @SuppressWarnings("unused")
        public static boolean canSendMultiRangeRead(InetAddressAndPort endpoint, @SuperCall Callable<Boolean> zuper) throws Exception
        {
            return Hiding.multiRangeReadsToAll.get() || zuper.call();
        }
    }
}
