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

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import com.google.common.base.Strings;
import com.google.common.util.concurrent.Uninterruptibles;
import com.vdurmont.semver4j.Semver;

import org.apache.commons.lang3.ArrayUtils;
import org.awaitility.Awaitility;
import org.junit.Assume;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ReadCommand.PotentialTxnConflicts;
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.SinglePartitionReadQuery;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.distributed.UpgradeableCluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.api.IInstanceConfig;
import org.apache.cassandra.distributed.api.IInvokableInstance;
import org.apache.cassandra.distributed.api.IIsolatedExecutor.SerializableCallable;
import org.apache.cassandra.distributed.api.IUpgradeableInstance;
import org.apache.cassandra.distributed.impl.InstanceConfig;
import org.apache.cassandra.distributed.shared.Versions;
import org.apache.cassandra.distributed.shared.Versions.Version;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Hex;

import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.impl.AbstractCluster.CURRENT_VERSION;
import static org.apache.cassandra.distributed.impl.AbstractCluster.SHARED_PREDICATE;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Reads paged in bytes, and aggregations in subpages in bytes, along the upgrade procedure from a DataStax 4.0 or 5.0
 * build, with real builds: at every stage, through every node, they return the rows that reads paged in rows return,
 * and an unpaged read under the page weight guardrail returns as many rows from every replica. Each node has
 * partitions of rows with a static row larger than a page, with expired collection cells, also read with the map, with
 * an expired row liveness, with overwritten maps, with cells that the reads fetch but don't select, and with every
 * other row alive under a TTL of a day, read at ONE; reads at ALL read partitions of two replicas with rows deleted on
 * one of them. Both tables have an SAI index, which range reads use.
 */
public abstract class BytePagingUpgradeTestBase extends UpgradeTestBase
{
    private static final int NODES = 3;
    static final int ROWS = 100;
    static final int PAGE_BYTES = 1000;
    private static final int SUB_PAGE_BYTES = 1024;
    private static final String RF1 = "ks1";
    private static final String RF2 = "ks2";
    private static final String INDEX_RESTRICTION = "v >= 50";
    private static final String TABLE = "CREATE TABLE %s.%s (pk int, ck int, s text static, v int, w int, x int, m map<int, text>, PRIMARY KEY (pk, ck))";

    private final String[] stages = new String[NODES + 1];
    private final int[][] partitions = new int[NODES + 1][];
    private final int[][] pairs = new int[NODES + 1][NODES + 1];
    private final List<String> problems = new ArrayList<>();
    private final AtomicInteger multiRangeReads = new AtomicInteger();

    /**
     * The version of the single dtest jar in the directory that the given property names, skipping without it, with
     * {@link BytePagingReads} after the jar's classes.
     */
    protected static Version version(CassandraRelevantProperties directory) throws IOException
    {
        String dir = directory.getString();
        Assume.assumeTrue("No dtest jar directory set with -D" + directory.getKey(), dir != null && !dir.isEmpty());
        File[] jars = new File(dir).listFiles((d, name) -> name.startsWith("dtest-") && name.endsWith(".jar"));
        if (jars == null || jars.length != 1)
            throw new IllegalStateException("Expected one dtest jar in " + dir + ", found " + (jars == null ? 0 : jars.length));
        String name = jars[0].getName();
        Semver semver = new Semver(name.substring("dtest-".length(), name.length() - ".jar".length()), Semver.SemverType.LOOSE);
        Version version = Versions.find(new File(dir)).getLatest(semver);
        return new Version(version.version, ArrayUtils.add(version.classpath, readsJar()));
    }

    /**
     * A jar of {@link BytePagingReads} alone. The nodes of earlier builds get no other class of this build: the harness
     * would take one that an earlier build lacks for that build's own.
     */
    private static URL readsJar() throws IOException
    {
        String name = BytePagingReads.class.getName().replace('.', '/') + ".class";
        Path jar = Files.createTempFile("byte-paging-reads", ".jar");
        jar.toFile().deleteOnExit();
        try (InputStream in = BytePagingReads.class.getClassLoader().getResourceAsStream(name);
             JarOutputStream out = new JarOutputStream(Files.newOutputStream(jar)))
        {
            out.putNextEntry(new JarEntry(name));
            in.transferTo(out);
            out.closeEntry();
        }
        return jar.toUri().toURL();
    }

    /** The storage compatibility mode of the nodes of the given earlier build, or null for none. */
    protected abstract String earlierMode();

    /** The name of the earlier build in the stages that the problems report. */
    protected abstract String earlierName();

    /**
     * Starts the cluster on the earlier build, checks the reads, and runs the given stages, each a node and what it
     * restarts as, a storage compatibility mode of this build or the earlier build, checking the reads after each.
     */
    protected void run(Version earlier, Object... restarts) throws Throwable
    {
        try (UpgradeableCluster cluster = UpgradeableCluster.build(NODES)
                                                           .withVersion(earlier)
                                                           .withVNodes()
                                                           .withTokenCount(4)
                                                           .withConfig(config -> {
                                                               if (earlier.version.getMajor() == 4)
                                                                   DataStax40UpgradeTestBase.removeSettings40Rejects(config);
                                                               config.with(NETWORK, GOSSIP)
                                                                     .set("read_request_timeout_in_ms", TimeUnit.SECONDS.toMillis(30))
                                                                     .set("range_request_timeout_in_ms", TimeUnit.SECONDS.toMillis(30));
                                                               setMode(config, earlierMode());
                                                           })
                                                           // the JNA wrapper of the earlier builds has other method signatures than this build's
                                                           .withSharedClasses(s -> !s.startsWith("org.apache.cassandra.utils.NativeLibrary") && SHARED_PREDICATE.test(s))
                                                           .start())
        {
            cluster.filters().verbs(Verb.MULTI_RANGE_REQ.id).messagesMatching((from, to, message) -> {
                multiRangeReads.incrementAndGet();
                return false;
            }).drop();
            for (int n = 1; n <= NODES; n++)
                stages[n] = earlierName();
            populate(cluster);
            check(cluster);
            for (int i = 0; i < restarts.length; i += 2)
            {
                restart(cluster, earlier, (Integer) restarts[i], (String) restarts[i + 1]);
                check(cluster);
            }
        }
        assertThat(problems).isEmpty();
    }

    private static void setMode(IInstanceConfig config, String mode)
    {
        if (mode == null)
            ((InstanceConfig) config).remove("storage_compatibility_mode");
        else
            config.set("storage_compatibility_mode", mode);
    }

    private void restart(UpgradeableCluster cluster, Version earlier, int n, String mode) throws Exception
    {
        IUpgradeableInstance node = cluster.get(n);
        node.shutdown().get();
        boolean toEarlier = mode.equals(earlierName());
        setMode(node.config(), toEarlier ? earlierMode() : mode);
        node.setVersion(toEarlier ? earlier : CURRENT_VERSION);
        node.startup();
        stages[n] = toEarlier ? earlierName() : "6.0 " + mode;
        awaitReads(cluster);
    }

    /** Waits until every node reads from every other node. */
    private void awaitReads(UpgradeableCluster cluster)
    {
        Awaitility.await().atMost(2, TimeUnit.MINUTES).ignoreExceptions().untilAsserted(() -> {
            for (int c = 1; c <= NODES; c++)
            {
                for (int n = 1; n <= NODES; n++)
                    cluster.coordinator(c).execute("SELECT pk FROM " + RF1 + ".t WHERE pk = ? LIMIT 1", ConsistencyLevel.ONE, partitions[n][0]);
            }
        });
    }

    private void populate(UpgradeableCluster cluster)
    {
        cluster.schemaChange("CREATE KEYSPACE " + RF1 + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
        cluster.schemaChange("CREATE KEYSPACE " + RF2 + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
        cluster.schemaChange(String.format(TABLE, RF1, "t"));
        cluster.schemaChange(String.format(TABLE, RF2, "t") + " WITH read_repair = 'NONE'");
        for (String keyspace : new String[]{ RF1, RF2 })
            cluster.schemaChange("CREATE CUSTOM INDEX ON " + keyspace + ".t (v) USING 'StorageAttachedIndex'");
        String value = Strings.repeat("x", PAGE_BYTES / 2);
        int key = 0;
        for (int n = 1; n <= NODES; n++)
        {
            int[] keys = partitions[n] = new int[6];
            for (int i = 0; i < keys.length; i++)
            {
                keys[i] = keyWithReplicas(cluster, RF1, key, n);
                key = keys[i] + 1;
            }
            write(cluster, RF1, keys[0], "INSERT INTO %s (pk, s) VALUES (?, '" + Strings.repeat("x", 2 * PAGE_BYTES) + "')", false);
            write(cluster, RF1, keys[0], "INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", true);
            write(cluster, RF1, keys[1], "UPDATE %s SET m = m + {0: 'a'} WHERE pk = ? AND ck = ?", true);
            write(cluster, RF1, keys[1], "UPDATE %s USING TTL 1 SET m = m + {1: '" + value + "', 2: '" + value + "'} WHERE pk = ? AND ck = ?", true);
            write(cluster, RF1, keys[2], "INSERT INTO %s (pk, ck) VALUES (?, ?) USING TTL 1", true);
            write(cluster, RF1, keys[2], "UPDATE %s SET v = 0 WHERE pk = ? AND ck = ?", true);
            write(cluster, RF1, keys[3], "UPDATE %s SET m = {0: '" + Strings.repeat("x", PAGE_BYTES / 4) + "'} WHERE pk = ? AND ck = ?", true);
            write(cluster, RF1, keys[4], "UPDATE %s SET v = 0, w = 0 WHERE pk = ? AND ck = ?", true);
            write(cluster, RF1, keys[5], "INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?) USING TTL ?", true);
        }
        // cells fetched but not selected, older than an expired row liveness in another sstable
        for (int n = 1; n <= NODES; n++)
            cluster.get(n).flush(RF1);
        for (int n = 1; n <= NODES; n++)
            write(cluster, RF1, partitions[n][4], "INSERT INTO %s (pk, ck, x) VALUES (?, ?, 0) USING TTL 1", true);

        // for each pair of replicas, two partitions, with every third row deleted on one or the other
        key = 0;
        for (int i = 1; i <= NODES; i++)
        {
            for (int j = 1; j <= NODES; j++)
            {
                if (i == j)
                    continue;
                int pk = pairs[i][j] = key = keyWithReplicas(cluster, RF2, key, i, j);
                key++;
                write(cluster, RF2, pk, "INSERT INTO %s (pk, s) VALUES (?, '" + Strings.repeat("x", 2 * PAGE_BYTES) + "')", false);
                write(cluster, RF2, pk, "INSERT INTO %s (pk, ck, v) VALUES (?, ?, ?)", true);
                write(cluster, RF2, pk, "UPDATE %s USING TTL 1 SET m = m + {1: '" + value + "'} WHERE pk = ? AND ck = ?", true);
                for (int ck = 0; ck < ROWS; ck += 3)
                    cluster.get(i).executeInternal("DELETE FROM " + RF2 + ".t WHERE pk = ? AND ck = ?", pk, ck);
            }
        }
        // the cells written with a TTL of 1 second expire
        Uninterruptibles.sleepUninterruptibly(2, TimeUnit.SECONDS);
    }

    /**
     * Writes the statement for the partition at ALL, for each row if it has a clustering, and the row's number as v,
     * with a TTL of a day on every other row for a fourth marker.
     */
    private static void write(UpgradeableCluster cluster, String keyspace, int pk, String statement, boolean perRow)
    {
        String query = String.format(statement, keyspace + ".t");
        if (!perRow)
        {
            cluster.coordinator(1).execute(query, ConsistencyLevel.ALL, pk);
            return;
        }
        int markers = query.length() - query.replace("?", "").length();
        for (int ck = 0; ck < ROWS; ck++)
        {
            Object[] values = markers == 4 ? new Object[]{ pk, ck, ck, ck % 2 * 86400 }
                                           : markers == 3 ? new Object[]{ pk, ck, ck } : new Object[]{ pk, ck };
            cluster.coordinator(1).execute(query, ConsistencyLevel.ALL, values);
        }
    }

    private void check(UpgradeableCluster cluster)
    {
        StringBuilder in1 = new StringBuilder();
        for (int n = 1; n <= NODES; n++)
        {
            for (int pk : partitions[n])
                in1.append(in1.length() == 0 ? "" : ", ").append(pk);
        }
        StringBuilder in2 = new StringBuilder();
        for (int i = 1; i <= NODES; i++)
        {
            for (int j = 1; j <= NODES; j++)
            {
                if (i != j)
                    in2.append(in2.length() == 0 ? "" : ", ").append(pairs[i][j]);
            }
        }
        for (int c = 1; c <= NODES; c++)
        {
            IInvokableInstance coordinator = (IInvokableInstance) cluster.get(c);
            String context = stage() + ", coordinator " + c;
            for (int n = 1; n <= NODES; n++)
            {
                for (int pk : partitions[n])
                {
                    compare(coordinator, "SELECT ck, v FROM " + RF1 + ".t WHERE pk = " + pk, "ONE", context);
                    compare(coordinator, "SELECT count(*) FROM " + RF1 + ".t WHERE pk = " + pk, "ONE", context);
                }
                compare(coordinator, "SELECT ck, m FROM " + RF1 + ".t WHERE pk = " + partitions[n][1], "ONE", context);
                compare(coordinator, "SELECT v FROM " + RF1 + ".t WHERE pk = " + partitions[n][4], "ONE", context);
                checkStaticRowCount(coordinator, partitions[n][0], context);
            }
            for (int i = 1; i <= NODES; i++)
            {
                for (int j = 1; j <= NODES; j++)
                {
                    if (i != j)
                        compare(coordinator, "SELECT ck, v FROM " + RF2 + ".t WHERE pk = " + pairs[i][j], "ALL", context);
                }
            }
            for (Object[] keyspace : new Object[][]{ { RF1, "ONE", in1 }, { RF2, "ALL", in2 } })
            {
                for (String query : new String[]{ "SELECT pk, ck, v FROM %s.t WHERE pk IN (%s)",
                                                  "SELECT pk, ck, v FROM %s.t",
                                                  "SELECT pk, ck FROM %s.t LIMIT 150",
                                                  "SELECT pk, ck FROM %s.t PER PARTITION LIMIT 20",
                                                  "SELECT pk, ck FROM %s.t WHERE pk IN (%s) PER PARTITION LIMIT 20",
                                                  "SELECT pk, ck, v FROM %s.t WHERE " + INDEX_RESTRICTION,
                                                  "SELECT pk, ck, count(*) FROM %s.t GROUP BY pk, ck",
                                                  "SELECT pk, count(*) FROM %s.t GROUP BY pk",
                                                  "SELECT count(*) FROM %s.t" })
                    compare(coordinator, String.format(query, keyspace[0], keyspace[2]), (String) keyspace[1], context);
            }
            if (stages[c].startsWith("6.0"))
                checkPageWeight(coordinator, context);
        }
    }

    private String stage()
    {
        StringBuilder stage = new StringBuilder();
        for (int n = 1; n <= NODES; n++)
            stage.append(n == 1 ? "" : ", ").append("node ").append(n).append(' ').append(stages[n]);
        return stage.toString();
    }

    /**
     * Checks the first byte page of a partition with a static row larger than a page: while a node of the earlier build
     * is in the cluster, the nodes count the bytes as DataStax 5.0 does, without the static row of a partition that has
     * other rows, and the page holds several rows; once every node runs this build, they count as Apache 6.0 does,
     * with the static row in every page, which holds one row.
     */
    private void checkStaticRowCount(IInvokableInstance coordinator, int pk, String context)
    {
        String query = "SELECT s, ck, v FROM " + RF1 + ".t WHERE pk = " + pk;
        int rows = compare(coordinator, query, "ONE", context).get(0).size();
        boolean earlier = Arrays.asList(stages).contains(earlierName());
        if (earlier ? rows == 1 : rows != 1)
            problems.add(context + ": " + query + " returned " + rows + " rows in its first page of " + PAGE_BYTES + " bytes");
    }

    /**
     * Compares the rows of the query in byte pages, or for an aggregation in pages of rows with subpages in bytes, with
     * its rows in one page of rows, with subpages that hold every row. A byte page of 50 rows or more holds fewer rows
     * than the result: no row of the table is smaller than 20 bytes.
     */
    private List<List<String>> compare(IInvokableInstance coordinator, String query, String consistency, String context)
    {
        boolean aggregation = query.contains("count(");
        coordinator.runOnInstance(BytePagingReads.aggregationSubPageBytes(Integer.MAX_VALUE));
        List<String> expected = rows(coordinator.callOnInstance(BytePagingReads.read(query, consistency, Integer.MAX_VALUE, false)));
        coordinator.runOnInstance(BytePagingReads.aggregationSubPageBytes(SUB_PAGE_BYTES));
        multiRangeReads.set(0);
        List<List<String>> pages = coordinator.callOnInstance(aggregation ? BytePagingReads.read(query, consistency, 1000, false)
                                                                          : BytePagingReads.read(query, consistency, PAGE_BYTES, true));
        if (query.contains(INDEX_RESTRICTION) && multiRangeReads.get() == 0)
            problems.add(context + ": " + query + " at " + consistency + " read no ranges with MULTI_RANGE_REQ in byte pages");
        List<String> actual = rows(pages);
        if (!actual.equals(expected))
            problems.add(context + ": " + query + " at " + consistency + " returned " + actual.size() + " rows instead of " + expected.size()
                         + (aggregation ? " (" + actual + " instead of " + expected + ')' : ""));
        else if (!aggregation && expected.size() >= 50 && pages.get(0).size() == expected.size())
            problems.add(context + ": " + query + " at " + consistency + " returned its " + expected.size() + " rows in one page of " + PAGE_BYTES + " bytes");
        return pages;
    }

    /**
     * Checks that an unpaged read of a partition at ONE, under a page weight guardrail of a page's size, returns as many
     * rows from every replica, whatever the build of the replica, as from this node for a partition of the same rows.
     */
    private void checkPageWeight(IInvokableInstance coordinator, String context)
    {
        int local = coordinator.config().num();
        for (int i = 0; i < partitions[local].length; i++)
        {
            String query = "SELECT ck, v FROM " + RF1 + ".t WHERE pk = %d";
            List<String> expected = coordinator.callOnInstance(underPageWeight(String.format(query, partitions[local][i])));
            if (expected.size() >= ROWS)
                problems.add(context + ": " + String.format(query, partitions[local][i]) + " returned all its rows under the page weight guardrail");
            for (int n = 1; n <= NODES; n++)
            {
                List<String> actual = coordinator.callOnInstance(underPageWeight(String.format(query, partitions[n][i])));
                if (!actual.equals(expected))
                    problems.add(context + ": " + String.format(query, partitions[n][i]) + " under the page weight guardrail returned "
                                 + actual.size() + " rows instead of " + expected.size());
            }
        }
    }

    /** Reads the query unpaged at ONE as a client of this node with a page weight guardrail of a page's size. */
    static SerializableCallable<List<String>> underPageWeight(String query)
    {
        return underPageWeight(query, false);
    }

    /**
     * Reads the query unpaged at ONE as a client of this node with a page weight guardrail of a page's size, if asked
     * through {@link SelectStatement#executeWithReadQuery} with the command of its single partition.
     */
    static SerializableCallable<List<String>> underPageWeight(String query, boolean partitionCommand)
    {
        return () -> {
            Guardrails.instance.setPageWeightThreshold(null, PAGE_BYTES + "B");
            try
            {
                ClientState client = ClientState.forExternalCalls(new InetSocketAddress(FBUtilities.getJustLocalAddress(), 9042));
                CQLStatement statement = QueryProcessor.getStatement(query, client);
                QueryOptions options = QueryOptions.create(org.apache.cassandra.db.ConsistencyLevel.ONE, Collections.emptyList(), false,
                                                           PageSize.NONE, null, null, ProtocolVersion.CURRENT, null);
                ResultMessage.Rows rows;
                if (partitionCommand)
                {
                    SelectStatement select = (SelectStatement) statement;
                    ReadQuery read = select.getQuery(options, client, select.getSelection().newSelectors(options).getColumnFilter(),
                                                     FBUtilities.nowInSeconds(), select.getLimit(options), select.getPerPartitionLimit(options),
                                                     select.getOffset(options), select.getAggregationSpec(options), PotentialTxnConflicts.DISALLOW);
                    rows = select.executeWithReadQuery(new QueryState(client), options, ((SinglePartitionReadQuery.Group<?>) read).queries.get(0),
                                                       Dispatcher.RequestTime.forImmediateExecution());
                }
                else
                {
                    rows = (ResultMessage.Rows) statement.execute(new QueryState(client), options, Dispatcher.RequestTime.forImmediateExecution());
                }
                List<String> values = new ArrayList<>();
                for (List<byte[]> row : rows.result.rows)
                {
                    StringBuilder hex = new StringBuilder();
                    for (byte[] value : row)
                        hex.append(value == null ? "null" : Hex.bytesToHex(value)).append(' ');
                    values.add(hex.toString().trim());
                }
                return values;
            }
            finally
            {
                Guardrails.instance.setPageWeightThreshold(null, null);
            }
        };
    }

    private static List<String> rows(List<List<String>> pages)
    {
        List<String> rows = new ArrayList<>();
        pages.forEach(rows::addAll);
        return rows;
    }

    /** The first partition key from the given one whose replicas in the keyspace are the given nodes. */
    private static int keyWithReplicas(UpgradeableCluster cluster, String keyspace, int from, int... nodes)
    {
        List<String> addresses = new ArrayList<>();
        for (int n : nodes)
            addresses.add(cluster.get(n).config().broadcastAddress().getAddress().getHostAddress() + ':');
        return ((IInvokableInstance) cluster.get(1)).callOnInstance(BytePagingReads.keyWithReplicas(keyspace, "t", from, addresses));
    }
}
