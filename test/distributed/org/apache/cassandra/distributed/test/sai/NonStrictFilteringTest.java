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
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicBoolean;

import net.bytebuddy.ByteBuddy;
import net.bytebuddy.dynamic.loading.ClassLoadingStrategy;
import net.bytebuddy.implementation.MethodDelegation;
import net.bytebuddy.implementation.bind.annotation.SuperCall;

import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.cql3.CQLStatement;
import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.ByteArrayAccessor;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.distributed.Cluster;
import org.apache.cassandra.distributed.api.ConsistencyLevel;
import org.apache.cassandra.distributed.test.TestBaseImpl;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryState;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.transport.messages.ResultMessage;
import org.apache.cassandra.utils.FBUtilities;

import static net.bytebuddy.matcher.ElementMatchers.named;
import static org.apache.cassandra.distributed.api.Feature.GOSSIP;
import static org.apache.cassandra.distributed.api.Feature.NETWORK;
import static org.apache.cassandra.distributed.shared.AssertUtils.assertRows;
import static org.apache.cassandra.distributed.shared.AssertUtils.row;
import static org.apache.cassandra.distributed.test.sai.SAIUtil.toStrings;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * SAI queries whose row filter replicas can't strictly apply, because they need reconciliation and intersect several
 * mutable columns (CASSANDRA-19018), on a cluster of 3 nodes with non-strict replica filtering enabled. The replicas
 * return candidate rows, which the coordinator filters: partition-restricted reads, short read protection, GROUP BY
 * and stale index entries.
 */
public class NonStrictFilteringTest extends TestBaseImpl
{
    private static Cluster CLUSTER;

    private static final ConsistencyLevel[] CONSISTENCY_LEVELS = { ConsistencyLevel.QUORUM, ConsistencyLevel.ALL };
    private static final ConsistencyLevel[] PARTITION_READ_CONSISTENCY_LEVELS = { ConsistencyLevel.ONE, ConsistencyLevel.QUORUM, ConsistencyLevel.ALL };
    private static final int[] SHORT_READ_PAGE_SIZES = { 1, 2, 3, 5, 100 };
    private static final int[] GROUP_BY_PAGE_SIZES = { 0, 1, 3, 7, 100 };
    private static final int[] ALL_NODES = { 1, 2, 3 };

    @BeforeClass
    public static void setUpCluster() throws IOException
    {
        // Replica warnings about how many SSTable indexes a query reads would fail paged queries: the in-JVM
        // coordinator doesn't initialize CoordinatorWarnings for them.
        // The in-JVM coordinator API pages a query within a single request time, so give the pages of small page sizes
        // together more time than the default.
        CLUSTER = init(Cluster.build(3)
                              .withInstanceInitializer(BBHelper::install)
                              .withConfig(config -> SAIUtil.withNonStrictReplicaFiltering(config, true)
                                                           .set("hinted_handoff_enabled", false)
                                                           .set("sai_sstable_indexes_per_query_warn_threshold", -1)
                                                           .set("read_request_timeout", "30s")
                                                           .set("range_request_timeout", "30s")
                                                           .with(GOSSIP).with(NETWORK))
                              .start());
    }

    @AfterClass
    public static void shutDownCluster()
    {
        if (CLUSTER != null)
            CLUSTER.close();
    }

    @Before
    public void setUp()
    {
        SAIUtil.setNonStrictReplicaFiltering(CLUSTER, true);
    }

    /**
     * Partition-restricted queries that the replicas can't strictly filter are range reads on a single partition.
     * Paging them must never leave that partition, even when the page ends after the last row allowed in it.
     */
    @Test
    public void testPartitionRestrictedPaging()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.partition_restricted_ppl (k int, c int, a int, b int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partition_restricted_ppl(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partition_restricted_ppl(b) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.partition_restricted_skinny (k int PRIMARY KEY, a int, b int) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partition_restricted_skinny(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partition_restricted_skinny(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);

        for (int k = 0; k < 4; k++)
        {
            CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.partition_restricted_skinny(k, a, b) VALUES (?, 1, 2)"), ConsistencyLevel.ALL, k);
            for (int c = 0; c < 3; c++)
                CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.partition_restricted_ppl(k, c, a, b) VALUES (?, ?, 1, 2)"), ConsistencyLevel.ALL, k, c);
        }

        for (ConsistencyLevel cl : PARTITION_READ_CONSISTENCY_LEVELS)
        {
            for (int pageSize : new int[]{ 1, 2, 3, 10 })
            {
                String select = withKeyspace("SELECT k, c, a, b FROM %s.partition_restricted_ppl WHERE k = 0 AND a = 1 AND b = 2");
                assertRows(CLUSTER.coordinator(1).executeWithPaging(select + " PER PARTITION LIMIT 1 LIMIT 4", cl, pageSize),
                           row(0, 0, 1, 2));
                assertRows(CLUSTER.coordinator(1).executeWithPaging(select + " PER PARTITION LIMIT 2", cl, pageSize),
                           row(0, 0, 1, 2), row(0, 1, 1, 2));
                assertRows(CLUSTER.coordinator(1).executeWithPaging(select, cl, pageSize),
                           row(0, 0, 1, 2), row(0, 1, 1, 2), row(0, 2, 1, 2));

                select = withKeyspace("SELECT k, a, b FROM %s.partition_restricted_skinny WHERE k = 0 AND a = 1 AND b = 2");
                assertRows(CLUSTER.coordinator(1).executeWithPaging(select + " LIMIT 4", cl, pageSize), row(0, 1, 2));
                assertRows(CLUSTER.coordinator(1).executeWithPaging(select, cl, pageSize), row(0, 1, 2));
            }
        }
    }

    /**
     * The per-partition limit applies to the whole partition, with or without paging and LIMIT.
     */
    @Test
    public void testPartitionRestrictedPerPartitionLimit()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.partition_restricted_ppl_limit (k int, c int, a int, b int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partition_restricted_ppl_limit(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partition_restricted_ppl_limit(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);

        // a = 1 on all the rows, b = 2 on the even clusterings
        for (int c = 0; c < 6; c++)
            CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.partition_restricted_ppl_limit(k, c, a, b) VALUES (3, ?, 1, ?)"), ConsistencyLevel.ALL, c, c % 2 == 0 ? 2 : 0);

        String select = withKeyspace("SELECT k, c FROM %s.partition_restricted_ppl_limit WHERE k = 3 AND a = 1 AND b = 2");
        for (ConsistencyLevel cl : PARTITION_READ_CONSISTENCY_LEVELS)
        {
            assertRows(CLUSTER.coordinator(1).execute(select + " PER PARTITION LIMIT 1 LIMIT 3", cl), row(3, 0));
            assertRows(CLUSTER.coordinator(1).execute(select + " PER PARTITION LIMIT 2 LIMIT 3", cl), row(3, 0), row(3, 2));
            assertRows(CLUSTER.coordinator(1).execute(select + " LIMIT 2", cl), row(3, 0), row(3, 2));
            for (int pageSize : new int[]{ 1, 2, 3, 4 })
            {
                assertRows(CLUSTER.coordinator(1).executeWithPaging(select + " PER PARTITION LIMIT 1", cl, pageSize), row(3, 0));
                assertRows(CLUSTER.coordinator(1).executeWithPaging(select + " PER PARTITION LIMIT 2", cl, pageSize), row(3, 0), row(3, 2));
                assertRows(CLUSTER.coordinator(1).executeWithPaging(select + " PER PARTITION LIMIT 2 LIMIT 1", cl, pageSize), row(3, 0));
                assertRows(CLUSTER.coordinator(1).executeWithPaging(select, cl, pageSize), row(3, 0), row(3, 2), row(3, 4));
            }
        }
    }

    /**
     * Partition-restricted queries with a per-partition limit on a partition with many more candidate rows than
     * matches. Their per-partition limit is folded into their row limit, so replica filtering protection reads the
     * partition in pages.
     */
    @Test
    public void testPartitionRestrictedPerPartitionLimitOnWidePartition()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.wide_partition (k int, c int, a int, b int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.wide_partition(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.wide_partition(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

        // a = 1 on all the rows of the partition, b = 2 on every 1000th of them, starting with the first one
        int rows = 12000;
        for (int node = 1; node <= 3; node++)
            for (int c = 0; c < rows; c++)
                CLUSTER.get(node).executeInternal(withKeyspace("INSERT INTO %s.wide_partition(k, c, a, b) VALUES (0, ?, 1, ?) USING TIMESTAMP 1"), c, c % 1000 == 0 ? 2 : 0);
        Object[][] matches = new Object[rows / 1000][];
        for (int i = 0; i < matches.length; i++)
            matches[i] = row(i * 1000);

        String select = withKeyspace("SELECT c FROM %s.wide_partition WHERE k = 0 AND a = 1 AND b = 2");
        for (boolean flush : new boolean[]{ false, true })
        {
            if (flush)
                CLUSTER.forEach(i -> i.flush(KEYSPACE));

            for (ConsistencyLevel cl : PARTITION_READ_CONSISTENCY_LEVELS)
            {
                assertRows(CLUSTER.coordinator(1).execute(select + " PER PARTITION LIMIT 1", cl), row(0));
                assertRows(CLUSTER.coordinator(1).execute(select + " PER PARTITION LIMIT 1 LIMIT 1", cl), row(0));
                assertRows(CLUSTER.coordinator(1).execute(select + " PER PARTITION LIMIT 3", cl), row(0), row(1000), row(2000));
                assertRows(CLUSTER.coordinator(1).execute(select + " PER PARTITION LIMIT 2 LIMIT 3", cl), row(0), row(1000));
                assertRows(CLUSTER.coordinator(1).execute(select + " PER PARTITION LIMIT 100", cl), matches);
                assertRows(CLUSTER.coordinator(1).executeWithPaging(select + " PER PARTITION LIMIT 5", cl, 2), row(0), row(1000), row(2000), row(3000), row(4000));
                assertRows(CLUSTER.coordinator(1).executeWithPaging(select + " PER PARTITION LIMIT 100", cl, 5), matches);
            }
        }
    }

    /**
     * SERIAL reads need reconciliation, so partition-restricted queries that the replicas can't strictly filter are
     * range reads at SERIAL too. Range reads don't run Paxos, so they read at QUORUM without the linearizability of a
     * SERIAL read; the results are correct for settled data.
     */
    @Test
    public void testPartitionRestrictedSerialRead()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.partition_restricted_serial (k int, c int, a int, b int, PRIMARY KEY (k, c))"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partition_restricted_serial(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partition_restricted_serial(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);

        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.partition_restricted_serial(k, c, a, b) VALUES (0, 0, 1, 5)"), ConsistencyLevel.ALL);
        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.partition_restricted_serial(k, c, a, b) VALUES (0, 1, 1, 2)"), ConsistencyLevel.ALL);
        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.partition_restricted_serial(k, c, a, b) VALUES (0, 2, 3, 2)"), ConsistencyLevel.ALL);

        for (ConsistencyLevel cl : new ConsistencyLevel[]{ ConsistencyLevel.SERIAL, ConsistencyLevel.LOCAL_SERIAL })
        {
            assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT k, c FROM %s.partition_restricted_serial WHERE k = 0 AND a = 1 AND b = 2"), cl),
                       row(0, 1));
            assertRows(CLUSTER.coordinator(1).executeWithPaging(withKeyspace("SELECT k, c FROM %s.partition_restricted_serial WHERE k = 0 AND a = 1 AND b = 2"), cl, 1),
                       row(0, 1));

            // strict queries are still single-partition reads, with Paxos
            assertRows(CLUSTER.coordinator(1).execute(withKeyspace("SELECT k, c FROM %s.partition_restricted_serial WHERE k = 0 AND a = 1"), cl),
                       row(0, 0), row(0, 1));
        }
    }

    /**
     * Index restrictions nested in a disjunction, with every clustering column restricted by "=" or "IN": reads of such
     * a set of primary keys skip the indexes (see CassandraRelevantProperties#SKIP_INDEXES_ON_FULL_PRIMARY_KEYS), and
     * must still find row 0 of each partition, whose "a" is on one replica and "b" on another; row 1 is on all the
     * replicas. A table without clustering columns always reads a set of primary keys: partitions 0 and 1 of the skinny
     * table have their columns split across the replicas, and partition 2 is on all the replicas.
     */
    @Test
    public void testFullPrimaryKeysWithNestedIndexRestrictions()
    {
        String table = withKeyspace("%s.full_primary_keys");
        CLUSTER.schemaChange("CREATE TABLE " + table + " (k int, c int, a int, b int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'");
        CLUSTER.schemaChange("CREATE INDEX ON " + table + "(a) USING 'sai'");
        CLUSTER.schemaChange("CREATE INDEX ON " + table + "(b) USING 'sai'");
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);
        for (int k = 0; k < 2; k++)
        {
            CLUSTER.get(1).executeInternal("INSERT INTO " + table + " (k, c, a) VALUES (?, 0, 1) USING TIMESTAMP 1", k);
            CLUSTER.get(2).executeInternal("INSERT INTO " + table + " (k, c, b) VALUES (?, 0, 2) USING TIMESTAMP 1", k);
            CLUSTER.coordinator(1).execute("INSERT INTO " + table + " (k, c, a, b) VALUES (?, 1, 1, 2) USING TIMESTAMP 1", ConsistencyLevel.ALL, k);
        }

        String skinny = withKeyspace("%s.full_primary_keys_skinny");
        CLUSTER.schemaChange("CREATE TABLE " + skinny + " (k int PRIMARY KEY, a int, b int) WITH read_repair = 'NONE'");
        CLUSTER.schemaChange("CREATE INDEX ON " + skinny + "(a) USING 'sai'");
        CLUSTER.schemaChange("CREATE INDEX ON " + skinny + "(b) USING 'sai'");
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);
        for (int k = 0; k < 2; k++)
        {
            CLUSTER.get(1).executeInternal("INSERT INTO " + skinny + " (k, a) VALUES (?, 1) USING TIMESTAMP 1", k);
            CLUSTER.get(2).executeInternal("INSERT INTO " + skinny + " (k, b) VALUES (?, 2) USING TIMESTAMP 1", k);
        }
        CLUSTER.coordinator(1).execute("INSERT INTO " + skinny + " (k, a, b) VALUES (2, 1, 2) USING TIMESTAMP 1", ConsistencyLevel.ALL);

        String nested = "((a = 1 AND b = 2) OR (a = 7 AND b = 7))";
        String[][] skinnyQueries = {
            { "k = 0 AND " + nested, "[0]" },
            { "k IN (0, 1, 2) AND ((a = 1 AND b = 2) OR a = 7)", "[0]", "[1]", "[2]" },
            { "k IN (1, 2) AND " + nested, "[1]", "[2]" },
            { "k = 1 AND a = 1 AND b = 2", "[1]" },
        };
        String[][] queries = {
            { "k = 0 AND c = 0 AND " + nested, "[0, 0]" },
            { "k = 0 AND c IN (0, 1) AND " + nested, "[0, 0]", "[0, 1]" },
            { "k IN (0, 1) AND c IN (0, 1) AND " + nested, "[0, 0]", "[0, 1]", "[1, 0]", "[1, 1]" },
            { "k IN (0, 1) AND c = 0 AND ((a = 1 AND b = 2) OR a = 7)", "[0, 0]", "[1, 0]" },
            { "k = 0 AND c IN (0, 1) AND a = 1 AND b = 2", "[0, 0]", "[0, 1]" },
            { "k = 0 AND c >= 0 AND " + nested, "[0, 0]", "[0, 1]" },
        };
        List<String> mismatches = new ArrayList<>();
        for (boolean flush : new boolean[]{ false, true })
        {
            if (flush)
                CLUSTER.forEach(i -> i.flush(KEYSPACE));
            for (boolean isSkinny : new boolean[]{ false, true })
            {
                for (String[] query : isSkinny ? skinnyQueries : queries)
                {
                    String select = isSkinny ? "SELECT k FROM " + skinny + " WHERE " + query[0] + " ALLOW FILTERING"
                                             : "SELECT k, c FROM " + table + " WHERE " + query[0] + " ALLOW FILTERING";
                    List<String> expected = Arrays.asList(Arrays.copyOfRange(query, 1, query.length));
                    String when = (flush ? " after flush" : "") + " at ALL";
                    SAIUtil.check(select + when, expected, () -> sorted(toStrings(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL))), mismatches);
                    SAIUtil.check(select + when + " page size 1", expected,
                                  () -> sorted(toStrings(CLUSTER.coordinator(1).executeWithPaging(select, ConsistencyLevel.ALL, 1))), mismatches);
                }
            }
        }
        assertThat(mismatches).isEmpty();
    }

    /**
     * Partition-restricted queries that the replicas can't strictly filter do blocking read repair.
     */
    @Test
    public void testPartitionRestrictedReadRepair()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.partition_restricted_repair (k int PRIMARY KEY, a int, b int) WITH read_repair = 'BLOCKING'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partition_restricted_repair(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partition_restricted_repair(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);

        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.partition_restricted_repair(k, a) VALUES (0, 1) USING TIMESTAMP 1"), ConsistencyLevel.ALL);
        CLUSTER.get(2).executeInternal(withKeyspace("UPDATE %s.partition_restricted_repair USING TIMESTAMP 2 SET b = 2 WHERE k = 0"));

        String select = withKeyspace("SELECT k, a, b FROM %s.partition_restricted_repair WHERE k = 0 AND a = 1 AND b = 2");
        assertRows(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL), row(0, 1, 2));

        // the read above has completed, so the blocking read repair must have reached all the replicas
        for (int node = 1; node <= CLUSTER.size(); node++)
            assertRows(CLUSTER.get(node).executeInternal(withKeyspace("SELECT k, a, b FROM %s.partition_restricted_repair WHERE k = 0")), row(0, 1, 2));

        // without read repair, the replica missing the update keeps missing it
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.partition_restricted_no_repair (k int PRIMARY KEY, a int, b int) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partition_restricted_no_repair(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.partition_restricted_no_repair(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);

        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.partition_restricted_no_repair(k, a) VALUES (0, 1) USING TIMESTAMP 1"), ConsistencyLevel.ALL);
        CLUSTER.get(2).executeInternal(withKeyspace("UPDATE %s.partition_restricted_no_repair USING TIMESTAMP 2 SET b = 2 WHERE k = 0"));

        select = withKeyspace("SELECT k, a, b FROM %s.partition_restricted_no_repair WHERE k = 0 AND a = 1 AND b = 2");
        assertRows(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL), row(0, 1, 2));
        assertRows(CLUSTER.get(1).executeInternal(withKeyspace("SELECT k, a, b FROM %s.partition_restricted_no_repair WHERE k = 0")), row(0, 1, null));
    }

    /**
     * Disjunctions mixing static and regular columns must be evaluated as written at the coordinator, which filters
     * the candidate rows of replicas that can't strictly filter them.
     */
    @Test
    public void testStaticAndRegularColumnDisjunctions()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.static_disjunctions (k int, c int, s int static, a int, b int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.static_disjunctions(s) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.static_disjunctions(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.static_disjunctions(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnFirstNode(CLUSTER, KEYSPACE);

        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.static_disjunctions(k, c, s, a, b) VALUES (0, 0, 1, 0, 2)"), ConsistencyLevel.ALL);
        CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.static_disjunctions(k, c, s, a, b) VALUES (1, 0, 0, 1, 2)"), ConsistencyLevel.ALL);

        for (boolean flush : new boolean[]{ false, true })
        {
            if (flush)
                CLUSTER.forEach(i -> i.flush(KEYSPACE));

            for (ConsistencyLevel cl : PARTITION_READ_CONSISTENCY_LEVELS)
            {
                // neither branch matches, although each restriction matches in some branch
                String select = withKeyspace("SELECT k, c, s, a, b FROM %s.static_disjunctions WHERE (s = 1 AND a = 1) OR (s = 2 AND b = 2)");
                assertRows(CLUSTER.coordinator(1).execute(select, cl));
                assertRows(CLUSTER.coordinator(1).executeWithPaging(select, cl, 1));

                // the regular column satisfies the disjunction, although the static one doesn't
                select = withKeyspace("SELECT k, c, s, a, b FROM %s.static_disjunctions WHERE k = 1 AND (s = 1 OR a = 1) AND b = 2");
                assertRows(CLUSTER.coordinator(1).execute(select, cl), row(1, 0, 0, 1, 2));
                assertRows(CLUSTER.coordinator(1).executeWithPaging(select, cl, 1), row(1, 0, 0, 1, 2));

                select = withKeyspace("SELECT k, c, s, a, b FROM %s.static_disjunctions WHERE (s = 1 OR a = 1) AND b = 2");
                assertRows(CLUSTER.coordinator(1).execute(select, cl), row(1, 0, 0, 1, 2), row(0, 0, 1, 0, 2));
            }
        }
    }

    /**
     * Index restrictions nested in conjunctions and disjunctions make the row filter non-strict as much as top-level
     * ones do. The replicas hold the same rows, so their responses match. Partition-restricted reads are range reads on
     * a single partition, whose candidate rows the coordinator filters; reads of several partitions with "IN" are
     * single-partition reads, which read data from all the replicas and filter it at the coordinator. The table without
     * indexes gives the expected results. Partition 3 has rows split across the replicas, so only ALL has a known
     * result for it, when the replicas can use the index for the whole filter.
     */
    @Test
    public void testNestedIndexRestrictions()
    {
        String table = withKeyspace("%s.nested");
        String reference = withKeyspace("%s.nested_reference");
        for (String t : new String[]{ table, reference })
            CLUSTER.schemaChange("CREATE TABLE " + t + " (k int, c int, a int, b int, x int, s int static, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'");
        for (String column : new String[]{ "a", "b", "s" })
            CLUSTER.schemaChange("CREATE INDEX ON " + table + '(' + column + ") USING 'sai'");
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

        for (String t : new String[]{ table, reference })
        {
            for (int node = 1; node <= CLUSTER.size(); node++)
            {
                for (int k = 0; k < 3; k++)
                {
                    CLUSTER.get(node).executeInternal("INSERT INTO " + t + " (k, s) VALUES (?, 1) USING TIMESTAMP 1", k);
                    int c = 0;
                    for (int a : new int[]{ 1, 3, 9 })
                        for (int b : new int[]{ 2, 4, 9 })
                            CLUSTER.get(node).executeInternal("INSERT INTO " + t + " (k, c, a, b, x) VALUES (?, ?, ?, ?, ?) USING TIMESTAMP 1", k, c, a, b, c++ % 2);
                }
            }
            // partition 3: the rows of node 1 have a, those of node 2 have b, and node 3 has none
            for (int c = 0; c < 4; c++)
            {
                if (t.equals(reference))
                {
                    CLUSTER.coordinator(1).execute("INSERT INTO " + t + " (k, c, a, b, x) VALUES (3, ?, ?, ?, 0) USING TIMESTAMP 1", ConsistencyLevel.ALL, c, c % 2 == 0 ? 1 : 3, c < 2 ? 2 : 4);
                    continue;
                }
                CLUSTER.get(1).executeInternal("INSERT INTO " + t + " (k, c, a, x) VALUES (3, ?, ?, 0) USING TIMESTAMP 1", c, c % 2 == 0 ? 1 : 3);
                CLUSTER.get(2).executeInternal("INSERT INTO " + t + " (k, c, b) VALUES (3, ?, ?) USING TIMESTAMP 1", c, c < 2 ? 2 : 4);
            }
        }

        String[] filters = {
            "(a = 1 AND b = 2) OR (a = 3 AND b = 4)",
            "(a = 1 AND b = 2)",
            "(a = 1 AND b = 2) OR a = 3",
            "(a = 1 AND b = 2) OR (a = 3 AND b = 4) OR (a = 9 AND b = 9)",
            "x = 1 AND ((a = 1 AND b = 2) OR (a = 3 AND b = 4))",
            "c >= 0 AND ((a = 1 AND b = 2) OR (a = 3 AND b = 4))",
            "x = 1 OR (a = 1 AND b = 2)",
            "c = 8 OR (a = 1 AND b = 2)",
            "a = 1 OR (b = 2 AND (a = 3 OR b = 4))",
            "(s = 1 AND a = 1) OR (s = 2 AND b = 2)",
            "(a = 1 OR a = 3) AND (b = 2 OR b = 4)",
            "((a = 1 OR a = 3) AND b = 2) OR ((a = 9 OR a = 3) AND b = 4)",
        };
        String[] partitions = { "k = 0", "k IN (0)", "k IN (0, 1)", "k IN (2, 0, 1)", "k IN (0, 3)", "k = 3" };

        List<String> mismatches = new ArrayList<>();
        for (boolean flush : new boolean[]{ false, true })
        {
            if (flush)
                CLUSTER.forEach(i -> i.flush(KEYSPACE));

            for (String filter : filters)
            {
                for (String partition : partitions)
                {
                    // top-level index restrictions are rejected with "IN" on several partitions
                    if (partition.contains(",") && filter.equals("(a = 1 AND b = 2)"))
                        continue;
                    // the replicas only relax the filter when they use the index for all of it, so only then can they
                    // find the rows split across them
                    if (partition.contains("3") && (filter.startsWith("x = 1 OR") || filter.startsWith("c = 8 OR")))
                        continue;

                    for (String limit : new String[]{ "", " LIMIT 3" })
                    {
                        String where = " WHERE " + partition + " AND (" + filter + ')' + limit + " ALLOW FILTERING";
                        String select = "SELECT k, c, a, b, x, s FROM " + table + where;
                        List<String> expected = toStrings(CLUSTER.coordinator(1).execute("SELECT k, c, a, b, x, s FROM " + reference + where, ConsistencyLevel.ONE));
                        for (ConsistencyLevel cl : partition.contains("3") ? new ConsistencyLevel[]{ ConsistencyLevel.ALL } : PARTITION_READ_CONSISTENCY_LEVELS)
                        {
                            String when = (flush ? " after flush" : "") + " at " + cl;
                            SAIUtil.check(select + when, expected, () -> toStrings(CLUSTER.coordinator(1).execute(select, cl)), mismatches);
                            SAIUtil.check(select + when + " page size 2", expected, () -> toStrings(CLUSTER.coordinator(2).executeWithPaging(select, cl, 2)), mismatches);
                        }
                    }
                }
            }
        }
        assertThat(mismatches).isEmpty();
    }

    /**
     * Reads of several partitions whose replicas may return candidate rows, with a coordinator that speculates on a
     * third replica, and with read repair when the replicas disagree.
     */
    @Test
    public void testSeveralPartitionsWithSpeculativeRetryAndReadRepair()
    {
        String nested = "((a = 1 AND b = 2) OR (a = 7 AND b = 7))";

        // the coordinator always speculates on a third replica at QUORUM
        String speculating = withKeyspace("%s.speculating");
        CLUSTER.schemaChange("CREATE TABLE " + speculating + " (k int, c int, a int, b int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE' AND speculative_retry = 'ALWAYS'");
        CLUSTER.schemaChange("CREATE INDEX ON " + speculating + "(a) USING 'sai'");
        CLUSTER.schemaChange("CREATE INDEX ON " + speculating + "(b) USING 'sai'");
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);
        for (int k = 0; k < 2; k++)
        {
            CLUSTER.coordinator(1).execute("INSERT INTO " + speculating + " (k, c, a, b) VALUES (?, 0, 1, 2)", ConsistencyLevel.ALL, k);
            CLUSTER.coordinator(1).execute("INSERT INTO " + speculating + " (k, c, a, b) VALUES (?, 1, 1, 5)", ConsistencyLevel.ALL, k);
            CLUSTER.coordinator(1).execute("INSERT INTO " + speculating + " (k, c, a, b) VALUES (?, 2, 3, 2)", ConsistencyLevel.ALL, k);
        }
        String select = "SELECT k, c FROM " + speculating + " WHERE k IN (0, 1) AND " + nested;
        for (ConsistencyLevel cl : new ConsistencyLevel[]{ ConsistencyLevel.QUORUM, ConsistencyLevel.ALL })
        {
            assertThat(toStrings(CLUSTER.coordinator(1).execute(select, cl))).as(select).containsExactlyInAnyOrder("[0, 0]", "[1, 0]");
            assertThat(toStrings(CLUSTER.coordinator(1).executeWithPaging(select, cl, 1))).as(select).containsExactlyInAnyOrder("[0, 0]", "[1, 0]");
            assertThat(toStrings(CLUSTER.coordinator(1).execute(select + " LIMIT 1", cl))).as(select).hasSize(1);
        }

        // a row split across the replicas, which blocking read repair completes on all of them
        String repaired = withKeyspace("%s.repaired");
        CLUSTER.schemaChange("CREATE TABLE " + repaired + " (k int, c int, a int, b int, PRIMARY KEY (k, c)) WITH read_repair = 'BLOCKING'");
        CLUSTER.schemaChange("CREATE INDEX ON " + repaired + "(a) USING 'sai'");
        CLUSTER.schemaChange("CREATE INDEX ON " + repaired + "(b) USING 'sai'");
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);
        CLUSTER.coordinator(1).execute("INSERT INTO " + repaired + " (k, c, a, b) VALUES (0, 0, 1, 5) USING TIMESTAMP 1", ConsistencyLevel.ALL);
        CLUSTER.coordinator(1).execute("INSERT INTO " + repaired + " (k, c, a, b) VALUES (1, 0, 1, 2) USING TIMESTAMP 1", ConsistencyLevel.ALL);
        CLUSTER.get(2).executeInternal("UPDATE " + repaired + " USING TIMESTAMP 2 SET b = 2 WHERE k = 0 AND c = 0");

        select = "SELECT k, c, a, b FROM " + repaired + " WHERE k IN (0, 1) AND " + nested;
        assertThat(toStrings(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ALL))).as(select).containsExactlyInAnyOrder("[0, 0, 1, 2]", "[1, 0, 1, 2]");
        for (int node = 1; node <= CLUSTER.size(); node++)
            assertRows(CLUSTER.get(node).executeInternal("SELECT k, c, a, b FROM " + repaired + " WHERE k = 0"), row(0, 0, 1, 2));
    }

    private static List<String> sorted(List<String> rows)
    {
        List<String> sorted = new ArrayList<>(rows);
        sorted.sort(String::compareTo);
        return sorted;
    }

    /**
     * Partitions whose first candidate rows are filtered out at the coordinator, with per-partition limits, so that
     * short read protection asks the replicas for more, in growing requests. Row-level short read protection requests
     * keep the per-partition limit, so a replica never returns more rows than that. The data is the same on all the
     * replicas, so every consistency level must return the rows that ONE returns.
     */
    @Test
    public void testPerPartitionLimit()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.ppl (k int, c int, a int, b int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.ppl(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.ppl(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

        // a = 1 on all the rows, b = 2 only on the rows with c >= 10
        for (int k = 0; k < 4; k++)
            for (int c = 0; c < 20; c++)
                CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.ppl (k, c, a, b) VALUES (?, ?, 1, ?)"), ConsistencyLevel.ALL, k, c, c >= 10 ? 2 : 3);

        String[] queries = {
            "SELECT k, c FROM %s.ppl WHERE k = 1 AND a = 1 AND b = 2 PER PARTITION LIMIT 1",
            "SELECT k, c FROM %s.ppl WHERE k = 1 AND a = 1 AND b = 2 PER PARTITION LIMIT 2",
            "SELECT k, c FROM %s.ppl WHERE k = 1 AND a = 1 AND b = 2 PER PARTITION LIMIT 3",
            "SELECT k, c FROM %s.ppl WHERE k = 1 AND a = 1 AND b = 2 PER PARTITION LIMIT 2 LIMIT 10",
            "SELECT k, c FROM %s.ppl WHERE k = 1 AND a = 1 AND b = 2 PER PARTITION LIMIT 2 LIMIT 2",
            "SELECT k, c FROM %s.ppl WHERE k = 1 AND a = 1 AND b = 2 LIMIT 2",
            "SELECT k, c FROM %s.ppl WHERE k = 1 AND a = 1 AND b = 2 LIMIT 1",
            "SELECT k, c FROM %s.ppl WHERE a = 1 AND b = 2 PER PARTITION LIMIT 1",
            "SELECT k, c FROM %s.ppl WHERE a = 1 AND b = 2 PER PARTITION LIMIT 2",
            "SELECT k, c FROM %s.ppl WHERE a = 1 AND b = 2 PER PARTITION LIMIT 2 LIMIT 5",
            "SELECT k, c FROM %s.ppl WHERE a = 1 AND b = 2 PER PARTITION LIMIT 3 LIMIT 100",
            "SELECT k, c FROM %s.ppl WHERE a = 1 AND b = 2 LIMIT 3",
            "SELECT k, c FROM %s.ppl WHERE a = 1 AND b = 2 LIMIT 15",
            "SELECT k, c FROM %s.ppl WHERE a = 1 AND b = 2",
            "SELECT k, count(*) FROM %s.ppl WHERE a = 1 AND b = 2 GROUP BY k",
            "SELECT k, count(*) FROM %s.ppl WHERE a = 1 AND b = 2 GROUP BY k LIMIT 2",
            "SELECT k, c FROM %s.ppl WHERE a = 1 AND b = 2 GROUP BY k, c PER PARTITION LIMIT 2",
        };

        List<String> mismatches = new ArrayList<>();
        for (boolean flush : new boolean[]{ false, true })
        {
            if (flush)
                CLUSTER.forEach(i -> i.flush(KEYSPACE));

            for (String query : queries)
                checkAllConsistencyLevels(query, flush, mismatches);
        }
        assertThat(mismatches).isEmpty();
    }

    /**
     * Partitions without clustering columns, with many partitions between the matches.
     */
    @Test
    public void testSkinnyPartitions()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.skinny (k int PRIMARY KEY, a int, b int) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.skinny(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.skinny(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

        // a = 1 on all the rows, b = 2 on 5 of them
        for (int k = 0; k < 300; k++)
            CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.skinny (k, a, b) VALUES (?, 1, ?)"), ConsistencyLevel.ALL, k, k % 60 == 7 ? 2 : 3);

        String[] queries = {
            "SELECT k FROM %s.skinny WHERE a = 1 AND b = 2",
            "SELECT k FROM %s.skinny WHERE a = 1 AND b = 2 LIMIT 1",
            "SELECT k FROM %s.skinny WHERE a = 1 AND b = 2 LIMIT 3",
            "SELECT k FROM %s.skinny WHERE a = 1 AND b = 2 LIMIT 100",
            "SELECT k FROM %s.skinny WHERE a = 1 AND b = 2 PER PARTITION LIMIT 1",
            "SELECT k FROM %s.skinny WHERE a = 1 AND b = 2 PER PARTITION LIMIT 1 LIMIT 3",
            "SELECT count(*) FROM %s.skinny WHERE a = 1 AND b = 2",
        };

        List<String> mismatches = new ArrayList<>();
        for (String query : queries)
            checkAllConsistencyLevels(query, false, mismatches);
        assertThat(mismatches).isEmpty();
    }

    /**
     * With the page weight guardrail, reads have a byte limit, which short read protection requests keep, so replicas
     * can return fewer rows than requested without having reached the end of the partition. Short read protection must
     * then ask for more rows instead of ending the partition. Guardrails don't apply to the internal client state of
     * the in-JVM coordinator API, so the queries run as an anonymous external client.
     */
    @Test
    public void testBytesLimit()
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.bytes_limit (k int, c int, a int, b int, v text, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.bytes_limit(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.bytes_limit(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

        // rows of about 1 KiB, a = 1 on all of them, b = 2 only on the rows with c >= 150
        char[] chars = new char[1000];
        Arrays.fill(chars, 'x');
        String value = new String(chars);
        for (int c = 0; c < 200; c++)
            CLUSTER.coordinator(1).execute(withKeyspace("INSERT INTO %s.bytes_limit (k, c, a, b, v) VALUES (0, ?, 1, ?, ?)"), ConsistencyLevel.ALL, c, c >= 150 ? 2 : 3, value);

        // reads of the coordinator are limited to about 10 rows
        CLUSTER.get(1).runOnInstance(() -> Guardrails.instance.setPageWeightThreshold(null, "10KiB"));
        try
        {
            String[] queries = {
                "SELECT k, c, v FROM %s.bytes_limit WHERE k = 0 AND a = 1 AND b = 2 LIMIT 5",
                "SELECT k, c, v FROM %s.bytes_limit WHERE k = 0 AND a = 1 AND b = 2 PER PARTITION LIMIT 5",
                "SELECT k, c, v FROM %s.bytes_limit WHERE a = 1 AND b = 2 LIMIT 5",
                "SELECT k, c, v FROM %s.bytes_limit WHERE a = 1 AND b = 2 PER PARTITION LIMIT 5",
            };
            // the byte limit is in effect: a read without a limit stops after about 10 rows
            assertThat(executeAsExternalClient(withKeyspace("SELECT k, c, v FROM %s.bytes_limit WHERE k = 0"), ConsistencyLevel.ONE, 0)).hasSizeBetween(1, 20);

            List<String> expected = new ArrayList<>();
            for (int c = 150; c < 155; c++)
                expected.add(Arrays.toString(new Object[]{ 0, c }));
            List<String> mismatches = new ArrayList<>();
            for (String query : queries)
            {
                String select = withKeyspace(query);
                for (ConsistencyLevel cl : new ConsistencyLevel[]{ ConsistencyLevel.ONE, ConsistencyLevel.QUORUM, ConsistencyLevel.ALL })
                {
                    check(select, cl.name(), expected, executeAsExternalClient(select, cl, 0), mismatches);
                    for (int pageSize : SHORT_READ_PAGE_SIZES)
                        check(select, cl + " page size " + pageSize, expected, executeAsExternalClient(select, cl, pageSize), mismatches);
                }
            }
            assertThat(mismatches).isEmpty();
        }
        finally
        {
            CLUSTER.get(1).runOnInstance(() -> Guardrails.instance.setPageWeightThreshold(null, null));
        }
    }

    /**
     * Executes a query whose first two selected columns are ints on node 1, as an anonymous external client, to which
     * guardrails apply.
     *
     * @param pageSize the page size in rows, or 0 to read all the rows at once
     * @return the rows
     */
    private static List<String> executeAsExternalClient(String query, ConsistencyLevel consistencyLevel, int pageSize)
    {
        String consistency = consistencyLevel.name();
        return CLUSTER.get(1).callOnInstance(() -> {
            ClientState clientState = ClientState.forExternalCalls(new InetSocketAddress(FBUtilities.getJustLocalAddress(), 9042));
            CQLStatement statement = QueryProcessor.getStatement(query, clientState);
            statement.validate(clientState);
            List<String> rows = new ArrayList<>();
            PagingState pagingState = null;
            do
            {
                QueryOptions options = QueryOptions.create(org.apache.cassandra.db.ConsistencyLevel.valueOf(consistency),
                                                           Collections.emptyList(),
                                                           false,
                                                           pageSize > 0 ? PageSize.inRows(pageSize) : PageSize.NONE,
                                                           pagingState,
                                                           org.apache.cassandra.db.ConsistencyLevel.SERIAL,
                                                           ProtocolVersion.CURRENT,
                                                           null);
                ResultMessage.Rows result = (ResultMessage.Rows) statement.execute(new QueryState(clientState), options, Dispatcher.RequestTime.forImmediateExecution());
                for (List<byte[]> row : result.result.rows)
                    rows.add(Arrays.toString(new Object[]{ Int32Type.instance.compose(row.get(0), ByteArrayAccessor.instance),
                                                           Int32Type.instance.compose(row.get(1), ByteArrayAccessor.instance) }));
                pagingState = result.result.metadata.getPagingState();
            }
            while (pageSize > 0 && pagingState != null);
            return rows;
        });
    }

    /**
     * Runs the query at QUORUM and ALL, unpaged and paged, and records the results that differ from the result at ONE.
     */
    private static void checkAllConsistencyLevels(String query, boolean flushed, List<String> mismatches)
    {
        String select = withKeyspace(query);
        List<String> expected = toStrings(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ONE));
        String name = query + (flushed ? " after flush" : "");
        for (ConsistencyLevel cl : CONSISTENCY_LEVELS)
        {
            check(name, cl.name(), expected, toStrings(CLUSTER.coordinator(1).execute(select, cl)), mismatches);
            for (int pageSize : SHORT_READ_PAGE_SIZES)
                check(name, cl + " page size " + pageSize, expected, toStrings(CLUSTER.coordinator(1).executeWithPaging(select, cl, pageSize)), mismatches);
        }
    }

    private static void check(String query, String how, List<String> expected, List<String> actual, List<String> mismatches)
    {
        if (!expected.equals(actual))
            mismatches.add(query + " at " + how + ": expected " + expected + " but got " + actual);
    }

    /**
     * GROUP BY queries with a limit or a page size, whose short read protection decides whether a replica has more
     * groups from a GROUP BY counter. That counter only counts a group once the next one starts, so a replica that
     * returned exactly as many groups as the limit looks like it returned one less, and like it has no more. Replicas
     * that filter strictly have the same problem when another replica shadows their first groups, and those that don't
     * return more candidate rows, so the GROUP BY tests run with non-strict replica filtering disabled and enabled.
     * <p>
     * The same rows on all the replicas, so every consistency level must return what ONE returns. Non-strict replicas
     * return the candidate rows of the filter "a = 1 AND b = 2", and the first 20 rows of each partition only match
     * "a = 1", so the coordinator filters out the groups of the first responses, also when a replica returns exactly
     * LIMIT groups, or a page of them.
     */
    @Test
    public void testGroupByWithLimitsAndPaging()
    {
        List<String> mismatches = new ArrayList<>();
        for (boolean nonStrict : new boolean[]{ false, true })
            groupByWithLimitsAndPaging(nonStrict, mismatches);
        assertThat(mismatches).isEmpty();
    }

    private static void groupByWithLimitsAndPaging(boolean nonStrict, List<String> mismatches)
    {
        SAIUtil.setNonStrictReplicaFiltering(CLUSTER, nonStrict);
        CLUSTER.schemaChange(withKeyspace("DROP TABLE IF EXISTS %s.groups"));
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s.groups (k int, c int, a int, b int, PRIMARY KEY (k, c)) WITH read_repair = 'NONE'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.groups(a) USING 'sai'"));
        CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s.groups(b) USING 'sai'"));
        SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

        // 4 partitions of 40 rows, a = 1 on all the rows, b = 2 on the rows with c >= 20
        for (int node = 1; node <= 3; node++)
            for (int k = 0; k < 4; k++)
                for (int c = 0; c < 40; c++)
                    CLUSTER.get(node).executeInternal(withKeyspace("INSERT INTO %s.groups (k, c, a, b) VALUES (?, ?, 1, ?) USING TIMESTAMP 1"), k, c, c >= 20 ? 2 : 3);

        String[] queries = {
            "SELECT c, count(*) FROM %s.groups WHERE k = 1 AND a = 1 AND b = 2 GROUP BY k, c LIMIT 5",
            "SELECT c, count(*) FROM %s.groups WHERE k = 1 AND a = 1 AND b = 2 GROUP BY k, c",
            "SELECT c, count(*) FROM %s.groups WHERE k = 1 AND a = 1 AND b = 2 GROUP BY k, c PER PARTITION LIMIT 5",
            "SELECT k, c, count(*) FROM %s.groups WHERE a = 1 AND b = 2 GROUP BY k, c LIMIT 5",
            "SELECT k, c, count(*) FROM %s.groups WHERE a = 1 AND b = 2 GROUP BY k, c",
            "SELECT k, c, count(*) FROM %s.groups WHERE a = 1 AND b = 2 GROUP BY k, c PER PARTITION LIMIT 2 LIMIT 5",
            "SELECT k, count(*) FROM %s.groups WHERE a = 1 AND b = 2 GROUP BY k LIMIT 2",
            "SELECT k, count(*) FROM %s.groups WHERE a = 1 AND b = 2 GROUP BY k",
            "SELECT count(*) FROM %s.groups WHERE k = 1 AND a = 1 AND b = 2",
        };

        for (boolean flush : new boolean[]{ false, true })
        {
            if (flush)
                CLUSTER.forEach(i -> i.flush(KEYSPACE));

            for (String query : queries)
            {
                String select = withKeyspace(query);
                List<String> expected = toStrings(CLUSTER.coordinator(1).execute(select, ConsistencyLevel.ONE));
                assertThat(expected).as(select).isNotEmpty();
                for (ConsistencyLevel cl : CONSISTENCY_LEVELS)
                    for (int pageSize : GROUP_BY_PAGE_SIZES)
                        check(select, (nonStrict ? " non-strict" : "") + (flush ? " after flush" : ""), cl, pageSize, expected, mismatches);
            }
        }
    }

    /**
     * The partition at which a replica's GROUP BY counter reaches the limit comes back without its static row and rows,
     * but with its partition deletion, which is older than its data here; short read protection asks for that
     * partition again. The same rows are on every node, and the control table has no partition deletion.
     */
    @Test
    public void testPartitionDeletionAtGroupLimit()
    {
        List<String> mismatches = new ArrayList<>();
        for (boolean nonStrict : new boolean[]{ false, true })
            partitionDeletionAtGroupLimit(nonStrict, mismatches);
        assertThat(mismatches).isEmpty();
    }

    private static void partitionDeletionAtGroupLimit(boolean nonStrict, List<String> mismatches)
    {
        SAIUtil.setNonStrictReplicaFiltering(CLUSTER, nonStrict);
        for (boolean deleted : new boolean[]{ false, true })
        {
            String table = (deleted ? "deleted_groups" : "plain_groups") + (nonStrict ? "_non_strict" : "");
            createGroupTable(table, "a", "b", "s");
            if (deleted)
                write(table, ALL_NODES, "DELETE FROM %s USING TIMESTAMP 1 WHERE k = 1");
            // token order: 5, 1
            for (int k : new int[]{ 5, 1 })
            {
                write(table, ALL_NODES, "INSERT INTO %s (k, s) VALUES (?, ?) USING TIMESTAMP 2", k, 100 + k);
                for (int c = 0; c < 3; c++)
                    write(table, ALL_NODES, "INSERT INTO %s (k, c, d, a, b, x) VALUES (?, ?, 0, 1, ?, 0) USING TIMESTAMP 2", k, c, c == 0 ? 3 : 2);
            }
            for (boolean flush : new boolean[]{ false, true })
            {
                if (flush)
                    CLUSTER.forEach(node -> node.flush(KEYSPACE));
                String when = (nonStrict ? " non-strict" : "") + (deleted ? " with a partition deletion" : "") + (flush ? " after flush" : "");
                checkAll(table, "SELECT k, c, s, count(*) FROM %s WHERE a = 1 AND b = 2 GROUP BY k, c LIMIT 3", when, CONSISTENCY_LEVELS, new int[]{ 0, 100 }, mismatches,
                         "[5, 1, 105, 1]", "[5, 2, 105, 1]", "[1, 1, 101, 1]");
                checkAll(table, "SELECT k, c, s, count(*) FROM %s WHERE a = 1 AND b = 2 GROUP BY k, c", when, CONSISTENCY_LEVELS, new int[]{ 3 }, mismatches,
                         "[5, 1, 105, 1]", "[5, 2, 105, 1]", "[1, 1, 101, 1]", "[1, 2, 101, 1]");
                checkAll(table, "SELECT k, c, s, count(*) FROM %s WHERE s = 101 AND b = 2 GROUP BY k, c ALLOW FILTERING", when, CONSISTENCY_LEVELS, new int[]{ 0, 3 }, mismatches,
                         "[1, 1, 101, 1]", "[1, 2, 101, 1]");
                checkAll(table, "SELECT k, c, s, count(*) FROM %s WHERE s > 100 AND b = 2 GROUP BY k, c LIMIT 3 ALLOW FILTERING", when, CONSISTENCY_LEVELS, new int[]{ 0, 3 }, mismatches,
                         "[5, 1, 105, 1]", "[5, 2, 105, 1]", "[1, 1, 101, 1]");
            }
        }
    }

    private static void createGroupTable(String table, String... indexed)
    {
        CLUSTER.schemaChange(withKeyspace("CREATE TABLE %s." + table + " (k int, c int, d int, s int static, a int, b int, x int, PRIMARY KEY (k, c, d))" +
                                          " WITH read_repair = 'NONE' AND speculative_retry = 'NONE'"));
        for (String column : indexed)
            CLUSTER.schemaChange(withKeyspace("CREATE INDEX ON %s." + table + '(' + column + ") USING 'sai'"));
        if (indexed.length > 0)
            SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);
    }

    private static void write(String table, int[] nodes, String statement, Object... args)
    {
        for (int node : nodes)
            CLUSTER.get(node).executeInternal(String.format(statement, KEYSPACE + '.' + table), args);
    }

    private static void checkAll(String table, String query, String when, ConsistencyLevel[] levels, int[] pageSizes, List<String> mismatches, String... expected)
    {
        String select = String.format(query, KEYSPACE + '.' + table);
        for (ConsistencyLevel cl : levels)
            for (int pageSize : pageSizes)
                check(select, when, cl, pageSize, Arrays.asList(expected), mismatches);
    }

    private static void check(String select, String when, ConsistencyLevel cl, int pageSize, List<String> expected, List<String> mismatches)
    {
        List<String> actual;
        try
        {
            actual = pageSize == 0 ? toStrings(CLUSTER.coordinator(1).execute(select, cl))
                                   : toStrings(CLUSTER.coordinator(1).executeWithPaging(select, cl, pageSize));
        }
        catch (Throwable t)
        {
            actual = List.of("ERROR " + t);
        }
        if (!expected.equals(actual))
            mismatches.add(select + when + " at " + cl + (pageSize == 0 ? "" : " page size " + pageSize) + ": expected " + expected + " but got " + actual);
    }

    /**
     * Replicas relax the filtering of non-strict reads only if they have matches in memtables or unrepaired SSTables,
     * which they detect by searching each indexed expression there. Indexes with stale entries (rows written again after
     * a partition deletion, kept in SSTables until compaction) must not make them filter strictly. The stale entries
     * are emulated by making {@link IndexContext#removeRowData} do nothing. Rows have their columns split across nodes 1
     * and 2, written before with a = 1 and b = 2 and deleted with their partition: the index of a keeps a = 1 for them,
     * and that of b keeps b = 2.
     */
    @Test
    public void testNotEqualWithStaleEntries()
    {
        try
        {
            CLUSTER.forEach(node -> node.runOnInstance(() -> BBHelper.keepRemovedRowData.set(true)));
            notEqualWithStaleEntries();
        }
        finally
        {
            CLUSTER.forEach(node -> node.runOnInstance(() -> BBHelper.keepRemovedRowData.set(false)));
        }
    }

    private static void notEqualWithStaleEntries()
    {
        List<String> mismatches = new ArrayList<>();
        for (boolean flush : new boolean[]{ false, true })
        {
            for (boolean rewritten : new boolean[]{ false, true })
            {
                String table = KEYSPACE + ".stale_" + (flush ? "sstable" : "memtable") + (rewritten ? "_rewritten" : "");
                CLUSTER.schemaChange("CREATE TABLE " + table + " (k int PRIMARY KEY, a int, b int, u int) WITH read_repair = 'NONE'");
                CLUSTER.schemaChange("CREATE INDEX ON " + table + "(a) USING 'sai'");
                CLUSTER.schemaChange("CREATE INDEX ON " + table + "(b) USING 'sai'");
                SAIUtil.waitForIndexQueryableOnAllNodes(CLUSTER, KEYSPACE);

                if (rewritten)
                {
                    for (int node = 1; node <= 2; node++)
                    {
                        for (int k = 0; k < 2; k++)
                        {
                            CLUSTER.get(node).executeInternal("INSERT INTO " + table + " (k, a, b, u) VALUES (?, 1, 2, 0) USING TIMESTAMP 1", k);
                            CLUSTER.get(node).executeInternal("DELETE FROM " + table + " USING TIMESTAMP 2 WHERE k = ?", k);
                        }
                    }
                }
                // row 0: a on node 1, b on node 2; row 1: a on node 1, the unindexed u on node 2
                CLUSTER.get(1).executeInternal("INSERT INTO " + table + " (k, a) VALUES (0, 5) USING TIMESTAMP 3");
                CLUSTER.get(2).executeInternal("INSERT INTO " + table + " (k, b) VALUES (0, 7) USING TIMESTAMP 4");
                CLUSTER.get(1).executeInternal("INSERT INTO " + table + " (k, a) VALUES (1, 5) USING TIMESTAMP 5");
                CLUSTER.get(2).executeInternal("INSERT INTO " + table + " (k, u) VALUES (1, 3) USING TIMESTAMP 6");
                if (flush)
                    CLUSTER.forEach(node -> node.flush(KEYSPACE));

                String[][] queries = {
                    { "a != 1 AND b != 2", "[[0, 5, 7, null]]" },
                    { "k = 0 AND a != 1 AND b != 2", "[[0, 5, 7, null]]" },
                    { "a > 1 AND b > 2", "[[0, 5, 7, null]]" },
                    { "a != 1 AND u = 3", "[[1, 5, null, 3]]" },
                    { "k = 1 AND a != 1 AND u = 3", "[[1, 5, null, 3]]" },
                    { "a NOT IN (1, 2) AND u = 3", "[[1, 5, null, 3]]" },
                    { "a != 1", "[[0, 5, 7, null], [1, 5, null, 3]]" },
                };
                for (String[] query : queries)
                {
                    String select = "SELECT k, a, b, u FROM " + table + " WHERE " + query[0] + " ALLOW FILTERING";
                    for (int coordinator = 1; coordinator <= 2; coordinator++)
                    {
                        List<String> rows = new ArrayList<>();
                        for (Object[] row : CLUSTER.coordinator(coordinator).execute(select, ConsistencyLevel.ALL))
                            rows.add(Arrays.toString(row));
                        rows.sort(String::compareTo);
                        if (!rows.toString().equals(query[1]))
                            mismatches.add(select + " on node " + coordinator + ": expected " + query[1] + " but got " + rows);
                    }
                }
            }
        }
        assertThat(mismatches).isEmpty();
    }

    /**
     * Makes {@link IndexContext#removeRowData} do nothing while {@link #keepRemovedRowData} is set, so that the memtable
     * indexes keep the values of the rows that a partition deletion removes.
     */
    public static class BBHelper
    {
        static final AtomicBoolean keepRemovedRowData = new AtomicBoolean();

        @SuppressWarnings("resource")
        public static void install(ClassLoader classLoader, Integer node)
        {
            new ByteBuddy().rebase(IndexContext.class)
                           .method(named("removeRowData"))
                           .intercept(MethodDelegation.to(BBHelper.class))
                           .make()
                           .load(classLoader, ClassLoadingStrategy.Default.INJECTION);
        }

        @SuppressWarnings("unused")
        public static void removeRowData(@SuperCall Callable<Void> zuperCall) throws Exception
        {
            if (!keepRemovedRowData.get())
                zuperCall.call();
        }
    }
}
