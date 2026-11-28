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

package org.apache.cassandra.db.filter;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.distributed.test.log.ClusterMetadataTestHelper;
import org.apache.cassandra.exceptions.IncompatibleMessagingVersionException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.gms.PeerCheckCache;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.inject.ActionBuilder;
import org.apache.cassandra.inject.Expression;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.EndpointMessagingVersions;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.nodes.Nodes;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.ClusterMetadataService;
import org.apache.cassandra.tcm.membership.Location;
import org.apache.cassandra.tcm.membership.NodeId;
import org.apache.cassandra.tcm.membership.NodeState;
import org.apache.cassandra.tcm.membership.NodeVersion;
import org.apache.cassandra.tcm.serialization.Version;
import org.apache.cassandra.tcm.transformations.AlterTopology;
import org.apache.cassandra.utils.CassandraVersion;
import org.apache.cassandra.utils.FBUtilities;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Tests which nodes that a query can contact make {@link RowFilter#validateForPeers} reject a DataStax-only query (an
 * OR), and make the coordinator let replicas relax its filters (see {@link RowFilter#withReplicaFilteringStrictness}),
 * depending on what is known of them. The result of the check is reused until the nodes change.
 */
public class RowFilterPeerGateTest extends CQLTester
{
    private static final String TABLE = "CREATE TABLE %s (k int PRIMARY KEY, a int, b int)";
    private static final String OR = "SELECT k FROM %s WHERE a = 1 OR b = 2 ALLOW FILTERING";
    private static final String BETWEEN = "SELECT k FROM %s WHERE a BETWEEN 0 AND 2 ALLOW FILTERING";

    private String replicatedTable;
    private boolean previousNonStrict;

    @Before
    public void setup() throws Throwable
    {
        previousNonStrict = DatabaseDescriptor.getSAINonStrictReplicaFilteringEnabled();
        DatabaseDescriptor.setSAINonStrictReplicaFilteringEnabled(false);
        String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = " +
                                         "{'class': 'SimpleStrategy', 'replication_factor': '2'}");
        replicatedTable = keyspace + '.' + createTable(keyspace, TABLE);
        createTable(TABLE);
        execute("INSERT INTO %s (k, a, b) VALUES (1, 1, 2)");
    }

    @After
    public void restoreNonStrictFiltering()
    {
        DatabaseDescriptor.setSAINonStrictReplicaFilteringEnabled(previousNonStrict);
    }

    /**
     * The nodes a query can contact are checked again as soon as a node is first seen below DS 10, even if that
     * doesn't change the minimum known messaging version.
     */
    @Test
    public void testNodeNewlySeenBelowDS10() throws Throwable
    {
        // a node below DS 10 that isn't in the ring sets the minimum known version
        InetAddressAndPort outsider = InetAddressAndPort.getByName("127.0.0.9");
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.8");
        MessagingService.instance().versions.set(outsider, MessagingService.VERSION_50);
        try
        {
            // a ring member whose version isn't known, and that isn't alive, isn't counted
            addToRing(peer);
            Gossiper.instance.getEndpointStateForEndpoint(peer).markDead();
            assertAccepted();

            MessagingService.instance().versions.set(peer, MessagingService.VERSION_50);
            assertRejected();
        }
        finally
        {
            removeFromRing(peer);
            MessagingService.instance().versions.reset(peer);
            MessagingService.instance().versions.reset(outsider);
        }
    }

    /**
     * A node on Apache Cassandra 6.0's messaging version can be sent the operators that Apache Cassandra 6.0 knows, such
     * as BETWEEN, but no OR; a node on a DataStax 5.0-based version can be sent an OR, but no BETWEEN.
     */
    @Test
    public void testOperatorsKnownByPeerVersion() throws Throwable
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.8");
        addToRing(peer);
        try
        {
            MessagingService.instance().versions.set(peer, MessagingService.VERSION_60);
            assertEquals(1, execute(BETWEEN).size());
            assertRejected();

            MessagingService.instance().versions.set(peer, MessagingService.VERSION_DS_21);
            assertAccepted();
            assertThatThrownBy(() -> execute(BETWEEN))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessage(String.format(RowFilter.DATASTAX_50_UNSUPPORTED_FEATURE_ERROR, "The BETWEEN operator"));
        }
        finally
        {
            removeFromRing(peer);
            MessagingService.instance().versions.reset(peer);
        }
    }

    /**
     * The nodes that evaluate them differently, from the coordinator and when serialized, can't be sent a map entry
     * restriction on a frozen map partition key, nor on any frozen map when SAI filters the read, nor a negation of a
     * collection element or a map entry whose semantics differ from this node's. Nodes on a DataStax 5.0-based version
     * can't be sent a map entry range with an equality or a CONTAINS on the same map when SAI filters the read. A live
     * node of unknown version counts as one on the minimum version (see #testPeers).
     */
    @Test
    public void testMapEntryRestrictionsAndNegationsByPeerVersion() throws Throwable
    {
        String table = KEYSPACE + '.' + createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, s set<int>, m map<int, int>, " +
                                                    "fm frozen<map<int, int>>)");
        String keyTable = KEYSPACE + '.' + createTable("CREATE TABLE %s (fm frozen<map<int, int>> PRIMARY KEY, v int)");
        int[] versions = { MessagingService.minimum_version, MessagingService.VERSION_50, MessagingService.VERSION_60,
                           MessagingService.VERSION_DS_10, MessagingService.VERSION_DS_21 };

        for (int version : versions)
        {
            assertFeature(table, "fm[1] = 1", version, false, null);
            assertFeature(table, "fm[1] = 1", version, true, RowFilter.FROZEN_MAP_ENTRY_RESTRICTION);
            assertFeature(keyTable, "fm[1] = 1", version, false, RowFilter.FROZEN_MAP_ENTRY_RESTRICTION);
        }
        assertFeature(table, "fm[1] = 1", MessagingService.VERSION_DS_30, true, null);
        assertFeature(keyTable, "fm[1] = 1", MessagingService.VERSION_DS_30, false, null);

        for (String restrictions : new String[]{ "m[1] > 0 AND m CONTAINS KEY 2", "m[2] = 1 AND m[1] > 0",
                                                 "m CONTAINS 3 OR m[1] > 3", "m[1] < 3 OR m CONTAINS KEY 2",
                                                 "s CONTAINS 1 AND m[1] > 0 AND m[2] < 5 AND m[3] >= 1 AND m CONTAINS 4" })
        {
            assertFeature(table, restrictions, MessagingService.VERSION_DS_21, true, RowFilter.MAP_ENTRY_RANGE_WITH_EQUALITY);
            assertFeature(table, restrictions, MessagingService.VERSION_DS_21, false, null);
            assertFeature(table, restrictions, MessagingService.VERSION_DS_30, true, null);
        }
        for (String restrictions : new String[]{ "m[1] > 0 AND m[1] != 2", "m[1] > 0 AND m NOT CONTAINS 3",
                                                 "m[1] > 0 AND m[2] > 0", "m[1] > 0 OR m NOT CONTAINS KEY 2",
                                                 "m[1] > 0 AND m[2] < 5 AND m[3] >= 1 AND s CONTAINS 1",
                                                 "m[1] > 0 AND s CONTAINS 1" })
            assertFeature(table, restrictions, MessagingService.VERSION_DS_21, true, null);

        String notContains = String.format(RowFilter.NEGATION_SEMANTICS, "The NOT CONTAINS operator");
        String notContainsKey = String.format(RowFilter.NEGATION_SEMANTICS, "The NOT CONTAINS KEY operator");
        String mapEntryNotEqual = String.format(RowFilter.NEGATION_SEMANTICS, "The != operator on a map entry");
        assertFeature(table, "s NOT CONTAINS 1", MessagingService.VERSION_60, false, notContains);
        assertFeature(table, "m NOT CONTAINS KEY 1", MessagingService.VERSION_60, false, notContainsKey);
        assertFeature(table, "s NOT CONTAINS 1", MessagingService.VERSION_DS_21, false, null);
        assertFeature(table, "m[1] != 1", MessagingService.VERSION_DS_21, false, null);
        withThreeValuedNegations(() -> {
            assertFeature(table, "s NOT CONTAINS 1", MessagingService.VERSION_60, false, null);
            assertFeature(table, "m NOT CONTAINS KEY 1", MessagingService.VERSION_60, false, null);
            assertFeature(table, "s NOT CONTAINS 1", MessagingService.VERSION_DS_21, false, notContains);
            assertFeature(table, "m[1] != 1", MessagingService.VERSION_DS_21, false, mapEntryNotEqual);
            assertFeature(table, "s NOT CONTAINS 1", MessagingService.VERSION_DS_30, false, null);
        });
    }

    /**
     * A node on a DataStax 5.0-based version makes the coordinator refuse the map entry restrictions that its SAI
     * filtering gets wrong only for a read that SAI filters.
     */
    @Test
    public void testMapEntryRestrictionsFilteredBySAI() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, m map<int, int>, fm frozen<map<int, int>>)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, v, m, fm) VALUES (1, 0, {1: 1, 2: 2}, {1: 1})");
        String frozenEntry = "SELECT k FROM %s WHERE fm[1] = 1 ALLOW FILTERING";
        String rangeWithContains = "SELECT k FROM %s WHERE m[1] > 0 AND m CONTAINS KEY 2 ALLOW FILTERING";
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.8");
        addToRing(peer);
        try
        {
            MessagingService.instance().versions.set(peer, MessagingService.VERSION_DS_21);
            assertEquals(1, execute(frozenEntry).size());
            assertEquals(1, execute(rangeWithContains).size());
            assertThatThrownBy(() -> execute(frozenEntry.replace("WHERE", "WHERE v = 0 AND")))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessage(String.format(RowFilter.DATASTAX_50_UNSUPPORTED_FEATURE_ERROR, RowFilter.FROZEN_MAP_ENTRY_RESTRICTION));
            assertThatThrownBy(() -> execute(rangeWithContains.replace("WHERE", "WHERE v = 0 AND")))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessage(String.format(RowFilter.DATASTAX_50_UNSUPPORTED_FEATURE_ERROR, RowFilter.MAP_ENTRY_RANGE_WITH_EQUALITY));

            MessagingService.instance().versions.set(peer, MessagingService.VERSION_DS_30);
            assertEquals(1, execute(frozenEntry.replace("WHERE", "WHERE v = 0 AND")).size());
            assertEquals(1, execute(rangeWithContains.replace("WHERE", "WHERE v = 0 AND")).size());
        }
        finally
        {
            removeFromRing(peer);
            MessagingService.instance().versions.reset(peer);
        }
    }

    /**
     * Apache Cassandra 6.0 nodes can't be sent an analyzed NOT CONTAINS or NOT CONTAINS KEY, which they evaluate on the
     * raw elements, whatever the semantics of negations, but they can be sent, unless SAI filters the read, a negation
     * that both semantics evaluate the same: on a primary key collection, which every row has, and with three-valued
     * negations, a map entry !=.
     */
    @Test
    public void testNegationsForApache60() throws Throwable
    {
        String table = KEYSPACE + '.' + createTable("CREATE TABLE %s (k int PRIMARY KEY, s set<text>, mk map<text, int>, " +
                                                    "m map<int, int>)");
        createIndex("CREATE CUSTOM INDEX ON %s(s) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false'}");
        createIndex("CREATE CUSTOM INDEX ON %s(KEYS(mk)) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false'}");
        String keyTable = KEYSPACE + '.' + createTable("CREATE TABLE %s (fm frozen<map<int, int>> PRIMARY KEY, v int)");
        int version = MessagingService.VERSION_60;

        String analyzedNotContains = String.format(RowFilter.ANALYZED_NEGATION, "The NOT CONTAINS operator");
        String analyzedNotContainsKey = String.format(RowFilter.ANALYZED_NEGATION, "The NOT CONTAINS KEY operator");
        String mapEntryNotEqual = "The != operator on a map entry";
        assertFeature(table, "s NOT CONTAINS 'foo'", version, false, analyzedNotContains);
        assertFeature(table, "mk NOT CONTAINS KEY 'foo'", version, false, analyzedNotContainsKey);
        assertFeature(keyTable, "fm NOT CONTAINS KEY 1", version, false, null);
        assertFeature(keyTable, "fm NOT CONTAINS KEY 1", version, true,
                      String.format(RowFilter.NEGATION_SEMANTICS, "The NOT CONTAINS KEY operator"));
        assertFeature(table, "m[1] != 1", version, false, mapEntryNotEqual);
        withThreeValuedNegations(() -> {
            assertFeature(table, "s NOT CONTAINS 'foo'", version, false, analyzedNotContains);
            assertFeature(table, "mk NOT CONTAINS KEY 'foo'", version, false, analyzedNotContainsKey);
            assertFeature(table, "m[1] != 1", version, false, null);
            assertFeature(table, "m[1] != 1", version, true, mapEntryNotEqual);
            assertFeature(table, "s NOT CONTAINS 'foo'", MessagingService.VERSION_DS_21, false,
                          String.format(RowFilter.NEGATION_SEMANTICS, "The NOT CONTAINS operator"));
        });
        assertFeature(table, "s NOT CONTAINS 'foo'", MessagingService.VERSION_DS_21, false, null);
    }

    /**
     * Apache Cassandra nodes can be sent a BETWEEN that their SAI filtering evaluates as this node does, with its bounds
     * in order or not. Nodes on a DataStax 5.0-based version can't be sent any.
     */
    @Test
    public void testBetweenForApache60() throws Throwable
    {
        String table = KEYSPACE + '.' + createTable("CREATE TABLE %s (k int PRIMARY KEY, n int)");
        int version = MessagingService.VERSION_60;
        assertFeature(table, "n BETWEEN 1 AND 5", version, true, null);
        assertFeature(table, "n BETWEEN 5 AND 1", version, true, null);
        assertFeature(table, "n BETWEEN 5 AND 1", version, false, null);
        assertFeature(table, "n BETWEEN 1 AND 5", MessagingService.VERSION_DS_21, true, "The BETWEEN operator");
    }

    /**
     * Nodes before DS 30 can't be sent a restriction on inet values that SAI filters where comparing them in their
     * 16-byte form, as the SAI filtering of Apache Cassandra nodes and of some DataStax builds does, can select other
     * rows: a range on inet values, or an equality, an inequality, an IN or a CONTAINS (KEY) with an IPv4 address or
     * an IPv4-mapped IPv6 address. They can be sent one with other IPv6 addresses, one whose compared values aren't
     * inet values, a map entry restriction, and any that SAI doesn't filter. Apache Cassandra 6.0 nodes can be sent
     * the negations, which they evaluate with their row filter.
     */
    @Test
    public void testInetByPeerVersion() throws Throwable
    {
        String table = KEYSPACE + '.' + createTable("CREATE TABLE %s (k int PRIMARY KEY, ip inet, ips set<inet>, " +
                                                    "ipl list<inet>, ki map<inet, int>, vi map<int, inet>, " +
                                                    "fs frozen<set<inet>>, tup tuple<inet, int>)");
        String mapped = "blobAsInet(0x00000000000000000000ffff01020304)";
        String[] refused = { "ip = '1.2.3.4'", "ip = " + mapped, "ip >= '2001:db8::1'", "ip < '127.0.0.1'",
                             "ip >= '1.0.0.0' AND ip <= '1.2.3.4'", "ip IN ('2001:db8::1', '1.2.3.4')",
                             "ips CONTAINS '1.2.3.4'", "ipl CONTAINS " + mapped, "ki CONTAINS KEY '1.2.3.4'",
                             "vi CONTAINS '1.2.3.4'" };
        String[] accepted = { "ip = '2001:db8::1'", "ip IN ('2001:db8::1', '::2')",
                              "ips CONTAINS '2001:db8::1'", "ki CONTAINS 1", "vi CONTAINS KEY 1", "vi[1] = '1.2.3.4'",
                              "fs = {'1.2.3.4'}", "tup = ('1.2.3.4', 1)" };
        for (int version : new int[]{ MessagingService.VERSION_40, MessagingService.VERSION_50, MessagingService.VERSION_60,
                                      MessagingService.VERSION_DS_10, MessagingService.VERSION_DS_21 })
        {
            for (String restrictions : refused)
            {
                assertFeature(table, restrictions, version, true, RowFilter.SAI_INET_RESTRICTION);
                assertFeature(table, restrictions, version, false, null);
            }
            for (String restrictions : accepted)
                assertFeature(table, restrictions, version, true, null);
        }
        for (String restrictions : refused)
            assertFeature(table, restrictions, MessagingService.VERSION_DS_30, true, null);

        assertFeature(table, "ip != '1.2.3.4'", MessagingService.VERSION_DS_21, true, RowFilter.SAI_INET_RESTRICTION);
        assertFeature(table, "ip != '2001:db8::1'", MessagingService.VERSION_DS_21, true, null);
        assertFeature(table, "ip != '1.2.3.4'", MessagingService.VERSION_60, true, null);
        // nodes on the Apache Cassandra 4.0 and 5.0 versions may be DataStax 5.0 nodes
        assertFeature(table, "ip != '1.2.3.4'", MessagingService.VERSION_40, true, RowFilter.SAI_INET_RESTRICTION);
        assertFeature(table, "ip != '1.2.3.4'", MessagingService.VERSION_50, true, RowFilter.SAI_INET_RESTRICTION);
        assertFeature(table, "ip != '2001:db8::1'", MessagingService.VERSION_50, true, null);
        assertFeature(table, "fs CONTAINS '1.2.3.4'", MessagingService.VERSION_60, true, RowFilter.SAI_INET_RESTRICTION);
        assertFeature(table, "fs CONTAINS '1.2.3.4'", MessagingService.VERSION_DS_30, true, null);
        withThreeValuedNegations(() -> {
            assertFeature(table, "ips NOT CONTAINS '1.2.3.4'", MessagingService.VERSION_60, true, null);
            assertFeature(table, "ki NOT CONTAINS KEY '1.2.3.4'", MessagingService.VERSION_60, true, null);
            assertFeature(table, "ips NOT CONTAINS '1.2.3.4'", MessagingService.VERSION_DS_21, true, RowFilter.SAI_INET_RESTRICTION);
        });

        assertFeature(table, "ip BETWEEN '1.0.0.0' AND '1.2.3.4'", MessagingService.VERSION_60, true, RowFilter.SAI_INET_RESTRICTION);
        assertFeature(table, "ip BETWEEN '1.0.0.0' AND '1.2.3.4'", MessagingService.VERSION_60, false, null);
        // an operator that the node doesn't know is what it can't be sent
        assertFeature(table, "ip BETWEEN '1.0.0.0' AND '1.2.3.4'", MessagingService.VERSION_50, true, "The BETWEEN operator");
        assertFeature(table, "ips NOT CONTAINS '1.2.3.4'", MessagingService.VERSION_50, true, "The NOT CONTAINS operator");
        assertFeature(table, "ip BETWEEN '1.0.0.0' AND '1.2.3.4'", MessagingService.VERSION_DS_21, true, "The BETWEEN operator");
    }

    /**
     * A map entry range with an analyzed CONTAINS KEY on the same map in a disjunction can be sent to nodes on a
     * DataStax 5.0-based version, whose SAI filtering evaluates the analyzed expression in a group of its own, but not
     * with an unanalyzed one, nor in a conjunction.
     */
    @Test
    public void testMapEntryRangeWithAnalyzedExpressionForDataStax50() throws Throwable
    {
        String table = KEYSPACE + '.' + createTable("CREATE TABLE %s (k int PRIMARY KEY, m map<text, int>, u map<text, int>)");
        createIndex("CREATE CUSTOM INDEX ON %s(ENTRIES(m)) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(KEYS(m)) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false'}");
        createIndex("CREATE CUSTOM INDEX ON %s(ENTRIES(u)) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(KEYS(u)) USING 'StorageAttachedIndex'");
        int version = MessagingService.VERSION_DS_21;

        assertFeature(table, "m CONTAINS KEY 'z' OR m['a'] > 3", version, true, null);
        assertFeature(table, "m CONTAINS KEY 'z' AND m['a'] > 3", version, true, RowFilter.MAP_ENTRY_RANGE_WITH_EQUALITY);
        assertFeature(table, "u CONTAINS KEY 'z' OR u['a'] > 3", version, true, RowFilter.MAP_ENTRY_RANGE_WITH_EQUALITY);
    }

    /**
     * Nodes on a DataStax 5.0-based version can't be sent a range with != or NOT IN on the same text column when SAI
     * filters the read, which their SAI filtering evaluates as excluding every row in the range. They can be sent the
     * range alone, the same restrictions on a numeric column, in a disjunction, or when SAI doesn't filter the read.
     * Nodes on the Apache Cassandra 4.0 and 5.0 versions, which may be DataStax 5.0 nodes, can't be sent it either.
     */
    @Test
    public void testLiteralRangeWithExclusionForDataStax50() throws Throwable
    {
        String table = KEYSPACE + '.' + createTable("CREATE TABLE %s (k int PRIMARY KEY, n int, t text)");
        int version = MessagingService.VERSION_DS_21;
        for (String restrictions : new String[]{ "t >= 'a' AND t <= 'e' AND t != 'c'", "t > 'a' AND t NOT IN ('c', 'd')",
                                                 "n != 3 AND t >= 'a' AND t <= 'e' AND t != 'c'" })
        {
            assertFeature(table, restrictions, version, true, RowFilter.LITERAL_RANGE_WITH_EXCLUSION);
            assertFeature(table, restrictions, version, false, null);
            assertFeature(table, restrictions, MessagingService.VERSION_DS_30, true, null);
            assertFeature(table, restrictions, MessagingService.VERSION_40, true, RowFilter.LITERAL_RANGE_WITH_EXCLUSION);
            assertFeature(table, restrictions, MessagingService.VERSION_50, true, RowFilter.LITERAL_RANGE_WITH_EXCLUSION);
            assertFeature(table, restrictions, MessagingService.VERSION_60, true, null);
        }
        for (String restrictions : new String[]{ "t >= 'a' AND t <= 'e'", "n >= 1 AND n <= 5 AND n != 3",
                                                 "t >= 'a' OR t != 'c'", "t >= 'a' AND t <= 'e' AND n != 3",
                                                 "t > 'a' AND n != 3" })
            assertFeature(table, restrictions, version, true, null);
        // an operator that the node doesn't know is what it can't be sent
        assertFeature(table, "t BETWEEN 'a' AND 'e' AND t != 'c'", version, true, "The BETWEEN operator");
    }

    /**
     * Nodes on the Apache Cassandra 4.0 and 5.0 versions can't be sent a != or a NOT IN that SAI filters with a
     * restriction that their SAI serves, which then ignores the !=. They can be sent one without such a restriction,
     * which they filter without SAI. Apache Cassandra 6.0 nodes and nodes on a DataStax version can be sent both.
     */
    @Test
    public void testExclusionsByPeerVersion() throws Throwable
    {
        String table = KEYSPACE + '.' + createTable("CREATE TABLE %s (k int PRIMARY KEY, n int, v int, u int)");
        createIndex("CREATE CUSTOM INDEX ON %s(n) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        String counterTable = KEYSPACE + '.' + createTable("CREATE TABLE %s (k int PRIMARY KEY, c counter)");
        String[] refused = { "v = 0 AND n != 1", "v = 0 AND n NOT IN (1, 2)", "v > 0 AND n != 1" };
        String[] alone = { "n != 1", "n NOT IN (1, 2)", "n != 1 AND v != 2", "n != 1 AND u = 0" };
        for (int version : new int[]{ MessagingService.VERSION_40, MessagingService.VERSION_50 })
        {
            for (String restrictions : refused)
            {
                assertFeature(table, restrictions, version, true, RowFilter.SAI_EXCLUSION);
                assertFeature(table, restrictions, version, false, null);
            }
            for (String restrictions : alone)
                assertFeature(table, restrictions, version, true, null);
            // an operator that the node doesn't know is what it can't be sent
            assertFeature(counterTable, "c NOT IN (1, 2)", version, true, "The NOT IN operator");
            assertFeature(table, "v = 0", version, true, null);
        }
        for (int version : new int[]{ MessagingService.VERSION_60, MessagingService.VERSION_DS_10,
                                      MessagingService.VERSION_DS_21, MessagingService.VERSION_DS_30 })
        {
            for (String restrictions : refused)
                assertFeature(table, restrictions, version, true, null);
        }
    }

    /**
     * Nodes on the Apache Cassandra 4.0 and 5.0 versions can't be sent a != with an analyzed equality that SAI filters,
     * which they are sent as the = that their SAI serves.
     */
    @Test
    public void testExclusionWithAnalyzedEqualityByPeerVersion() throws Throwable
    {
        String table = KEYSPACE + '.' + createTable("CREATE TABLE %s (k int PRIMARY KEY, t text, n int)");
        createIndex("CREATE CUSTOM INDEX ON %s(t) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false'}");
        for (int version : new int[]{ MessagingService.VERSION_40, MessagingService.VERSION_50 })
        {
            assertFeature(table, "t = 'a'", version, true, null);
            assertFeature(table, "t : 'a' AND n != 1", version, true, RowFilter.SAI_EXCLUSION);
            assertFeature(table, "t = 'a' AND n != 1", version, true, RowFilter.SAI_EXCLUSION);
        }
    }

    /**
     * Apache Cassandra 6.0 nodes can't be sent a !=, a NOT IN, a NOT CONTAINS or a NOT CONTAINS KEY that SAI filters in
     * a filter that they relax, for a read that needs reconciliation and intersects mutable columns or restricts the
     * same multi-cell column twice, as their SAI refuses them. The rules for Apache Cassandra 5.0 nodes are tested by
     * {@link RowFilterPeerCompatibilityTest#testSAIFiltering}.
     */
    @Test
    public void testNonStrictFiltersByPeerVersion() throws Throwable
    {
        String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
        String table = keyspace + '.' + createTable(keyspace, "CREATE TABLE %s (k int, c int, n int, v int, s set<int>, " +
                                                              "m map<int, int>, PRIMARY KEY (k, c))");
        int version = MessagingService.VERSION_60;
        String notEqual = String.format(RowFilter.SAI_NON_STRICT_OPERATOR, "!=");
        for (String restrictions : new String[]{ "n = 0 AND v != 1", "n = 0 AND v NOT IN (1, 2)" })
        {
            assertFeature(table, restrictions, version, true, ConsistencyLevel.ALL, notEqual);
            assertFeature(table, restrictions, version, true, ConsistencyLevel.ONE, null);
            assertFeature(table, restrictions, MessagingService.VERSION_DS_30, true, ConsistencyLevel.ALL, null);
        }
        for (String restrictions : new String[]{ "n = 0 AND c != 1", "n > 0 AND n != 1" })
            assertFeature(table, restrictions, version, true, ConsistencyLevel.ALL, null);

        withThreeValuedNegations(() -> {
            String notContains = String.format(RowFilter.SAI_NON_STRICT_OPERATOR, "NOT CONTAINS");
            assertFeature(table, "n = 0 AND s NOT CONTAINS 1", version, true, ConsistencyLevel.ALL, notContains);
            assertFeature(table, "s CONTAINS 1 AND s NOT CONTAINS 2", version, true, ConsistencyLevel.ALL, notContains);
            // two restrictions on the same multi-cell column are a mutable intersection, which the coordinator makes
            // strict, so the filter isn't serialized for those nodes (see below)
            assertThat(rowFilter(table, "s CONTAINS 1 AND s NOT CONTAINS 2", ConsistencyLevel.ALL).unsupportedFeature(version, false)).isNull();
            assertFeature(table, "m CONTAINS KEY 1 AND m NOT CONTAINS KEY 2", version, true, ConsistencyLevel.ALL,
                          String.format(RowFilter.SAI_NON_STRICT_OPERATOR, "NOT CONTAINS KEY"));
            assertFeature(table, "s NOT CONTAINS 2", version, true, ConsistencyLevel.ALL, null);
            assertFeature(table, "n = 0 AND s NOT CONTAINS 1", version, true, ConsistencyLevel.ONE, null);
        });

        // nodes below DS 10 can't be sent a filter that this node's coordinator made strict, whatever its operators
        assertThat(rowFilter(table, "n = 0 AND v IN (1, 2)", ConsistencyLevel.ALL).unsupportedFeature(version, true)).isNull();
        assertFeature(table, "n = 0 AND v IN (1, 2)", MessagingService.VERSION_DS_21, true, ConsistencyLevel.ALL, null);
    }

    /**
     * Nodes on the Apache Cassandra 4.0 and 5.0 versions and on a DataStax 5.0-based version can't be sent a CONTAINS,
     * NOT CONTAINS, CONTAINS KEY or NOT CONTAINS KEY on a frozen collection that SAI filters, which their SAI filtering
     * compares with the whole collection. Apache Cassandra 6.0 nodes and nodes on DS 30 can.
     */
    @Test
    public void testFrozenCollectionElementsByPeerVersion() throws Throwable
    {
        String table = KEYSPACE + '.' + createTable("CREATE TABLE %s (k int PRIMARY KEY, fs frozen<set<int>>, " +
                                                    "fl frozen<list<int>>, fm frozen<map<int, int>>, fi frozen<set<inet>>)");
        String[] restrictions = { "fs CONTAINS 1", "fl CONTAINS 1", "fm CONTAINS 1", "fm CONTAINS KEY 1",
                                  "fi CONTAINS '2001:db8::1'" };
        for (int version : new int[]{ MessagingService.VERSION_40, MessagingService.VERSION_50,
                                      MessagingService.VERSION_DS_10, MessagingService.VERSION_DS_21 })
        {
            for (String restriction : restrictions)
            {
                assertFeature(table, restriction, version, true, RowFilter.FROZEN_COLLECTION_ELEMENT_RESTRICTION);
                assertFeature(table, restriction, version, false, null);
            }
            assertFeature(table, "fs = {1}", version, true, null);
        }
        for (int version : new int[]{ MessagingService.VERSION_60, MessagingService.VERSION_DS_30 })
        {
            for (String restriction : restrictions)
                assertFeature(table, restriction, version, true, null);
        }
        assertFeature(table, "fs NOT CONTAINS 1", MessagingService.VERSION_DS_21, true, RowFilter.FROZEN_COLLECTION_ELEMENT_RESTRICTION);
        assertFeature(table, "fm NOT CONTAINS KEY 1", MessagingService.VERSION_DS_21, true, RowFilter.FROZEN_COLLECTION_ELEMENT_RESTRICTION);
        assertFeature(table, "fs NOT CONTAINS 1", MessagingService.VERSION_50, true, "The NOT CONTAINS operator");

        String descTable = KEYSPACE + '.' + createTable("CREATE TABLE %s (k int, fs frozen<set<int>>, PRIMARY KEY (k, fs)) " +
                                                        "WITH CLUSTERING ORDER BY (fs DESC)");
        assertFeature(descTable, "fs CONTAINS 1", MessagingService.VERSION_50, true, RowFilter.FROZEN_COLLECTION_ELEMENT_RESTRICTION);
        assertFeature(descTable, "fs CONTAINS 1", MessagingService.VERSION_DS_21, true, RowFilter.FROZEN_COLLECTION_ELEMENT_RESTRICTION);
        assertFeature(descTable, "fs CONTAINS 1", MessagingService.VERSION_60, true, null);
    }

    /**
     * The read commands that SAI filters aren't serialized for the nodes that evaluate their filter differently: a map
     * entry range with a CONTAINS on the same map in a disjunction for nodes on a DataStax 5.0-based version, and a
     * map entry equality on a frozen map for those and nodes below DS 10.
     */
    @Test
    public void testReadCommandSerialization() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, m map<int, int>, fm frozen<map<int, int>>)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        ReadCommand rangeWithContains = readCommand("SELECT k FROM %s WHERE v = 0 AND (m CONTAINS 3 OR m[1] > 3) ALLOW FILTERING");
        ReadCommand frozenEntry = readCommand("SELECT k FROM %s WHERE v = 0 AND fm[1] = 1 ALLOW FILTERING");
        assertTrue(rangeWithContains.isFilteredBySAI());
        assertTrue(frozenEntry.isFilteredBySAI());

        assertNotSerialized(rangeWithContains, MessagingService.VERSION_DS_21, RowFilter.MAP_ENTRY_RANGE_WITH_EQUALITY);
        for (int version : new int[]{ MessagingService.VERSION_40, MessagingService.VERSION_50, MessagingService.VERSION_60,
                                      MessagingService.VERSION_DS_21 })
            assertNotSerialized(frozenEntry, version, RowFilter.FROZEN_MAP_ENTRY_RESTRICTION);

        for (ReadCommand command : new ReadCommand[]{ rangeWithContains, frozenEntry })
        {
            try (DataOutputBuffer out = new DataOutputBuffer())
            {
                ReadCommand.serializer.serialize(command, out, MessagingService.VERSION_DS_30);
            }
        }
    }

    /**
     * A live node of unknown version makes the coordinator refuse a map entry equality on a frozen map that SAI
     * filters, but not one that it doesn't.
     */
    @Test
    public void testFrozenMapEntryWithPeerOfUnknownVersion() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int, fm frozen<map<int, int>>)");
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, v, fm) VALUES (1, 0, {1: 1})");
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.14");
        Gossiper.instance.start(1);
        try
        {
            UUID hostId = addToRing(peer);
            Nodes.peers().update(peer, info -> info.setHostId(hostId), true);
            Gossiper.instance.initializeNodeUnsafe(peer, hostId, 1);

            assertEquals(1, execute("SELECT k FROM %s WHERE fm[1] = 1 ALLOW FILTERING").size());
            assertThatThrownBy(() -> execute("SELECT k FROM %s WHERE v = 0 AND fm[1] = 1 ALLOW FILTERING"))
                .isInstanceOf(InvalidRequestException.class)
                .hasMessage(String.format(RowFilter.DATASTAX_ONLY_FEATURE_ERROR, RowFilter.FROZEN_MAP_ENTRY_RESTRICTION));
        }
        finally
        {
            Gossiper.instance.stop();
            removePeer(peer);
            removeFromRing(peer);
        }
    }

    private ReadCommand readCommand(String query)
    {
        SelectStatement select = (SelectStatement) QueryProcessor.parseStatement(formatQuery(query), ClientState.forInternalCalls());
        return (ReadCommand) select.getQuery(QueryOptions.DEFAULT, FBUtilities.nowInSeconds());
    }

    private static void assertNotSerialized(ReadCommand command, int version, String feature)
    {
        assertThatThrownBy(() -> ReadCommand.serializer.serialize(command, new DataOutputBuffer(), version))
            .as(command + " for " + version)
            .isInstanceOf(IncompatibleMessagingVersionException.class)
            .hasMessageContaining(feature);
    }

    /**
     * Asserts the part of the filter of the given restrictions that nodes on the given version can't be sent, if any,
     * and that serializing it for them fails if there is one.
     */
    private static RowFilter rowFilter(String table, String restrictions, ConsistencyLevel consistency)
    {
        String query = "SELECT * FROM " + table + " WHERE " + restrictions + " ALLOW FILTERING";
        SelectStatement select = (SelectStatement) QueryProcessor.parseStatement(query, ClientState.forInternalCalls());
        return select.getRowFilter(QueryOptions.forInternalCalls(consistency, Collections.emptyList()),
                                   ClientState.forInternalCalls());
    }

    private static void assertFeature(String table, String restrictions, int version, boolean filteredBySAI, String feature) throws IOException
    {
        assertFeature(table, restrictions, version, filteredBySAI, ConsistencyLevel.ONE, feature);
    }

    private static void assertFeature(String table, String restrictions, int version, boolean filteredBySAI,
                                      ConsistencyLevel consistency, String feature) throws IOException
    {
        RowFilter filter = rowFilter(table, restrictions, consistency);
        assertThat(filter.unsupportedFeature(version, filteredBySAI)).as(restrictions + " for " + version).isEqualTo(feature);
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            if (feature == null)
            {
                RowFilter.serializer.serialize(filter, out, version, filteredBySAI);
            }
            else
            {
                assertThatThrownBy(() -> RowFilter.serializer.serialize(filter, out, version, filteredBySAI))
                    .as(restrictions + " for " + version)
                    .isInstanceOf(IncompatibleMessagingVersionException.class)
                    .hasMessageContaining(feature);
            }
        }
    }

    /**
     * This node and a node on its messaging version can be sent both DataStax-only filters and BETWEEN.
     */
    @Test
    public void testCurrentVersion() throws Throwable
    {
        assertEquals(MessagingService.VERSION_DS_30, MessagingService.current_version);
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.8");
        addToRing(peer);
        try
        {
            MessagingService.instance().versions.set(peer, MessagingService.VERSION_DS_30);
            assertAccepted();
            assertEquals(1, execute(BETWEEN).size());
        }
        finally
        {
            removeFromRing(peer);
            MessagingService.instance().versions.reset(peer);
        }
    }

    /**
     * Queries that only DataStax nodes evaluate run on this node alone.
     */
    @Test
    public void testDataStaxOnlyQueries() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, a int, s text)");
        createIndex("CREATE CUSTOM INDEX ON %s(a) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, a, s) VALUES (1, 2, 'abc')");
        execute("INSERT INTO %s (k, a, s) VALUES (2, 1, 'xyz')");
        execute("INSERT INTO %s (k, a, s) VALUES (3, 3, 'def')");

        assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE a = 2 OR s = 'xyz' ALLOW FILTERING"), row(1), row(2));
        assertRows(execute("SELECT k FROM %s ORDER BY a LIMIT 2"), row(2), row(1));
        assertRows(execute("SELECT k FROM %s WHERE s LIKE 'a_c' ALLOW FILTERING"), row(1));
    }

    /**
     * A node below DS 10 that refuses a filter while the coordinator checks the nodes a query can contact counts,
     * although the check, which started before, doesn't see it.
     */
    @Test
    public void testRefusalDuringCheck() throws Throwable
    {
        InetAddressAndPort outsider = InetAddressAndPort.getByName("127.0.0.9");
        Injections.Barrier holdCheck = Injections.newBarrier("hold_peer_check", 2, false)
                                                 .add(InvokePointBuilder.newInvokePoint()
                                                                        .onClass(RowFilter.class)
                                                                        .onMethod("computePeerVersions")
                                                                        .atExit())
                                                 .build();
        try
        {
            RowFilter strict = rowFilter();
            assertThat(strict.isStrict()).isTrue();
            // a node outside the ring seen below DS 10 makes the next query check the nodes
            MessagingService.instance().versions.set(outsider, MessagingService.VERSION_50);
            Injections.inject(holdCheck);

            CompletableFuture<RowFilter> checked = CompletableFuture.supplyAsync(this::rowFilter);
            Util.spinAssertEquals(1L, holdCheck::getCount, 60);
            assertThatThrownBy(() -> RowFilter.serializer.serialize(strict, new DataOutputBuffer(),
                                                                     MessagingService.VERSION_50))
                .isInstanceOf(IncompatibleMessagingVersionException.class);
            holdCheck.countDown();

            assertThat(checked.get(60, TimeUnit.SECONDS).isStrict()).isFalse();
            assertStrictness(false);
        }
        finally
        {
            holdCheck.disable();
            MessagingService.instance().versions.reset(outsider);
        }
    }

    /**
     * A node below DS 10 that refuses a filter counts for a second, after which the nodes a query can contact decide
     * again.
     */
    @Test
    public void testRefusalMarkExpires() throws Throwable
    {
        RowFilter strict = rowFilter();
        assertThat(strict.isStrict()).isTrue();
        assertThatThrownBy(() -> RowFilter.serializer.serialize(strict, new DataOutputBuffer(), MessagingService.VERSION_50))
            .isInstanceOf(IncompatibleMessagingVersionException.class);
        assertStrictness(false);

        TimeUnit.MILLISECONDS.sleep(1100);
        assertStrictness(true);
    }

    @Test
    public void testPeers() throws Throwable
    {
        // with gossip enabled, the failure detector logs an error when asked about an endpoint gossip doesn't know
        ListAppender<ILoggingEvent> failureDetectorLog = new ListAppender<>();
        failureDetectorLog.start();
        ((Logger) LoggerFactory.getLogger(FailureDetector.class)).addAppender(failureDetectorLog);
        Gossiper.instance.start(1);
        try
        {
            testPeers(failureDetectorLog);
        }
        finally
        {
            Gossiper.instance.stop();
            ((Logger) LoggerFactory.getLogger(FailureDetector.class)).detachAppender(failureDetectorLog);
        }
    }

    private void testPeers(ListAppender<ILoggingEvent> failureDetectorLog) throws Throwable
    {
        assertAccepted();

        EndpointMessagingVersions versions = MessagingService.instance().versions;

        // A ring member that isn't a known peer (see Nodes), of unknown version, isn't counted: only known peers are
        // asked about to the failure detector, which would log an error for this one, unknown to gossip too. The
        // cluster metadata makes a joined node a known peer, so the test removes it.
        InetAddressAndPort unknown = InetAddressAndPort.getByName("127.0.0.3");
        addToRing(unknown);
        Nodes.peers().remove(unknown, true, true);
        assertAccepted();
        assertThat(failureDetectorLog.list).noneMatch(e -> e.getLevel() == Level.ERROR);

        // a known peer, alive, of unknown version, is counted as below DS 10
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.2");
        UUID hostId = addToRing(peer);
        Nodes.peers().update(peer, info -> info.setHostId(hostId), true);
        Gossiper.instance.initializeNodeUnsafe(peer, hostId, 1);
        EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(peer);
        assertRejected();

        // The same, removed from the known peers (soft removal, as when a node leaves the cluster): it isn't counted, as
        // Nodes is what says which peers there are, even though gossip still has it alive here.
        Nodes.peers().remove(peer, true, false);
        assertAccepted();
        Nodes.peers().update(peer, info -> info.setHostId(hostId), true);
        assertRejected();

        // the same, down: it can't be sent a read anyway
        state.markDead();
        assertAccepted();

        // a known version below DS 10 is counted, alive or not; a DataStax version isn't
        versions.set(peer, MessagingService.VERSION_50);
        assertRejected();
        versions.set(peer, MessagingService.current_version);
        assertAccepted();
        state.markAlive();
        assertAccepted();
        versions.set(peer, MessagingService.VERSION_50);
        assertRejected();
        versions.set(peer, MessagingService.current_version);
        assertAccepted();
    }

    /**
     * The nodes a query can contact aren't checked again until they change, however long it takes.
     */
    @Test
    public void testNoCheckWithoutChange() throws Throwable
    {
        createTable(TABLE);
        validateOr(ConsistencyLevel.QUORUM);
        validateOr(ConsistencyLevel.LOCAL_QUORUM);
        Injections.Counter checks = newCheckCounter();
        Injections.inject(checks);
        try
        {
            TimeUnit.MILLISECONDS.sleep(1100);
            for (int i = 0; i < 10; i++)
            {
                assertThat(validateOr(ConsistencyLevel.QUORUM)).isTrue();
                assertThat(validateOr(ConsistencyLevel.LOCAL_QUORUM)).isTrue();
            }
            assertEquals(0, checks.get());
        }
        finally
        {
            checks.disable();
        }
    }

    /**
     * A query checks the nodes again after a messaging version is learnt, changes or is forgotten, whatever the
     * version, including the versions that the connections to a node keep apart.
     */
    @Test
    public void testVersionChangeChecksAgain() throws Throwable
    {
        createTable(TABLE);
        InetAddressAndPort outsider = InetAddressAndPort.getByName("127.0.0.10");
        EndpointMessagingVersions versions = MessagingService.instance().versions;
        try
        {
            assertChecksAgain(() -> versions.set(outsider, MessagingService.current_version));
            assertNotCheckedAgain(() -> versions.set(outsider, MessagingService.current_version));
            assertChecksAgain(() -> versions.set(outsider, MessagingService.VERSION_50));
            assertChecksAgain(() -> versions.reset(outsider));
            assertNotCheckedAgain(() -> versions.reset(outsider));
            assertChecksAgain(() -> versions.copy().set(outsider, MessagingService.VERSION_50));
        }
        finally
        {
            versions.reset(outsider);
        }
    }

    /**
     * A query checks the nodes again after a known peer gets a gossip state, is marked down or is marked up.
     */
    @Test
    public void testLivenessChangeChecksAgain() throws Throwable
    {
        createTable(TABLE);
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.11");
        UUID hostId = UUID.randomUUID();
        try
        {
            assertChecksAgain(() -> Nodes.peers().update(peer, info -> info.setHostId(hostId), true));
            assertChecksAgain(() -> Gossiper.instance.initializeNodeUnsafe(peer, hostId, 1));
            EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(peer);
            assertChecksAgain(state::markDead);
            assertNotCheckedAgain(state::markDead);
            assertChecksAgain(state::markAlive);
            assertNotCheckedAgain(state::markAlive);
        }
        finally
        {
            removePeer(peer);
        }
    }

    /**
     * A query checks the nodes again after a node joins: its registration, then its tokens, which also make it a known
     * peer. Becoming a known peer counts on its own too, and so does a change of a peer's datacenter; other changes of
     * the peer don't.
     */
    @Test
    public void testJoinChecksAgain() throws Throwable
    {
        createTable(TABLE);
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.12");
        try
        {
            assertChecksAgain(() -> ClusterMetadataTestHelper.register(peer, DatabaseDescriptor.getLocator().local()));
            UUID hostId = ClusterMetadata.current().directory.hostId(ClusterMetadataTestHelper.nodeId(peer));
            assertChecksAgain(() -> {
                ClusterMetadataTestHelper.join(peer, DatabaseDescriptor.getPartitioner().getRandomToken());
                awaitPeerUpdates();
            });
            Nodes.peers().remove(peer, true, true);
            assertChecksAgain(() -> Nodes.peers().update(peer, info -> info.setHostId(hostId), true));
            assertNotCheckedAgain(() -> Nodes.peers().update(peer, info -> info.setReleaseVersion(new CassandraVersion("5.0.10")), true));
            assertChecksAgain(() -> Nodes.peers().update(peer, info -> info.setDataCenter("dc2"), true));
        }
        finally
        {
            removeFromRing(peer);
            Nodes.peers().remove(peer, true, true);
        }
    }

    /**
     * A query checks the nodes again after a node leaves the ring, is removed from the known peers, and loses its gossip
     * state.
     */
    @Test
    public void testRemovalChecksAgain() throws Throwable
    {
        createTable(TABLE);
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.13");
        UUID hostId = addToRing(peer);
        Nodes.peers().update(peer, info -> info.setHostId(hostId), true);
        Gossiper.instance.initializeNodeUnsafe(peer, hostId, 1);
        try
        {
            // leaving the ring also evicts the node from gossip and from the known peers, after the commit returns
            assertChecksAgain(() -> {
                removeFromRing(peer);
                Util.spinAssertEquals(null, () -> Nodes.peers().get(peer), 60);
            });

            Nodes.peers().update(peer, info -> info.setHostId(hostId), true);
            assertChecksAgain(() -> Nodes.peers().remove(peer, true, false));
            assertChecksAgain(() -> Nodes.peers().remove(peer, true, true));
            assertNotCheckedAgain(() -> Nodes.peers().remove(peer, true, true));

            Gossiper.instance.initializeNodeUnsafe(peer, hostId, 1);
            assertChecksAgain(() -> Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.evictFromMembership(peer)));
        }
        finally
        {
            removeFromRing(peer);
            removePeer(peer);
        }
    }

    /**
     * A query checks the nodes again after a change of the tokens or of the topology of the ring.
     */
    @Test
    public void testRingChangeChecksAgain() throws Throwable
    {
        createTable(TABLE);
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.14");
        addToRing(peer);
        try
        {
            Token token = DatabaseDescriptor.getPartitioner().getRandomToken();
            assertChecksAgain(() -> ClusterMetadataTestHelper.lazyMove(peer, Collections.singleton(token))
                                                             .prepareMove()
                                                             .startMove()
                                                             .midMove()
                                                             .finishMove());

            Map<NodeId, Location> topology = Collections.singletonMap(ClusterMetadataTestHelper.nodeId(peer),
                                                                      new Location(DatabaseDescriptor.getLocator().local().datacenter, "rack2"));
            assertChecksAgain(() -> ClusterMetadataService.instance().commit(new AlterTopology(topology, ClusterMetadataService.instance().placementProvider())));
        }
        finally
        {
            removeFromRing(peer);
        }
    }

    /**
     * A query checks the nodes again after a keyspace is created, after a change of its replication but not after other
     * changes of it, and after it is dropped.
     */
    @Test
    public void testKeyspaceChangeChecksAgain() throws Throwable
    {
        createTable(TABLE);
        String keyspace = createKeyspaceName();
        assertChecksAgain(() -> schemaChange("CREATE KEYSPACE " + keyspace + " WITH replication = " +
                                             "{'class': 'SimpleStrategy', 'replication_factor': '1'}"));
        assertChecksAgain(() -> schemaChange("ALTER KEYSPACE " + keyspace + " WITH replication = " +
                                             "{'class': 'SimpleStrategy', 'replication_factor': '2'}"));
        assertNotCheckedAgain(() -> schemaChange("ALTER KEYSPACE " + keyspace + " WITH durable_writes = false"));
        assertChecksAgain(() -> schemaChange("DROP KEYSPACE " + keyspace));
    }

    /**
     * The queries that find the nodes changed check them once: one query checks them while the others wait for its
     * result.
     */
    @Test
    public void testConcurrentQueriesCheckOnce() throws Throwable
    {
        createTable(TABLE);
        InetAddressAndPort outsider = InetAddressAndPort.getByName("127.0.0.15");
        Injections.Counter checks = newCheckCounter();
        Injections.Barrier holdCheck = Injections.newBarrierAwait("hold_concurrent_peer_check", 1, false)
                                                 .add(InvokePointBuilder.newInvokePoint()
                                                                        .onClass(RowFilter.class)
                                                                        .onMethod("computePeerVersions"))
                                                 .build();
        List<Thread> queries = new ArrayList<>();
        List<Boolean> accepted = new CopyOnWriteArrayList<>();
        try
        {
            validateOr(ConsistencyLevel.QUORUM);
            Injections.inject(checks, holdCheck);
            MessagingService.instance().versions.set(outsider, MessagingService.VERSION_50);
            for (int i = 0; i < 16; i++)
                queries.add(new Thread(() -> accepted.add(validateOr(ConsistencyLevel.QUORUM))));
            queries.forEach(Thread::start);

            Util.spinAssertEquals(1L, checks::get, 60);
            Util.spinAssertEquals(true, () -> queries.stream().noneMatch(t -> t.getState() == Thread.State.RUNNABLE), 60);
            holdCheck.countDown();
            for (Thread query : queries)
                query.join(TimeUnit.SECONDS.toMillis(60));

            assertEquals(1, checks.get());
            assertThat(accepted).hasSize(16).containsOnly(true);
        }
        finally
        {
            holdCheck.countDown();
            checks.disable();
            holdCheck.disable();
            MessagingService.instance().versions.reset(outsider);
        }
    }

    /**
     * The queries that wait for a check use its result if the check started after they found the nodes changed, even if
     * the nodes changed again since: they don't each check the nodes again.
     */
    @Test
    public void testQueuedQueriesUseNewerCheck() throws Throwable
    {
        createTable(TABLE);
        validateOr(ConsistencyLevel.QUORUM);
        Injections.Counter checks = newCheckCounter();
        Injection changeDuringCheck = Injections.newCustom("change_during_queued_peer_check")
                                                .add(InvokePointBuilder.newInvokePoint()
                                                                       .onClass(RowFilter.class)
                                                                       .onMethod("computePeerVersions"))
                                                .add(ActionBuilder.newActionBuilder().actions()
                                                                  .doAction(Expression.expr(PeerCheckCache.class.getName())
                                                                                      .method("peersChanged").args()))
                                                .build();
        Injections.Barrier holdCheck = Injections.newBarrier("hold_first_queued_peer_check", 2, false)
                                                 .add(InvokePointBuilder.newInvokePoint()
                                                                        .onClass(RowFilter.class)
                                                                        .onMethod("computePeerVersions")
                                                                        .atExit())
                                                 .build();
        List<Thread> waiting = new ArrayList<>();
        try
        {
            Injections.inject(checks, changeDuringCheck, holdCheck);
            PeerCheckCache.peersChanged();
            CompletableFuture<Boolean> first = CompletableFuture.supplyAsync(() -> validateOr(ConsistencyLevel.QUORUM));
            Util.spinAssertEquals(1L, holdCheck::getCount, 60);

            // these queries find the nodes changed by the first check, and wait for it
            for (int i = 0; i < 4; i++)
                waiting.add(new Thread(() -> validateOr(ConsistencyLevel.QUORUM)));
            waiting.forEach(Thread::start);
            Util.spinAssertEquals(true, () -> waiting.stream().allMatch(t -> t.getState() == Thread.State.BLOCKED), 60);
            holdCheck.countDown();

            assertThat(first.get(60, TimeUnit.SECONDS)).isTrue();
            for (Thread query : waiting)
                query.join(TimeUnit.SECONDS.toMillis(60));
            assertEquals(2, checks.get());
        }
        finally
        {
            holdCheck.countDown();
            changeDuringCheck.disable();
            checks.disable();
            holdCheck.disable();
        }
    }

    /**
     * A query whose check of the nodes overlaps a change checks them once more, then returns even if they keep
     * changing; the next query checks them again.
     */
    @Test
    public void testChangesDuringCheck() throws Throwable
    {
        createTable(TABLE);
        validateOr(ConsistencyLevel.QUORUM);
        Injections.Counter checks = newCheckCounter();
        Injection changeDuringCheck = Injections.newCustom("change_during_peer_check")
                                                .add(InvokePointBuilder.newInvokePoint()
                                                                       .onClass(RowFilter.class)
                                                                       .onMethod("computePeerVersions"))
                                                .add(ActionBuilder.newActionBuilder().actions()
                                                                  .doAction(Expression.expr(PeerCheckCache.class.getName())
                                                                                      .method("peersChanged").args()))
                                                .build();
        try
        {
            Injections.inject(checks, changeDuringCheck);
            PeerCheckCache.peersChanged();
            CompletableFuture<Boolean> query = CompletableFuture.supplyAsync(() -> validateOr(ConsistencyLevel.QUORUM));
            assertThat(query.get(60, TimeUnit.SECONDS)).isTrue();
            assertEquals(2, checks.get());

            changeDuringCheck.disable();
            validateOr(ConsistencyLevel.QUORUM);
            validateOr(ConsistencyLevel.QUORUM);
            assertEquals(3, checks.get());
        }
        finally
        {
            changeDuringCheck.disable();
            checks.disable();
        }
    }

    /**
     * A query without a row filter doesn't check the nodes.
     */
    @Test
    public void testEmptyFilterChecksNoPeers() throws Throwable
    {
        createTable(TABLE);
        execute("INSERT INTO %s (k, a, b) VALUES (1, 1, 2)");
        InetAddressAndPort outsider = InetAddressAndPort.getByName("127.0.0.16");
        Injections.Counter checks = newCheckCounter();
        Injections.inject(checks);
        try
        {
            MessagingService.instance().versions.set(outsider, MessagingService.VERSION_50);
            assertRows(execute("SELECT k FROM %s WHERE k = 1"), row(1));
            assertRows(execute("SELECT k FROM %s"), row(1));
            assertEquals(0, checks.get());
        }
        finally
        {
            checks.disable();
            MessagingService.instance().versions.reset(outsider);
        }
    }

    /**
     * A query whose restrictions match no row, such as a contradictory range, reads nothing, so it isn't rejected while
     * a node it can contact is below DS 10.
     */
    @Test
    public void testUnsatisfiableFilterBelowDS10() throws Throwable
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.8");
        addToRing(peer);
        MessagingService.instance().versions.set(peer, MessagingService.VERSION_50);
        try
        {
            assertRejected();
            assertEmpty(execute("SELECT k FROM %s WHERE a > 2 AND a < 1 ALLOW FILTERING"));
            assertEmpty(execute("SELECT k FROM %s WHERE (a > 2 AND a < 1) OR (b > 3 AND b < 2) ALLOW FILTERING"));
        }
        finally
        {
            removeFromRing(peer);
            MessagingService.instance().versions.reset(peer);
        }
    }

    /**
     * Asserts that the given change makes the next queries check the nodes again, once for every node and once for the
     * local datacenter.
     */
    private void assertChecksAgain(CheckedFunction change) throws Throwable
    {
        assertChecks(change, 1);
    }

    /** Asserts that the given change doesn't make the next queries check the nodes again. */
    private void assertNotCheckedAgain(CheckedFunction change) throws Throwable
    {
        assertChecks(change, 0);
    }

    private void assertChecks(CheckedFunction change, int checksPerScope) throws Throwable
    {
        validateOr(ConsistencyLevel.QUORUM);
        validateOr(ConsistencyLevel.LOCAL_QUORUM);
        Injections.Counter checks = newCheckCounter();
        Injections.inject(checks);
        try
        {
            change.apply();
            for (int i = 0; i < 2; i++)
            {
                validateOr(ConsistencyLevel.QUORUM);
                validateOr(ConsistencyLevel.LOCAL_QUORUM);
            }
            assertEquals(2 * checksPerScope, checks.get());
        }
        finally
        {
            checks.disable();
        }
    }

    private static Injections.Counter newCheckCounter()
    {
        return Injections.newCounter("peer_checks")
                         .add(InvokePointBuilder.newInvokePoint()
                                                .onClass(RowFilter.class)
                                                .onMethod("computePeerVersions"))
                         .build();
    }

    /**
     * LIKE is refused while a read can contact a node below DS 21, such as a DataStax 5.0 node before 5.0.10 or an
     * Apache Cassandra 5.0 node, which may evaluate it with other semantics. Only the messaging version counts, not the
     * release, and at the LOCAL_* consistency levels only the nodes of this datacenter count.
     */
    @Test
    public void testLikeBelowDS21() throws Throwable
    {
        String keyspace = replicatedTable.substring(0, replicatedTable.indexOf('.'));
        String table = keyspace + '.' + createTable(keyspace, "CREATE TABLE %s (k int PRIMARY KEY, t text)");
        String like = "t LIKE 'a%'";
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.8");
        try
        {
            Location local = DatabaseDescriptor.getLocator().local();
            addToRing(peer, local, "5.0.7.0");
            for (int version : new int[]{ MessagingService.VERSION_50, MessagingService.VERSION_DS_20 })
            {
                MessagingService.instance().versions.set(peer, version);
                assertThatThrownBy(() -> rowFilter(table, like, ConsistencyLevel.ONE)).isInstanceOf(InvalidRequestException.class)
                                                                                     .hasMessageContaining("below DS 21");
            }
            MessagingService.instance().versions.set(peer, MessagingService.VERSION_DS_21);
            rowFilter(table, like, ConsistencyLevel.ONE);
            removeFromRing(peer);

            addToRing(peer, new Location("dc2", local.rack), "5.0.7.0");
            MessagingService.instance().versions.set(peer, MessagingService.VERSION_DS_20);
            rowFilter(table, like, ConsistencyLevel.LOCAL_ONE);
            rowFilter(table, like, ConsistencyLevel.LOCAL_QUORUM);
            assertThatThrownBy(() -> rowFilter(table, like, ConsistencyLevel.QUORUM)).isInstanceOf(InvalidRequestException.class)
                                                                                    .hasMessageContaining("below DS 21");
        }
        finally
        {
            removeFromRing(peer);
            MessagingService.instance().versions.reset(peer);
        }
    }

    /**
     * At the LOCAL_* consistency levels, a read refuses the DataStax-only parts of its filter only for a node below
     * DS 10 in this datacenter, such as an Apache Cassandra 5.0 node during an upgrade done one datacenter at a time,
     * and filters strictly only for such a node.
     */
    @Test
    public void testOrWithNodeBelowDS10InOtherDatacenter() throws Throwable
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.8");
        try
        {
            addToRing(peer, new Location("dc2", DatabaseDescriptor.getLocator().local().rack), "5.0.9");
            MessagingService.instance().versions.set(peer, MessagingService.VERSION_50);
            assertThat(validateOr(ConsistencyLevel.LOCAL_ONE)).isTrue();
            assertThat(validateOr(ConsistencyLevel.LOCAL_QUORUM)).isTrue();
            assertThat(validateOr(ConsistencyLevel.ONE)).isFalse();
            assertThat(validateOr(ConsistencyLevel.QUORUM)).isFalse();
        }
        finally
        {
            removeFromRing(peer);
            MessagingService.instance().versions.reset(peer);
        }
    }

    /** Whether the nodes that a query at the given consistency level can contact accept an OR on the current table. */
    private boolean validateOr(ConsistencyLevel consistency)
    {
        SelectStatement select = (SelectStatement) QueryProcessor.parseStatement(formatQuery(OR), ClientState.forInternalCalls());
        RowFilter filter = select.getRowFilter(QueryOptions.forInternalCalls(consistency, Collections.emptyList()),
                                               ClientState.forInternalCalls());
        try
        {
            filter.validateForPeers(KEYSPACE, consistency, false);
            return true;
        }
        catch (InvalidRequestException e)
        {
            return false;
        }
    }

    /**
     * While a node that a read can contact is below DS 10, the read of a row with an analyzed restriction names the
     * index of the analyzer, and an analyzed CONTAINS doesn't prefer another index, as that node would compare the raw
     * values without it.
     */
    @Test
    public void testAnalyzedRestrictionsBelowDS10() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, s set<text>, t text, v int)");
        createIndex("CREATE CUSTOM INDEX s_idx ON %s(s) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false'}");
        createIndex("CREATE CUSTOM INDEX t_idx ON %s(t) USING 'StorageAttachedIndex' WITH OPTIONS = {'case_sensitive': 'false'}");
        createIndex("CREATE INDEX v_idx ON %s(v) USING 'legacy_local_table'");
        String rowRead = "SELECT k FROM %s WHERE k = 1 AND t = 'apple'";
        String containsRead = "SELECT k FROM %s WHERE v = 1 AND s CONTAINS 'apple' ALLOW FILTERING";
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.8");
        addToRing(peer);
        Gossiper.instance.getEndpointStateForEndpoint(peer).markDead();
        try
        {
            assertThat(parseReadCommand(rowRead).indexQueryPlan()).isNull();
            assertThat(indexNames(containsRead)).containsExactly("v_idx");

            MessagingService.instance().versions.set(peer, MessagingService.VERSION_50);
            assertThat(indexNames(rowRead)).containsExactly("t_idx");
            assertThat(indexNames(containsRead)).containsExactly("s_idx");
        }
        finally
        {
            removeFromRing(peer);
            MessagingService.instance().versions.reset(peer);
        }
    }

    private List<String> indexNames(String query)
    {
        Index.QueryPlan plan = parseReadCommand(query).indexQueryPlan();
        assertThat(plan).as(query).isNotNull();
        List<String> names = new ArrayList<>();
        for (Index index : plan.getIndexes())
            names.add(index.getIndexMetadata().name);
        return names;
    }

    /** Removes the given peer from the known peers and from gossip. */
    private static void removePeer(InetAddressAndPort peer)
    {
        Nodes.peers().remove(peer, true, true);
        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.evictFromMembership(peer));
    }

    /** Registers the given node in the local datacenter and joins it to the ring, returning its host ID. */
    private static UUID addToRing(InetAddressAndPort endpoint) throws Exception
    {
        NodeId id = ClusterMetadataTestHelper.register(endpoint, DatabaseDescriptor.getLocator().local());
        ClusterMetadataTestHelper.join(endpoint, DatabaseDescriptor.getPartitioner().getRandomToken());
        awaitPeerUpdates();
        return ClusterMetadata.current().directory.hostId(id);
    }

    /** Waits for the cluster metadata listener, which updates the known peers after a ring change. */
    private static void awaitPeerUpdates()
    {
        ClusterMetadataTestHelper.awaitLegacyStateListener();
    }

    /**
     * Adds the given node to the ring at the given location, registered at the given release, as a node of an earlier
     * release is until the metadata service is initialized.
     */
    private static void addToRing(InetAddressAndPort endpoint, Location location, String release) throws Exception
    {
        ClusterMetadataTestHelper.register(endpoint, location.datacenter, location.rack);
        ClusterMetadataTestHelper.join(endpoint, DatabaseDescriptor.getPartitioner().getRandomToken());
        ClusterMetadataTestHelper.setNodeVersion(endpoint, new NodeVersion(new CassandraVersion(release), Version.OLD));
        awaitPeerUpdates();
    }

    /** Takes the given node out of the ring, by a forced leave, and out of the cluster metadata, if it's there. */
    private static void removeFromRing(InetAddressAndPort endpoint) throws Exception
    {
        NodeId id = ClusterMetadataTestHelper.nodeId(endpoint);
        if (id == null)
            return;

        if (ClusterMetadata.current().directory.peerState(id) == NodeState.JOINED)
            ClusterMetadataTestHelper.lazyLeave(endpoint, true)
                                     .prepareLeave()
                                     .startLeave()
                                     .midLeave()
                                     .finishLeave();
        ClusterMetadataTestHelper.unregister(id);
        awaitPeerUpdates();
    }

    private void assertAccepted()
    {
        assertEquals(1, execute(OR).size());
        assertStrictness(true);
    }

    private void assertRejected()
    {
        assertThatThrownBy(() -> execute(OR)).isInstanceOf(InvalidRequestException.class)
                                             .hasMessageContaining("The OR operator is not supported");
        assertStrictness(false);
    }

    /** Asserts whether the coordinator makes a QUORUM filter of several mutable columns strict. */
    private void assertStrictness(boolean strict)
    {
        RowFilter filter = rowFilter();
        assertThat(filter.needsReconciliation()).isTrue();
        assertThat(filter.isStrict()).isEqualTo(strict);
    }

    private RowFilter rowFilter()
    {
        String query = "SELECT * FROM " + replicatedTable + " WHERE a = 1 AND b = 2 ALLOW FILTERING";
        SelectStatement select = (SelectStatement) QueryProcessor.parseStatement(query, ClientState.forInternalCalls());
        return select.getRowFilter(QueryOptions.forInternalCalls(ConsistencyLevel.QUORUM, Collections.emptyList()),
                                   ClientState.forInternalCalls());
    }
}
