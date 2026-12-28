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

import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.QueryOptions;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.cql3.statements.SelectStatement;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.exceptions.IncompatibleMessagingVersionException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.gms.EndpointState;
import org.apache.cassandra.gms.FailureDetector;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.net.DseCompat;
import org.apache.cassandra.net.EndpointMessagingVersions;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.slf4j.LoggerFactory;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;

/**
 * Tests which nodes that a query can contact make {@link RowFilter#validateForPeers} reject a DataStax-only query (an
 * OR), and make the coordinator let replicas relax its filters (see {@link RowFilter#withReplicaFilteringStrictness}),
 * depending on what is known of them.
 */
public class RowFilterPeerGateTest extends CQLTester
{
    private static final String TABLE = "CREATE TABLE %s (k int PRIMARY KEY, a int, b int)";
    private static final String OR = "SELECT k FROM %s WHERE a = 1 OR b = 2 ALLOW FILTERING";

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

    /**
     * A node below DS 10 that refuses a filter doesn't count for a NODE_LOCAL query, which only reads this node.
     */
    @Test
    public void testRefusalMarkAtNodeLocal()
    {
        RowFilter strict = rowFilter();
        assertThatThrownBy(() -> RowFilter.serializer.serialize(strict, new DataOutputBuffer(), MessagingService.VERSION_50))
            .isInstanceOf(IncompatibleMessagingVersionException.class);

        String or = "SELECT k FROM " + replicatedTable + " WHERE a = 1 OR b = 2 ALLOW FILTERING";
        SelectStatement select = (SelectStatement) QueryProcessor.parseStatement(or, ClientState.forInternalCalls());
        select.getQuery(QueryOptions.forInternalCalls(ConsistencyLevel.NODE_LOCAL, Collections.emptyList()), FBUtilities.nowInSeconds());
        assertThatThrownBy(() -> select.getQuery(QueryOptions.forInternalCalls(ConsistencyLevel.LOCAL_ONE, Collections.emptyList()),
                                                 FBUtilities.nowInSeconds()))
            .isInstanceOf(InvalidRequestException.class)
            .hasMessageContaining("The OR operator is not supported");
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

        // A ring member of unknown version that gossip doesn't know isn't counted, nor asked about to the failure
        // detector, which would log an error for it.
        InetAddressAndPort unknown = InetAddressAndPort.getByName("127.0.0.3");
        addToRing(unknown);
        assertAccepted();
        assertThat(failureDetectorLog.list).noneMatch(e -> e.getLevel() == Level.ERROR);

        // a node that is alive, of unknown version, is counted as below DS 10
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.2");
        UUID hostId = addToRing(peer);
        Gossiper.instance.initializeNodeUnsafe(peer, hostId, 1);
        EndpointState state = Gossiper.instance.getEndpointStateForEndpoint(peer);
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

        // a node below DS 10 is counted while it's in the ring and its version is known
        InetAddressAndPort other = InetAddressAndPort.getByName("127.0.0.4");
        versions.set(other, MessagingService.VERSION_50);
        assertAccepted();
        addToRing(other);
        assertRejected();
        StorageService.instance.getTokenMetadata().removeEndpoint(other);
        assertAccepted();
        addToRing(other);
        assertRejected();
        versions.reset(other);
        assertAccepted();
        StorageService.instance.getTokenMetadata().removeEndpoint(other);

        // a down peer removed from gossip, which forgets its version, isn't counted
        state.markDead();
        versions.set(peer, MessagingService.VERSION_50);
        assertRejected();
        Gossiper.runInGossipStageBlocking(() -> Gossiper.instance.removeEndpoint(peer));
        assertAccepted();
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
            StorageService.instance.getTokenMetadata().removeEndpoint(peer);
            MessagingService.instance().versions.reset(peer);
        }
    }

    /**
     * A NODE_LOCAL query only reads this node, so it isn't rejected while another node of this datacenter is below
     * DS 10.
     */
    @Test
    public void testNodeLocalBelowDS10() throws Throwable
    {
        createTable(TABLE);
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.9");
        addToRing(peer);
        MessagingService.instance().versions.set(peer, MessagingService.VERSION_50);
        try
        {
            assertThatThrownBy(() -> getQuery(ConsistencyLevel.LOCAL_ONE)).isInstanceOf(InvalidRequestException.class)
                                                                         .hasMessageContaining("The OR operator is not supported");
            getQuery(ConsistencyLevel.NODE_LOCAL);
        }
        finally
        {
            StorageService.instance.getTokenMetadata().removeEndpoint(peer);
            MessagingService.instance().versions.reset(peer);
        }
    }

    /**
     * IS NULL is rejected while a node that the query can contact is on a DataStax version without it.
     */
    @Test
    public void testNullPredicateBelowDS23() throws Throwable
    {
        String query = "SELECT k FROM %s WHERE a IS NULL ALLOW FILTERING";
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.8");
        addToRing(peer);
        try
        {
            for (int version : new int[]{ MessagingService.VERSION_DS_12, MessagingService.VERSION_DS_22, MessagingService.VERSION_DS_30 })
            {
                MessagingService.instance().versions.set(peer, version);
                assertThatThrownBy(() -> execute(query)).isInstanceOf(InvalidRequestException.class)
                                                        .hasMessageContaining("IS NULL is not supported")
                                                        .hasMessageContaining(peer.toString());
                assertAccepted();
            }
            MessagingService.instance().versions.set(peer, MessagingService.VERSION_DS_23);
            assertEmpty(execute(query));
        }
        finally
        {
            StorageService.instance.getTokenMetadata().removeEndpoint(peer);
            MessagingService.instance().versions.reset(peer);
        }
    }

    /**
     * BM25 options that don't require all the terms are rejected while a node that the query can contact doesn't
     * support them.
     */
    @Test
    public void testBM25Options() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, body text)");
        createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
        String and = "SELECT k FROM %s ORDER BY body BM25 OF 'red green' LIMIT 5";
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.8");
        addToRing(peer);
        try
        {
            for (String options : new String[]{ " WITH bm25_options = {'operator': 'OR'}", " WITH bm25_options = {'minimum_should_match': '50%%'}" })
            {
                MessagingService.instance().versions.set(peer, MessagingService.VERSION_DS_23);
                getQuery(and + options, ConsistencyLevel.LOCAL_ONE);
                for (int version : new int[]{ MessagingService.VERSION_DS_22, MessagingService.VERSION_DS_30 })
                {
                    MessagingService.instance().versions.set(peer, version);
                    assertThatThrownBy(() -> getQuery(and + options, ConsistencyLevel.LOCAL_ONE)).isInstanceOf(InvalidRequestException.class)
                                                                                               .hasMessageContaining("A BM25 search with the operator OR or a minimum_should_match is not supported");
                    getQuery(and + options, ConsistencyLevel.NODE_LOCAL);
                }
            }
            MessagingService.instance().versions.set(peer, MessagingService.VERSION_DS_22);
            getQuery(and, ConsistencyLevel.LOCAL_ONE);
            getQuery(and + " WITH bm25_options = {'operator': 'AND'}", ConsistencyLevel.LOCAL_ONE);
        }
        finally
        {
            StorageService.instance.getTokenMetadata().removeEndpoint(peer);
            MessagingService.instance().versions.reset(peer);
        }
    }

    /**
     * BM25 on several columns is rejected while a node that the query can contact doesn't support it.
     */
    @Test
    public void testMultiColumnBM25() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.GA);
        try
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, title text, body text)");
            createIndex("CREATE CUSTOM INDEX ON %s(title) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
            createIndex("CREATE CUSTOM INDEX ON %s(body) USING 'StorageAttachedIndex' WITH OPTIONS = {'index_analyzer': 'standard'}");
            InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.8");
            addToRing(peer);
            try
            {
                for (String columns : new String[]{ "(title, body)", "(title ^ 2)" })
                {
                    String query = "SELECT k FROM %s ORDER BY " + columns + " BM25 OF 'red green' LIMIT 5";
                    MessagingService.instance().versions.set(peer, MessagingService.VERSION_DS_23);
                    getQuery(query, ConsistencyLevel.LOCAL_ONE);
                    for (int version : new int[]{ MessagingService.VERSION_50, MessagingService.VERSION_DS_22, MessagingService.VERSION_DS_30 })
                    {
                        MessagingService.instance().versions.set(peer, version);
                        assertThatThrownBy(() -> getQuery(query, ConsistencyLevel.LOCAL_ONE)).isInstanceOf(InvalidRequestException.class)
                                                                                             .hasMessageContaining("ORDER BY BM25 on several columns or with weights is not supported");
                    }
                }
                MessagingService.instance().versions.set(peer, MessagingService.VERSION_DS_22);
                getQuery("SELECT k FROM %s ORDER BY (title) BM25 OF 'red green' LIMIT 5", ConsistencyLevel.LOCAL_ONE);
            }
            finally
            {
                StorageService.instance.getTokenMetadata().removeEndpoint(peer);
                MessagingService.instance().versions.reset(peer);
            }
        }
        finally
        {
            SAIUtil.resetCurrentVersion();
        }
    }

    /**
     * In a DSE mode, a DSE node of the ring counts as below DS 10.
     */
    @Test
    public void testDseNode() throws Throwable
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.8");
        StorageCompatibilityMode previous = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.DSE_6_8);
        try
        {
            assertAccepted();
            addToRing(peer);
            MessagingService.instance().versions.set(peer, DseCompat.DSE_DIALECT);
            assertRejected();
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(previous);
            StorageService.instance.getTokenMetadata().removeEndpoint(peer);
            MessagingService.instance().versions.reset(peer);
        }
    }

    /**
     * With new_feature_peer_version_check: none, a node below DS 10 doesn't make the filter rejected.
     */
    @Test
    public void testNoRejectionWithoutPeerVersionCheck() throws Throwable
    {
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.8");
        Config.NewFeaturePeerVersionCheck previous = DatabaseDescriptor.getNewFeaturePeerVersionCheck();
        addToRing(peer);
        MessagingService.instance().versions.set(peer, MessagingService.VERSION_50);
        try
        {
            assertRejected();
            DatabaseDescriptor.setNewFeaturePeerVersionCheck(Config.NewFeaturePeerVersionCheck.none);
            assertEquals(1, execute(OR).size());
        }
        finally
        {
            DatabaseDescriptor.setNewFeaturePeerVersionCheck(previous);
            StorageService.instance.getTokenMetadata().removeEndpoint(peer);
            MessagingService.instance().versions.reset(peer);
        }
    }

    /**
     * A partition key restriction under OR is rejected while the query can contact a node below DS 23 or a DataStax 6.0
     * node, unless new_feature_peer_version_check is none. An OR of other columns isn't.
     */
    @Test
    public void testPartitionKeyUnderOrBelowDS23() throws Throwable
    {
        String query = "SELECT k FROM %s WHERE k = 1 OR a = 5 ALLOW FILTERING";
        InetAddressAndPort peer = InetAddressAndPort.getByName("127.0.0.8");
        Config.NewFeaturePeerVersionCheck previous = DatabaseDescriptor.getNewFeaturePeerVersionCheck();
        addToRing(peer);
        try
        {
            MessagingService.instance().versions.set(peer, MessagingService.VERSION_DS_23);
            assertEquals(1, execute(query).size());

            for (int version : new int[]{ MessagingService.VERSION_DS_10, MessagingService.VERSION_DS_22, MessagingService.VERSION_DS_30 })
            {
                DatabaseDescriptor.setNewFeaturePeerVersionCheck(Config.NewFeaturePeerVersionCheck.messaging);
                MessagingService.instance().versions.set(peer, version);
                assertInvalidMessage("A partition key restriction under OR is not supported while the query can contact nodes", query);
                assertInvalidMessage("A partition key restriction under OR is not supported while the query can contact nodes", "SELECT k FROM %s WHERE a = 1 AND (k = 1 OR b = 5) ALLOW FILTERING");
                assertAccepted();
                getQuery(query, ConsistencyLevel.NODE_LOCAL);

                DatabaseDescriptor.setNewFeaturePeerVersionCheck(Config.NewFeaturePeerVersionCheck.none);
                assertEquals(1, execute(query).size());
            }
        }
        finally
        {
            DatabaseDescriptor.setNewFeaturePeerVersionCheck(previous);
            StorageService.instance.getTokenMetadata().removeEndpoint(peer);
            MessagingService.instance().versions.reset(peer);
        }
    }

    private void getQuery(ConsistencyLevel consistency)
    {
        getQuery(OR, consistency);
    }

    private void getQuery(String query, ConsistencyLevel consistency)
    {
        SelectStatement select = (SelectStatement) parseStatement(query);
        select.getQuery(QueryOptions.forInternalCalls(consistency, Collections.emptyList()), FBUtilities.nowInSeconds());
    }

    private static UUID addToRing(InetAddressAndPort endpoint)
    {
        UUID hostId = UUID.randomUUID();
        StorageService.instance.getTokenMetadata().updateHostId(hostId, endpoint);
        StorageService.instance.getTokenMetadata().updateNormalToken(DatabaseDescriptor.getPartitioner().getRandomToken(), endpoint);
        return hostId;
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
