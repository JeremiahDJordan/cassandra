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

package org.apache.cassandra.service.reads.range;

import java.net.UnknownHostException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

import org.apache.commons.lang3.StringUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.ReadTimeoutException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.gms.Gossiper;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.IndexStatusManager;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.SimpleSnitch;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.transport.Dispatcher;

import static org.apache.cassandra.exceptions.RequestFailureReason.INDEX_NOT_AVAILABLE;
import static org.apache.cassandra.exceptions.RequestFailureReason.READ_TOO_MANY_TOMBSTONES;
import static org.apache.cassandra.exceptions.RequestFailureReason.TIMEOUT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.catchThrowable;

/**
 * Failures of replicas in a given order, for queries whose replicas don't answer otherwise.
 */
public class ScanAllRangesCommandIteratorTest extends CQLTester
{
    private final List<InetAddressAndPort> asked = new CopyOnWriteArrayList<>();
    private ScanAllRangesCommandIterator iterator;
    private PartitionIterator rows;

    @BeforeClass
    public static void setUpNetwork()
    {
        requireNetwork();
    }

    @Before
    public void dropRequests()
    {
        MessagingService.instance().outboundSink.add((message, to) -> {
            if (message.verb() != Verb.RANGE_REQ)
                return true;
            asked.add(to);
            return false;
        });
    }

    @After
    public void clearSink()
    {
        MessagingService.instance().outboundSink.clear();
        if (iterator != null)
            iterator.close();
    }

    private void startQuery(int replicationFactor) throws Throwable
    {
        String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': " + replicationFactor + '}');
        String table = createTable(keyspace, "CREATE TABLE %s (k int PRIMARY KEY, v vector<float, 2>)");
        createIndex(keyspace, "CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        PartitionRangeReadCommand command = (PartitionRangeReadCommand) parseReadCommand("SELECT * FROM " + keyspace + '.' + table + " ORDER BY v ANN OF [1, 1] LIMIT 3");
        new TokenUpdater().withTokens("127.0.0.2", 100).withTokens("127.0.0.3", 200).withTokens("127.0.0.4", 300).update();
        ReplicaPlanIterator plans = new ReplicaPlanIterator(command.dataRange().keyRange(), null, Keyspace.open(keyspace), ConsistencyLevel.ONE);
        iterator = new ScanAllRangesCommandIterator(Keyspace.open(keyspace), plans, command, plans.size(), Dispatcher.RequestTime.forImmediateExecution(), QueryInfoTracker.ReadTracker.NOOP);
        rows = iterator.sendNextRequests();
    }

    private void fail(int request, RequestFailureReason reason)
    {
        iterator.handler.onFailure(asked.get(request), reason);
    }

    @Test
    public void testReasonOfReplacedReplica() throws Throwable
    {
        startQuery(3);
        assertThat(asked).hasSize(3);
        // the others have all its ranges
        fail(0, INDEX_NOT_AVAILABLE);
        fail(1, READ_TOO_MANY_TOMBSTONES);
        assertThat(asked).hasSize(3);

        ReadFailureException failure = (ReadFailureException) catchThrowable(() -> rows.hasNext());
        assertThat(failure.failureReasonByEndpoint).containsOnly(entry(0, INDEX_NOT_AVAILABLE), entry(1, READ_TOO_MANY_TOMBSTONES));
    }

    @Test
    public void testFailureAfterTimeout() throws Throwable
    {
        startQuery(1);
        assertThat(asked).hasSize(3);
        fail(0, TIMEOUT);
        fail(1, INDEX_NOT_AVAILABLE);
        assertThatThrownBy(() -> rows.hasNext()).isInstanceOf(ReadTimeoutException.class);
    }

    @Test
    public void testFailureAfterEnd() throws Throwable
    {
        startQuery(1);
        fail(0, INDEX_NOT_AVAILABLE);
        fail(1, READ_TOO_MANY_TOMBSTONES);
        assertThat(asked).hasSize(3);
        ReadFailureException failure = (ReadFailureException) catchThrowable(() -> rows.hasNext());
        assertThat(failure.failureReasonByEndpoint).containsOnly(entry(0, INDEX_NOT_AVAILABLE));
    }

    /**
     * The token ranges of a read of the whole ring are only planned when a replica fails.
     */
    @Test
    public void testNoIndexLeftInWholeRing() throws Throwable
    {
        String index = startQueryOfWholeRing();
        setIndexStatus(index, Index.Status.BUILD_FAILED);
        assertFails();
    }

    /**
     * Another node that was asked has the ranges of the one that failed then, but wasn't asked for them.
     */
    @Test
    public void testNodeLeavesWholeRing() throws Throwable
    {
        startQueryOfWholeRing();
        // if gossip still had it, it would remove it from the ring of a later test
        Gossiper.instance.endpointStateMap.remove(asked.get(0));
        StorageService.instance.getTokenMetadata().removeEndpoint(asked.get(0));
        assertFails();
    }

    @Test
    public void testReplicationFactorGrowsInWholeRing() throws Throwable
    {
        String keyspace = StringUtils.substringBefore(startQueryOfWholeRing(), ".");
        schemaChange("ALTER KEYSPACE " + keyspace + " WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}");
        assertFails();
    }

    private void assertFails()
    {
        fail(0, INDEX_NOT_AVAILABLE);
        ReadFailureException failure = (ReadFailureException) catchThrowable(() -> rows.hasNext());
        assertThat(failure.failureReasonByEndpoint).containsOnly(entry(0, INDEX_NOT_AVAILABLE));
    }

    /**
     * @return the keyspace and name of the index
     */
    private String startQueryOfWholeRing() throws Throwable
    {
        IEndpointSnitch snitch = DatabaseDescriptor.getEndpointSnitch();
        DatabaseDescriptor.setEndpointSnitch(new SimpleSnitch());
        try
        {
            String keyspace = createKeyspace("CREATE KEYSPACE %s WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}");
            String table = createTable(keyspace, "CREATE TABLE %s (k int PRIMARY KEY, v vector<float, 2>)");
            String index = keyspace + '.' + createIndex(keyspace, "CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
            PartitionRangeReadCommand command = (PartitionRangeReadCommand) parseReadCommand("SELECT * FROM " + keyspace + '.' + table + " ORDER BY v ANN OF [1, 1] LIMIT 3");
            new TokenUpdater().withTokens("127.0.0.2", 100).withTokens("127.0.0.3", 200).withTokens("127.0.0.4", 300).update();
            setIndexStatus(index, Index.Status.BUILD_SUCCEEDED);
            FullRangeContacts contacts = FullRangeContacts.createForWholeRing(command, Keyspace.open(keyspace), ConsistencyLevel.ONE);
            iterator = new ScanAllRangesCommandIterator(Keyspace.open(keyspace), contacts, command, Dispatcher.RequestTime.forImmediateExecution(), QueryInfoTracker.ReadTracker.NOOP);
            rows = iterator.sendNextRequests();
            assertThat(asked).hasSize(3);
            return index;
        }
        finally
        {
            DatabaseDescriptor.setEndpointSnitch(snitch);
        }
    }

    private static void setIndexStatus(String index, Index.Status status) throws UnknownHostException
    {
        for (int i = 2; i <= 4; i++)
            IndexStatusManager.instance.peerIndexStatus.put(InetAddressAndPort.getByName("127.0.0." + i), Map.of(index, status));
    }

    private Map.Entry<InetAddressAndPort, RequestFailureReason> entry(int request, RequestFailureReason reason)
    {
        return Map.entry(asked.get(request), reason);
    }
}
