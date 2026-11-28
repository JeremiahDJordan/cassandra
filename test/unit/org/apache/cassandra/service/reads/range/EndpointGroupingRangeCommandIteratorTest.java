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

package org.apache.cassandra.service.reads.range;

import java.util.Arrays;
import java.util.List;

import com.google.common.collect.Iterables;

import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.RowUpdateBuilder;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.service.reads.ReadCoordinator;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.CloseableIterator;

import static org.apache.cassandra.config.CassandraRelevantProperties.MAX_CONCURRENT_RANGE_REQUESTS;
import static org.apache.cassandra.service.QueryInfoTracker.ReadTracker;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class EndpointGroupingRangeCommandIteratorTest extends CQLTester
{
    public static final String KEYSPACE1 = "EndpointGroupingRangeReadTest";
    public static final String CF_STANDARD1 = "Standard1";

    private static final int MAX_CONCURRENCY_FACTOR = 1;

    private static Keyspace keyspace;
    private static ColumnFamilyStore cfs;

    @BeforeClass
    public static void defineSchema() throws ConfigurationException
    {
        MAX_CONCURRENT_RANGE_REQUESTS.setString(String.valueOf(MAX_CONCURRENCY_FACTOR));

        requireNetwork();

        SchemaLoader.createKeyspace(KEYSPACE1, KeyspaceParams.simple(1), SchemaLoader.standardCFMD(KEYSPACE1, CF_STANDARD1));

        keyspace = Keyspace.open(KEYSPACE1);
        cfs = keyspace.getColumnFamilyStore(CF_STANDARD1);
        cfs.clearUnsafe();
    }

    @AfterClass
    public static void cleanup()
    {
        System.clearProperty("cassandra.max_concurrent_range_requests");
    }

    @Test
    public void testEndpointGrouping() throws Throwable
    {
        // n tokens divide token ring into n+1 ranges
        int vnodeCount = setTokens(100, 200, 300, 400).size() + 1;

        int rowCount = 1000;
        for (int i = 0; i < rowCount; ++i)
        {
            RowUpdateBuilder builder = new RowUpdateBuilder(cfs.metadata(), 10, String.valueOf(i));
            builder.clustering("c");
            builder.add("val", String.valueOf(i));
            builder.build().applyUnsafe();
        }
        cfs.forceBlockingFlush(ColumnFamilyStore.FlushReason.UNIT_TESTS);

        PartitionRangeReadCommand command = (PartitionRangeReadCommand) Util.cmd(cfs).build();

        for (int initialConcurrencyFactor : Arrays.asList(1, 2, 5, 10, 50, 100, 250, 300, 500))
        {
            verifyEndpointGrouping(command, vnodeCount, initialConcurrencyFactor);
        }
    }

    @Test
    public void testNoMultiRangeReadToNodesNotSupportingIt() throws Throwable
    {
        InetAddressAndPort endpoint = InetAddressAndPort.getByName("127.0.0.250");
        // a node whose version isn't known yet may be on any version
        MessagingService.instance().versions.reset(endpoint);
        assertFalse(EndpointGroupingRangeCommandIterator.canSendMultiRangeRead(endpoint));

        for (int version : new int[]{ MessagingService.VERSION_50, MessagingService.VERSION_60, MessagingService.VERSION_DSE_68 })
        {
            MessagingService.instance().versions.set(endpoint, version);
            assertFalse(EndpointGroupingRangeCommandIterator.canSendMultiRangeRead(endpoint));
        }

        // DataStax 4.0, DataStax 5.0 and this release
        for (int version : new int[]{ MessagingService.VERSION_DS_10, MessagingService.VERSION_DS_12, MessagingService.VERSION_DS_21, MessagingService.current_version })
        {
            MessagingService.instance().versions.set(endpoint, version);
            assertTrue(EndpointGroupingRangeCommandIterator.canSendMultiRangeRead(endpoint));
        }
        MessagingService.instance().versions.reset(endpoint);
    }

    private static List<Token> setTokens(int... values)
    {
        return new TokenUpdater().withKeys(values).update().getTokens();
    }

    private void verifyEndpointGrouping(PartitionRangeReadCommand command, int vnodeCount, int concurrencyFactor) throws Exception
    {
        EndpointGroupingCoordinator coordinator = endpointGroupingCoordinator(command, concurrencyFactor, ReadTracker.NOOP);

        // verify queried vnode ranges respects concurrency factor.
        assertEquals(vnodeCount, coordinator.vnodeRanges());

        // verify number of replica ranges is the same as grouped ranges.
        int rangesForQuery = 1;
        EndpointGroupingCoordinator.EndpointQueryContext endpointContext = Iterables.getOnlyElement(coordinator.endpointRanges());
        assertEquals(rangesForQuery, endpointContext.rangesCount());

        // verify that endpoint grouping coordinator fetches given ranges according to concurrency factor
        RangeCommandIterator tokenOrderedIterator = tokenOrderIterator(command, vnodeCount, concurrencyFactor, ReadTracker.NOOP);
        int expected = Util.size(tokenOrderedIterator.sendNextRequests());
        int actual = Util.size(coordinator.execute());
        assertEquals(expected, actual);

        // verify that endpoint grouping executor fetches all data
        RangeCommandIterator endpointGroupingIterator = endpointGroupingIterator(command, vnodeCount, concurrencyFactor, ReadTracker.NOOP);
        tokenOrderedIterator = tokenOrderIterator(command, vnodeCount, concurrencyFactor, ReadTracker.NOOP);
        expected = Util.size(tokenOrderedIterator.sendNextRequests());
        actual = Util.size(endpointGroupingIterator.sendNextRequests());
        assertEquals(1, endpointGroupingIterator.batchesRequested());
        assertEquals(expected, actual);
    }

    private static EndpointGroupingCoordinator endpointGroupingCoordinator(PartitionRangeReadCommand command, int concurrencyFactor, ReadTracker readTracker)
    {
        CloseableIterator<ReplicaPlan.ForRangeRead> replicaPlans = replicaPlanIterator(command);
        DataLimits.Counter counter = DataLimits.NONE.newCounter(command.nowInSec(), true, command.selectsFullPartition(), true);
        return new EndpointGroupingCoordinator(command, ReadCoordinator.DEFAULT, counter, replicaPlans, concurrencyFactor, Dispatcher.RequestTime.forImmediateExecution(), readTracker,
                                               (replicaPlan, isFirst, groupedResponse) -> groupedResponse);
    }

    private static EndpointGroupingRangeCommandIterator endpointGroupingIterator(PartitionRangeReadCommand command, int vnodeCount, int concurrencyFactor, ReadTracker readTracker)
    {
        CloseableIterator<ReplicaPlan.ForRangeRead> replicaPlans = replicaPlanIterator(command);
        return new EndpointGroupingRangeCommandIterator(replicaPlans, command, ReadCoordinator.DEFAULT, concurrencyFactor, concurrencyFactor, vnodeCount, Dispatcher.RequestTime.forImmediateExecution(), readTracker);
    }

    private static NonGroupingRangeCommandIterator tokenOrderIterator(PartitionRangeReadCommand command, int vnodeCount, int concurrencyFactor, ReadTracker readTracker)
    {
        CloseableIterator<ReplicaPlan.ForRangeRead> replicaPlans = replicaPlanIterator(command);
        return new NonGroupingRangeCommandIterator(replicaPlans, command, ReadCoordinator.DEFAULT, concurrencyFactor, 10000, vnodeCount, Dispatcher.RequestTime.forImmediateExecution(), readTracker);
    }

    private static CloseableIterator<ReplicaPlan.ForRangeRead> replicaPlanIterator(PartitionRangeReadCommand command)
    {
        AbstractBounds<PartitionPosition> keyRange = command.dataRange().keyRange();
        CloseableIterator<ReplicaPlan.ForRangeRead> replicaPlans = new ReplicaPlanIterator(keyRange, null, keyspace, command.metadata().id, ConsistencyLevel.ONE);
        return new ReplicaPlanMerger(replicaPlans, keyspace, command.metadata().id, ConsistencyLevel.ONE);
    }
}
