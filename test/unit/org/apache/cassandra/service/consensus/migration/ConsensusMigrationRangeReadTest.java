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
package org.apache.cassandra.service.consensus.migration;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.RetryOnDifferentSystemException;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.paxos.Paxos;
import org.apache.cassandra.service.reads.DigestResolver;
import org.apache.cassandra.service.reads.NeverSpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.ReadCallback;
import org.apache.cassandra.service.reads.ReadCoordinator;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.transport.Dispatcher;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class ConsensusMigrationRangeReadTest extends CQLTester
{
    private static final List<Range<Token>> MIGRATED = Arrays.asList(range(0, 10), range(20, 30));
    private static final List<Range<Token>> START_MIGRATED = Collections.singletonList(new Range<>(Murmur3Partitioner.MINIMUM, new LongToken(10)));
    private static final Range<Token> RING = new Range<>(Murmur3Partitioner.MINIMUM, Murmur3Partitioner.MINIMUM);

    @BeforeClass
    public static void usePaxosV2()
    {
        Paxos.setPaxosVariant(Config.PaxosVariant.v2);
    }

    @Test
    public void testRangeReadsWhileMigratingToAccord()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH transactional_mode = 'off'");
        alterTable("ALTER TABLE %s WITH transactional_mode = 'full'");
        assertRefused(ConsensusMigrationTarget.accord, range(0, 10));
        assertRefused(ConsensusMigrationTarget.accord, range(20, 30));
        assertRefused(ConsensusMigrationTarget.accord, range(15, 25));
        assertRefused(ConsensusMigrationTarget.accord, RING);
        assertThatThrownBy(() -> validate(ConsensusMigrationTarget.accord, START_MIGRATED, RING)).isInstanceOf(RetryOnDifferentSystemException.class);
        assertServed(ConsensusMigrationTarget.accord, range(10, 20));
        assertServed(ConsensusMigrationTarget.accord, range(30, 40));
    }

    @Test
    public void testRangeReadsWhileMigratingFromAccord()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'");
        alterTable("ALTER TABLE %s WITH transactional_mode = 'off'");
        assertServed(ConsensusMigrationTarget.paxos, range(0, 10));
        assertServed(ConsensusMigrationTarget.paxos, range(20, 30));
        assertThatCode(() -> validate(ConsensusMigrationTarget.paxos, START_MIGRATED, RING)).doesNotThrowAnyException();
        assertRefused(ConsensusMigrationTarget.paxos, range(10, 20));
        assertRefused(ConsensusMigrationTarget.paxos, range(30, 40));
    }

    /**
     * The table can have moved to Accord after the coordinator has chosen itself as a replica
     */
    @Test
    public void testReadRefusedByCoordinatorIsRetried()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'");
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SinglePartitionReadCommand read = (SinglePartitionReadCommand) Util.cmd(cfs, 1).build();
        Dispatcher.RequestTime requestTime = Dispatcher.RequestTime.forImmediateExecution();
        ReplicaPlan.SharedForTokenRead plan = ReplicaPlan.shared(ReplicaPlans.forRead(cfs.keyspace, cfs.getTableId(), read.partitionKey().getToken(), null,
                                                                                      ConsistencyLevel.ONE, NeverSpeculativeRetryPolicy.INSTANCE, ReadCoordinator.DEFAULT));
        ReadCallback<EndpointsForToken, ReplicaPlan.ForTokenRead> callback = new ReadCallback<>(new DigestResolver<>(ReadCoordinator.DEFAULT, read, plan, requestTime, QueryInfoTracker.ReadTracker.NOOP), read, plan, requestTime);
        new StorageProxy.LocalReadRunnable(read, callback, requestTime).run();
        assertThatThrownBy(callback::awaitResults).isInstanceOf(RetryOnDifferentSystemException.class);
    }

    private void assertRefused(ConsensusMigrationTarget target, Range<Token> range)
    {
        assertThatThrownBy(() -> validate(target, MIGRATED, range)).isInstanceOf(RetryOnDifferentSystemException.class);
    }

    private void assertServed(ConsensusMigrationTarget target, Range<Token> range)
    {
        assertThatCode(() -> validate(target, MIGRATED, range)).doesNotThrowAnyException();
    }

    private void validate(ConsensusMigrationTarget target, List<Range<Token>> migrated, Range<Token> range)
    {
        TableMetadata table = currentTableMetadata();
        TableMigrationState state = new TableMigrationState(table.keyspace, table.name, table.id, target, migrated, Collections.emptyList(), Collections.emptyMap());
        ClusterMetadata metadata = ClusterMetadata.current().transformer()
                                                  .with(new ConsensusMigrationState(Epoch.FIRST, Collections.singletonMap(table.id, state)))
                                                  .build().metadata;
        PartitionRangeReadCommand read = PartitionRangeReadCommand.create(table, 0, ColumnFilter.all(table), RowFilter.none(), DataLimits.NONE, DataRange.forTokenRange(range));
        ConsensusRequestRouter.validateSafeToReadNonTransactionally(read, metadata);
    }

    private static Range<Token> range(long left, long right)
    {
        return new Range<>(new LongToken(left), new LongToken(right));
    }
}
