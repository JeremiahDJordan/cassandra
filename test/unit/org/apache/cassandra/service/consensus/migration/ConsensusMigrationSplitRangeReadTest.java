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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.ExcludingBounds;
import org.apache.cassandra.dht.IncludingExcludingBounds;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.dht.Murmur3Partitioner.LongToken;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.consensus.migration.ConsensusRequestRouter.RangeReadWithTarget;
import org.apache.cassandra.service.paxos.Paxos;
import org.apache.cassandra.service.reads.ReadCoordinator;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class ConsensusMigrationSplitRangeReadTest extends CQLTester
{
    private static final Token MIN = Murmur3Partitioner.instance.getMinimumToken();

    @BeforeClass
    public static void usePaxosV2()
    {
        Paxos.setPaxosVariant(Config.PaxosVariant.v2);
    }

    @Test
    public void testSeveralMigratedRanges()
    {
        List<Range<Token>> migrated = Arrays.asList(range(0, 10), range(20, 30));
        migrateToAccord();
        assertSplit(migrated, range(MIN, MIN), "normal (MIN,0]", "accord (0,10]", "normal (10,20]", "accord (20,30]", "normal (30,MIN]");
        assertSplit(migrated, range(5, 25), "accord (5,10]", "normal (10,20]", "accord (20,25]");
        assertSplit(migrated, range(15, 25), "normal (15,20]", "accord (20,25]");
        assertSplit(migrated, range(-5, 5), "normal (-5,0]", "accord (0,5]");
        assertSplit(migrated, range(10, 20), "normal (10,20]");
        assertSplit(migrated, range(12, 40), "normal (12,20]", "accord (20,30]", "normal (30,40]");
        assertSplit(migrated, range(30, 40), "normal (30,40]");
        migrateFromAccord();
        assertSplit(migrated, range(MIN, MIN), "accord (MIN,0]", "normal (0,10]", "accord (10,20]", "normal (20,30]", "accord (30,MIN]");
    }

    @Test
    public void testMigratedRangeAtStartOfRing()
    {
        List<Range<Token>> migrated = Collections.singletonList(range(MIN, token(10)));
        migrateToAccord();
        assertSplit(migrated, range(MIN, MIN), "accord (MIN,10]", "normal (10,MIN]");
        assertSplit(migrated, range(MIN, token(5)), "accord (MIN,5]");
        assertSplit(migrated, range(MIN, token(15)), "accord (MIN,10]", "normal (10,15]");
        assertSplit(Collections.singletonList(range(MIN, MIN)), range(MIN, MIN), "accord (MIN,MIN]");
        migrateFromAccord();
        assertSplit(migrated, range(MIN, MIN), "normal (MIN,10]", "accord (10,MIN]");
        assertSplit(Collections.singletonList(range(MIN, MIN)), range(MIN, MIN), "normal (MIN,MIN]");
    }

    @Test
    public void testOtherBounds()
    {
        List<Range<Token>> migrated = Collections.singletonList(range(0, 10));
        migrateToAccord();
        assertSplit(migrated, new ExcludingBounds<>(token(0).maxKeyBound(), token(20).minKeyBound()), "accord (0,10]", "normal (10,20)");
        assertSplit(migrated, new Bounds<>(token(5).minKeyBound(), token(20).maxKeyBound()), "accord [5,10]", "normal (10,20]");
        assertSplit(migrated, new IncludingExcludingBounds<>(token(5).minKeyBound(), token(20).minKeyBound()), "accord [5,10]", "normal (10,20)");
    }

    /**
     * Only the first part continues the page before
     */
    @Test
    public void testPaging()
    {
        migrateToAccord();
        TableMetadata table = currentTableMetadata();
        DecoratedKey key = table.partitioner.decorateKey(ByteBufferUtil.bytes(1));
        Token middle = key.getToken().nextValidToken();
        AbstractBounds<PartitionPosition> bounds = new Bounds<>(key, MIN.minKeyBound());
        DataRange page = dataRange(bounds).forPaging(bounds, table.comparator, Clustering.EMPTY, false);
        List<RangeReadWithTarget> split = split(Collections.singletonList(range(MIN, middle)), page);
        assertEquals(2, split.size());
        assertTrue(split.get(0).read.dataRange().isPaging());
        assertFalse(split.get(1).read.dataRange().isPaging());
    }

    private void migrateToAccord()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH transactional_mode = 'off'");
        alterTable("ALTER TABLE %s WITH transactional_mode = 'full'");
    }

    private void migrateFromAccord()
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v int) WITH transactional_mode = 'full'");
        alterTable("ALTER TABLE %s WITH transactional_mode = 'off'");
    }

    private void assertSplit(List<Range<Token>> migrated, Range<Token> range, String... expected)
    {
        assertSplit(migrated, Range.makeRowRange(range), expected);
    }

    private void assertSplit(List<Range<Token>> migrated, AbstractBounds<PartitionPosition> bounds, String... expected)
    {
        List<String> actual = new ArrayList<>();
        for (RangeReadWithTarget split : split(migrated, dataRange(bounds)))
        {
            AbstractBounds<PartitionPosition> splitBounds = split.read.dataRange().keyRange();
            actual.add(split.target + (splitBounds.inclusiveLeft() ? " [" : " (") + toString(splitBounds.left) + ',' + toString(splitBounds.right) + (splitBounds.inclusiveRight() ? "]" : ")"));
        }
        assertEquals(Arrays.asList(expected), actual);
    }

    private static DataRange dataRange(AbstractBounds<PartitionPosition> bounds)
    {
        return new DataRange(bounds, new ClusteringIndexSliceFilter(Slices.ALL, false));
    }

    private List<RangeReadWithTarget> split(List<Range<Token>> migrated, DataRange dataRange)
    {
        TableMetadata table = currentTableMetadata();
        ConsensusMigrationTarget target = table.params.transactionalMode.accordIsEnabled ? ConsensusMigrationTarget.accord : ConsensusMigrationTarget.paxos;
        TableMigrationState state = new TableMigrationState(table.keyspace, table.name, table.id, target, migrated, Collections.emptyList(), Collections.emptyMap());
        ClusterMetadata metadata = ClusterMetadata.current().transformer()
                                                  .with(new ConsensusMigrationState(Epoch.FIRST, Collections.singletonMap(table.id, state)))
                                                  .build().metadata;
        PartitionRangeReadCommand read = PartitionRangeReadCommand.create(table, 0, ColumnFilter.all(table), RowFilter.none(), DataLimits.NONE, dataRange);
        return ConsensusRequestRouter.splitReadIntoAccordAndNormal(metadata, read, ReadCoordinator.DEFAULT, Dispatcher.RequestTime.forImmediateExecution());
    }

    private static String toString(PartitionPosition position)
    {
        return position.isMinimum() ? "MIN" : String.valueOf(position.getToken().getLongValue());
    }

    private static Range<Token> range(long left, long right)
    {
        return range(token(left), token(right));
    }

    private static Range<Token> range(Token left, Token right)
    {
        return new Range<>(left, right);
    }

    private static Token token(long value)
    {
        return new LongToken(value);
    }
}
