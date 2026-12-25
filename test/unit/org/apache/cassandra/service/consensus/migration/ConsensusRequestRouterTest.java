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
package org.apache.cassandra.service.consensus.migration;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.ServerTestUtils;
import org.apache.cassandra.config.Config;
import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.MultiRangeReadCommand;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.RetryOnDifferentSystemException;
import org.apache.cassandra.schema.KeyspaceMetadata;
import org.apache.cassandra.schema.KeyspaceParams;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.SchemaTestUtil;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.Tables;
import org.apache.cassandra.service.paxos.Paxos;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertNotNull;

public class ConsensusRequestRouterTest
{
    private static final String KEYSPACE = "ks";
    private static final String TABLE = "tbl";

    @BeforeClass
    public static void setUpClass()
    {
        ServerTestUtils.prepareServer();
        Paxos.setPaxosVariant(Config.PaxosVariant.v2);
        SchemaTestUtil.addOrUpdateKeyspace(KeyspaceMetadata.create(KEYSPACE, KeyspaceParams.simple(1), Tables.of()));
        QueryProcessor.process(String.format("CREATE TABLE %s.%s (k int PRIMARY KEY, v int)", KEYSPACE, TABLE), ConsistencyLevel.ANY);
        QueryProcessor.process(String.format("ALTER TABLE %s.%s WITH transactional_mode = 'full'", KEYSPACE, TABLE), ConsistencyLevel.ANY);
    }

    @Test
    public void testMultiRangeReadOfMigratingTable()
    {
        TableMetadata table = Schema.instance.getTableMetadata(KEYSPACE, TABLE);
        Range<Token> first = new Range<>(token(table, 1), token(table, 2));
        Range<Token> second = new Range<>(token(table, 3), token(table, 4));

        ClusterMetadata metadata = ClusterMetadata.current();
        assertNotNull(metadata.consensusMigrationState.tableStates.get(table.id));
        ConsensusRequestRouter.validateSafeToReadNonTransactionally(multiRangeRead(table, first, second), metadata);

        TableMigrationState migrated = new TableMigrationState(KEYSPACE, TABLE, table.id, ConsensusMigrationTarget.accord,
                                                               Collections.singletonList(second),
                                                               Collections.emptyList(),
                                                               Collections.emptyMap());
        metadata = metadata.transformer().with(Collections.singletonMap(table.id, migrated)).build().metadata;
        ConsensusRequestRouter.validateSafeToReadNonTransactionally(multiRangeRead(table, first), metadata);
        ClusterMetadata migratedMetadata = metadata;
        assertThatThrownBy(() -> ConsensusRequestRouter.validateSafeToReadNonTransactionally(multiRangeRead(table, first, second), migratedMetadata))
        .isInstanceOf(RetryOnDifferentSystemException.class);
    }

    @SafeVarargs
    private static ReadCommand multiRangeRead(TableMetadata table, Range<Token>... ranges)
    {
        List<AbstractBounds<PartitionPosition>> bounds = new ArrayList<>(ranges.length);
        for (Range<Token> range : Arrays.asList(ranges))
            bounds.add(new Range<>(range.left.maxKeyBound(), range.right.maxKeyBound()));
        return MultiRangeReadCommand.create(PartitionRangeReadCommand.allDataRead(table, FBUtilities.nowInSeconds()), bounds, false);
    }

    private static Token token(TableMetadata table, int key)
    {
        return table.partitioner.getToken(ByteBufferUtil.bytes(key));
    }
}
