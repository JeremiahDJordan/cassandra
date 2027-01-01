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

package org.apache.cassandra.db.partitions;

import java.util.Arrays;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.EncodingStats;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.paxos.Ballot;
import org.apache.cassandra.service.paxos.Commit;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;

/**
 * Paxos reads a proposal's ballot back from the stats of its update ({@link Commit#isReproposalOf}), so
 * {@link PartitionUpdate#withUpdatedTimestamps} must update them for every partition update implementation.
 */
@RunWith(Parameterized.class)
public class PartitionUpdateUpdatedTimestampsStatsTest
{
    @Parameterized.Parameter(0)
    public PartitionUpdate.Factory partitionUpdateFactory;

    @Parameterized.Parameters(name = "type {0}")
    public static List<PartitionUpdate.Factory> factories()
    {
        return Arrays.asList(TriePartitionUpdate.FACTORY,
                             TriePartitionUpdateStage3.FACTORY,
                             TriePartitionUpdateStage2.FACTORY,
                             BTreePartitionUpdate.FACTORY);
    }

    private static TableMetadata metadata;
    private static DecoratedKey partitionKey;
    private static ColumnMetadata v;

    @BeforeClass
    public static void setUp()
    {
        DatabaseDescriptor.daemonInitialization();
        metadata = TableMetadata.builder("test_ks", "test_table")
                                .addPartitionKeyColumn("pk", Int32Type.instance)
                                .addRegularColumn("v", Int32Type.instance)
                                .build();
        partitionKey = DatabaseDescriptor.getPartitioner().decorateKey(ByteBufferUtil.bytes(1));
        v = metadata.getColumn(ByteBufferUtil.bytes("v"));
    }

    private PartitionUpdate liveUpdate(long timestamp)
    {
        PartitionUpdate.Builder builder = partitionUpdateFactory.builder(metadata, partitionKey, metadata.regularAndStaticColumns(), 1);
        Row.Builder rowBuilder = partitionUpdateFactory.rowBuilder(metadata.regularColumns(), false);
        rowBuilder.newRow(Clustering.EMPTY);
        rowBuilder.addCell(BufferCell.live(v, timestamp, ByteBufferUtil.bytes(1)));
        builder.add(rowBuilder.build());
        return builder.build();
    }

    private static Ballot ballot(long micros)
    {
        return Ballot.atUnixMicrosWithLsb(micros, micros, Ballot.Flag.NONE);
    }

    @Test
    public void testNewProposalIsNotAReproposalOfAnEarlierCommit()
    {
        Commit.Committed committed = new Commit.Committed(ballot(2000), liveUpdate(2000));

        // a new update whose query timestamp equals the earlier commit's ballot, proposed with a later ballot
        Commit.Proposal proposal = Commit.Proposal.of(ballot(3000), liveUpdate(2000));
        assertFalse(proposal.isReproposalOf(committed));
    }

    @Test
    public void testNewDeletionIsNotAReproposalOfAnEarlierCommit()
    {
        Commit.Committed committed = new Commit.Committed(ballot(2000), liveUpdate(2000));

        PartitionUpdate deletion = partitionUpdateFactory.fullPartitionDelete(metadata, partitionKey, 2000, FBUtilities.nowInSeconds());
        Commit.Proposal proposal = Commit.Proposal.of(ballot(3000), deletion);
        assertFalse(proposal.isReproposalOf(committed));
    }

    @Test
    public void testStatsOfBuiltPartitionDeletion()
    {
        PartitionUpdate.Builder builder = partitionUpdateFactory.builder(metadata, partitionKey, metadata.regularAndStaticColumns(), 1);
        builder.addPartitionDeletion(DeletionTime.build(2000, 1));
        EncodingStats stats = builder.build().stats();
        assertEquals(2000, stats.minTimestamp);
        assertEquals(1, stats.minLocalDeletionTime);
    }
}
