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
package org.apache.cassandra.cql3.statements;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import com.google.common.collect.HashMultiset;
import com.google.common.collect.Maps;

import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.CounterMutation;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.IMutation;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.commitlog.CommitLogSegment;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.TrieWriteEncoder;
import org.apache.cassandra.db.virtual.VirtualMutation;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.utils.StorageCompatibilityMode;

/**
 * Utility class to collect updates.
 */
final class SingleTableUpdatesCollector implements UpdatesCollector
{
    /**
     * the table to be updated
     */
    private final TableMetadata metadata;

    /**
     * the columns to update
     */
    private final RegularAndStaticColumns updatedColumns;

    /**
     * The number of updated rows per key, or null if the rows are recorded.
     */
    private final HashMultiset<ByteBuffer> perPartitionKeyCounts;

    /**
     * the partition update builder of the first key, which most often is the only one
     */
    private PartitionUpdate.Builder firstBuilder;

    /**
     * the partition update builders of the other keys, or null if there are none
     */
    private Map<ByteBuffer, PartitionUpdate.Builder> otherBuilders;

    /**
     * the number of keys that are expected
     */
    private final int keyCount;

    /**
     * if it is a counter table, we will set this
     */
    private ConsistencyLevel counterConsistencyLevel = null;

    SingleTableUpdatesCollector(TableMetadata metadata, RegularAndStaticColumns updatedColumns, HashMultiset<ByteBuffer> perPartitionKeyCounts)
    {
        this.metadata = metadata;
        this.updatedColumns = updatedColumns;
        this.perPartitionKeyCounts = perPartitionKeyCounts;
        this.keyCount = perPartitionKeyCounts.size();
    }

    /// A collector whose update builders are [TrieWriteEncoder.UpdateBuilder]s, for the given number of keys.
    SingleTableUpdatesCollector(TableMetadata metadata, RegularAndStaticColumns updatedColumns, int keyCount)
    {
        this.metadata = metadata;
        this.updatedColumns = updatedColumns;
        this.perPartitionKeyCounts = null;
        this.keyCount = keyCount;
    }

    @Override
    public boolean recordsRows()
    {
        return perPartitionKeyCounts == null;
    }

    public PartitionUpdate.Builder getPartitionUpdateBuilder(TableMetadata metadata, DecoratedKey dk, ConsistencyLevel consistency)
    {
        if (metadata.isCounter())
            counterConsistencyLevel = consistency;
        if (firstBuilder == null)
            return firstBuilder = newBuilder(metadata, dk);
        if (firstBuilder.partitionKey().getKey().equals(dk.getKey()))
            return firstBuilder;
        if (otherBuilders == null)
            otherBuilders = Maps.newHashMapWithExpectedSize(keyCount);
        PartitionUpdate.Builder builder = otherBuilders.get(dk.getKey());
        if (builder == null)
        {
            builder = newBuilder(metadata, dk);
            otherBuilders.put(dk.getKey(), builder);
        }
        return builder;
    }

    private PartitionUpdate.Builder newBuilder(TableMetadata metadata, DecoratedKey dk)
    {
        return perPartitionKeyCounts == null
               ? new TrieWriteEncoder.UpdateBuilder(metadata, dk, updatedColumns)
               : PartitionUpdate.builder(metadata, dk, updatedColumns, perPartitionKeyCounts.count(dk.getKey()));
    }

    /**
     * Returns a collection containing all the mutations.
     * @return a collection containing all the mutations.
     */
    @Override
    public List<IMutation> toMutations(ClientState state)
    {
        List<IMutation> ms = new ArrayList<>(otherBuilders == null ? 1 : 1 + otherBuilders.size());
        if (firstBuilder != null)
            ms.add(toMutation(firstBuilder, state));
        if (otherBuilders != null)
        {
            for (PartitionUpdate.Builder builder : otherBuilders.values())
                ms.add(toMutation(builder, state));
        }
        return ms;
    }

    private IMutation toMutation(PartitionUpdate.Builder builder, ClientState state)
    {
        IMutation mutation;

        if (metadata.isVirtual())
            mutation = new VirtualMutation(builder.build());
        else if (metadata.isCounter())
            mutation = new CounterMutation(new Mutation(builder.build()), counterConsistencyLevel);
        else
            mutation = new Mutation(builder.build());

        mutation.validateIndexedColumns(state);
        mutation.validateSize(StorageCompatibilityMode.current().commitLogMessagingVersion(),
                              CommitLogSegment.ENTRY_OVERHEAD_SIZE);
        return mutation;
    }
}
