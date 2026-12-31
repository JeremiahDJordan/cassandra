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

package org.apache.cassandra.index.json.search;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.TreeSet;
import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.TypeSizes;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.UnavailableException;
import org.apache.cassandra.index.json.JsonExpression;
import org.apache.cassandra.io.util.CheckedInput;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.EndpointsForToken;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

/**
 * The partitions that a sorted query names. Each is a token range of its own for the search, because the range between two of them has other partitions, too.
 */
public final class NamedPartitions
{
    /** In the order of the ring, each once. */
    final List<DecoratedKey> keys;
    /** Each with one of the partitions, in the same order. */
    final List<AbstractBounds<PartitionPosition>> ranges;

    NamedPartitions(Collection<DecoratedKey> named)
    {
        this(new ArrayList<>(new TreeSet<>(named)));
    }

    static NamedPartitions ordered(List<DecoratedKey> keys)
    {
        return new NamedPartitions(keys);
    }

    private NamedPartitions(List<DecoratedKey> keys)
    {
        this.keys = keys;
        this.ranges = new ArrayList<>(keys.size());
        for (DecoratedKey key : keys)
            ranges.add(new Bounds<>(key, key));
    }

    /**
     * @return the key of a range that is a partition of a query, or {@code null}
     */
    @Nullable
    public static DecoratedKey key(AbstractBounds<PartitionPosition> range)
    {
        // the same bounds are the whole ring for other kinds of ranges
        return range instanceof Bounds && range.left instanceof DecoratedKey && range.left.equals(range.right) ? (DecoratedKey) range.left : null;
    }

    /**
     * @return whether each of the ranges is a partition, and there is one
     */
    public static boolean areNamed(List<AbstractBounds<PartitionPosition>> ranges)
    {
        for (int i = 0; i < ranges.size(); i++)
        {
            if (key(ranges.get(i)) == null)
                return false;
        }
        return !ranges.isEmpty();
    }

    /**
     * @param ranges sorted and without overlaps
     * @return the partitions in the ranges that the filter names by their keys, or the ranges if it doesn't name any. Empty when none of them is in the ranges
     */
    public static List<AbstractBounds<PartitionPosition>> ofFilter(JsonExpression expression, IPartitioner partitioner, List<AbstractBounds<PartitionPosition>> ranges)
    {
        List<RowKey> named = expression.namedKeys(partitioner, ranges);
        if (named == null)
            return ranges;
        List<AbstractBounds<PartitionPosition>> partitions = new ArrayList<>(named.size());
        for (RowKey key : named)
            partitions.add(new Bounds<>(key.partitionKey, key.partitionKey));
        return partitions;
    }

    static NamedPartitions of(SinglePartitionReadCommand.Group group)
    {
        Collection<DecoratedKey> named = new ArrayList<>(group.queries.size());
        for (SinglePartitionReadCommand query : group.queries)
            named.add(query.partitionKey());
        return new NamedPartitions(named);
    }

    /**
     * @return the command for the requests to the nodes, which have the partitions beside it
     */
    PartitionRangeReadCommand command(SinglePartitionReadCommand.Group group)
    {
        SinglePartitionReadCommand first = group.queries.get(0);
        DataRange range = new DataRange(new Bounds<>(keys.get(0), keys.get(keys.size() - 1)), first.clusteringIndexFilter());
        return PartitionRangeReadCommand.create(first.metadata(), first.nowInSec(), first.columnFilter(), first.rowFilter(), group.limits(), range,
                                                first.indexQueryPlan(), first.isTrackingWarnings());
    }

    /**
     * @return a plan for each of the partitions, in the same order
     */
    List<ReplicaPlan.ForRangeRead> plans(PartitionRangeReadCommand command, ConsistencyLevel consistency)
    {
        Keyspace keyspace = Keyspace.open(command.metadata().keyspace);
        List<ReplicaPlan.ForRangeRead> plans = new ArrayList<>(ranges.size());
        for (AbstractBounds<PartitionPosition> range : ranges)
            plans.add(ReplicaPlans.forRangeRead(keyspace, command.indexQueryPlan(), consistency, range, 1));
        return plans;
    }

    /**
     * @param self of which everything is read
     */
    List<ReplicaPlan.ForRangeRead> plansOf(Replica self, PartitionRangeReadCommand command)
    {
        List<ReplicaPlan.ForRangeRead> plans = new ArrayList<>(ranges.size());
        for (AbstractBounds<PartitionPosition> range : ranges)
            plans.add(ReplicaPlans.forSingleReplicaRead(Keyspace.open(command.metadata().keyspace), range, self, 1));
        return plans;
    }

    /**
     * To be called with the nodes that have answered for a partition. One that has given it away may have removed its rows, and then says that there are none.
     *
     * @throws UnavailableException if one of them isn't a replica of the partition any more
     */
    static void checkReplicas(String keyspace, Token token, Collection<InetAddressAndPort> answered, ConsistencyLevel consistency)
    {
        EndpointsForToken replicas = Keyspace.open(keyspace).getReplicationStrategy().getNaturalReplicasForToken(token);
        int remaining = 0;
        for (InetAddressAndPort node : answered)
        {
            if (replicas.endpoints().contains(node))
                remaining++;
        }
        if (remaining < answered.size())
            throw UnavailableException.create(consistency, answered.size(), remaining);
    }

    void writeTo(DataOutputPlus out) throws IOException
    {
        out.writeUnsignedVInt32(keys.size());
        for (DecoratedKey key : keys)
            ByteBufferUtil.writeWithVIntLength(key.getKey(), out);
    }

    static NamedPartitions readFrom(DataInputPlus in) throws IOException
    {
        int count = CheckedInput.readCount(in, Integer.MAX_VALUE);
        List<DecoratedKey> named = new ArrayList<>();
        for (int i = 0; i < count; i++)
        {
            DecoratedKey key = DatabaseDescriptor.getPartitioner().decorateKey(ByteBuffer.wrap(CheckedInput.readBytes(in, FBUtilities.MAX_UNSIGNED_SHORT)));
            if (!named.isEmpty() && key.compareTo(named.get(named.size() - 1)) <= 0)
                throw new IOException("Named partitions out of order");
            named.add(key);
        }
        return new NamedPartitions(named);
    }

    long size()
    {
        long size = TypeSizes.sizeofUnsignedVInt(keys.size());
        for (DecoratedKey key : keys)
            size += ByteBufferUtil.serializedSizeWithVIntLength(key.getKey());
        return size;
    }
}
