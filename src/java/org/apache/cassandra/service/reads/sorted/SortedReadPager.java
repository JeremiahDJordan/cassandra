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
package org.apache.cassandra.service.reads.sorted;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;
import javax.annotation.Nullable;

import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;

import org.apache.cassandra.cql3.PageSize;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.partitions.FilteredPartition;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.PartitionIterators;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.io.util.CheckedInput;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.QueryInfoTracker;
import org.apache.cassandra.service.StorageProxy;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.service.pager.QueryPager;
import org.apache.cassandra.service.reads.range.RangeCommands;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

/**
 * Pages a {@link SortedReadQuery}. The paging state has the place of the last row, so no node keeps anything between two
 * pages.
 */
final class SortedReadPager implements QueryPager
{
    /** "SORT" */
    private static final int STATE_MAGIC = 0x534F5254;
    private static final int STATE_HEADER_BYTES = Integer.BYTES + Long.BYTES;
    /** Version 3 of the native protocol refuses one above 32 KB when it comes back. */
    private static final int MAX_STATE_BYTES = Short.MAX_VALUE;
    /** For a page that is limited in bytes, until the size of its rows is known. */
    private static final int FIRST_ROWS_OF_BYTES = 100;
    private static final String LONG_STATE = "The query can't go on after this page, as the value and the key of its last row are too long. The paging state would have " +
                                             "%d bytes, and the limit is %d. Use a page that ends with another row, or none after this one.";

    private final SortedReadQuery sorted;
    /** For the whole query, or the first one of its partitions. */
    private final ReadCommand command;
    /** The query if it names partitions. */
    @Nullable
    private final SinglePartitionReadCommand.Group group;
    private final SortedOrder order;
    @Nullable
    private SortedPlace last;
    private int remaining;
    private boolean isExhausted;

    SortedReadPager(SortedReadQuery sorted, @Nullable PagingState state)
    {
        this.sorted = sorted;
        this.group = sorted.query instanceof SinglePartitionReadCommand.Group ? (SinglePartitionReadCommand.Group) sorted.query : null;
        this.command = group == null ? (PartitionRangeReadCommand) sorted.query : group.queries.get(0);
        this.order = command.indexQueryPlan().sortedOrder();
        this.remaining = sorted.limits().count();
        if (state != null)
            restore(state);
    }

    @Override
    public ReadExecutionController executionController()
    {
        return sorted.executionController();
    }

    @Override
    public PartitionIterator fetchPage(PageSize pageSize, ConsistencyLevel consistency, ClientState clientState, Dispatcher.RequestTime requestTime)
    {
        if (isExhausted())
            return PartitionIterators.concat(Collections.emptyList());
        Function<QueryInfoTracker.ReadTracker, PartitionIterator> read = readTracker -> fetchPage(pageSize, consistency, null, requestTime, readTracker);
        return group == null ? StorageProxy.getRangeSlice((PartitionRangeReadCommand) command, consistency, requestTime, clientState, read)
                             : StorageProxy.read(group, consistency, clientState, requestTime, read);
    }

    @Override
    public PartitionIterator fetchPageInternal(PageSize pageSize, ReadExecutionController executionController)
    {
        if (isExhausted())
            return PartitionIterators.concat(Collections.emptyList());
        Token minimum = command.metadata().partitioner.getMinimumToken();
        Replica self = Replica.fullReplica(FBUtilities.getBroadcastAddressAndPort(), new Range<>(minimum, minimum));
        return fetchPage(pageSize, ConsistencyLevel.ONE, self, Dispatcher.RequestTime.forImmediateExecution(), QueryInfoTracker.ReadTracker.NOOP);
    }

    /**
     * @param self the only replica to read, or {@code null} for those of the level
     */
    private PartitionIterator fetchPage(PageSize pageSize, ConsistencyLevel consistency, @Nullable Replica self, Dispatcher.RequestTime requestTime,
                                        QueryInfoTracker.ReadTracker readTracker)
    {
        int rowsAtOnce = command.limits().count();
        boolean isPaged = pageSize.isDefined() && !sorted.hasOnePage;
        int pageRows = isPaged ? pageSize.minRowsCount(remaining) : remaining;
        int pageBytes = Math.min(sorted.limits().bytes(), isPaged ? pageSize.minBytesCount(DataLimits.NO_LIMIT) : DataLimits.NO_LIMIT);
        long bytesLeft = pageBytes == DataLimits.NO_LIMIT ? Long.MAX_VALUE : pageBytes;

        List<FilteredPartition> rows = new ArrayList<>();
        // all reads of a page ask the same nodes, as a row that has changed on some could come twice or not at all otherwise
        SortedReadPlan plan = plan(consistency, self);
        while (rows.size() < pageRows && bytesLeft > 0 && !isExhausted)
        {
            List<FilteredPartition> found = new ArrayList<>();
            List<SortedPlace> places = new ArrayList<>();
            int wanted = Math.min(rowsAtOnce, pageRows - rows.size());
            // the limit for each partition counts within one read
            if (pageBytes != DataLimits.NO_LIMIT && !sorted.hasOnePage)
                wanted = Math.min(wanted, rowsOfBytes(bytesLeft, rows.size(), pageBytes - bytesLeft));
            SortedRead read = new SortedRead(command, plan, last, wanted, consistency, requestTime, readTracker);
            read.read((place, row) -> {
                places.add(place);
                found.add(row);
            });
            plan = read.plan();
            isExhausted = found.size() < wanted;
            for (int i = 0; i < found.size(); i++)
            {
                if (bytesLeft <= 0)
                {
                    isExhausted = false;
                    break;
                }
                rows.add(found.get(i));
                last = places.get(i);
                bytesLeft -= sizeOf(found.get(i));
            }
        }
        if (remaining != DataLimits.NO_LIMIT)
            remaining -= rows.size();
        isExhausted |= sorted.hasOnePage;
        return iterator(rows);
    }

    /**
     * @param bytesRead of the rows that the page has already
     * @return about how many more rows the page can take
     */
    private static int rowsOfBytes(long bytesLeft, int rowsRead, long bytesRead)
    {
        if (rowsRead == 0)
            return FIRST_ROWS_OF_BYTES;
        return (int) Math.min(Integer.MAX_VALUE, 1 + bytesLeft * rowsRead / Math.max(1, bytesRead));
    }

    /**
     * @return what the other limits of a page count
     */
    private long sizeOf(FilteredPartition row)
    {
        Row only = row.lastRow();
        return only == null ? 0 : only.liveDataSize(command.nowInSec());
    }

    private static PartitionIterator iterator(List<FilteredPartition> found)
    {
        Iterator<FilteredPartition> rows = found.iterator();
        return new PartitionIterator()
        {
            @Override
            public boolean hasNext()
            {
                return rows.hasNext();
            }

            @Override
            public RowIterator next()
            {
                return rows.next().rowIterator();
            }

            @Override
            public void close()
            {
            }
        };
    }

    private SortedReadPlan plan(ConsistencyLevel consistency, @Nullable Replica self)
    {
        if (group == null && self == null)
            return RangeCommands.sortedReadPlan((PartitionRangeReadCommand) command, consistency);

        Keyspace keyspace = Keyspace.open(command.metadata().keyspace);
        long ringVersion = StorageService.instance.getTokenMetadata().getRingVersion();
        List<ReplicaPlan.ForRangeRead> plans = new ArrayList<>();
        for (AbstractBounds<PartitionPosition> range : ranges())
            plans.add(self == null ? ReplicaPlans.forRangeRead(keyspace, command.indexQueryPlan(), consistency, range, 1)
                                   : ReplicaPlans.forSingleReplicaRead(keyspace, range, self, 1));
        return SortedReadPlan.of(plans, ringVersion);
    }

    /**
     * @return the partitions in the order of the ring, each once, or the range of the query
     */
    private List<AbstractBounds<PartitionPosition>> ranges()
    {
        if (group == null)
            return Collections.singletonList(command.dataRange().keyRange());
        List<AbstractBounds<PartitionPosition>> ranges = new ArrayList<>(group.queries.size());
        for (DecoratedKey key : partitions())
            ranges.add(new Bounds<>(key, key));
        return ranges;
    }

    private TreeSet<DecoratedKey> partitions()
    {
        TreeSet<DecoratedKey> partitions = new TreeSet<>();
        for (SinglePartitionReadCommand query : group.queries)
            partitions.add(query.partitionKey());
        return partitions;
    }

    @Override
    public boolean isExhausted()
    {
        return isExhausted || remaining <= 0;
    }

    @Override
    public int maxRemaining()
    {
        return remaining;
    }

    @Override
    public QueryPager withUpdatedLimit(DataLimits newLimits)
    {
        throw new UnsupportedOperationException();
    }

    /**
     * The state is where other pagers have the key of the last partition, after a hash of it and of the query.
     */
    @Override
    @Nullable
    public PagingState state()
    {
        if (last == null)
            return null;
        try (DataOutputBuffer out = new DataOutputBuffer())
        {
            writePlace(last, command.metadata().comparator, out);
            ByteBuffer content = out.buffer(false);
            if (content.remaining() > MAX_STATE_BYTES - STATE_HEADER_BYTES)
                throw new InvalidRequestException(String.format(LONG_STATE, content.remaining() + STATE_HEADER_BYTES, MAX_STATE_BYTES));
            ByteBuffer state = ByteBuffer.allocate(STATE_HEADER_BYTES + content.remaining());
            state.putInt(STATE_MAGIC).putLong(hash(content)).put(content.duplicate());
            state.flip();
            return new PagingState(state, null, remaining, 0);
        }
        catch (IOException e)
        {
            // written to memory
            throw new AssertionError(e);
        }
    }

    private void restore(PagingState state)
    {
        ByteBuffer content = state.partitionKey == null ? ByteBufferUtil.EMPTY_BYTE_BUFFER : state.partitionKey.duplicate();
        if (state.rowMark != null || state.remaining <= 0 || state.remainingInPartition != 0
            || content.remaining() < STATE_HEADER_BYTES || content.remaining() > MAX_STATE_BYTES
            || content.getInt() != STATE_MAGIC || content.getLong() != hash(content))
            throw invalidState();
        // the hash is no secret
        try (DataInputBuffer in = new DataInputBuffer(content, true))
        {
            TableMetadata metadata = command.metadata();
            SortedPlace place = readPlace(in, metadata);
            metadata.partitionKeyType.validate(place.key.partitionKey.getKey());
            order.validate(place);
            if (in.available() > 0)
                throw invalidState();
            last = place;
        }
        catch (IOException | RuntimeException e)
        {
            throw invalidState();
        }
        remaining = Math.min(remaining, state.remaining);
    }

    /**
     * With the values of the clustering, which can be checked when they come back.
     */
    private static void writePlace(SortedPlace place, ClusteringComparator comparator, DataOutputPlus out) throws IOException
    {
        ByteArrayUtil.writeWithVIntLength(place.sortKey, out);
        ByteBufferUtil.writeWithVIntLength(place.key.partitionKey.getKey(), out);
        for (ByteBuffer value : place.key.clustering(comparator).getBufferArray())
        {
            out.writeBoolean(value != null);
            if (value != null)
                ByteBufferUtil.writeWithVIntLength(value, out);
        }
    }

    private static SortedPlace readPlace(DataInputPlus in, TableMetadata metadata) throws IOException
    {
        byte[] sortKey = CheckedInput.readBytes(in, MAX_STATE_BYTES);
        DecoratedKey partitionKey = metadata.partitioner.decorateKey(ByteBuffer.wrap(CheckedInput.readBytes(in, MAX_STATE_BYTES)));
        ClusteringComparator comparator = metadata.comparator;
        ByteBuffer[] values = new ByteBuffer[comparator.size()];
        for (int i = 0; i < values.length; i++)
        {
            if (!in.readBoolean())
                continue;
            values[i] = ByteBuffer.wrap(CheckedInput.readBytes(in, MAX_STATE_BYTES));
            comparator.subtype(i).validate(values[i]);
        }
        return new SortedPlace(sortKey, values.length == 0 ? RowKey.of(partitionKey) : RowKey.of(partitionKey, Clustering.make(values), comparator));
    }

    private static InvalidRequestException invalidState()
    {
        return new InvalidRequestException("Invalid paging state for this ORDER BY query. It can be from another query or from before a change of the index");
    }

    /**
     * A place in the order of another query would leave rows out. The values of conditions don't count, as those of functions such as {@code now()}
     * are others for each page.
     */
    private long hash(ByteBuffer content)
    {
        IndexMetadata index = order.index();
        Hasher hasher = Hashing.murmur3_128()
                               .newHasher()
                               .putString(command.metadata().id.toString(), StandardCharsets.UTF_8)
                               .putString(index.name, StandardCharsets.UTF_8);
        for (Map.Entry<String, String> option : new TreeMap<>(index.options).entrySet())
            hasher.putString(option.getKey() + '=' + option.getValue() + ';', StandardCharsets.UTF_8);
        if (group != null)
        {
            for (DecoratedKey key : partitions())
                hasher.putInt(key.getKey().remaining()).putBytes(key.getKey().duplicate());
        }
        ReadCommand unlimited = command.withUpdatedLimit(DataLimits.NONE);
        return hasher.putString(unlimited.toRedactedCQLString(), StandardCharsets.UTF_8)
                     .putBytes(content.duplicate())
                     .hash()
                     .asLong();
    }
}
