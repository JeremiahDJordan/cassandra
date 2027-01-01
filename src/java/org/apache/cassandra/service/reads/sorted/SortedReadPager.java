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
import java.util.NoSuchElementException;
import java.util.OptionalLong;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;
import java.util.function.Function;
import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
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
import org.apache.cassandra.db.ReadQuery;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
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
import org.apache.cassandra.exceptions.ReadFailureException;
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

import static java.util.concurrent.TimeUnit.NANOSECONDS;

/**
 * Pages a query whose rows an index orders. The paging state has the place of the last row, so no node keeps anything
 * between two pages.
 */
public class SortedReadPager implements QueryPager
{
    /** "SORT" */
    private static final int STATE_MAGIC = 0x534F5254;
    @VisibleForTesting
    public static final int STATE_HEADER_BYTES = Integer.BYTES + Long.BYTES;
    /** Version 3 of the native protocol refuses one above 32 KB when it comes back. */
    private static final int MAX_STATE_BYTES = Short.MAX_VALUE;
    /** For a page that is limited in bytes, until the size of its rows is known. */
    private static final int FIRST_ROWS_OF_BYTES = 100;
    private static final String LONG_STATE = "The query can't go on after this page, as the value and the key of its last row are too long. The paging state would have " +
                                             "%d bytes, and the limit is %d. Use a page that ends with another row, or none after this one.";
    protected static final int ROWS_READ_AT_ONCE = 1000;
    /** Those of a larger page are read while they are asked for, so that they aren't in memory together. */
    private static final int MAX_ROWS_IN_MEMORY = 5000;

    /** For the whole query, or the first one of its partitions. */
    protected final ReadCommand command;
    /** The query if it names partitions. */
    @Nullable
    protected final SinglePartitionReadCommand.Group group;
    private final DataLimits limits;
    /** Whether the client gets all rows at once. */
    private final boolean hasOnePage;
    protected SortedOrder order;
    @Nullable
    protected SortedPlace last;
    protected int remaining;
    protected boolean isExhausted;
    private OptionalLong total = OptionalLong.empty();

    /**
     * @param query of token ranges or of named partitions
     * @param limits that the client has asked for
     */
    protected SortedReadPager(ReadQuery query, DataLimits limits, boolean hasOnePage)
    {
        this.group = query instanceof SinglePartitionReadCommand.Group ? (SinglePartitionReadCommand.Group) query : null;
        this.command = group == null ? (PartitionRangeReadCommand) query : group.queries.get(0);
        this.limits = limits;
        this.hasOnePage = hasOnePage;
        this.order = command.indexQueryPlan().sortedOrder();
        this.remaining = limits.count();
    }

    static SortedReadPager of(SortedReadQuery sorted, @Nullable PagingState state)
    {
        SortedReadPager pager = new SortedReadPager(sorted.query, sorted.limits(), sorted.hasOnePage);
        if (state != null)
            pager.restore(state);
        return pager;
    }

    /**
     * Called before the rows of a page are read.
     *
     * @param page with what it can find out from the nodes
     */
    protected void prepare(Page page)
    {
    }

    /**
     * @return whether the client gets the number of all rows that match
     */
    protected boolean wantsTotal()
    {
        return false;
    }

    /**
     * @return the number of all rows that match, if the client wants it and the first page was read by this pager
     */
    public OptionalLong total()
    {
        return total;
    }

    /**
     * @return the time for a page
     */
    protected long timeoutNanos()
    {
        return command.getTimeout(NANOSECONDS);
    }

    /**
     * Writes what the index needs for the next page beside the place.
     */
    protected void writeState(DataOutputPlus out) throws IOException
    {
    }

    /**
     * @param in has what {@link #writeState} has written
     */
    protected void readState(DataInputPlus in) throws IOException
    {
    }

    /**
     * @return the failure as the client gets it
     */
    protected RuntimeException explain(ReadFailureException failure)
    {
        return failure;
    }

    @Override
    public ReadExecutionController executionController()
    {
        return command.executionController();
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
        boolean isPaged = pageSize.isDefined() && !hasOnePage;
        int most = Math.min(remaining, limits.count());
        int rows = isPaged ? pageSize.minRowsCount(most) : most;
        int bytes = Math.min(limits.bytes(), isPaged ? pageSize.minBytesCount(DataLimits.NO_LIMIT) : DataLimits.NO_LIMIT);

        Page page = new Page(consistency, self, requestTime, readTracker, bytes == DataLimits.NO_LIMIT ? Long.MAX_VALUE : bytes);
        prepare(page);
        if (isExhausted())
        {
            if (page.wantsTotal)
                total = OptionalLong.of(0);
            return PartitionIterators.concat(Collections.emptyList());
        }
        if (rows > MAX_ROWS_IN_MEMORY && bytes == DataLimits.NO_LIMIT)
            return new LargePage(page, rows);

        isExhausted = read(page, rows) || hasOnePage;
        if (!page.places.isEmpty())
            last = page.places.get(page.places.size() - 1);
        if (remaining != DataLimits.NO_LIMIT)
            remaining -= page.rows.size();
        return iterator(page.rows);
    }

    /**
     * Reads the next rows of a page.
     *
     * @return whether the query has no more rows after them
     */
    protected boolean read(Page page, int rows)
    {
        while (page.rows.size() < rows && page.bytesLeft > 0)
        {
            SortedPlace after = page.places.isEmpty() ? last : page.places.get(page.places.size() - 1);
            int wanted = rows - page.rows.size();
            // the limit for each partition counts within one read
            if (page.bytesOfPage != Long.MAX_VALUE && !hasOnePage)
                wanted = Math.min(wanted, page.rowsOfBytes());
            try
            {
                if (page.read(order, after, Collections.emptySet(), wanted, page.deadline))
                    return true;
            }
            catch (ReadFailureException e)
            {
                throw explain(e);
            }
        }
        return false;
    }

    /**
     * The rows that are read for a page.
     */
    protected final class Page
    {
        public final ConsistencyLevel consistency;
        /** The only replica to read, or {@code null} for those of the level. */
        @Nullable
        public final Replica self;
        public final Dispatcher.RequestTime requestTime;
        public final QueryInfoTracker.ReadTracker readTracker;
        public final long deadline;
        public final List<FilteredPartition> rows = new ArrayList<>();
        public final List<SortedPlace> places = new ArrayList<>();
        /** {@link Long#MAX_VALUE} if they aren't limited. */
        private final long bytesOfPage;
        /** The last row can be larger. */
        private long bytesLeft;
        /** All reads of a page ask the same nodes, as a row that has changed on some could come twice or not at all otherwise. */
        @Nullable
        private SortedReadPlan plan;
        /** The first read of the first page asks for it. */
        private boolean wantsTotal;

        private Page(ConsistencyLevel consistency, @Nullable Replica self, Dispatcher.RequestTime requestTime, QueryInfoTracker.ReadTracker readTracker, long bytes)
        {
            this.consistency = consistency;
            this.self = self;
            this.requestTime = requestTime;
            this.readTracker = readTracker;
            this.deadline = requestTime.computeDeadline(timeoutNanos());
            this.bytesOfPage = bytes;
            this.bytesLeft = bytes;
            this.wantsTotal = last == null && SortedReadPager.this.wantsTotal();
        }

        /**
         * @return about how many more rows the page can take
         */
        private int rowsOfBytes()
        {
            if (rows.isEmpty())
                return FIRST_ROWS_OF_BYTES;
            return (int) Math.min(Integer.MAX_VALUE, 1 + bytesLeft * rows.size() / Math.max(1, bytesOfPage - bytesLeft));
        }

        public boolean hasBytesLeft()
        {
            return bytesLeft > 0;
        }

        /**
         * Adds rows, at most {@link #ROWS_READ_AT_ONCE}.
         *
         * @param given keys of rows that the client has already
         * @return whether there are no more rows after them
         */
        public boolean read(SortedOrder order, @Nullable SortedPlace after, Set<RowKey> given, int wanted, long deadline)
        {
            int limit = Math.min(Math.min(ROWS_READ_AT_ONCE, command.limits().count()), wanted);
            if (plan == null)
                plan = plan(consistency, self);
            int[] found = { 0 };
            int[] added = { 0 };
            SortedRead read = new SortedRead(command, order, plan, after, given, limit, consistency, requestTime, deadline, readTracker);
            if (wantsTotal)
                read.withTotal();
            read.read((place, row) -> {
                found[0]++;
                if (bytesLeft <= 0)
                    return;
                added[0]++;
                places.add(place);
                rows.add(order.result(place, row));
                bytesLeft -= sizeOf(row);
            });
            plan = read.plan();
            if (wantsTotal)
                total = OptionalLong.of(read.total());
            wantsTotal = false;
            return found[0] < limit && added[0] == found[0];
        }
    }

    /**
     * The next rows are read when those before have been given out. The pager is always at the last one of these.
     */
    private final class LargePage implements PartitionIterator
    {
        private final Page page;
        private int left;
        private Iterator<FilteredPartition> rows = Collections.emptyIterator();
        private Iterator<SortedPlace> places = Collections.emptyIterator();
        /** Whether there are no more rows after these. */
        private boolean isEnd;

        private LargePage(Page page, int rows)
        {
            this.page = page;
            this.left = rows;
        }

        @Override
        public boolean hasNext()
        {
            if (!rows.hasNext() && !isEnd && left > 0)
            {
                page.rows.clear();
                page.places.clear();
                isEnd = SortedReadPager.this.read(page, Math.min(left, ROWS_READ_AT_ONCE));
                rows = page.rows.iterator();
                places = page.places.iterator();
            }
            if (rows.hasNext())
                return true;
            isExhausted |= isEnd || hasOnePage;
            return false;
        }

        @Override
        public RowIterator next()
        {
            if (!hasNext())
                throw new NoSuchElementException();
            last = places.next();
            left--;
            if (remaining != DataLimits.NO_LIMIT)
                remaining--;
            return rows.next().rowIterator();
        }

        @Override
        public void close()
        {
            rows = Collections.emptyIterator();
            left = 0;
        }
    }

    /**
     * @return what the other limits of a page count
     */
    private long sizeOf(FilteredPartition row)
    {
        Row only = row.lastRow();
        long bytes = only == null ? 0 : only.liveDataSize(command.nowInSec());
        // each row of the result has the static columns that are selected
        if (!row.staticRow().isEmpty() && !command.columnFilter().queriedColumns().statics.isEmpty())
            bytes += row.staticRow().liveDataSize(command.nowInSec());
        return bytes;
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

    protected final SortedReadPlan plan(ConsistencyLevel consistency, @Nullable Replica self)
    {
        if (group == null && self == null)
            return RangeCommands.sortedReadPlan((PartitionRangeReadCommand) command, consistency);

        Keyspace keyspace = Keyspace.open(command.metadata().keyspace);
        long ringVersion = StorageService.instance.getTokenMetadata().getRingVersion();
        List<ReplicaPlan.ForRangeRead> plans = new ArrayList<>();
        for (AbstractBounds<PartitionPosition> range : ranges())
            plans.add(self == null ? ReplicaPlans.forRangeRead(keyspace, command.indexQueryPlan(), consistency, range, 1)
                                   : ReplicaPlans.forSingleReplicaRead(keyspace, range, self, 1));
        return self == null ? RangeCommands.sortedReadPlan(plans, command.indexQueryPlan(), ringVersion) : SortedReadPlan.of(plans, null, ringVersion);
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
        SortedReadPager pager = copy(newLimits);
        pager.order = order;
        pager.last = last;
        pager.remaining = remaining;
        pager.isExhausted = isExhausted;
        return pager;
    }

    protected SortedReadPager copy(DataLimits newLimits)
    {
        return new SortedReadPager(group == null ? command : group, newLimits, hasOnePage);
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
            writeState(out);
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

    protected final void restore(PagingState state)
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
            readState(in);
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
    @VisibleForTesting
    public long hash(ByteBuffer content)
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
        // the value of an index's own expression can name the order
        for (RowFilter.Expression expression : command.rowFilter().expressions())
        {
            if (expression.isCustom())
                hasher.putInt(expression.getIndexValue().remaining()).putBytes(expression.getIndexValue().duplicate());
        }
        ReadCommand unlimited = command.withUpdatedLimit(DataLimits.NONE);
        return hasher.putString(unlimited.toRedactedCQLString(), StandardCharsets.UTF_8)
                     .putBytes(content.duplicate())
                     .hash()
                     .asLong();
    }
}
