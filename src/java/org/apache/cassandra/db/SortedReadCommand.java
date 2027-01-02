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
package org.apache.cassandra.db;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;

import com.google.common.base.Preconditions;
import com.google.common.collect.Iterators;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CqlBuilder;
import org.apache.cassandra.db.filter.ClusteringIndexFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.db.partitions.AbstractUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.SingletonUnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.rows.AbstractUnfilteredRowIterator;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.ColumnData;
import org.apache.cassandra.db.rows.ComplexColumnData;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.Rows;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.exceptions.IncompatibleMessagingVersionException;
import org.apache.cassandra.exceptions.QueryCancelledException;
import org.apache.cassandra.index.Index;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.CheckedInput;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.io.util.DataInputPlus;
import org.apache.cassandra.io.util.DataOutputPlus;
import org.apache.cassandra.metrics.TableMetrics;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.net.Verb;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.ClientState;
import org.apache.cassandra.service.pager.PagingState;
import org.apache.cassandra.service.pager.QueryPager;
import org.apache.cassandra.service.reads.CountedRows;
import org.apache.cassandra.service.reads.RowReads;
import org.apache.cassandra.service.reads.sorted.PlacedRows;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.service.reads.sorted.SortedOrder;
import org.apache.cassandra.service.reads.sorted.SortedPlace;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.transport.ProtocolVersion;
import org.apache.cassandra.utils.ByteArrayUtil;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

/**
 * Asks a replica for a part of a query that an index orders. It has one of three forms:
 * <ul>
 * <li>The next hits of token ranges, each with its place in the order.
 * <li>The next hits of named partitions.
 * <li>The rows of given keys, which the replicas have listed differently.
 * </ul>
 * The limits are those of the query, and it says beside them how many hits the replica gives. The answer is a {@link SortedReadResponse}.
 */
public final class SortedReadCommand extends ReadCommand implements MultiPartitionReadQuery
{
    protected static final SelectionDeserializer selectionDeserializer = new Deserializer();

    /** The common part has the form of this version on each connection, or a replica would lose conditions that an earlier one can't have. */
    static final int VERSION = MessagingService.VERSION_DS_23;

    private enum Form
    {
        RANGES, PARTITIONS, ROWS
    }

    // the flags of the selection, with neither of the first two for ranges
    private static final int FOR_PARTITIONS = 0x01;
    private static final int FOR_ROWS = 0x02;
    private static final int HAS_RANGES = 0x04;
    /** Without them all hits can have rows. */
    private static final int HAS_RANGES_WITH_ROWS = 0x08;
    private static final int HAS_AFTER = 0x10;
    private static final int HAS_DIGESTS = 0x20;
    private static final int WANTS_TOTAL = 0x40;
    private static final int MAY_REFUSE = 0x80;
    private static final int KNOWN_FLAGS = 0xFF;

    private final Form form;
    /** That of the query, or one for each named partition or row. */
    private final List<DataRange> dataRanges;
    /** The token ranges that the replica answers for, {@code null} for all that the query reads. */
    @Nullable
    private final ReplicatedRanges ranges;
    /** Those whose hits have their rows, {@code null} for all. */
    @Nullable
    private final ReplicatedRanges rangesWithRows;
    /** Those of the named partitions whose hits have their rows, by their number. */
    @Nullable
    private final BitSet partitionsWithRows;
    @Nullable
    private final List<RowKey> rowKeys;
    /** How many the replica gives at most, 0 for rows. */
    private final int hits;
    /** The hits come after this place, {@code null} for the first ones. */
    @Nullable
    private final SortedPlace after;
    /** Of all rows of the answer together. The first row that doesn't fit is left out with those after it. */
    private final long maxRowBytes;
    /** By which the coordinator knows the page that this is for. */
    private final long page;
    /** {@code null} if the query says it all. */
    @Nullable
    private final SortedOrder order;
    /** Whether the coordinator can ask another replica if this one is busy. */
    private final boolean mayRefuse;
    /** Whether the answer has the number of all rows that match. */
    private final boolean wantsTotal;
    /** {@code null} for rows, which are all given. */
    @Nullable
    private final ReadAccount account;
    private volatile boolean isStopped;

    private SortedReadCommand(Form form,
                              int digestVersion,
                              TableMetadata metadata,
                              long nowInSec,
                              ColumnFilter columnFilter,
                              RowFilter rowFilter,
                              DataLimits limits,
                              @Nullable Index.QueryPlan indexQueryPlan,
                              boolean trackWarnings,
                              List<DataRange> dataRanges,
                              @Nullable ReplicatedRanges ranges,
                              @Nullable ReplicatedRanges rangesWithRows,
                              @Nullable BitSet partitionsWithRows,
                              @Nullable List<RowKey> rowKeys,
                              int hits,
                              @Nullable SortedPlace after,
                              long maxRowBytes,
                              long page,
                              @Nullable SortedOrder order,
                              boolean mayRefuse,
                              boolean wantsTotal)
    {
        super(Kind.SORTED, false, digestVersion, false, metadata, nowInSec, columnFilter, rowFilter, limits, indexQueryPlan, trackWarnings, null);
        Preconditions.checkArgument(!dataRanges.isEmpty(), "Nothing to read");
        this.form = form;
        this.dataRanges = dataRanges;
        this.ranges = ranges;
        this.rangesWithRows = rangesWithRows;
        this.partitionsWithRows = partitionsWithRows;
        this.rowKeys = rowKeys;
        this.hits = hits;
        this.after = after;
        this.maxRowBytes = maxRowBytes;
        this.page = page;
        this.order = order;
        this.mayRefuse = mayRefuse;
        this.wantsTotal = wantsTotal;
        this.account = form == Form.ROWS ? null : new ReadAccount(nowInSec, metadata.rowPurger());
    }

    /**
     * @param query with the table, the columns, the filter and the index
     * @param ranges that the replica answers for, {@code null} for all of the data range
     * @param rangesWithRows those whose hits have their rows, {@code null} for all
     * @param hits how many the replica gives
     * @param after the place of the hit before them, if there is one
     * @param maxRowBytes of all rows of the answer together, 0 for hits without rows
     * @param digestVersion that of the digests which the hits have, 0 for hits without digests
     */
    public static SortedReadCommand hitsOfRanges(ReadCommand query, DataRange dataRange, @Nullable ReplicatedRanges ranges, @Nullable ReplicatedRanges rangesWithRows,
                                                 int hits, @Nullable SortedPlace after, long maxRowBytes, int digestVersion, long page)
    {
        return new SortedReadCommand(Form.RANGES, digestVersion, query.metadata(), query.nowInSec(), query.columnFilter(), query.rowFilter(), query.limits(),
                                     query.indexQueryPlan(), query.isTrackingWarnings(), List.of(dataRange), ranges, rangesWithRows, null, null,
                                     Math.min(hits, query.limits().count()), after, maxRowBytes, page, null, false, false);
    }

    /**
     * @param partitions in the order of their tokens
     * @param partitionsWithRows those whose hits have their rows, by their number
     */
    public static SortedReadCommand hitsOfPartitions(ReadCommand query, List<DecoratedKey> partitions, ClusteringIndexFilter filter, BitSet partitionsWithRows,
                                                     int hits, @Nullable SortedPlace after, long maxRowBytes, int digestVersion, long page)
    {
        return new SortedReadCommand(Form.PARTITIONS, digestVersion, query.metadata(), query.nowInSec(), query.columnFilter(), query.rowFilter(), query.limits(),
                                     query.indexQueryPlan(), query.isTrackingWarnings(), dataRanges(partitions, filter), null, null, partitionsWithRows, null,
                                     Math.min(hits, query.limits().count()), after, maxRowBytes, page, null, false, false);
    }

    /**
     * @return the command for the rows of these keys, whether they match the filter of the query or not
     */
    public static SortedReadCommand rows(ReadCommand query, List<RowKey> keys, long maxRowBytes, long page)
    {
        return new SortedReadCommand(Form.ROWS, 0, query.metadata(), query.nowInSec(), query.columnFilter(), RowFilter.none(), DataLimits.NONE,
                                     null, query.isTrackingWarnings(), dataRanges(query.metadata(), keys), null, null, null, keys,
                                     0, null, maxRowBytes, page, null, false, false);
    }

    private static List<DataRange> dataRanges(List<DecoratedKey> partitions, ClusteringIndexFilter filter)
    {
        List<DataRange> dataRanges = new ArrayList<>(partitions.size());
        for (DecoratedKey partition : partitions)
            dataRanges.add(new DataRange(new Bounds<>(partition, partition), filter));
        return dataRanges;
    }

    private static List<DataRange> dataRanges(TableMetadata metadata, List<RowKey> keys)
    {
        List<DataRange> dataRanges = new ArrayList<>(keys.size());
        for (RowKey key : keys)
            dataRanges.add(new DataRange(new Bounds<>(key.partitionKey, key.partitionKey), key.filter(metadata.comparator)));
        return dataRanges;
    }

    /**
     * @return the keys whose rows are wanted, or {@code null} if this asks for hits
     */
    @Nullable
    public List<RowKey> rowKeys()
    {
        return rowKeys;
    }

    @Nullable
    public SortedPlace after()
    {
        return after;
    }

    @Override
    public int rowLimit()
    {
        return hits;
    }

    @Override
    @Nullable
    public ReplicatedRanges replicatedRanges()
    {
        return ranges;
    }

    @Override
    @Nullable
    public ReadAccount readAccount()
    {
        return account;
    }

    public long maxRowBytes()
    {
        return maxRowBytes;
    }

    public long page()
    {
        return page;
    }

    /**
     * Ends the read soon, as the coordinator doesn't need it any more. Can be called by any thread.
     */
    public void stop()
    {
        isStopped = true;
    }

    @Override
    public boolean isStopped()
    {
        return isStopped;
    }

    @Override
    public boolean isAborted()
    {
        return isStopped || super.isAborted();
    }

    @Override
    public boolean complete()
    {
        return !isStopped && super.complete();
    }

    public DecoratedKey partition(int number)
    {
        return (DecoratedKey) dataRanges.get(number).keyRange().left;
    }

    /**
     * @param key of a hit
     */
    boolean wantsRow(DecoratedKey key)
    {
        if (form == Form.RANGES)
            return rangesWithRows == null || rangesWithRows.contains(key.getToken());

        int partition = partitionOf(key);
        return partition >= 0 && partitionsWithRows.get(partition);
    }

    /**
     * @return the number of a named partition, or a negative number if the command doesn't name it
     */
    private int partitionOf(DecoratedKey key)
    {
        int low = 0;
        int high = dataRanges.size() - 1;
        while (low <= high)
        {
            int middle = (low + high) >>> 1;
            int order = partition(middle).compareTo(key);
            if (order == 0)
                return middle;
            if (order < 0)
                low = middle + 1;
            else
                high = middle - 1;
        }
        return -1;
    }

    /**
     * @return where the search reads the key, {@code null} if it doesn't
     */
    @Nullable
    private DataRange dataRangeOf(DecoratedKey key)
    {
        assert form != Form.ROWS;
        if (form == Form.RANGES)
            return dataRanges.get(0).contains(key) ? dataRanges.get(0) : null;
        int partition = partitionOf(key);
        return partition < 0 ? null : dataRanges.get(partition);
    }

    @Override
    public List<DataRange> ranges()
    {
        return dataRanges;
    }

    @Override
    public DataRange dataRange()
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public boolean isSinglePartition()
    {
        return isLimitedToOnePartition();
    }

    @Override
    public boolean isLimitedToOnePartition()
    {
        return dataRanges.size() == 1 && dataRanges.get(0).isSinglePartition();
    }

    @Override
    public boolean isRangeRequest()
    {
        return false;
    }

    @Override
    public boolean isReversed()
    {
        return dataRanges.get(0).isReversed();
    }

    @Override
    public ClusteringIndexFilter clusteringIndexFilter(DecoratedKey key)
    {
        DataRange dataRange = dataRangeOf(key);
        Preconditions.checkArgument(dataRange != null, "The command doesn't read %s", key);
        return dataRange.clusteringIndexFilter(key);
    }

    @Override
    public boolean selectsKey(DecoratedKey key)
    {
        return dataRangeOf(key) != null && rowFilter().partitionKeyRestrictionsAreSatisfiedBy(key, metadata().partitionKeyType);
    }

    @Override
    public boolean selectsClustering(DecoratedKey key, Clustering<?> clustering)
    {
        if (clustering == Clustering.STATIC_CLUSTERING)
            return !columnFilter().fetchedColumns().statics.isEmpty();

        DataRange dataRange = dataRangeOf(key);
        return dataRange != null
               && dataRange.clusteringIndexFilter(key).selects(clustering)
               && rowFilter().clusteringKeyRestrictionsAreSatisfiedBy(clustering);
    }

    @Override
    public boolean selectsFullPartition()
    {
        return dataRanges.get(0).selectsAllPartition() && !rowFilter().needsMatchingRow();
    }

    /**
     * Named partitions have the time of a read, as without an order.
     */
    @Override
    public long getTimeout(TimeUnit unit)
    {
        return form == Form.RANGES ? DatabaseDescriptor.getRangeRpcTimeout(unit) : DatabaseDescriptor.getReadRpcTimeout(unit);
    }

    @Override
    public Verb verb()
    {
        return Verb.SORTED_READ_REQ;
    }

    private SortedReadCommand with(DataLimits limits)
    {
        return new SortedReadCommand(form, digestVersion(), metadata(), nowInSec(), columnFilter(), rowFilter(), limits, indexQueryPlan(), isTrackingWarnings(),
                                     dataRanges, ranges, rangesWithRows, partitionsWithRows, rowKeys, hits, after, maxRowBytes, page, order, mayRefuse, wantsTotal);
    }

    /**
     * @param order with what the index has found out for the query
     */
    public SortedReadCommand withOrder(SortedOrder order, boolean mayRefuse)
    {
        return new SortedReadCommand(form, digestVersion(), metadata(), nowInSec(), columnFilter(), rowFilter(), limits(), indexQueryPlan(), isTrackingWarnings(),
                                     dataRanges, ranges, rangesWithRows, partitionsWithRows, rowKeys, hits, after, maxRowBytes, page, order, mayRefuse, wantsTotal);
    }

    /**
     * @return the command for the first hits of its ranges or partitions, with the number of all rows that match there
     */
    public SortedReadCommand withTotal()
    {
        Preconditions.checkState(canHaveTotal(form, after, digestVersion()), "Only the first hits of one replica have a total");
        return new SortedReadCommand(form, digestVersion(), metadata(), nowInSec(), columnFilter(), rowFilter(), limits(), indexQueryPlan(), isTrackingWarnings(),
                                     dataRanges, ranges, rangesWithRows, partitionsWithRows, rowKeys, hits, after, maxRowBytes, page, order, mayRefuse, true);
    }

    private static boolean canHaveTotal(Form form, @Nullable SortedPlace after, int digestVersion)
    {
        return form != Form.ROWS && after == null && digestVersion == 0;
    }

    public boolean wantsTotal()
    {
        return wantsTotal;
    }

    public SortedOrder order()
    {
        return order == null ? indexQueryPlan().sortedOrder() : order;
    }

    public boolean mayRefuse()
    {
        return mayRefuse;
    }

    /**
     * @return as {@link SortedOrder#slots}
     */
    public int slots()
    {
        // without the index the read fails when it begins
        return form == Form.ROWS || indexQueryPlan() == null ? 0 : order().slots();
    }

    @Override
    public ReadCommand withUpdatedLimit(DataLimits newLimits)
    {
        return with(newLimits);
    }

    @Override
    public ReadCommand copy()
    {
        return with(limits());
    }

    @Override
    protected ReadCommand copyAsTransientQuery()
    {
        throw new UnsupportedOperationException();
    }

    @Override
    protected ReadCommand copyAsDigestQuery()
    {
        throw new UnsupportedOperationException();
    }

    /**
     * Not the last hits, as this is also the answer of a read that has passed a threshold.
     */
    @Override
    public ReadResponse createEmptyResponse()
    {
        return SortedReadResponse.EMPTY;
    }

    /**
     * @return the hits in the order of their places, each as a partition of its own, or a partition for each of the row
     * keys, in their order and empty if there is nothing
     */
    @Override
    public UnfilteredPartitionIterator executeLocally(ReadExecutionController executionController)
    {
        if (form == Form.ROWS)
        {
            return withExecutionInfo(new RowsByKey());
        }
        if (indexQueryPlan() != null && order().countsRows())
            return executeByIndex(executionController);
        try
        {
            return super.executeLocally(executionController);
        }
        catch (Throwable t)
        {
            // the search reads the first rows before they are counted
            recordRowsOfFailedRead();
            throw t;
        }
    }

    private UnfilteredPartitionIterator executeByIndex(ReadExecutionController executionController)
    {
        Keyspace.openAndGetStore(metadata()).indexManager.checkQueryability(indexQueryPlan());
        Index.Searcher searcher = indexSearcher();
        setupExecutionInfo(searcher);
        return searcher.search(executionController);
    }

    @Override
    public ReadResponse createResponse(UnfilteredPartitionIterator iterator, RepairedDataInfo rdi)
    {
        return createResponse(iterator, false);
    }

    @Override
    public ReadResponse createLocalResponse(UnfilteredPartitionIterator iterator, RepairedDataInfo rdi)
    {
        return createResponse(iterator, true);
    }

    private SortedReadResponse createResponse(UnfilteredPartitionIterator iterator, boolean isLocal)
    {
        return form == Form.ROWS ? rows(iterator, isLocal) : hits(iterator, isLocal);
    }

    private SortedReadResponse hits(UnfilteredPartitionIterator partitions, boolean isLocal)
    {
        SortedOrder order = order();
        PlacedRows placed = partitions instanceof PlacedRows ? (PlacedRows) partitions : null;
        List<SortedReadResponse.Hit> found = new ArrayList<>();
        long rowBytes = 0;
        // places can have long texts, so a list also ends with the hit that makes them too large for a message
        long placeBytes = 0;
        long maxPlaceBytes = DatabaseDescriptor.getInternodeMaxMessageSizeInBytes() / 8;
        boolean isInOrder = true;
        boolean isLast = false;
        while (found.size() < hits && placeBytes < maxPlaceBytes)
        {
            if (!partitions.hasNext())
            {
                isLast = true;
                break;
            }

            try (UnfilteredRowIterator partition = partitions.next())
            {
                Row row = (Row) partition.next();
                SortedPlace place = placed != null ? placed.place()
                                                   : order.place(RowKey.of(partition.partitionKey(), row.clustering(), metadata().comparator), row, nowInSec());
                boolean hasRow = rowBytes < maxRowBytes && wantsRow(partition.partitionKey());
                if (hasRow)
                {
                    rowBytes += sizeOf(partition.partitionKey(), partition.staticRow(), row);
                    // no row after one that doesn't fit, as the bytes only grow
                    hasRow = rowBytes <= maxRowBytes;
                }
                isInOrder &= found.isEmpty() || order.comparator().compare(found.get(found.size() - 1).place, place) < 0;
                found.add(new SortedReadResponse.Hit(place, digestVersion() == 0 ? null : digest(partition, row), hasRow ? response(withRow(partition, row), isLocal) : null));
                placeBytes += place.serializedSize();
            }
        }
        if (!isInOrder)
            found.sort((left, right) -> order.comparator().compare(left.place, right.place));
        return answer(found, isLast, placed);
    }

    private SortedReadResponse answer(List<SortedReadResponse.Hit> found, boolean isLast, @Nullable PlacedRows placed)
    {
        if (placed == null)
            return SortedReadResponse.ofHits(found, isLast, account.rows());
        // the count can read rows, too
        long[] totals = wantsTotal ? placed.totals() : null;
        return SortedReadResponse.ofHits(found, isLast, placed.rowsLeftOut(), totals);
    }

    private SortedReadResponse rows(UnfilteredPartitionIterator partitions, boolean isLocal)
    {
        List<ReadResponse> rows = new ArrayList<>(rowKeys.size());
        // the first one always fits, or the coordinator would never get it
        for (long bytes = 0; partitions.hasNext() && (rows.isEmpty() || bytes < maxRowBytes);)
        {
            ImmutableBTreePartition partition = materialize(partitions);
            bytes += sizeOf(partition.partitionKey(), partition.staticRow(), partition.lastRow());
            rows.add(response(partition.unfilteredIterator(), isLocal));
        }
        return SortedReadResponse.ofRows(rows);
    }

    private static ImmutableBTreePartition materialize(UnfilteredPartitionIterator partitions)
    {
        try (UnfilteredRowIterator partition = partitions.next())
        {
            return ImmutableBTreePartition.create(partition);
        }
    }

    private static long sizeOf(DecoratedKey key, Row staticRow, @Nullable Row row)
    {
        return key.getKey().remaining() + staticRow.dataSize() + (row == null ? 0 : row.dataSize());
    }

    private ReadResponse response(UnfilteredRowIterator partition, boolean isLocal)
    {
        UnfilteredPartitionIterator data = new SingletonUnfilteredPartitionIterator(partition);
        return isLocal ? ReadResponse.createInMemoryDataResponse(data, this, RepairedDataInfo.NO_OP_REPAIRED_DATA_INFO, false)
                       : ReadResponse.createDataResponse(data, this, RepairedDataInfo.NO_OP_REPAIRED_DATA_INFO);
    }

    private static Row withoutDeletion(Row row)
    {
        if (row.deletion().isLive())
            return row;

        Row.Builder builder = BTreeRow.sortedBuilder();
        builder.newRow(row.clustering());
        builder.addPrimaryKeyLivenessInfo(row.primaryKeyLivenessInfo());
        for (ColumnData data : row)
        {
            if (data.column().isSimple())
            {
                builder.addCell((Cell<?>) data);
                continue;
            }
            ComplexColumnData complex = (ComplexColumnData) data;
            if (!complex.complexDeletion().isLive())
                builder.addComplexDeletion(complex.column(), complex.complexDeletion());
            for (Cell<?> cell : complex)
                builder.addCell(cell);
        }
        return builder.build();
    }

    /**
     * @param partition with one row, or with none if the row doesn't exist
     * @return the digest that a hit with this row has
     */
    public ByteBuffer digest(ImmutableBTreePartition partition)
    {
        try (UnfilteredRowIterator header = partition.unfilteredIterator())
        {
            return digest(header, partition.lastRow());
        }
    }

    private ByteBuffer digest(UnfilteredRowIterator partition, @Nullable Row row)
    {
        return ReadResponse.createDigestResponse(new SingletonUnfilteredPartitionIterator(withRow(partition, row)), this).digest(this);
    }

    /**
     * Leaves out the deletions of the partition, of ranges and of the row. What is left of the row is newer, and whether
     * a replica finds an older deletion depends on the sstables that it reads.
     *
     * @return a partition with this row alone
     */
    public UnfilteredRowIterator withRow(UnfilteredRowIterator partition, @Nullable Row row)
    {
        Iterator<Unfiltered> rows = row == null ? Collections.emptyIterator() : Iterators.singletonIterator(withoutDeletion(row));
        Row staticRow = withoutDeletion(partition.staticRow());
        return new AbstractUnfilteredRowIterator(metadata(), partition.partitionKey(), DeletionTime.LIVE,
                                                 columnFilter().fetchedColumns(), staticRow.isEmpty() ? Rows.EMPTY_STATIC_ROW : staticRow, false, partition.stats())
        {
            @Override
            protected Unfiltered computeNext()
            {
                return rows.hasNext() ? rows.next() : endOfData();
            }
        };
    }

    /**
     * Reads the row keys, several at the same time if that takes long. Together they are one read of the table.
     */
    private final class RowsByKey extends AbstractUnfilteredPartitionIterator
    {
        private final CountedRows counted = new CountedRows(SortedReadCommand.this, () -> {}).begin();
        private final Iterator<RowKey> keys = rowKeys.iterator();
        private final RowReads.Rows rows = RowReads.instance.rows(metadata().id, this::nextRead, counted::read, SortedReadCommand.this::isAborted);
        private int given;

        @Nullable
        private SinglePartitionReadCommand nextRead()
        {
            if (!keys.hasNext())
                return null;
            RowKey key = keys.next();
            SinglePartitionReadCommand read = SinglePartitionReadCommand.create(metadata(), nowInSec(), key.partitionKey, columnFilter(), key.filter(metadata().comparator));
            if (isTrackingWarnings())
                read.trackWarnings();
            return read;
        }

        @Override
        public TableMetadata metadata()
        {
            return SortedReadCommand.this.metadata();
        }

        @Override
        public boolean hasNext()
        {
            return given < rowKeys.size();
        }

        /**
         * @return also an empty partition, as the coordinator knows them by their order
         */
        @Override
        public UnfilteredRowIterator next()
        {
            try
            {
                ImmutableBTreePartition partition = rows.next(rowKeys.size() - given);
                checkAborted();
                given++;
                return partition.unfilteredIterator();
            }
            catch (AbortedOperationException e)
            {
                checkAborted();
                throw e;
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        private void checkAborted()
        {
            // as an index does it, nothing is logged for a read that was stopped
            if (isStopped)
                throw new AbortedOperationException();
            if (isAborted())
                throw new QueryCancelledException(SortedReadCommand.this);
        }

        @Override
        public void close()
        {
            rows.close();
            counted.close();
        }
    }

    @Override
    public UnfilteredPartitionIterator queryStorage(ColumnFamilyStore cfs, ReadExecutionController executionController)
    {
        throw new UnsupportedOperationException("Only an index can order the rows");
    }

    @Override
    protected void updateMinOldestUnrepairedTombstone(ColumnFamilyStore cfs, ReadExecutionController executionController)
    {
        for (DataRange dataRange : dataRanges)
            executionController.updateMinOldestUnrepairedTombstone(cfs.select(View.selectLive(dataRange.keyRange())));
    }

    @Override
    protected boolean intersects(SSTableReader sstable)
    {
        return dataRanges.get(0).clusteringIndexFilter.intersects(sstable.metadata().comparator, sstable.getSSTableMetadata().coveredClustering);
    }

    @Override
    protected void recordReadLatency(TableMetrics metric, long latencyNanos)
    {
        if (form == Form.RANGES)
            metric.rangeLatency.addNano(latencyNanos);
        else
            metric.readLatency.addNano(latencyNanos);
    }

    @Override
    protected void recordReadRequest(TableMetrics metric)
    {
        if (form == Form.RANGES)
            metric.rangeRequests.inc();
        else
            metric.readRequests.inc();
    }

    @Override
    public void appendCQLWhereClause(CqlBuilder builder, Redaction redaction)
    {
        MultiPartitionReadQuery.super.appendCQLWhereClause(builder, redaction);
    }

    @Override
    public String loggableTokens()
    {
        return ranges == null ? dataRanges.toString() : ranges.toString();
    }

    @Override
    public PartitionIterator execute(ConsistencyLevel consistency, ClientState state, Dispatcher.RequestTime requestTime)
    {
        throw new UnsupportedOperationException();
    }

    @Override
    public QueryPager getPager(PagingState pagingState, ProtocolVersion protocolVersion)
    {
        throw new UnsupportedOperationException();
    }

    /**
     * Nodes that don't know the message close the connection. The coordinator asks for the features of the nodes before.
     * The version of a connection can still be lower, while the nodes of a cluster restart with a new
     * {@code ds.current_messaging_version}, and doesn't change the form of the command.
     */
    @Override
    protected void checkSerializable(int version)
    {
        checkVersion(version);
    }

    public static void checkVersion(int version)
    {
        if (version < MessagingService.VERSION_DS_20 || version >= MessagingService.VERSION_DS_30)
            throw new IncompatibleMessagingVersionException(String.format("Cannot serialize a sorted read for messaging version %d", version));
    }

    private int flags()
    {
        return (form == Form.PARTITIONS ? FOR_PARTITIONS : 0)
               | (form == Form.ROWS ? FOR_ROWS : 0)
               | (ranges != null ? HAS_RANGES : 0)
               | (rangesWithRows != null ? HAS_RANGES_WITH_ROWS : 0)
               | (after != null ? HAS_AFTER : 0)
               | (digestVersion() != 0 ? HAS_DIGESTS : 0)
               | (wantsTotal ? WANTS_TOTAL : 0)
               | (mayRefuse ? MAY_REFUSE : 0);
    }

    @Override
    protected void serializeSelection(DataOutputPlus out, int version) throws IOException
    {
        out.writeUnsignedVInt32(flags());
        switch (form)
        {
            case RANGES:
                DataRange.serializer.serialize(dataRanges.get(0), out, version, metadata());
                if (ranges != null)
                    ByteArrayUtil.writeWithVIntLength(ranges.serialize(metadata().partitioner), out);
                if (rangesWithRows != null)
                    ByteArrayUtil.writeWithVIntLength(rangesWithRows.serialize(metadata().partitioner), out);
                break;
            case PARTITIONS:
                ClusteringIndexFilter.serializer.serialize(dataRanges.get(0).clusteringIndexFilter, out, version);
                out.writeUnsignedVInt32(dataRanges.size());
                for (int i = 0; i < dataRanges.size(); i++)
                    ByteBufferUtil.writeWithVIntLength(partition(i).getKey(), out);
                ByteArrayUtil.writeWithVIntLength(partitionsWithRows.toByteArray(), out);
                break;
            case ROWS:
                out.writeUnsignedVInt32(rowKeys.size());
                for (RowKey key : rowKeys)
                    key.serialize(out);
                break;
        }
        if (form != Form.ROWS)
            out.writeUnsignedVInt32(hits);
        if (after != null)
            after.serialize(out);
        out.writeUnsignedVInt(maxRowBytes);
        if (digestVersion() != 0)
            out.writeUnsignedVInt32(digestVersion());
        out.writeUnsignedVInt(page);
        out.writeUnsignedVInt32(order == null ? 0 : order.serializedSize());
        if (order != null)
            order.serialize(out);
    }

    @Override
    protected long selectionSerializedSize(int version)
    {
        long size = TypeSizes.sizeofUnsignedVInt(flags());
        switch (form)
        {
            case RANGES:
                size += DataRange.serializer.serializedSize(dataRanges.get(0), version, metadata());
                if (ranges != null)
                    size += sizeWithLength(ranges.serializedSize(metadata().partitioner));
                if (rangesWithRows != null)
                    size += sizeWithLength(rangesWithRows.serializedSize(metadata().partitioner));
                break;
            case PARTITIONS:
                size += ClusteringIndexFilter.serializer.serializedSize(dataRanges.get(0).clusteringIndexFilter, version) + TypeSizes.sizeofUnsignedVInt(dataRanges.size());
                for (int i = 0; i < dataRanges.size(); i++)
                    size += ByteBufferUtil.serializedSizeWithVIntLength(partition(i).getKey());
                size += sizeWithLength((partitionsWithRows.length() + 7) >>> 3);
                break;
            case ROWS:
                size += TypeSizes.sizeofUnsignedVInt(rowKeys.size());
                for (RowKey key : rowKeys)
                    size += key.serializedSize();
                break;
        }
        return size
               + (form == Form.ROWS ? 0 : TypeSizes.sizeofUnsignedVInt(hits))
               + (after == null ? 0 : after.serializedSize())
               + TypeSizes.sizeofUnsignedVInt(maxRowBytes)
               + (digestVersion() == 0 ? 0 : TypeSizes.sizeofUnsignedVInt(digestVersion()))
               + TypeSizes.sizeofUnsignedVInt(page)
               + sizeWithLength(order == null ? 0 : order.serializedSize());
    }

    private static long sizeWithLength(int bytes)
    {
        return TypeSizes.sizeofUnsignedVInt(bytes) + bytes;
    }

    private static class Deserializer extends SelectionDeserializer
    {
        @Override
        public ReadCommand deserialize(DataInputPlus in,
                                       int version,
                                       boolean isDigest,
                                       int digestVersion,
                                       boolean acceptsTransient,
                                       TableMetadata metadata,
                                       long nowInSec,
                                       ColumnFilter columnFilter,
                                       RowFilter rowFilter,
                                       DataLimits limits,
                                       Index.QueryPlan indexQueryPlan) throws IOException
        {
            int flags = in.readUnsignedVInt32();
            check((flags & ~KNOWN_FLAGS) == 0 && isPossible(flags & (FOR_PARTITIONS | FOR_ROWS | HAS_RANGES | HAS_RANGES_WITH_ROWS)), "Unknown flags of a sorted read: " + flags);
            Form form = (flags & FOR_PARTITIONS) != 0 ? Form.PARTITIONS : (flags & FOR_ROWS) != 0 ? Form.ROWS : Form.RANGES;
            List<DataRange> dataRanges;
            ReplicatedRanges ranges = null;
            ReplicatedRanges rangesWithRows = null;
            BitSet partitionsWithRows = null;
            List<RowKey> rowKeys = null;
            switch (form)
            {
                case RANGES:
                    dataRanges = List.of(DataRange.serializer.deserialize(in, version, metadata));
                    if ((flags & HAS_RANGES) != 0)
                        ranges = deserializeRanges(in, metadata);
                    if ((flags & HAS_RANGES_WITH_ROWS) != 0)
                        rangesWithRows = deserializeRanges(in, metadata);
                    break;
                case PARTITIONS:
                    ClusteringIndexFilter filter = ClusteringIndexFilter.serializer.deserialize(in, version, metadata);
                    int partitions = CheckedInput.readCount(in, Integer.MAX_VALUE);
                    dataRanges = new ArrayList<>();
                    DecoratedKey last = null;
                    for (int i = 0; i < partitions; i++)
                    {
                        DecoratedKey partition = metadata.partitioner.decorateKey(ByteBuffer.wrap(CheckedInput.readBytes(in, FBUtilities.MAX_UNSIGNED_SHORT)));
                        check(last == null || last.compareTo(partition) < 0, "Partitions of a sorted read out of order");
                        dataRanges.add(new DataRange(new Bounds<>(partition, partition), filter));
                        last = partition;
                    }
                    check(partitions > 0, "A sorted read without partitions");
                    partitionsWithRows = BitSet.valueOf(CheckedInput.readBytes(in, (partitions + 7) >>> 3));
                    check(partitionsWithRows.length() <= partitions, "A sorted read of partitions that it doesn't name");
                    break;
                case ROWS:
                    int rows = CheckedInput.readCount(in, Integer.MAX_VALUE);
                    check(rows > 0, "A sorted read without rows");
                    rowKeys = new ArrayList<>();
                    for (int i = 0; i < rows; i++)
                        rowKeys.add(RowKey.deserialize(in, metadata.partitioner));
                    dataRanges = dataRanges(metadata, rowKeys);
                    break;
                default:
                    throw new AssertionError(form);
            }
            int hits = form == Form.ROWS ? 0 : in.readUnsignedVInt32();
            check(hits > 0 || form == Form.ROWS && hits == 0, "A sorted read of " + hits + " hits");
            SortedPlace after = (flags & HAS_AFTER) == 0 ? null : SortedPlace.deserialize(in, metadata.partitioner);
            long maxRowBytes = in.readUnsignedVInt();
            int hitDigestVersion = (flags & HAS_DIGESTS) == 0 ? 0 : in.readUnsignedVInt32();
            check((flags & WANTS_TOTAL) == 0 || canHaveTotal(form, after, hitDigestVersion), "A sorted read that can't have a total");
            long page = in.readUnsignedVInt();
            SortedOrder order = readOrder(in, indexQueryPlan);
            return new SortedReadCommand(form, hitDigestVersion, metadata, nowInSec, columnFilter, rowFilter, limits, indexQueryPlan, false,
                                         dataRanges, ranges, rangesWithRows, partitionsWithRows, rowKeys, hits, after, maxRowBytes, page, order, (flags & MAY_REFUSE) != 0, (flags & WANTS_TOTAL) != 0);
        }

        @Nullable
        private static SortedOrder readOrder(DataInputPlus in, @Nullable Index.QueryPlan indexQueryPlan) throws IOException
        {
            byte[] bytes = CheckedInput.readBytes(in, Integer.MAX_VALUE);
            // without the index the read fails when it begins
            if (bytes.length == 0 || indexQueryPlan == null)
                return null;
            try (DataInputBuffer part = new DataInputBuffer(bytes))
            {
                SortedOrder order = indexQueryPlan.sortedOrder(part);
                check(part.available() == 0, "The index has more for a sorted read than it can read");
                return order;
            }
        }

        private static boolean isPossible(int flagsOfSelection)
        {
            return flagsOfSelection == FOR_PARTITIONS || flagsOfSelection == FOR_ROWS || (flagsOfSelection & (FOR_PARTITIONS | FOR_ROWS)) == 0;
        }

        private static ReplicatedRanges deserializeRanges(DataInputPlus in, TableMetadata metadata) throws IOException
        {
            try
            {
                return ReplicatedRanges.deserialize(CheckedInput.readBytes(in, Integer.MAX_VALUE), metadata.partitioner);
            }
            catch (IllegalArgumentException e)
            {
                throw new IOException("The token ranges of a sorted read are damaged", e);
            }
        }

        private static void check(boolean isRight, String message) throws IOException
        {
            if (!isRight)
                throw new IOException(message);
        }
    }
}
