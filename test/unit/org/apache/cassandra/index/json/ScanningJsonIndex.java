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

package org.apache.cassandra.index.json;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Queue;
import java.util.TreeSet;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;
import javax.annotation.Nullable;

import com.google.common.util.concurrent.Uninterruptibles;

import org.apache.cassandra.cql3.QueryProcessor;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.DeletionTime;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.ReadExecutionController;
import org.apache.cassandra.db.RegularAndStaticColumns;
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.WriteContext;
import org.apache.cassandra.db.filter.ClusteringIndexSliceFilter;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.filter.RowFilter;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.memtable.Memtable;
import org.apache.cassandra.db.partitions.ImmutableBTreePartition;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.BTreeRow;
import org.apache.cassandra.db.rows.BufferCell;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.rows.Unfiltered;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredSource;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.index.IndexRegistry;
import org.apache.cassandra.index.SingletonIndexGroup;
import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.InvalidJsonException;
import org.apache.cassandra.index.json.search.PageLimit;
import org.apache.cassandra.index.json.search.SearchTooExpensiveException;
import org.apache.cassandra.index.json.search.UnorderedRows;
import org.apache.cassandra.index.json.text.ChosenWords;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.TextDocument;
import org.apache.cassandra.index.json.text.TextIndex;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.index.json.text.TextStatistics;
import org.apache.cassandra.index.json.text.Texts;
import org.apache.cassandra.index.sai.plan.QueryController;
import org.apache.cassandra.index.transactions.IndexTransaction;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.service.reads.sorted.RowKey;
import org.apache.cassandra.service.reads.sorted.SortedPlace;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.memory.HeapCloner;

/**
 * A JSON index without entries of its own: every query reads the whole table. For a sorted query, and for each query of a
 * table with clustering columns, it has an entry for each version of a document in each memtable and sstable, and one more
 * for each document written since the node has started. So most rows have several entries, and those of replaced, deleted
 * and expired documents are among them.
 */
public class ScanningJsonIndex extends AbstractJsonIndex
{
    public static final String FAILURE = "Failure of a test";

    /** The sorted queries on this node fail once they have had so many entries together. */
    public static final AtomicInteger entriesUntilFailure = new AtomicInteger(Integer.MAX_VALUE);
    public static final AtomicInteger rejectedEntries = new AtomicInteger();
    /** How long each sorted query on this node waits before it has its entries. */
    public static volatile long delayMillis;
    /** What each search on this node uses before it has its entries. */
    public static volatile int steps;
    /** The searches that this node has begun, those for the statistics as well. */
    public static final AtomicInteger searches = new AtomicInteger();
    /** Of these, those for the statistics. */
    public static final AtomicInteger statistics = new AtomicInteger();
    /** That this node has counted for searches that name them. */
    public static final AtomicInteger countedPartitions = new AtomicInteger();
    /** Whether the ranked searches of this node go on spending steps before they have their entries. */
    public static volatile boolean isHeld;
    public static final AtomicInteger heldSearches = new AtomicInteger();
    /** How often this node was asked for the number of rows of a filter. */
    public static final AtomicInteger countedFilters = new AtomicInteger();
    /** The rows of filters that this node has given to searches, without those that it has only counted. */
    public static final AtomicInteger filteredRows = new AtomicInteger();
    /** The words that a ranked search on this node finds for each of its entries, besides those that it begins with. */
    public static volatile int wordsForAnEntry;
    /** Whether the searches for the words that aren't among the best ones fail on this node. */
    public static volatile boolean isFailingForOtherWords;
    /** What each of these uses on this node before it has its entries. */
    public static volatile int stepsForOtherWords;
    /** The next rounds for the statistics of words that fail on this node. */
    public static final AtomicInteger failingStatistics = new AtomicInteger();
    /** What this node writes after the first row of a query without an order, which comes after so many others. */
    public static volatile List<String> writesAfterFirstRow = List.of();
    public static final AtomicInteger queriesUntilWrites = new AtomicInteger();

    private static final class Document
    {
        private final DecoratedKey key;
        private final Clustering<?> clustering;
        private final ByteBuffer text;

        private Document(DecoratedKey key, Clustering<?> clustering, ByteBuffer text)
        {
            this.key = key;
            this.clustering = clustering;
            this.text = text;
        }
    }

    private final Queue<Document> written = new ConcurrentLinkedQueue<>();

    public ScanningJsonIndex(ColumnFamilyStore baseCfs, IndexMetadata metadata)
    {
        super(baseCfs, metadata);
    }

    @Override
    public SortedEntries sortedEntries(JsonExpression expression, List<AbstractBounds<PartitionPosition>> ranges, @Nullable SortedPlace after,
                                       int limit, long nowInSec, SearchLimit work)
    {
        searches.incrementAndGet();
        work.spend(steps);
        if (expression.rankedText() != null)
        {
            hold(work);
            findWords(expression.rankedText(), work);
            if (expression.rankedText().best() != null)
            {
                if (isFailingForOtherWords)
                    throw new IllegalStateException(FAILURE);
                work.spend(stepsForOtherWords);
            }
        }
        Uninterruptibles.sleepUninterruptibly(delayMillis, TimeUnit.MILLISECONDS);
        List<SortedEntries.Entry> entries = new ArrayList<>();
        for (Document document : written)
            add(entries, expression, document.key, BTreeRow.singleCellRow(document.clustering, BufferCell.live(column, 0, document.text)));

        try (ReadExecutionController controller = PartitionRangeReadCommand.allDataRead(baseCfs.metadata(), 0).executionController();
             ColumnFamilyStore.RefViewFragment view = baseCfs.selectAndReference(View.selectFunction(SSTableSet.LIVE)))
        {
            for (AbstractBounds<PartitionPosition> range : ranges)
            {
                DataRange dataRange = new DataRange(range, new ClusteringIndexSliceFilter(Slices.ALL, false));
                for (Memtable memtable : view.memtables)
                    add(entries, expression, memtable, dataRange);
                for (UnfilteredSource sstable : view.sstables)
                    add(entries, expression, sstable, dataRange);
            }
        }

        Comparator<SortedPlace> order = SortedPlace.comparator(expression.query().sort().isDescending());
        entries.removeIf(entry -> ranges.stream().noneMatch(range -> range.contains(entry.place.key.partitionKey)) || (after != null && order.compare(entry.place, after) <= 0));
        entries.sort((left, right) -> order.compare(left.place, right.place));
        return new Entries(entries, expression.rankedText() == null ? null : work);
    }

    /**
     * What an index does before it has the first entry.
     */
    private void findWords(RankedText ranked, SearchLimit work)
    {
        try
        {
            for (TextIndex index : words(null))
                ranked.termsIn(index, work);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    private static void hold(SearchLimit work)
    {
        heldSearches.incrementAndGet();
        try
        {
            while (isHeld)
            {
                work.spend(1);
                Uninterruptibles.sleepUninterruptibly(1, TimeUnit.MILLISECONDS);
            }
        }
        finally
        {
            heldSearches.decrementAndGet();
        }
    }

    /**
     * Counts the live rows of this node, or of some partitions.
     */
    @Override
    public TextStatistics statistics(TextQuery query, @Nullable List<AbstractBounds<PartitionPosition>> partitions, @Nullable ReplicatedRanges replicated, boolean isForCount, SearchLimit work)
    {
        failIfWanted();
        searches.incrementAndGet();
        statistics.incrementAndGet();
        if (partitions != null)
            countedPartitions.addAndGet(partitions.size());
        work.spend(steps);
        try
        {
            return TextStatistics.of(query, words(partitions), work);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    private static void failIfWanted()
    {
        if (failingStatistics.getAndUpdate(count -> Math.max(count - 1, 0)) > 0)
            throw new IllegalStateException(FAILURE);
    }

    @Override
    public ChosenWords chosenWords(RankedText ranked, @Nullable List<AbstractBounds<PartitionPosition>> partitions, @Nullable ReplicatedRanges replicated, SearchLimit work)
    {
        failIfWanted();
        try
        {
            return ChosenWords.of(ranked, words(partitions), work);
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    private List<TextIndex> words(@Nullable List<AbstractBounds<PartitionPosition>> partitions)
    {
        List<TextDocument> documents = new ArrayList<>();
        forEachRow((key, row) -> {
            Cell<?> document = row.getCell(column);
            if (document != null && (partitions == null || partitions.stream().anyMatch(range -> range.contains(key))))
                documents.add(text(document.buffer()));
        });
        return List.of(new Texts.CountedWords(documents));
    }

    @Override
    public FilteredKeys filteredKeys(JsonExpression expression, List<AbstractBounds<PartitionPosition>> ranges, @Nullable ReplicatedRanges replicated, long nowInSec, SearchLimit work)
    {
        List<RowKey> keys = new ArrayList<>();
        forEachRow((key, row) -> {
            if (ranges.stream().noneMatch(range -> range.contains(key)))
                return;
            if (expression.isSatisfiedBy(baseCfs.metadata(), key, row, FBUtilities.nowInSeconds()))
                keys.add(rowKey(copy(key), row));
        });
        Iterator<RowKey> next = keys.iterator();
        return new FilteredKeys()
        {
            private boolean areCounted;

            @Override
            public long expected()
            {
                areCounted = true;
                countedFilters.incrementAndGet();
                return keys.size();
            }

            @Override
            public RowKey next()
            {
                if (!next.hasNext())
                    return null;
                if (!areCounted)
                    filteredRows.incrementAndGet();
                return next.next();
            }

            @Override
            public List<RowKey> retain(List<RowKey> candidates)
            {
                return candidates.stream().filter(keys::contains).collect(Collectors.toList());
            }

            @Override
            public void close()
            {
            }
        };
    }

    private void forEachRow(BiConsumer<DecoratedKey, Row> visitor)
    {
        PartitionRangeReadCommand all = PartitionRangeReadCommand.allDataRead(baseCfs.metadata(), FBUtilities.nowInSeconds());
        try (ReadExecutionController controller = all.executionController();
             PartitionIterator partitions = all.executeInternal(controller))
        {
            while (partitions.hasNext())
            {
                try (RowIterator partition = partitions.next())
                {
                    while (partition.hasNext())
                        visitor.accept(partition.partitionKey(), partition.next());
                }
            }
        }
    }

    @Nullable
    private TextDocument text(ByteBuffer document)
    {
        try
        {
            return textPaths() == null ? null : textPaths().document(DocumentParser.parse(document, LIMITS.maxNumberLength, DocumentParser.UNLIMITED_VALUES).root());
        }
        catch (InvalidJsonException e)
        {
            return null;
        }
    }

    private void add(List<SortedEntries.Entry> entries, JsonExpression expression, UnfilteredSource source, DataRange range)
    {
        forEachVersion(source, range, (key, row) -> add(entries, expression, key, row));
    }

    private void forEachVersion(UnfilteredSource source, DataRange range, BiConsumer<DecoratedKey, Row> visitor)
    {
        try (UnfilteredPartitionIterator partitions = source.partitionIterator(ColumnFilter.all(baseCfs.metadata()), range, SSTableReadsListener.NOOP_LISTENER))
        {
            while (partitions.hasNext())
            {
                try (UnfilteredRowIterator partition = partitions.next())
                {
                    DecoratedKey key = copy(partition.partitionKey());
                    while (partition.hasNext())
                    {
                        Unfiltered row = partition.next();
                        if (row.isRow() && ((Row) row).getCell(column) != null)
                            visitor.accept(key, (Row) row);
                    }
                }
            }
        }
    }

    private void add(List<SortedEntries.Entry> entries, JsonExpression expression, DecoratedKey key, Row row)
    {
        // an index has the entry of an expired document as well
        SortedPlace place = expression.place(rowKey(key, row), row, 0);
        if (place != null)
            entries.add(new SortedEntries.Entry(place));
    }

    private RowKey rowKey(DecoratedKey key, Row row)
    {
        return RowKey.of(key, row.clustering(), baseCfs.metadata().comparator);
    }

    private DecoratedKey copy(DecoratedKey key)
    {
        return baseCfs.getPartitioner().decorateKey(ByteBufferUtil.clone(key.getKey()));
    }

    private static class Entries implements SortedEntries
    {
        private final List<Entry> entries;
        /** Of a ranked search. */
        @Nullable
        private final SearchLimit work;
        private int position;

        private Entries(List<Entry> entries, @Nullable SearchLimit work)
        {
            this.entries = entries;
            this.work = work;
        }

        @Override
        public Entry next()
        {
            if (entriesUntilFailure.getAndUpdate(entries -> Math.max(entries - 1, 0)) == 0)
                throw new IllegalStateException(FAILURE);
            if (work != null && wordsForAnEntry > 0 && !work.spendOnWords(0, wordsForAnEntry))
                throw new SearchTooExpensiveException("Too many words for an entry");
            return position == entries.size() ? null : entries.get(position++);
        }

        @Override
        public void rejected(Entry entry, DeletionTime partitionDeletion, @Nullable Row row)
        {
            rejectedEntries.incrementAndGet();
        }

        @Override
        public void close()
        {
        }
    }

    @Override
    public Searcher searcherFor(ReadCommand command)
    {
        return new Searcher()
        {
            @Override
            public ReadCommand command()
            {
                return command;
            }

            @Override
            public UnfilteredPartitionIterator search(ReadExecutionController controller)
            {
                PageLimit.ofSteps(command).spend(steps);
                if (command.metadata().comparator.size() > 0)
                    return new Rows(command, controller);
                List<UnfilteredPartitionIterator> ranges = new ArrayList<>();
                for (DataRange range : QueryController.dataRanges(command))
                {
                    ranges.add(PartitionRangeReadCommand.create(command.metadata(), command.nowInSec(), command.columnFilter(), RowFilter.none(),
                                                                DataLimits.NONE, range)
                                                        .queryStorage(baseCfs, controller));
                }
                return UnfilteredPartitionIterators.concat(ranges);
            }
        };
    }

    @Override
    public UnorderedSearch unorderedSearch(PartitionRangeReadCommand query, List<AbstractBounds<PartitionPosition>> ranges, @Nullable RowKey after,
                                           ReadExecutionController controller, PageLimit work)
    {
        searches.incrementAndGet();
        return new UnorderedSearch()
        {
            @Override
            public UnfilteredPartitionIterator rows(@Nullable PageLimit ofCount)
            {
                return new Rows(query, controller)
                {
                    @Override
                    protected Entry nextEntry()
                    {
                        Entry next = super.nextEntry();
                        while (next != null && (RowKey.rangeOf(ranges, next.key.partitionKey) < 0 || after != null && next.key.compareTo(after) <= 0))
                            next = super.nextEntry();
                        return next;
                    }

                    @Override
                    protected ImmutableBTreePartition readCounted(SinglePartitionReadCommand read)
                    {
                        return work.read(read);
                    }
                };
            }

            @Override
            public OptionalLong count(PageLimit ofCount)
            {
                return OptionalLong.empty();
            }

            @Override
            public void close()
            {
            }
        };
    }

    /**
     * The rows that have had a document that matches, those that the command doesn't select by their clustering as well.
     */
    private class Rows extends UnorderedRows
    {
        private final Iterator<RowKey> keys;
        private final List<String> writes = queriesUntilWrites.getAndDecrement() == 0 ? writesAfterFirstRow : List.of();
        private int count;

        private Rows(ReadCommand command, ReadExecutionController controller)
        {
            super(baseCfs, command, controller);
            JsonExpression expression = expression(command);
            AbstractBounds<PartitionPosition> range = command.dataRange().keyRange();
            TreeSet<RowKey> found = new TreeSet<>();
            BiConsumer<DecoratedKey, Row> visitor = (key, row) -> {
                if (range.contains(key) && expression.isSatisfiedBy(baseCfs.metadata(), key, row, 0))
                    found.add(rowKey(key, row));
            };
            for (Document document : written)
                visitor.accept(document.key, BTreeRow.singleCellRow(document.clustering, BufferCell.live(column, 0, document.text)));
            try (ColumnFamilyStore.RefViewFragment view = baseCfs.selectAndReference(View.selectFunction(SSTableSet.LIVE)))
            {
                DataRange dataRange = new DataRange(range, new ClusteringIndexSliceFilter(Slices.ALL, false));
                for (Memtable memtable : view.memtables)
                    forEachVersion(memtable, dataRange, visitor);
                for (UnfilteredSource sstable : view.sstables)
                    forEachVersion(sstable, dataRange, visitor);
            }
            keys = found.iterator();
        }

        @Override
        protected Entry nextEntry()
        {
            if (count++ == 1)
                writes.forEach(QueryProcessor::executeInternal);
            return keys.hasNext() ? new Entry(keys.next(), null) : null;
        }
    }

    @Override
    public Indexer indexerFor(DecoratedKey key, RegularAndStaticColumns columns, long nowInSec, WriteContext context,
                              IndexTransaction.Type transactionType, Memtable memtable)
    {
        if (transactionType != IndexTransaction.Type.UPDATE)
            return null;
        return new Indexer()
        {
            @Override
            public void insertRow(Row row)
            {
                Cell<?> document = row.getCell(column);
                if (document != null && !document.isTombstone())
                    written.add(new Document(copy(key), row.clustering().clone(HeapCloner.instance), ByteBufferUtil.clone(document.buffer())));
            }

            @Override
            public void updateRow(Row oldRow, Row newRow)
            {
                insertRow(newRow);
            }
        };
    }

    @Override
    public void register(IndexRegistry registry)
    {
        registry.registerIndex(this, new Group.Key(this), () -> new SingletonIndexGroup(this)
        {
            @Override
            public QueryPlan queryPlanFor(RowFilter filter)
            {
                return filter.indexHints.excludes(ScanningJsonIndex.this) ? null : ScanningJsonIndex.this.queryPlanFor(filter);
            }
        });
    }

    @Override
    public Callable<?> getInitializationTask()
    {
        return null;
    }

    @Override
    public Callable<?> getBlockingFlushTask()
    {
        return null;
    }

    @Override
    public Callable<?> getInvalidateTask()
    {
        return null;
    }

    @Override
    public Callable<?> getTruncateTask(long truncatedAt)
    {
        return null;
    }

    @Override
    public Optional<ColumnFamilyStore> getBackingTable()
    {
        return Optional.empty();
    }

    @Override
    public boolean shouldBuildBlocking()
    {
        return false;
    }

    @Override
    public long getEstimatedResultRows()
    {
        return 0;
    }
}
