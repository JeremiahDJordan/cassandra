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

package org.apache.cassandra.index.sai.memory;

import java.lang.reflect.Field;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.stream.Collectors;

import com.google.common.base.Throwables;
import com.google.common.collect.Iterators;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.filter.ANNOptions;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.ListType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.memtable.AbstractAllocatorMemtable;
import org.apache.cassandra.db.memtable.AbstractShardedMemtable;
import org.apache.cassandra.db.memtable.ShardBoundaries;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.BootStrapper;
import org.apache.cassandra.dht.Bounds;
import org.apache.cassandra.dht.ExcludingBounds;
import org.apache.cassandra.dht.IPartitioner;
import org.apache.cassandra.dht.IncludingExcludingBounds;
import org.apache.cassandra.dht.Range;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeys;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.inject.InvokePointBuilder;
import org.apache.cassandra.io.compress.BufferType;
import org.apache.cassandra.locator.TokenMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.MockSchema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.sensors.ActiveRequestSensors;
import org.apache.cassandra.sensors.Context;
import org.apache.cassandra.sensors.RequestTracker;
import org.apache.cassandra.sensors.Type;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CloseableIterator;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.concurrent.OpOrder;
import org.github.jamm.MemoryMeter;
import org.github.jamm.MemoryMeter.Guess;

import static org.apache.cassandra.config.CassandraRelevantProperties.MEMTABLE_SHARD_COUNT;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public abstract class TrieMemtableIndexTestBase extends SAITester
{
    private static final Injections.Counter indexSearchCounter = Injections.newCounter("IndexSearchCounter")
                                                                           .add(InvokePointBuilder.newInvokePoint()
                                                                                                  .onClass(TrieMemoryIndex.class)
                                                                                                  .onMethod("search"))
                                                                           .build();

    // A non-frozen list of integers
    private final ListType<Integer> integerListType = ListType.getInstance(Int32Type.instance, true);

    ColumnFamilyStore cfs;
    IndexContext indexContext;
    IndexContext integerListIndexContext;
    TrieMemtableIndex memtableIndex;
    AbstractAllocatorMemtable memtable;
    IPartitioner partitioner;
    Map<DecoratedKey, Integer> keyMap;
    Map<Integer, Integer> rowMap;

    public static void setup(Config.MemtableAllocationType allocationType)
    {
        try
        {
            Field confField = DatabaseDescriptor.class.getDeclaredField("conf");
            confField.setAccessible(true);
            Config conf = (Config) confField.get(null);
            conf.memtable_allocation_type = allocationType;
            conf.memtable_cleanup_threshold = 0.8f; // give us more space to fit test data without flushing
        }
        catch (NoSuchFieldException | IllegalAccessException e)
        {
            throw Throwables.propagate(e);
        }

        CQLTester.setUpClass();
        MEMTABLE_SHARD_COUNT.setInt(8);
    }

    @Before
    public void setup() throws Throwable
    {
        assertEquals(8, AbstractShardedMemtable.getDefaultShardCount());

        TokenMetadata metadata = StorageService.instance.getTokenMetadata();
        metadata.updateNormalTokens(BootStrapper.getRandomTokens(metadata, 10), FBUtilities.getBroadcastAddressAndPort());

        TableMetadata tableMetadata = TableMetadata.builder("ks", "tb")
                                                   .addPartitionKeyColumn("pk", Int32Type.instance)
                                                   .addRegularColumn("val", Int32Type.instance)
                                                   .addRegularColumn("vals", integerListType)
                                                   .build();
        cfs = MockSchema.newCFS(tableMetadata);
        partitioner = cfs.getPartitioner();
        memtable = (AbstractAllocatorMemtable) cfs.getCurrentMemtable();
        indexContext = SAITester.createIndexContext("index", Int32Type.instance, cfs);
        integerListIndexContext = SAITester.createIndexContext("collection_index", integerListType, cfs);
        indexSearchCounter.reset();
        keyMap = new TreeMap<>();
        rowMap = new HashMap<>();

        Injections.inject(indexSearchCounter);
    }

    @Test
    public void allocation() throws Throwable
    {
        assertEquals(8, AbstractShardedMemtable.getDefaultShardCount());
        memtableIndex = new TrieMemtableIndex(indexContext, memtable, indexContext.version());
        assertEquals(AbstractShardedMemtable.getDefaultShardCount(), memtableIndex.shardCount());

        assertEquals(0, memtable.getAllocator().onHeap().owns());
        assertEquals(0, memtable.getAllocator().offHeap().owns());

        for (int row = 0; row < 100; row++)
        {
            addRow(row, row);
        }

        assertTrue(memtable.getAllocator().onHeap().owns() > 0);

        if (TrieMemtable.BUFFER_TYPE == BufferType.OFF_HEAP)
            assertTrue(memtable.getAllocator().onHeap().owns() > 0);
        else
            assertEquals(0, memtable.getAllocator().offHeap().owns());
    }

    @Test
    public void estimatedOnHeapMemoryMatchesMeasuredTest()
    {
        memtableIndex = new TrieMemtableIndex(indexContext, memtable, indexContext.version());
        MemoryMeter meter = MemoryMeter.builder()
                                       .withGuessing(Guess.INSTRUMENTATION_AND_SPECIFICATION,
                                                     Guess.UNSAFE)
                                       .build();
        long deepSizeBefore = meter.measureDeep(memtableIndex) - unusedReservedOnHeap(memtableIndex);

        int numRows = 10_000;
        for (int row = 0; row < numRows; row++)
            addRow(row, row);

        long reported = memtableIndex.estimatedOnHeapMemoryUsed();
        long actual = meter.measureDeep(memtableIndex) - unusedReservedOnHeap(memtableIndex) - deepSizeBefore;
        double ratio = (double) reported / actual;
        double error = Math.abs(ratio - 1.0);
        assertTrue(String.format("TrieMemtableIndex (10k distinct values): reported=%d B, actual=%d B (ratio=%.3f, error=%.1f%% > 15.0%%)",
                                 reported, actual, ratio, error * 100.0),
                   error <= 0.15);
    }

    private static long unusedReservedOnHeap(TrieMemtableIndex index)
    {
        long total = 0;
        for (MemoryIndex shard : index.getRangeIndexes())
            total += ((TrieMemoryIndex) shard).unusedReservedOnHeapMemory();
        return total;
    }

    @Test
    public void indexWriteBytesSensorNeverDecrementsOnShrinkOrClearTest()
    {
        TableMetadata textTable = TableMetadata.builder("ks", "tb_analyzed")
                                               .addPartitionKeyColumn("pk", Int32Type.instance)
                                               .addRegularColumn("val", UTF8Type.instance)
                                               .build();
        ColumnFamilyStore textCfs = MockSchema.newCFS(textTable);
        AbstractAllocatorMemtable textMemtable = (AbstractAllocatorMemtable) textCfs.getCurrentMemtable();
        Map<String, String> options = new HashMap<>();
        options.put(IndexTarget.CUSTOM_INDEX_OPTION_NAME, StorageAttachedIndex.class.getCanonicalName());
        options.put("target", "val");
        options.put("index_analyzer", "standard");
        IndexMetadata idxMeta = IndexMetadata.fromSchemaMetadata("analyzed_idx", IndexMetadata.Kind.CUSTOM, options);
        IndexContext analyzedContext = new IndexContext(textTable.keyspace,
                                                        textTable.name,
                                                        textTable.id,
                                                        textTable.partitionKeyType,
                                                        textTable.comparator,
                                                        textTable.getColumn(ByteBufferUtil.bytes("val")),
                                                        IndexTarget.Type.SIMPLE,
                                                        idxMeta,
                                                        textCfs);
        TrieMemtableIndex analyzedIndex = new TrieMemtableIndex(analyzedContext, textMemtable, 1);
        Context sensorContext = Context.from(analyzedContext);

        try
        {
            // Seed another row with the same terms so both terms hold promoted multi-key maps whose
            // removals release map entry bytes and exercise negative allocation deltas.
            analyzedIndex.index(makeKey(textTable, 2), Clustering.EMPTY, UTF8Type.instance.decompose("red blue"), textMemtable, new OpOrder().start());

            ActiveRequestSensors insertSensors = new ActiveRequestSensors();
            insertSensors.registerSensor(sensorContext, Type.INDEX_WRITE_BYTES);
            RequestTracker.instance.set(insertSensors);
            analyzedIndex.index(makeKey(textTable, 1), Clustering.EMPTY, UTF8Type.instance.decompose("red blue"), textMemtable, new OpOrder().start());
            assertTrue(insertSensors.getSensor(sensorContext, Type.INDEX_WRITE_BYTES).get().getValue() > 0.0);
            long heapAfterInsert = analyzedIndex.estimatedOnHeapMemoryUsed();

            // Shrinking "red blue" -> "red" releases the removed entry from memtable ownership without decrementing the sensor
            ActiveRequestSensors shrinkSensors = new ActiveRequestSensors();
            shrinkSensors.registerSensor(sensorContext, Type.INDEX_WRITE_BYTES);
            RequestTracker.instance.set(shrinkSensors);
            analyzedIndex.update(makeKey(textTable, 1), Clustering.EMPTY,
                                 UTF8Type.instance.decompose("red blue"),
                                 UTF8Type.instance.decompose("red"),
                                 textMemtable, new OpOrder().start());
            long heapAfterShrink = analyzedIndex.estimatedOnHeapMemoryUsed();
            assertTrue(heapAfterShrink < heapAfterInsert);
            assertTrue("Shrinking an analyzed value must not produce a negative INDEX_WRITE_BYTES sensor",
                       shrinkSensors.getSensor(sensorContext, Type.INDEX_WRITE_BYTES).get().getValue() >= 0.0);

            // Clearing "red" -> null releases the remaining entry from memtable ownership without decrementing the sensor
            ActiveRequestSensors clearSensors = new ActiveRequestSensors();
            clearSensors.registerSensor(sensorContext, Type.INDEX_WRITE_BYTES);
            RequestTracker.instance.set(clearSensors);
            analyzedIndex.update(makeKey(textTable, 1), Clustering.EMPTY,
                                 UTF8Type.instance.decompose("red"),
                                 null,
                                 textMemtable, new OpOrder().start());
            long heapAfterClear = analyzedIndex.estimatedOnHeapMemoryUsed();
            assertTrue(heapAfterClear < heapAfterShrink);
            assertTrue("Clearing an indexed column must not produce a negative INDEX_WRITE_BYTES sensor",
                       clearSensors.getSensor(sensorContext, Type.INDEX_WRITE_BYTES).get().getValue() >= 0.0);
        }
        finally
        {
            RequestTracker.instance.set(null);
        }
    }

    @Test
    public void randomQueryTest() throws Exception
    {
        memtableIndex = new TrieMemtableIndex(indexContext, memtable, indexContext.version());
        assertEquals(AbstractShardedMemtable.getDefaultShardCount(), memtableIndex.shardCount());

        for (int row = 0; row < getRandom().nextIntBetween(1000, 5000); row++)
        {
            int pk = getRandom().nextIntBetween(0, 10000);
            while (rowMap.containsKey(pk))
                pk = getRandom().nextIntBetween(0, 10000);
            int value = getRandom().nextIntBetween(0, 100);
            rowMap.put(pk, value);
            addRow(pk, value);
        }

        List<DecoratedKey> keys = new ArrayList<>(keyMap.keySet());

        for (int executionCount = 0; executionCount < 1000; executionCount++)
        {
            Expression expression = generateRandomExpression();

            AbstractBounds<PartitionPosition> keyRange = generateRandomBounds(keys);

            Set<Integer> expectedKeys = keyMap.keySet()
                                              .stream()
                                              .filter(keyRange::contains)
                                              .map(keyMap::get)
                                              .filter(pk -> expression.isSatisfiedBy(Int32Type.instance.decompose(rowMap.get(pk))))
                                              .collect(Collectors.toSet());

            Set<Integer> foundKeys = new HashSet<>();

            try (KeyRangeIterator iterator = memtableIndex.search(new QueryContext(), expression, keyRange))
            {
                while (iterator.hasNext())
                {
                    DecoratedKey k = iterator.next().partitionKey();
                    int key = Int32Type.instance.compose(k.getKey());
                    assertFalse(foundKeys.contains(key));
                    foundKeys.add(key);
                }
            }

            assertEquals(expectedKeys, foundKeys);
        }
    }

    @Test
    public void emptyRangeQueryTest() throws Exception
    {
        memtableIndex = new TrieMemtableIndex(indexContext, memtable, indexContext.version());

        for (int row = 0; row < 100; row++)
            addRow(row, row % 10);

        // Ranges that cannot match anything: the lower bound above the upper one, or equal bounds with an exclusive side
        assertEmptyRange(Operator.GT, 5, Operator.LT, 3);
        assertEmptyRange(Operator.GTE, 5, Operator.LTE, 3);
        assertEmptyRange(Operator.GT, 5, Operator.LT, 5);
        assertEmptyRange(Operator.GTE, 5, Operator.LT, 5);
        assertEmptyRange(Operator.GT, 5, Operator.LTE, 5);

        Expression expression = new Expression(indexContext);
        expression.add(Operator.GTE, Int32Type.instance.decompose(5));
        expression.add(Operator.LTE, Int32Type.instance.decompose(5));
        try (KeyRangeIterator iterator = memtableIndex.search(new QueryContext(), expression, fullKeyRange()))
        {
            assertEquals(10, Iterators.size(iterator));
        }
    }

    private void assertEmptyRange(Operator lowerOp, int lower, Operator upperOp, int upper) throws Exception
    {
        Expression expression = new Expression(indexContext);
        expression.add(lowerOp, Int32Type.instance.decompose(lower));
        expression.add(upperOp, Int32Type.instance.decompose(upper));
        try (KeyRangeIterator iterator = memtableIndex.search(new QueryContext(), expression, fullKeyRange()))
        {
            assertFalse(expression.toString(), iterator.hasNext());
        }
        assertEquals(expression.toString(), 0, memtableIndex.estimateMatchingRowsCount(expression));
    }

    @Test
    public void emptyRangeOrderByTest() throws Exception
    {
        memtableIndex = new TrieMemtableIndex(indexContext, memtable, indexContext.version());

        for (int row = 0; row < 100; row++)
            addRow(row, row % 10);

        for (Operator direction : List.of(Operator.ORDER_BY_ASC, Operator.ORDER_BY_DESC))
        {
            Orderer orderer = new Orderer(indexContext, direction, null, ANNOptions.NONE);
            assertEquals(List.of(), orderBy(orderer, Operator.GT, 5, Operator.LT, 3));
            assertEquals(List.of(), orderBy(orderer, Operator.GTE, 5, Operator.LTE, 3));
            assertEquals(List.of(), orderBy(orderer, Operator.GT, 5, Operator.LT, 5));
            assertEquals(List.of(), orderBy(orderer, Operator.GTE, 5, Operator.LT, 5));
            assertEquals(List.of(), orderBy(orderer, Operator.GT, 5, Operator.LTE, 5));
            assertEquals(List.of(5, 15, 25, 35, 45, 55, 65, 75, 85, 95), orderBy(orderer, Operator.GTE, 5, Operator.LTE, 5));
        }
    }

    @Test
    public void unevenShardsEstimateTest()
    {
        memtableIndex = new TrieMemtableIndex(indexContext, memtable, indexContext.version());
        ShardBoundaries boundaries = cfs.localRangeSplits(memtableIndex.shardCount());

        // the first shard holds 400 rows, enough to stop the estimate there, and the other shards 50 rows each
        int[] shardRows = new int[memtableIndex.shardCount()];
        int rows = 0;
        for (int pk = 0; rows < 400 + 50 * (shardRows.length - 1); pk++)
        {
            int shard = boundaries.getShardForKey(makeKey(cfs.metadata(), pk));
            if (shardRows[shard] < (shard == 0 ? 400 : 50))
            {
                addRow(pk, shardRows[shard]++ % 50);
                rows++;
            }
        }
        assertEquals(rows, memtableIndex.getRowCount());

        Expression all = new Expression(indexContext);
        all.add(Operator.GTE, Int32Type.instance.decompose(0));
        assertEquals(rows, memtableIndex.estimateMatchingRowsCount(all));

        Expression half = new Expression(indexContext);
        half.add(Operator.LT, Int32Type.instance.decompose(25));
        assertEquals(rows / 2.0, memtableIndex.estimateMatchingRowsCount(half), 10);
    }

    /**
     * Returns the sorted partition keys of the rows returned by ordering on the given slice.
     */
    private List<Integer> orderBy(Orderer orderer, Operator lowerOp, int lower, Operator upperOp, int upper) throws Exception
    {
        Expression slice = new Expression(indexContext);
        slice.add(lowerOp, Int32Type.instance.decompose(lower));
        slice.add(upperOp, Int32Type.instance.decompose(upper));
        List<Integer> keys = new ArrayList<>();
        for (CloseableIterator<PrimaryKeyWithSortKey> iterator : memtableIndex.orderBy(new QueryContext(), orderer, slice, fullKeyRange(), 100))
        {
            try (iterator)
            {
                while (iterator.hasNext())
                    keys.add(Int32Type.instance.compose(iterator.next().partitionKey().getKey()));
            }
        }
        keys.sort(Integer::compareTo);
        return keys;
    }

    private AbstractBounds<PartitionPosition> fullKeyRange()
    {
        return new Range<>(partitioner.getMinimumToken().minKeyBound(), partitioner.getMinimumToken().minKeyBound());
    }

    @Test
    public void indexIteratorTest()
    {
        memtableIndex = new TrieMemtableIndex(indexContext, memtable, indexContext.version());

        Map<Integer, Set<DecoratedKey>> terms = buildTermMap();

        terms.entrySet()
             .stream()
             .forEach(entry -> entry.getValue()
                                    .forEach(pk -> addRow(Int32Type.instance.compose(pk.getKey()), entry.getKey())));

        for (int executionCount = 0; executionCount < 1000; executionCount++)
        {
            // These keys have midrange tokens that select 3 of the 8 range indexes
            DecoratedKey temp1 = makeKey(cfs.metadata(), getRandom().nextIntBetween(0, 20000));
            DecoratedKey temp2 = makeKey(cfs.metadata(), getRandom().nextIntBetween(0, 20000));
            DecoratedKey minimum = temp1.compareTo(temp2) <= 0 ? temp1 : temp2;
            DecoratedKey maximum = temp1.compareTo(temp2) <= 0 ? temp2 : temp1;

            var iterator = memtableIndex.iterator(minimum, maximum);

            while (iterator.hasNext())
            {
                var termPair = iterator.next();
                int term = termFromComparable(termPair.left);
                // The iterator will return keys outside the range of min/max, so we need to filter here to
                // get the correct keys
                List<DecoratedKey> expectedPks = terms.get(term)
                                                      .stream()
                                                      .filter(pk -> pk.compareTo(minimum) >= 0 && pk.compareTo(maximum) <= 0)
                                                      .sorted()
                                                      .collect(Collectors.toList());
                List<DecoratedKey> termPks = new ArrayList<>();
                for (var pkWithFreq : termPair.right)
                {
                    DecoratedKey pk = pkWithFreq.pk.partitionKey();
                    if (pk.compareTo(minimum) >= 0 && pk.compareTo(maximum) <= 0)
                        termPks.add(pk);
                }
                assertEquals(expectedPks, termPks);
            }
        }
    }

    @Test
    public void updateCollectionTest()
    {
        // Use one shard to test shared keys in the trie
        memtableIndex = new TrieMemtableIndex(integerListIndexContext, memtable, 1);
        assertEquals(0, memtable.getAllocator().onHeap().owns());
        assertEquals(0, memtableIndex.estimatedOnHeapMemoryUsed());
        assertEquals(0, memtableIndex.estimatedOffHeapMemoryUsed());
        var trieMemoryIndex = (TrieMemoryIndex) memtableIndex.getRangeIndexes()[0];
        assertEquals(0, trieMemoryIndex.estimatedTrieValuesMemoryUsed());

        addRowWithCollection(1, 1, 2, 3); // row 1, values 1, 2, 3
        addRowWithCollection(2, 4, 5, 6); // row 2, values 4, 5, 6
        addRowWithCollection(3, 2, 6);    // row 3, values 2, 6

        // 8 total pk entries across 6 PrimaryKeys objects
        long expectedOnHeap = trieMemoryIndex.estimatedTrieValuesMemoryUsed();
        assertTrue(expectedOnHeap > 6 * PrimaryKeys.unsharedHeapSize());

        // Query values
        assertEqualsQuery(2, 1, 3);
        assertEqualsQuery(4, 2);
        assertEqualsQuery(3, 1);
        assertEqualsQuery(6, 2, 3);

        assertEquals(expectedOnHeap, trieMemoryIndex.estimatedTrieValuesMemoryUsed());

        // Update row 1 to remove 2 and 3, keep 1, add 7 and 8 (2 new single-key PrimaryKeys, 1 entry removed from map)
        updateRowWithCollection(1, List.of(1, 2, 3).iterator(), List.of(1, 7, 8).iterator());

        long afterFirstUpdate = trieMemoryIndex.estimatedTrieValuesMemoryUsed();
        assertTrue(afterFirstUpdate > 8 * PrimaryKeys.unsharedHeapSize());
        assertTrue(afterFirstUpdate < expectedOnHeap + 2 * PrimaryKeys.unsharedHeapSize());
        long mapEntryBytes = (expectedOnHeap + 2 * PrimaryKeys.unsharedHeapSize()) - afterFirstUpdate;

        // Moving row 1 from term 7 to existing single-key term 4 promotes term 4 to a multi-key map
        updateRowWithCollection(1, List.of(1, 7, 8).iterator(), List.of(1, 4, 8).iterator());

        long afterPromotion = trieMemoryIndex.estimatedTrieValuesMemoryUsed();
        assertTrue(afterPromotion > afterFirstUpdate);

        // Run additional queries to ensure values
        assertEqualsQuery(1, 1);
        assertEqualsQuery(4, 1, 2);
        assertEqualsQuery(2, 3);
        assertEqualsQuery(3);

        // Show that iteration works as expected and does not include any of the deleted terms.
        var iter = memtableIndex.iterator(makeKey(cfs.metadata(), 1), makeKey(cfs.metadata(), 3));
        assertNextEntryInIterator(iter, 1, 1);
        assertNextEntryInIterator(iter, 2, 3);
        assertNextEntryInIterator(iter, 4, 1, 2);
        assertNextEntryInIterator(iter, 5, 2);
        assertNextEntryInIterator(iter, 6, 2, 3);
        assertNextEntryInIterator(iter, 8, 1);
        assertFalse(iter.hasNext());

        // Round-trip removing and re-adding row 1 on promoted term 4 releases and restores the exact map entry delta.
        updateRowWithCollection(1, List.of(1, 4, 8).iterator(), List.of(1, 7, 8).iterator());
        assertEquals(afterPromotion - mapEntryBytes, trieMemoryIndex.estimatedTrieValuesMemoryUsed());
        updateRowWithCollection(1, List.of(1, 7, 8).iterator(), List.of(1, 4, 8).iterator());
        assertEquals(afterPromotion, trieMemoryIndex.estimatedTrieValuesMemoryUsed());
    }

    private void assertEqualsQuery(int value, int... partitionKeys)
    {
        // Build eq expression to search for the value
        Expression expression = new Expression(integerListIndexContext);
        expression.add(Operator.EQ, Int32Type.instance.decompose(value));
        var result = memtableIndex.search(new QueryContext(), expression, fullKeyRange());
        // Confirm the partition keys are as expected in the provided order and that we have no more results
        for (int partitionKey : partitionKeys)
            assertEquals(makeKey(cfs.metadata(), partitionKey), result.next().partitionKey());
        assertFalse(result.hasNext());
    }

    private void assertNextEntryInIterator(Iterator<Pair<ByteComparable.Preencoded, List<MemoryIndex.PkWithFrequency>>> iter, int term, int... primaryKeys)
    {
        assertTrue(iter.hasNext());
        Pair<ByteComparable.Preencoded, List<MemoryIndex.PkWithFrequency>> entry = iter.next();
        assertEquals(term, termFromComparable(entry.left));
        for (int i = 0; i < primaryKeys.length; i++)
        {
            assertFalse(entry.right.isEmpty());
            assertEquals(makeKey(cfs.metadata(), primaryKeys[i]), entry.right.get(i).pk.partitionKey());
        }
    }

    private Expression generateRandomExpression()
    {
        Expression expression = new Expression(indexContext);

        int equality = getRandom().nextIntBetween(0, 100);
        int lower = getRandom().nextIntBetween(0, 75);
        int upper = getRandom().nextIntBetween(25, 100);
        while (upper <= lower)
            upper = getRandom().nextIntBetween(0, 100);

        if (getRandom().nextBoolean())
            expression.add(Operator.EQ, Int32Type.instance.decompose(equality));
        else
        {
            boolean useLower = getRandom().nextBoolean();
            boolean useUpper = getRandom().nextBoolean();
            if (!useLower && !useUpper)
                useLower = useUpper = true;
            if (useLower)
                expression.add(getRandom().nextBoolean() ? Operator.GT : Operator.GTE, Int32Type.instance.decompose(lower));
            if (useUpper)
                expression.add(getRandom().nextBoolean() ? Operator.LT : Operator.LTE, Int32Type.instance.decompose(upper));
        }
        return expression;
    }

    private AbstractBounds<PartitionPosition> generateRandomBounds(List<DecoratedKey> keys)
    {
        PartitionPosition leftBound = getRandom().nextBoolean() ? partitioner.getMinimumToken().minKeyBound()
                                                                : keys.get(getRandom().nextIntBetween(0, keys.size() - 1)).getToken().minKeyBound();

        PartitionPosition rightBound = getRandom().nextBoolean() ? partitioner.getMinimumToken().minKeyBound()
                                                                 : keys.get(getRandom().nextIntBetween(0, keys.size() - 1)).getToken().maxKeyBound();

        AbstractBounds<PartitionPosition> keyRange;

        if (leftBound.isMinimum() && rightBound.isMinimum())
            keyRange = new Range<>(leftBound, rightBound);
        else
        {
            if (AbstractBounds.strictlyWrapsAround(leftBound, rightBound))
            {
                PartitionPosition temp = leftBound;
                leftBound = rightBound;
                rightBound = temp;
            }
            if (getRandom().nextBoolean())
                keyRange = new Bounds<>(leftBound, rightBound);
            else if (getRandom().nextBoolean())
                keyRange = new ExcludingBounds<>(leftBound, rightBound);
            else
                keyRange = new IncludingExcludingBounds<>(leftBound, rightBound);
        }
        return keyRange;
    }

    private int termFromComparable(ByteComparable comparable)
    {
        ByteSource.Peekable peekable = ByteSource.peekable(TypeUtil.termBytes(comparable));
        return Int32Type.instance.compose(Int32Type.instance.fromComparableBytes(peekable, ByteComparable.Version.OSS41));
    }

    private Map<Integer, Set<DecoratedKey>> buildTermMap()
    {
        Map<Integer, Set<DecoratedKey>> terms = new HashMap<>();

        for (int count = 0; count < 10000; count++)
        {
            int term = getRandom().nextIntBetween(0, 100);
            Set<DecoratedKey> pks;
            if (terms.containsKey(term))
                pks = terms.get(term);
            else
            {
                pks = new HashSet<>();
                terms.put(term, pks);
            }
            DecoratedKey key = makeKey(cfs.metadata(), getRandom().nextIntBetween(0, 20000));
            while (pks.contains(key))
                key = makeKey(cfs.metadata(), getRandom().nextIntBetween(0, 20000));
            pks.add(key);
        }
        return terms;
    }

    private void addRow(int pk, int value)
    {
        DecoratedKey key = makeKey(cfs.metadata(), pk);
        memtableIndex.index(key,
                            Clustering.EMPTY,
                            Int32Type.instance.decompose(value),
                            cfs.getCurrentMemtable(),
                            new OpOrder().start());
        keyMap.put(key, pk);
    }

    private void addRowWithCollection(int pk, Integer... value)
    {
        for (Integer v : value)
            addRow(pk, v);
    }

    private void updateRowWithCollection(int pk, Iterator<Integer> oldValues, Iterator<Integer> newValues)
    {
        DecoratedKey key = makeKey(cfs.metadata(), pk);
        memtableIndex.update(key,
                             Clustering.EMPTY,
                             Iterators.transform(oldValues, Int32Type.instance::decompose),
                             Iterators.transform(newValues, Int32Type.instance::decompose),
                             cfs.getCurrentMemtable(),
                             new OpOrder().start());
    }

    private DecoratedKey makeKey(TableMetadata table, Integer partitionKey)
    {
        ByteBuffer key = table.partitionKeyType.fromString(partitionKey.toString());
        return table.partitioner.decorateKey(key);
    }
}
