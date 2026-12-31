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

import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.IntFunction;

import org.apache.cassandra.utils.ObjectSizes;
import org.assertj.core.api.Assertions;
import org.junit.Before;
import org.junit.Test;

import com.google.common.collect.Ordering;

import org.apache.cassandra.SchemaLoader;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.cql3.statements.schema.IndexTarget;
import org.apache.cassandra.db.BufferClustering;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DataRange;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.CompositeType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.index.TargetParser;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.iterators.KeyRangeIterator;
import org.apache.cassandra.index.sai.iterators.KeyRangeUnionIterator;
import org.apache.cassandra.index.sai.plan.Expression;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.TypeUtil;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.schema.CachingParams;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.IndexMetadata;
import org.apache.cassandra.schema.MockSchema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;
import org.apache.cassandra.utils.bytecomparable.ByteSourceInverse;
import org.github.jamm.MemoryMeter;
import org.github.jamm.MemoryMeter.Guess;

import static org.apache.cassandra.inject.InvokePointBuilder.newInvokePoint;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class TrieMemoryIndexTest
{
    private static final String KEYSPACE = "test_keyspace";
    private static final String TABLE = "test_table";
    private static final String PART_KEY_COL = "key";
    private static final String REG_COL = "col";
    public static final long[] EMTPY_LONG_ARRAY = {};
    private static final MemoryMeter METER = MemoryMeter.builder()
                                                        .withGuessing(Guess.INSTRUMENTATION_AND_SPECIFICATION,
                                                                      Guess.UNSAFE)
                                                        .build();

    private static DecoratedKey key = Murmur3Partitioner.instance.decorateKey(ByteBufferUtil.bytes("key"));

    private TableMetadata table;

    @Before
    public void setup()
    {
        SchemaLoader.prepareServer();
    }

    @Test
    public void iteratorShouldReturnAllValuesNumeric()
    {
        TrieMemoryIndex index = newTrieMemoryIndex(Int32Type.instance, Int32Type.instance);

        for (int row = 0; row < 100; row++)
        {
            index.add(makeKey(table, Integer.toString(row)), Clustering.EMPTY, Int32Type.instance.decompose(row / 10), allocatedBytes -> {}, allocatesBytes -> {});
        }

        var iterator = index.iterator();
        int valueCount = 0;
        while(iterator.hasNext())
        {
            var pair = iterator.next();
            int value = ByteSourceInverse.getSignedInt(TypeUtil.termBytes(pair.left));
            int idCount = 0;
            for (var pkf : pair.right)
            {
                PrimaryKey primaryKey = pkf.pk;
                int id = Int32Type.instance.compose(primaryKey.partitionKey().getKey());
                assertEquals(id/10, value);
                idCount++;
            }
            assertEquals(10, idCount);
            valueCount++;
        }
        assertEquals(10, valueCount);
    }

    /**
     * A row's document length is charged to the heap when the row gets a value to index, once whatever the updates of
     * that value, and credited back when the row loses it.
     */
    @Test
    public void testDocumentLengthHeap()
    {
        // Values without terms, so that only the document length uses heap
        TrieMemoryIndex index = new TrieMemoryIndex(newIndexContext(UTF8Type.instance, null, UTF8Type.instance, Map.of("index_analyzer", "standard")));
        DecoratedKey key = makeKey(table, "0");
        LongAdder onHeap = new LongAdder();
        index.add(key, Clustering.EMPTY, UTF8Type.instance.decompose(""), onHeap::add, allocatedBytes -> {});
        long documentLength = onHeap.sum();
        assertTrue(documentLength > 0);

        index.update(key, Clustering.EMPTY, UTF8Type.instance.decompose(""), UTF8Type.instance.decompose(" "), onHeap::add, allocatedBytes -> {}, null);
        assertEquals(documentLength, onHeap.sum());

        index.update(key, Clustering.EMPTY, UTF8Type.instance.decompose(" "), null, onHeap::add, allocatedBytes -> {}, null);
        // the hash table keeps its slot, one of 16 for 12 entries
        Assertions.assertThat(onHeap.sum()).isBetween(0L, ObjectSizes.sizeOfReferenceArray(16) / 12 + 1);

        index.update(key, Clustering.EMPTY, null, UTF8Type.instance.decompose(""), onHeap::add, allocatedBytes -> {}, null);
        assertEquals(documentLength, onHeap.sum());
    }

    private static void update(TrieMemoryIndex index, DecoratedKey key, String oldValue, String newValue)
    {
        index.update(key, Clustering.EMPTY, UTF8Type.instance.decompose(oldValue), UTF8Type.instance.decompose(newValue),
                     allocatedBytes -> {}, allocatedBytes -> {}, null);
    }

    /** Keys added to a term after an exact match read its bounds are not returned outside them. */
    @Test
    public void testExactMatchKeysAddedOutsideBounds()
    {
        IndexContext context = newIndexContext(UTF8Type.instance, UTF8Type.instance);
        TrieMemoryIndex lower = new TrieMemoryIndex(context);
        TrieMemoryIndex upper = new TrieMemoryIndex(context);
        List<DecoratedKey> keys = keysInTokenOrder(10);
        for (int i : new int[]{ 2, 3 })
            add(lower, keys.get(i), "a");
        for (int i : new int[]{ 5, 7 })
            add(upper, keys.get(i), "a");

        KeyRangeIterator union = KeyRangeUnionIterator.build(List.of(exactMatch(lower, "a"), exactMatch(upper, "a")));
        for (int i : new int[]{ 0, 6, 9 })
            add(lower, keys.get(i), "a");

        assertEquals(List.of(keys.get(2), keys.get(3), keys.get(5), keys.get(7)), partitionKeys(union));
    }

    /** The only row of a term is updated to another value while an exact match reads the term. */
    @Test
    public void testExactMatchOnTermEmptiedDuringSearch() throws Throwable
    {
        TrieMemoryIndex index = newTrieMemoryIndex(UTF8Type.instance, UTF8Type.instance);
        DecoratedKey key = makeKey(table, "0");
        add(index, key, "a");

        Injections.Hold hold = Injections.newHold("exact match")
                                         .add(newInvokePoint().onClass(TrieMemoryIndex.class).onMethod("mayHaveStaticKeys"))
                                         .build();
        Injections.inject(hold);
        try
        {
            CompletableFuture<List<DecoratedKey>> search = CompletableFuture.supplyAsync(() -> partitionKeys(exactMatch(index, "a")));
            hold.awaitHeld();
            update(index, key, "a", "b");
            hold.release();
            assertEquals(List.of(), search.get());
        }
        finally
        {
            Injections.Hold.releaseAll();
            hold.disable();
        }
    }

    /** The rows of a term are updated to another value after a range search collected the term. */
    @Test
    public void testRangeMatchOnTermEmptiedDuringSearch() throws Throwable
    {
        TrieMemoryIndex index = newTrieMemoryIndex(UTF8Type.instance, UTF8Type.instance);
        List<DecoratedKey> keys = keysInTokenOrder(4);
        add(index, keys.get(0), "a");
        add(index, keys.get(1), "a");
        add(index, keys.get(2), "b");
        add(index, keys.get(3), "b");

        List<DecoratedKey> found = rangeMatchWithUpdate(index, "a", () -> {
            update(index, keys.get(0), "a", "c");
            update(index, keys.get(1), "a", "c");
        });
        assertTrue(found.toString(), found.containsAll(keys.subList(2, 4)) && keys.containsAll(found));
        assertTrue(found.toString(), Ordering.natural().isStrictlyOrdered(found));
    }

    /** Runs a range search from the given value, with the update between collecting the terms and merging their keys. */
    private static List<DecoratedKey> rangeMatchWithUpdate(TrieMemoryIndex index, String lower, Runnable update) throws Throwable
    {
        Injections.Hold hold = Injections.newHold("range match")
                                         .add(newInvokePoint().onClass(TrieMemoryIndex.MergingKeyRangeIterator.Builder.class).onMethod("build"))
                                         .build();
        Injections.inject(hold);
        try
        {
            Expression expression = new Expression(index.indexContext).add(Operator.GTE, UTF8Type.instance.decompose(lower));
            CompletableFuture<List<DecoratedKey>> search = CompletableFuture.supplyAsync(() -> partitionKeys(index.search(expression, fullRange())));
            hold.awaitHeld();
            update.run();
            hold.release();
            return search.get();
        }
        finally
        {
            Injections.Hold.releaseAll();
            hold.disable();
        }
    }

    private static void add(TrieMemoryIndex index, DecoratedKey key, String value)
    {
        index.add(key, Clustering.EMPTY, UTF8Type.instance.decompose(value), allocatedBytes -> {}, allocatedBytes -> {});
    }

    private List<DecoratedKey> keysInTokenOrder(int count)
    {
        List<DecoratedKey> keys = new ArrayList<>(count);
        for (int i = 0; i < count; i++)
            keys.add(makeKey(table, Integer.toString(i)));
        keys.sort(Comparator.naturalOrder());
        return keys;
    }

    private static KeyRangeIterator exactMatch(TrieMemoryIndex index, String value)
    {
        Expression expression = new Expression(index.indexContext).add(Operator.EQ, UTF8Type.instance.decompose(value));
        return index.search(expression, fullRange());
    }

    private static AbstractBounds<PartitionPosition> fullRange()
    {
        return DataRange.allData(Murmur3Partitioner.instance).keyRange();
    }

    private static List<DecoratedKey> partitionKeys(KeyRangeIterator iterator)
    {
        List<DecoratedKey> keys = new ArrayList<>();
        while (iterator.hasNext())
            keys.add(iterator.next().partitionKey());
        return keys;
    }

    @Test
    public void iteratorShouldReturnAllValuesString()
    {
        TrieMemoryIndex index = newTrieMemoryIndex(UTF8Type.instance, UTF8Type.instance);

        for (int row = 0; row < 100; row++)
        {
            index.add(makeKey(table, Integer.toString(row)), Clustering.EMPTY, UTF8Type.instance.decompose(Integer.toString(row / 10)), allocatedBytes -> {}, allocatesBytes -> {});
        }

        var iterator = index.iterator();
        int valueCount = 0;
        while(iterator.hasNext())
        {
            var pair = iterator.next();
            String value = new String(ByteSourceInverse.readBytes(ByteSource.peekable(TypeUtil.termBytes(pair.left))), StandardCharsets.UTF_8);
            int idCount = 0;
            for (var pkf : pair.right)
            {
                PrimaryKey primaryKey = pkf.pk;
                String id = UTF8Type.instance.compose(primaryKey.partitionKey().getKey());
                assertEquals(Integer.toString(Integer.parseInt(id) / 10), value);
                idCount++;
            }
            assertEquals(10, idCount);
            valueCount++;
        }
        assertEquals(10, valueCount);
    }

    @Test
    public void shouldAcceptPrefixValues()
    {
        shouldAcceptPrefixValuesForType(UTF8Type.instance, i -> UTF8Type.instance.decompose(String.format("%03d", i)));
        shouldAcceptPrefixValuesForType(Int32Type.instance, Int32Type.instance::decompose);
    }

    @Test
    public void testStringRangeEstimates()
    {
        IndexContext context = newIndexContext(UTF8Type.instance, UTF8Type.instance);
        TrieMemoryIndex index = new TrieMemoryIndex(context);
        int numRows = 10000;
        String[] values = new String[numRows];
        Random random = new Random(3);

        for (int i = 0; i < numRows; i++)
        {
            values[i] = randomString(random);
            DecoratedKey pk = makeKey(table, Integer.toString(i));
            ByteBuffer value = UTF8Type.instance.decompose(values[i]);
            index.add(pk, Clustering.EMPTY, value, allocatedBytes -> {}, allocatesBytes -> {});
        }

        for (int i = 0; i < 100; i++)
        {
            String s1 = randomString(random);
            String s2 = randomString(random);
            String lower = s1.compareTo(s2) < 0 ? s1 : s2;
            String upper = s1.compareTo(s2) < 0 ? s2 : s1;

            testStringFilterEstimate(context, index, values, lower, upper);
        }
    }

    // We're not testing full UTF-8 alphabet because the estimation algorithm is not very good
    // when data are non-uniformly distributed. If we use a wider character set, there will be likely
    // huge holes between the code points, and modeling real distribution of characters used by some real
    // text (as in some existing natural language) becomes hairy very quickly.
    // I got already much worse results when using a set of {a-z, 0-9}, because of a hole between
    // encodings of letters and numbers.
    // This test is to make sure the estimation algorithm works correctly under the assumption that
    // data are distributed uniformly, so the following contiguous set of letters is good enough.
    private static final char[] CHARS = "abcdefghijklmnopqrstuvwxyz".toCharArray();

    public static String randomString(Random random)
    {
        char[] chars = new char[4 + random.nextInt(32)];
        for (int i=0; i < chars.length; i++)
            chars[i] = CHARS[random.nextInt(CHARS.length)];
        return new String(chars);
    }

    private void testStringFilterEstimate(IndexContext context, TrieMemoryIndex index, String[] allValues, String lower, String upper)
    {
        Expression expression = new Expression(context);
        expression.add(Operator.GTE, UTF8Type.instance.decompose(lower));
        expression.add(Operator.LTE, UTF8Type.instance.decompose(upper));

        long estimated = index.estimateMatchingRowsCount(expression);
        long actual = Arrays.stream(allValues).filter(t -> t.compareTo(lower) >= 0 && t.compareTo(upper) <= 0).count();
        double ratio = (double) estimated / (actual + 1);

        // the estimation is not very accurate for very narrow text ranges because the distribution of values
        // is not very uniform; we try to somehow account for that by giving more tolerance for narrower ranges
        int rangeSize = Math.abs(lower.charAt(0) - upper.charAt(0));
        double tolerance;
        switch (rangeSize)
        {
            case 0: // same first character, very narrow range
                tolerance = 20.0;
                break;
            case 1: // adjacent first characters, still a narrow range
                tolerance = 4.0;
                break;
            default: // wider range
                tolerance = 1.5;
        }

        assertTrue(String.format("Estimated %d, actual %d  (lower %s, upper %s)", estimated, actual, lower, upper),
                   ratio < tolerance && ratio > 1.0 / tolerance);
    }

    @Test
    public void testLongRangeEstimates()
    {
        // CNDB-17012 regression test
        // Why timestamps? Timestamps are encoded internally as 8 byte longs, but they are not treated
        // as numeric types by the row count estimation code so they go through a generic bytecomparable logic,
        // which had a bug.
        IndexContext context = newIndexContext(UTF8Type.instance, LongType.instance);
        TrieMemoryIndex index = new TrieMemoryIndex(context);

        // Test empty index
        testLongFilterEstimate(context, index, EMTPY_LONG_ARRAY, Long.MIN_VALUE, Long.MIN_VALUE);
        testLongFilterEstimate(context, index, EMTPY_LONG_ARRAY, Long.MIN_VALUE, Long.MAX_VALUE);
        testLongFilterEstimate(context, index, EMTPY_LONG_ARRAY, Long.MAX_VALUE, Long.MAX_VALUE);

        int numRows = 10000;
        long[] values = new long[numRows];
        Random random = new Random(1);
        for (int i = 0; i < numRows; i++)
        {
            values[i] = random.nextLong();  // it's important negative longs are also included
            DecoratedKey pk = makeKey(table, Integer.toString(i));
            ByteBuffer value = LongType.instance.decompose(values[i]);
            index.add(pk, Clustering.EMPTY, value, allocatedBytes -> {}, allocatesBytes -> {});
        }

        for (int i = 0; i < 100; i++)
        {
            long l1 = random.nextLong();
            long l2 = random.nextLong();
            long lower = Math.min(l1, l2);
            long upper = Math.max(l1, l2);
            testLongFilterEstimate(context, index, values, lower, upper);
        }

        testLongFilterEstimate(context, index, values, Long.MIN_VALUE, Long.MIN_VALUE);
        testLongFilterEstimate(context, index, values, Long.MIN_VALUE, Long.MAX_VALUE);
        testLongFilterEstimate(context, index, values, Long.MAX_VALUE, Long.MAX_VALUE);
    }

    @Test
    public void testDecimalRangeEstimatesFarApartExponents()
    {
        // The exact difference of the smallest and largest values overflows a BigInteger.
        List<BigDecimal> values = new ArrayList<>();
        values.add(new BigDecimal("1E-300000000"));
        for (int i = 1; i <= 1000; i++)
            values.add(BigDecimal.valueOf(i));
        values.add(new BigDecimal("1E+300000000"));
        TrieMemoryIndex index = newDecimalIndex(values);

        // The range covers half of the span of the values.
        assertEquals(values.size() / 2, estimateDecimalRange(index, BigDecimal.valueOf(100), new BigDecimal("5E+299999999")), 10);
    }

    private TrieMemoryIndex newDecimalIndex(List<BigDecimal> values)
    {
        TrieMemoryIndex index = new TrieMemoryIndex(newIndexContext(UTF8Type.instance, DecimalType.instance));
        for (int i = 0; i < values.size(); i++)
            index.add(makeKey(table, Integer.toString(i)), Clustering.EMPTY, DecimalType.instance.decompose(values.get(i)), allocatedBytes -> {}, allocatesBytes -> {});
        return index;
    }

    private long estimateDecimalRange(TrieMemoryIndex index, BigDecimal lower, BigDecimal upper)
    {
        Expression expression = new Expression(index.indexContext);
        expression.add(Operator.GTE, DecimalType.instance.decompose(lower));
        expression.add(Operator.LTE, DecimalType.instance.decompose(upper));
        return index.estimateMatchingRowsCount(expression);
    }

    private void testLongFilterEstimate(IndexContext context, TrieMemoryIndex index, long[] allValues, long lower, long upper)
    {
        Expression expression = new Expression(context);
        expression.add(Operator.GTE, LongType.instance.decompose(lower));
        expression.add(Operator.LTE, LongType.instance.decompose(upper));

        long estimated = index.estimateMatchingRowsCount(expression);
        long actual = Arrays.stream(allValues).filter(t -> t >= lower && t <= upper).count();

        assertTrue(String.format("Estimated %d, actual %d", estimated, actual), (double) Math.abs(estimated - actual) / (actual + 1) < 0.2);
    }

    @Test
    public void testTimestampRangeEstimates()
    {
        // CNDB-17012 regression test
        // Why timestamps? Timestamps are encoded internally as 8 byte longs, but they are not treated
        // as numeric types by the row count estimation code so they go through a generic bytecomparable logic,
        // which had a bug.
        IndexContext context = newIndexContext(UTF8Type.instance, TimestampType.instance);
        TrieMemoryIndex index = new TrieMemoryIndex(context);

        // Test empty index
        testTimestampFilterEstimate(context, index, EMTPY_LONG_ARRAY, Long.MIN_VALUE, Long.MIN_VALUE);
        testTimestampFilterEstimate(context, index, EMTPY_LONG_ARRAY, Long.MIN_VALUE, Long.MAX_VALUE);
        testTimestampFilterEstimate(context, index, EMTPY_LONG_ARRAY, Long.MAX_VALUE, Long.MAX_VALUE);

        int numRows = 10000;
        long[] values = new long[numRows];
        Random random = new Random(1);
        for (int i = 0; i < numRows; i++)
        {
            values[i] = random.nextLong();  // it's important negative longs are also included
            DecoratedKey pk = makeKey(table, Integer.toString(i));
            ByteBuffer value = TimestampType.instance.decompose(new Date(values[i]));
            index.add(pk, Clustering.EMPTY, value, allocatedBytes -> {}, allocatesBytes -> {});
        }

        for (int i = 0; i < 100; i++)
        {
            long l1 = random.nextLong();
            long l2 = random.nextLong();
            long lower = Math.min(l1, l2);
            long upper = Math.max(l1, l2);
            testTimestampFilterEstimate(context, index, values, lower, upper);
        }

        testTimestampFilterEstimate(context, index, values, Long.MIN_VALUE, Long.MIN_VALUE);
        testTimestampFilterEstimate(context, index, values, Long.MIN_VALUE, Long.MAX_VALUE);
        testTimestampFilterEstimate(context, index, values, Long.MAX_VALUE, Long.MAX_VALUE);
    }

    private void testTimestampFilterEstimate(IndexContext context, TrieMemoryIndex index, long[] allValues, long lower, long upper)
    {
        Expression expression = new Expression(context);
        expression.add(Operator.GTE, TimestampType.instance.decompose(new Date(lower)));
        expression.add(Operator.LTE, TimestampType.instance.decompose(new Date(upper)));

        long estimated = index.estimateMatchingRowsCount(expression);
        long actual = Arrays.stream(allValues).filter(t -> t >= lower && t <= upper).count();

        assertTrue(String.format("Estimated %d, actual %d", estimated, actual), (double) Math.abs(estimated - actual) / (actual + 1) < 0.2);
    }

    @Test
    public void testRangeEstimatesUnderJA()
    {
        SAIUtil.setCurrentVersion(Version.JA);
        try
        {
            int numRows = 2000;
            long[] values = new long[numRows];
            for (int i = 0; i < numRows; i++)
                values[i] = (i - 1000L) * 1000L;

            for (AbstractType<?> columnType : new AbstractType<?>[]{ LongType.instance, ReversedType.getInstance(LongType.instance) })
            {
                IndexContext context = newIndexContext(UTF8Type.instance, columnType);
                TrieMemoryIndex index = new TrieMemoryIndex(context);
                for (int i = 0; i < numRows; i++)
                    index.add(makeKey(table, Integer.toString(i)), Clustering.EMPTY, LongType.instance.decompose(values[i]), allocatedBytes -> {}, allocatedBytes -> {});

                testLongFilterEstimate(context, index, values, -500_000L, 500_000L);
                testLongFilterEstimate(context, index, values, -900_000L, 0L);
                testLongFilterEstimate(context, index, values, 0L, 900_000L);
                testLongFilterEstimate(context, index, values, Long.MIN_VALUE, Long.MAX_VALUE);
            }

            CompositeType mapEntryType = CompositeType.getInstance(UTF8Type.instance, LongType.instance);
            IndexContext entryContext = newIndexContext(UTF8Type.instance, mapEntryType);
            TrieMemoryIndex entryIndex = new TrieMemoryIndex(entryContext);
            for (int i = 0; i < 1000; i++)
                entryIndex.add(makeKey(table, Integer.toString(i)), Clustering.EMPTY, mapEntryType.decompose("k", 1000L + i), allocatedBytes -> {}, allocatedBytes -> {});

            Expression entryExpr = new Expression(entryContext);
            entryExpr.add(Operator.GTE, mapEntryType.decompose("k", 1200L));
            entryExpr.add(Operator.LTE, mapEntryType.decompose("k", 1700L));
            long estimated = entryIndex.estimateMatchingRowsCount(entryExpr);
            long actual = 501L;
            assertTrue(String.format("Estimated %d, actual %d", estimated, actual),
                       (double) Math.abs(estimated - actual) / (actual + 1) < 0.15);
        }
        finally
        {
            SAIUtil.resetCurrentVersion();
        }
    }

    private void shouldAcceptPrefixValuesForType(AbstractType<?> type, IntFunction<ByteBuffer> decompose)
    {
        final TrieMemoryIndex index = newTrieMemoryIndex(UTF8Type.instance, type);
        for (int i = 0; i < 99; ++i)
        {
            index.add(key, Clustering.EMPTY, decompose.apply(i), allocatedBytes -> {}, allocatesBytes -> {});
        }

        final var iterator = index.iterator();
        int i = 0;
        while (iterator.hasNext())
        {
            var pair = iterator.next();
            assertEquals(1, pair.right.size());

            final int rowId = i;
            final ByteComparable expectedByteComparable = TypeUtil.isLiteral(type)
                                                          ? v -> ByteSource.preencoded(decompose.apply(rowId))
                                                          : version -> type.asComparableBytes(decompose.apply(rowId), version);
            final ByteComparable actualByteComparable = pair.left;
            assertEquals("Mismatch at: " + i, 0, ByteSource.compare(expectedByteComparable.asComparableBytes(TypeUtil.BYTE_COMPARABLE_VERSION), TypeUtil.termBytes(actualByteComparable)));

            i++;
        }
        assertEquals(99, i);
    }


    @Test
    public void testReportedOnHeapMemoryMatchesMeasuredNumericIndex()
    {
        TrieMemoryIndex index = newTrieMemoryIndex(Int32Type.instance, Int32Type.instance);
        long deepSizeBefore = measuredUsedOnHeap(index);
        AtomicLong reportedOnHeap = new AtomicLong();

        int numRows = 10_000;
        for (int i = 0; i < numRows; i++)
        {
            DecoratedKey pk = makeKey(table, Integer.toString(i));
            index.add(pk, Clustering.EMPTY, Int32Type.instance.decompose(i), reportedOnHeap::addAndGet, offHeap -> {});
        }

        long actualOnHeap = measuredUsedOnHeap(index) - deepSizeBefore;
        assertHeapWithinTolerance("numeric index (10k distinct values)", reportedOnHeap.get(), actualOnHeap, 0.15);
    }

    @Test
    public void testReportedOnHeapMemoryMatchesMeasuredTextIndex()
    {
        // Non-analyzed text with 10,000 distinct values
        TrieMemoryIndex literalIndex = newTrieMemoryIndex(Int32Type.instance, UTF8Type.instance);
        long literalBefore = measuredUsedOnHeap(literalIndex);
        AtomicLong literalReported = new AtomicLong();

        int numRows = 10_000;
        for (int i = 0; i < numRows; i++)
        {
            DecoratedKey pk = makeKey(table, Integer.toString(i));
            literalIndex.add(pk, Clustering.EMPTY, UTF8Type.instance.decompose("value_" + i), literalReported::addAndGet, offHeap -> {});
        }

        long literalActual = measuredUsedOnHeap(literalIndex) - literalBefore;
        assertHeapWithinTolerance("literal text index (10k distinct values)", literalReported.get(), literalActual, 0.15);

        // Analyzed text with 10,000 distinct terms across 100 documents (100 terms per doc)
        IndexContext analyzedContext = newIndexContext(Int32Type.instance, null, UTF8Type.instance, Map.of("index_analyzer", "standard"));
        warmUpAnalyzer(analyzedContext);
        TrieMemoryIndex analyzedIndex = new TrieMemoryIndex(analyzedContext);
        long analyzedBefore = measuredUsedOnHeap(analyzedIndex);
        AtomicLong analyzedReported = new AtomicLong();

        int docs = 100;
        int termsPerDoc = 100;
        for (int d = 0; d < docs; d++)
        {
            StringBuilder sb = new StringBuilder(termsPerDoc * 12);
            for (int t = 0; t < termsPerDoc; t++)
            {
                if (t > 0)
                    sb.append(' ');
                sb.append("term").append(d).append('x').append(t);
            }
            DecoratedKey pk = makeKey(table, Integer.toString(d));
            analyzedIndex.add(pk, Clustering.EMPTY, UTF8Type.instance.decompose(sb.toString()), analyzedReported::addAndGet, offHeap -> {});
        }

        long analyzedActual = measuredUsedOnHeap(analyzedIndex) - analyzedBefore;
        assertHeapWithinTolerance("analyzed text index (10k distinct terms)", analyzedReported.get(), analyzedActual, 0.15);
    }

    @Test
    public void testUpdateAndRemovalOnHeapAccountingMatchesMeasured()
    {
        IndexContext context = newIndexContext(Int32Type.instance, null, UTF8Type.instance, Map.of("index_analyzer", "standard"));
        warmUpAnalyzer(context);
        TrieMemoryIndex index = new TrieMemoryIndex(context);
        long deepSizeBefore = measuredUsedOnHeap(index);
        AtomicLong reportedOnHeap = new AtomicLong();

        // Build a term repeated 150 times so frequency exceeds the Integer cache, plus distinct terms
        StringBuilder repeated = new StringBuilder();
        for (int i = 0; i < 150; i++)
            repeated.append("hot ");
        String hotDoc = repeated.toString();

        int numRows = 1_000;
        DecoratedKey[] pks = new DecoratedKey[numRows];
        for (int i = 0; i < numRows; i++)
        {
            pks[i] = makeKey(table, Integer.toString(i));
            ByteBuffer initial = UTF8Type.instance.decompose(hotDoc + "old" + i);
            index.add(pks[i], Clustering.EMPTY, initial, reportedOnHeap::addAndGet, offHeap -> {});
        }

        long afterAddsReported = reportedOnHeap.get();
        long afterAddsActual = measuredUsedOnHeap(index) - deepSizeBefore;
        assertHeapWithinTolerance("after initial adds", afterAddsReported, afterAddsActual, 0.15);

        // Update each row to replace old term with new term and reduce hot frequency back to 1
        for (int i = 0; i < numRows; i++)
        {
            ByteBuffer oldVal = UTF8Type.instance.decompose(hotDoc + "old" + i);
            ByteBuffer newVal = UTF8Type.instance.decompose("hot new" + i);
            index.update(pks[i], Clustering.EMPTY, oldVal, newVal, reportedOnHeap::addAndGet, offHeap -> {}, null);
        }

        long afterUpdatesReported = reportedOnHeap.get();
        long afterUpdatesActual = measuredUsedOnHeap(index) - deepSizeBefore;
        assertHeapWithinTolerance("after updates", afterUpdatesReported, afterUpdatesActual, 0.15);

        // Repeat update with the same value twice to verify updates do not leak docLengths accounting
        for (int i = 0; i < numRows; i++)
        {
            ByteBuffer sameVal = UTF8Type.instance.decompose("hot new" + i);
            index.update(pks[i], Clustering.EMPTY, sameVal, sameVal, reportedOnHeap::addAndGet, offHeap -> {}, null);
        }
        long afterFirstRepeat = reportedOnHeap.get();
        for (int i = 0; i < numRows; i++)
        {
            ByteBuffer sameVal = UTF8Type.instance.decompose("hot new" + i);
            index.update(pks[i], Clustering.EMPTY, sameVal, sameVal, reportedOnHeap::addAndGet, offHeap -> {}, null);
        }
        assertEquals("Repeated updates with unchanged terms must not leak reported heap",
                     afterFirstRepeat, reportedOnHeap.get());

        // Remove all values from every row; reported heap must stay non-negative and match retained empty structures
        for (int i = 0; i < numRows; i++)
        {
            ByteBuffer oldVal = UTF8Type.instance.decompose("hot new" + i);
            index.update(pks[i], Clustering.EMPTY, oldVal, null, reportedOnHeap::addAndGet, offHeap -> {}, null);
        }

        long afterRemovalsReported = reportedOnHeap.get();
        long afterRemovalsActual = measuredUsedOnHeap(index) - deepSizeBefore;
        assertTrue("Reported heap must not drift negative: " + afterRemovalsReported, afterRemovalsReported > 0);
        assertHeapWithinTolerance("after removals", afterRemovalsReported, afterRemovalsActual, 0.15);
    }

    @Test
    public void testClusteredTablesAccountingMatchesMeasured()
    {
        // Case A: many distinct partitions with non-empty text clustering columns
        IndexContext distinctContext = newIndexContext(Int32Type.instance, UTF8Type.instance, Int32Type.instance, Map.of());
        TrieMemoryIndex distinctIndex = new TrieMemoryIndex(distinctContext);
        long distinctBefore = measuredUsedOnHeap(distinctIndex);
        AtomicLong distinctReported = new AtomicLong();

        String clusteringPadding = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
        int distinctRows = 5_000;
        for (int i = 0; i < distinctRows; i++)
        {
            DecoratedKey pk = makeKey(table, Integer.toString(i));
            Clustering<ByteBuffer> ck = BufferClustering.make(UTF8Type.instance.decompose(clusteringPadding + i));
            distinctIndex.add(pk, ck, Int32Type.instance.decompose(i), distinctReported::addAndGet, offHeap -> {});
        }

        long distinctActual = measuredUsedOnHeap(distinctIndex) - distinctBefore;
        assertHeapWithinTolerance("clustered table (5k distinct partitions)", distinctReported.get(), distinctActual, 0.15);

        // Case B: wide partitions with many clustering rows sharing one 1 KiB DecoratedKey
        IndexContext wideContext = newIndexContext(UTF8Type.instance, Int32Type.instance, Int32Type.instance, Map.of());
        TrieMemoryIndex wideIndex = new TrieMemoryIndex(wideContext);
        long wideBefore = measuredUsedOnHeap(wideIndex);
        AtomicLong wideReported = new AtomicLong();

        StringBuilder keyPad = new StringBuilder(1024);
        for (int i = 0; i < 1000; i++)
            keyPad.append('k');
        String widePrefix = keyPad.toString();

        int partitions = 5;
        int rowsPerPartition = 1_000;
        for (int p = 0; p < partitions; p++)
        {
            DecoratedKey sharedPk = makeKey(table, widePrefix + p);
            for (int r = 0; r < rowsPerPartition; r++)
            {
                Clustering<ByteBuffer> ck = BufferClustering.make(Int32Type.instance.decompose(r));
                wideIndex.add(sharedPk, ck, Int32Type.instance.decompose(p * rowsPerPartition + r), wideReported::addAndGet, offHeap -> {});
            }
        }

        long wideActual = measuredUsedOnHeap(wideIndex) - wideBefore;
        assertHeapWithinTolerance("wide partitions (shared 1 KiB DecoratedKey)", wideReported.get(), wideActual, 0.15);
    }

    @Test
    public void testSharedAndFreshDecoratedKeyRemovalAccounting()
    {
        String keyStr = "k".repeat(1024);
        int rows = 1_000;

        // Add with one shared DecoratedKey, remove with a fresh equal DecoratedKey per row.
        IndexContext ctx1 = newIndexContext(UTF8Type.instance, Int32Type.instance, UTF8Type.instance, Map.of("index_analyzer", "standard"));
        warmUpAnalyzer(ctx1);
        TrieMemoryIndex sharedToFresh = new TrieMemoryIndex(ctx1);
        long before1 = measuredUsedOnHeap(sharedToFresh);
        AtomicLong reported1 = new AtomicLong();

        DecoratedKey sharedPk = makeKey(table, keyStr);
        for (int r = 0; r < rows; r++)
        {
            Clustering<ByteBuffer> ck = BufferClustering.make(Int32Type.instance.decompose(r));
            sharedToFresh.add(sharedPk, ck, UTF8Type.instance.decompose("alpha beta" + r), reported1::addAndGet, offHeap -> {});
        }
        assertEquals(rows, sharedToFresh.getDocLengths().size());
        for (Integer len : sharedToFresh.getDocLengths().values())
            assertEquals(Integer.valueOf(2), len);
        assertHeapWithinTolerance("shared add", reported1.get(), measuredUsedOnHeap(sharedToFresh) - before1, 0.15);

        for (int r = 0; r < rows; r++)
        {
            DecoratedKey freshPk = makeKey(table, keyStr);
            Clustering<ByteBuffer> ck = BufferClustering.make(Int32Type.instance.decompose(r));
            sharedToFresh.update(freshPk, ck, UTF8Type.instance.decompose("alpha beta" + r), null, reported1::addAndGet, offHeap -> {}, null);
        }
        assertEquals(0, sharedToFresh.getDocLengths().size());
        assertTrue("Reported heap must remain positive after shared->fresh removals: " + reported1.get(), reported1.get() > 0);
        assertHeapWithinTolerance("shared add -> fresh remove", reported1.get(), measuredUsedOnHeap(sharedToFresh) - before1, 0.15);

        // Add with a fresh equal DecoratedKey per row, remove with one shared DecoratedKey.
        IndexContext ctx2 = newIndexContext(UTF8Type.instance, Int32Type.instance, UTF8Type.instance, Map.of("index_analyzer", "standard"));
        warmUpAnalyzer(ctx2);
        TrieMemoryIndex freshToShared = new TrieMemoryIndex(ctx2);
        long before2 = measuredUsedOnHeap(freshToShared);
        AtomicLong reported2 = new AtomicLong();

        for (int r = 0; r < rows; r++)
        {
            DecoratedKey freshPk = makeKey(table, keyStr);
            Clustering<ByteBuffer> ck = BufferClustering.make(Int32Type.instance.decompose(r));
            freshToShared.add(freshPk, ck, UTF8Type.instance.decompose("alpha beta" + r), reported2::addAndGet, offHeap -> {});
        }
        assertHeapWithinTolerance("fresh add", reported2.get(), measuredUsedOnHeap(freshToShared) - before2, 0.15);

        DecoratedKey sharedRemovePk = makeKey(table, keyStr);
        for (int r = 0; r < rows; r++)
        {
            Clustering<ByteBuffer> ck = BufferClustering.make(Int32Type.instance.decompose(r));
            freshToShared.update(sharedRemovePk, ck, UTF8Type.instance.decompose("alpha beta" + r), null, reported2::addAndGet, offHeap -> {}, null);
        }
        assertEquals(0, freshToShared.getDocLengths().size());
        assertTrue("Reported heap must remain positive after fresh->shared removals: " + reported2.get(), reported2.get() > 0);
        assertHeapWithinTolerance("fresh add -> shared remove", reported2.get(), measuredUsedOnHeap(freshToShared) - before2, 0.15);
    }

    private static long measuredUsedOnHeap(TrieMemoryIndex index)
    {
        return METER.measureDeep(index) - index.unusedReservedOnHeapMemory();
    }

    private static void warmUpAnalyzer(IndexContext context)
    {
        // Initialize any lazy schema-level analyzer state on IndexContext before taking the baseline deep size.
        var analyzer = context.getAnalyzerFactory().create();
        try
        {
            analyzer.reset(UTF8Type.instance.decompose("warmup"));
            while (analyzer.hasNext())
                analyzer.next();
        }
        finally
        {
            analyzer.end();
        }
    }

    private static void assertHeapWithinTolerance(String label, long reported, long actual, double maxRelativeError)
    {
        double ratio = (double) reported / actual;
        double error = Math.abs(ratio - 1.0);
        assertTrue(String.format("%s: reported=%d B, actual=%d B (ratio=%.3f, error=%.1f%% > %.1f%%)",
                                 label, reported, actual, ratio, error * 100.0, maxRelativeError * 100.0),
                   error <= maxRelativeError);
    }

    private IndexContext newIndexContext(AbstractType<?> partitionKeyType, AbstractType<?> columnType)
    {
        return newIndexContext(partitionKeyType, null, columnType, Map.of());
    }

    private IndexContext newIndexContext(AbstractType<?> partitionKeyType,
                                         AbstractType<?> clusteringType,
                                         AbstractType<?> columnType,
                                         Map<String, String> extraOptions)
    {
        TableMetadata.Builder builder = TableMetadata.builder(KEYSPACE, TABLE)
                                                     .addPartitionKeyColumn(PART_KEY_COL, partitionKeyType);
        if (clusteringType != null)
            builder.addClusteringColumn("ck", clusteringType);
        table = builder.addRegularColumn(REG_COL, columnType)
                       .partitioner(Murmur3Partitioner.instance)
                       .caching(CachingParams.CACHE_NOTHING)
                       .build();

        Map<String, String> options = new HashMap<>(extraOptions);
        options.put(IndexTarget.CUSTOM_INDEX_OPTION_NAME, StorageAttachedIndex.class.getCanonicalName());
        options.put("target", REG_COL);

        IndexMetadata indexMetadata = IndexMetadata.fromSchemaMetadata("col_index", IndexMetadata.Kind.CUSTOM, options);
        Pair<ColumnMetadata, IndexTarget.Type> target = TargetParser.parse(table, indexMetadata);
        return new IndexContext(table.keyspace,
                                table.name,
                                table.id,
                                table.partitionKeyType,
                                table.comparator,
                                target.left,
                                target.right,
                                indexMetadata,
                                MockSchema.newCFS(table));
    }

    private TrieMemoryIndex newTrieMemoryIndex(AbstractType<?> partitionKeyType, AbstractType<?> columnType)
    {
        return new TrieMemoryIndex(newIndexContext(partitionKeyType, columnType));
    }

    DecoratedKey makeKey(TableMetadata table, Object...partitionKeys)
    {
        ByteBuffer key;
        if (TypeUtil.isComposite(table.partitionKeyType))
            key = ((CompositeType)table.partitionKeyType).decompose(partitionKeys);
        else
            key = table.partitionKeyType.fromString((String)partitionKeys[0]);
        return table.partitioner.decorateKey(key);
    }
}
