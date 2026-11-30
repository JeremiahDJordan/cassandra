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

package org.apache.cassandra.index.sai.disk.vector;

import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.function.IntPredicate;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import com.google.common.collect.Lists;
import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.cql3.Operator;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.filter.ANNOptions;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SAIUtil;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.index.sai.disk.v1.SegmentBuilder;
import org.apache.cassandra.index.sai.disk.v2.RowAwarePrimaryKeyMap;
import org.apache.cassandra.index.sai.disk.v2.V2VectorIndexSearcher;
import org.apache.cassandra.index.sai.memory.MemtableIndex;
import org.apache.cassandra.index.sai.metrics.ColumnQueryMetrics;
import org.apache.cassandra.index.sai.plan.Orderer;
import org.apache.cassandra.index.sai.utils.OrderingCollector;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.inject.Injection;
import org.apache.cassandra.inject.Injections;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.CloseableIterator;

import static org.apache.cassandra.inject.ActionBuilder.newActionBuilder;
import static org.apache.cassandra.inject.InvokePointBuilder.newInvokePoint;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests the collectors that order the keys matching the WHERE clause of an ANN query in each sstable index segment and
 * memtable index.
 */
public class OrderingCollectorTest extends SAITester
{
    private static final VectorType<Float> VECTOR_TYPE = VectorType.getInstance(FloatType.instance, 2);

    private final int globalBruteForceRows = V2VectorIndexSearcher.GLOBAL_BRUTE_FORCE_ROWS;

    private String vectorIndex;

    @After
    public void restoreDefaults()
    {
        V2VectorIndexSearcher.GLOBAL_BRUTE_FORCE_ROWS = globalBruteForceRows;
        SAIUtil.resetCurrentVersion();
    }

    private void createVectorTable()
    {
        createTable("CREATE TABLE %s (pk int, ck int, vec vector<float, 2>, PRIMARY KEY (pk, ck))");
        vectorIndex = createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
    }

    private void insert(int pk, int ck, float x)
    {
        execute("INSERT INTO %s (pk, ck, vec) VALUES (?, ?, ?)", pk, ck, vector(x, 1f));
    }

    private PrimaryKey key(int pk, int ck)
    {
        var cfs = getCurrentColumnFamilyStore();
        return getIndexContext(vectorIndex).keyFactory().create(cfs.decorateKey(Int32Type.instance.decompose(pk)),
                                                                Clustering.make(Int32Type.instance.decompose(ck)));
    }

    /**
     * @return the keys of the given rows of a single partition, in primary key order
     */
    private List<PrimaryKey> keys(int pk, IntStream cks)
    {
        return cks.mapToObj(ck -> key(pk, ck)).collect(Collectors.toList());
    }

    private DecoratedKey decorate(ByteBuffer key)
    {
        return getCurrentColumnFamilyStore().decorateKey(key);
    }

    private PrimaryKey skinnyKey(DecoratedKey key)
    {
        return getIndexContext(vectorIndex).keyFactory().create(key, Clustering.EMPTY);
    }

    private Orderer orderer(float x)
    {
        return new Orderer(getIndexContext(vectorIndex), Operator.ANN, VECTOR_TYPE.decompose(Arrays.asList(x, 1f)), ANNOptions.NONE);
    }

    private List<OrderingCollector> sstableCollectors(Orderer orderer, int limit) throws Exception
    {
        List<OrderingCollector> collectors = new ArrayList<>();
        for (SSTableIndex index : getIndexContext(vectorIndex).getView())
            collectors.addAll(index.collectResultsBy(new QueryContext(), orderer, true, limit, Integer.MAX_VALUE));
        return collectors;
    }

    private OrderingCollector memtableCollector(Orderer orderer, int limit)
    {
        var memtableIndexes = getIndexContext(vectorIndex).getLiveMemtables().values();
        assertThat(memtableIndexes).hasSize(1);
        MemtableIndex index = memtableIndexes.iterator().next();
        return index.collectResultsBy(new QueryContext(), orderer, true, limit);
    }

    /**
     * @return the clustering keys of the first {@code limit} results of the collector, given the keys in batches
     */
    private static List<Integer> order(OrderingCollector collector, List<PrimaryKey> keys, int batchSize, int limit) throws Exception
    {
        for (int start = 0; start < keys.size(); start += batchSize)
        {
            int end = Math.min(start + batchSize, keys.size());
            if (!collector.add(keys.subList(start, end), end < keys.size() ? keys.get(end) : null))
                break;
        }
        List<Integer> results = new ArrayList<>();
        try (CloseableIterator<PrimaryKeyWithSortKey> iterator = collector.orderResults())
        {
            while (iterator.hasNext() && results.size() < limit)
                results.add(Int32Type.instance.compose(iterator.next().primaryKey().clustering().bufferAt(0)));
        }
        return results;
    }

    private static List<Integer> closest(IntStream cks, float x, int limit)
    {
        return cks.boxed().sorted(Comparator.comparingDouble(ck -> Math.abs(ck - x))).limit(limit).collect(Collectors.toList());
    }

    private long bruteForceNodesReranked()
    {
        var metrics = (ColumnQueryMetrics.VectorIndexMetrics) getIndexContext(vectorIndex).getColumnQueryMetrics();
        return metrics.bruteForceNodesReranked.getCount();
    }

    @Test
    public void testKeysGoToTheirSource() throws Exception
    {
        createVectorTable();
        // the first sstable has ck 0-99, the second ck 50-149, the memtable ck 100-199
        for (int ck = 0; ck < 100; ck++)
            insert(0, ck, ck);
        flush();
        for (int ck = 50; ck < 150; ck++)
            insert(0, ck, ck);
        flush();
        for (int ck = 100; ck < 200; ck++)
            insert(0, ck, ck);

        List<PrimaryKey> everyOtherKey = keys(0, IntStream.range(0, 200).filter(ck -> ck % 2 == 0));
        Orderer orderer = orderer(0);
        for (int batchSize : new int[]{ 1, 7, everyOtherKey.size() })
        {
            List<List<Integer>> sstableResults = new ArrayList<>();
            for (OrderingCollector collector : sstableCollectors(orderer, 10))
                sstableResults.add(order(collector, everyOtherKey, batchSize, Integer.MAX_VALUE));
            assertThat(sstableResults).as("batches of %d", batchSize)
                                      .containsExactlyInAnyOrder(closest(IntStream.range(0, 100).filter(ck -> ck % 2 == 0), 0, 100),
                                                                 closest(IntStream.range(50, 150).filter(ck -> ck % 2 == 0), 0, 100));
            List<Integer> memtableResults = order(memtableCollector(orderer, 10), everyOtherKey, batchSize, Integer.MAX_VALUE);
            assertThat(memtableResults).as("batches of %d", batchSize)
                                       .isEqualTo(closest(IntStream.range(100, 200).filter(ck -> ck % 2 == 0), 0, 100));
        }

        // each sstable takes no key after its last one
        List<Integer> lastKeysOfSSTables = new ArrayList<>();
        for (OrderingCollector collector : sstableCollectors(orderer, 10))
        {
            for (int ck = 0; ck < 200; ck++)
            {
                if (!collector.add(List.of(key(0, ck)), null))
                {
                    lastKeysOfSSTables.add(ck);
                    break;
                }
            }
        }
        assertThat(lastKeysOfSSTables).containsExactlyInAnyOrder(99, 149);
        OrderingCollector memtableCollector = memtableCollector(orderer, 10);
        assertThat(memtableCollector.add(keys(0, IntStream.range(190, 199)), key(0, 199))).isTrue();
        assertThat(memtableCollector.add(List.of(key(0, 199)), null)).isFalse();

        // sources that no key reaches
        for (OrderingCollector collector : sstableCollectors(orderer, 10))
        {
            assertThat(collector.add(keys(0, IntStream.range(160, 200)), null)).isFalse();
            assertThat(collector.hasKeys()).isFalse();
            assertThat(collector.orderResults().hasNext()).isFalse();
        }
        memtableCollector = memtableCollector(orderer, 10);
        assertThat(memtableCollector.add(keys(0, IntStream.range(0, 50)), null)).isTrue();
        assertThat(memtableCollector.hasKeys()).isFalse();
        assertThat(memtableCollector.orderResults().hasNext()).isFalse();
    }

    @Test
    public void testKeysAcrossBatches() throws Exception
    {
        // one sstable of odd cks in segments of 30 rows; every 5th row has no vector
        createTable("CREATE TABLE %s (pk int, ck int, vec vector<float, 2>, PRIMARY KEY (pk, ck))");
        disableCompaction();
        for (int ck = 1; ck < 400; ck += 2)
        {
            if (ck % 10 == 3)
                execute("INSERT INTO %s (pk, ck) VALUES (0, ?)", ck);
            else
                insert(0, ck, ck);
        }
        flush();
        SegmentBuilder.updateLastValidSegmentRowId(29);
        vectorIndex = createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        SegmentBuilder.updateLastValidSegmentRowId(-1);
        assertThat(getIndexContext(vectorIndex).getView().getIndexes().iterator().next().getSegments()).hasSizeGreaterThan(2);

        float x = 201.3f;
        // every key, the absent even keys only, and every third key
        for (IntPredicate fed : List.<IntPredicate>of(ck -> true, ck -> ck % 2 == 0, ck -> ck % 3 == 0))
        {
            List<PrimaryKey> keys = keys(0, IntStream.range(0, 400).filter(fed));
            List<Integer> expected = closest(IntStream.range(0, 400).filter(fed).filter(ck -> ck % 2 == 1 && ck % 10 != 3), x, 400);
            for (int bruteForceRows : new int[]{ Integer.MAX_VALUE, 0 })
            {
                V2VectorIndexSearcher.GLOBAL_BRUTE_FORCE_ROWS = bruteForceRows;
                for (int batchSize : new int[]{ 1, 7, keys.size() })
                {
                    List<Integer> results = new ArrayList<>();
                    for (OrderingCollector collector : sstableCollectors(orderer(x), 400))
                        results.addAll(order(collector, keys, batchSize, Integer.MAX_VALUE));
                    String description = String.format("%d brute force rows, batches of %d", bruteForceRows, batchSize);
                    if (bruteForceRows > 0)
                    {
                        results.sort(Comparator.comparingDouble(ck -> Math.abs(ck - x)));
                        assertThat(results).as(description).isEqualTo(expected);
                    }
                    else
                    {
                        // a graph built over existing data can leave a node unreachable
                        assertThat(results).as(description).doesNotHaveDuplicates();
                        assertThat(expected).as(description).containsAll(results);
                    }
                }
            }
        }
    }

    @Test
    public void testTokenCollisionAcrossBatches() throws Exception
    {
        for (Version version : new Version[]{ Version.EC, Version.GA })
        {
            SAIUtil.setCurrentVersion(version);
            createTable("CREATE TABLE %s (pk blob PRIMARY KEY, vec vector<float, 2>)");
            vectorIndex = createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");

            // present shares the token of absent, after it; between them and the first row is a key of another token
            ByteBuffer collision = ByteBufferUtil.bytes("key");
            ByteBuffer colliding = Util.generateMurmurCollision(collision, (byte) 1);
            DecoratedKey absent = decorate(collision);
            DecoratedKey present = decorate(colliding);
            if (absent.compareTo(present) > 0)
            {
                DecoratedKey swap = absent;
                absent = present;
                present = swap;
            }
            List<DecoratedKey> below = new ArrayList<>();
            for (int i = 0; below.size() < 2; i++)
            {
                DecoratedKey key = decorate(ByteBufferUtil.bytes(i));
                if (key.compareTo(present) < 0)
                    below.add(key);
            }
            below.sort(Comparator.naturalOrder());
            execute("INSERT INTO %s (pk, vec) VALUES (?, ?)", below.get(0).getKey(), vector(0f, 1f));
            execute("INSERT INTO %s (pk, vec) VALUES (?, ?)", present.getKey(), vector(1f, 1f));
            flush();

            // the absent key of another token finds the present key as its ceiling in the first batch
            List<OrderingCollector> collectors = sstableCollectors(orderer(1), 10);
            assertThat(collectors).hasSize(1);
            OrderingCollector collector = collectors.get(0);
            assertThat(collector.add(List.of(skinnyKey(below.get(1))), skinnyKey(absent))).isTrue();
            assertThat(collector.add(List.of(skinnyKey(absent), skinnyKey(present)), null)).isFalse();
            try (CloseableIterator<PrimaryKeyWithSortKey> iterator = collector.orderResults())
            {
                assertThat(iterator.hasNext()).isTrue();
                assertThat(iterator.next().primaryKey().partitionKey()).isEqualTo(present);
                assertThat(iterator.hasNext()).isFalse();
            }
        }
    }

    @Test
    public void testMappingReadersOpenPerBatch() throws Throwable
    {
        SAIUtil.setCurrentVersion(Version.EC);
        createVectorTable();
        for (int ck = 0; ck < 100; ck++)
            insert(0, ck, ck);
        flush();
        Injections.Counter opens = Injections.newCounter("opens")
                                             .add(newInvokePoint().onClass(RowAwarePrimaryKeyMap.RowAwarePrimaryKeyMapFactory.class)
                                                                  .onMethod("newPerSSTablePrimaryKeyMap"))
                                             .build();
        Injections.Counter closes = Injections.newCounter("closes")
                                              .add(newInvokePoint().onClass(RowAwarePrimaryKeyMap.class).onMethod("close"))
                                              .build();
        Injections.inject(opens, closes);

        OrderingCollector collector = sstableCollectors(orderer(0), 10).get(0);
        for (List<PrimaryKey> batch : Lists.partition(keys(0, IntStream.range(0, 100)), 20))
        {
            collector.add(batch, null);
            assertThat(closes.get()).isEqualTo(opens.get());
        }
        assertThat(opens.get()).isEqualTo(5);
    }

    @Test
    public void testBruteForceAndGraphSearch() throws Exception
    {
        createVectorTable();
        for (int ck = 0; ck < 1000; ck++)
            insert(0, ck, ck);
        flush();

        float x = 500.1f;
        // more and fewer keys than the collector keeps before checking whether to search the graph
        for (int keys : new int[]{ 10, 100, 128, 129, 300, 1000 })
        {
            int step = 1000 / keys;
            List<PrimaryKey> matching = keys(0, IntStream.range(0, keys).map(i -> i * step));
            List<Integer> expected = closest(IntStream.range(0, keys).map(i -> i * step), x, 10);

            for (int bruteForceRows : new int[]{ Integer.MAX_VALUE, 200, 0 })
            {
                V2VectorIndexSearcher.GLOBAL_BRUTE_FORCE_ROWS = bruteForceRows;
                long reranked = bruteForceNodesReranked();
                OrderingCollector collector = sstableCollectors(orderer(x), 10).get(0);
                assertThat(order(collector, matching, matching.size(), 10)).as("%d keys, %d brute force rows", keys, bruteForceRows)
                                                                           .isEqualTo(expected);
                if (keys > bruteForceRows)
                    assertThat(bruteForceNodesReranked()).isEqualTo(reranked);
                else if (keys == 10)
                    assertThat(bruteForceNodesReranked()).isEqualTo(reranked + keys);
            }
        }
    }

    @Test
    public void testKeysOfAWidePartitionDontSearchTheWholeGraph() throws Exception
    {
        // a partition of 1000 rows among partitions of one row
        createVectorTable();
        for (int ck = 0; ck < 1000; ck++)
            insert(0, ck, ck);
        for (int pk = 1; pk < 300; pk++)
            insert(pk, 0, 1000 + pk);
        flush();

        // every row of the wide partition matches, but not enough partitions do
        List<PrimaryKey> wideKeys = keys(0, IntStream.range(0, 1000));
        OrderingCollector collector = sstableCollectors(orderer(999.1f), 1).get(0);
        assertThat(collector.add(wideKeys.subList(0, 200), wideKeys.get(200))).isTrue();
        collector.add(wideKeys.subList(200, 1000), null);
        assertThat(firstPartition(collector)).isZero();
    }

    @Test
    public void testMemtableSelectivityCountsVectors() throws Throwable
    {
        // 600 partitions of three rows in the memtable, each with its static vector
        createTable("CREATE TABLE %s (pk int, ck int, vec vector<float, 2> static, PRIMARY KEY (pk, ck))");
        vectorIndex = createIndex("CREATE CUSTOM INDEX ON %s(vec) USING 'StorageAttachedIndex' WITH OPTIONS = {'similarity_function' : 'euclidean'}");
        for (int pk = 0; pk < 600; pk++)
        {
            execute("INSERT INTO %s (pk, vec) VALUES (?, ?)", pk, vector((float) pk, 1f));
            for (int ck = 0; ck < 3; ck++)
                execute("INSERT INTO %s (pk, ck) VALUES (?, ?)", pk, ck);
        }
        Injection selectivity = Injections.newCustom("selectivity")
                                          .add(newInvokePoint().onClass(WholeGraphSearch.class).onMethod("pays"))
                                          .add(newActionBuilder().actions().doAction(OrderingCollectorTest.class.getName() + ".recordSelectivity($3)"))
                                          .build();
        Injections.inject(selectivity);

        // every row of every other partition among the first 400 matches: half of the vectors they cover
        List<PrimaryKey> partitionKeys = IntStream.range(0, 600).mapToObj(pk -> key(pk, 0)).sorted().collect(Collectors.toList());
        List<PrimaryKey> keys = new ArrayList<>();
        for (int i = 0; i < 400; i += 2)
            keys.addAll(keys(partition(partitionKeys.get(i)), IntStream.range(0, 3)));
        memtableCollector(orderer(0), 1).add(keys, partitionKeys.get(400));
        assertThat(recordedSelectivity).isBetween(0.35, 0.65);
    }

    @Test
    public void testSSTableSelectivityCountsRowsUpToTheNextKey() throws Throwable
    {
        // one row per partition
        createVectorTable();
        for (int pk = 0; pk < 1000; pk++)
            insert(pk, 0, pk);
        flush();
        Injection selectivity = Injections.newCustom("selectivity")
                                          .add(newInvokePoint().onClass(WholeGraphSearch.class).onMethod("pays"))
                                          .add(newActionBuilder().actions().doAction(OrderingCollectorTest.class.getName() + ".recordSelectivity($3)"))
                                          .add(newActionBuilder().actions().doAction(OrderingCollectorTest.class.getName() + ".recordLookupsLeft($2)"))
                                          .build();
        Injections.inject(selectivity);

        // every other row among the first 400 matches, as do 100 keys that aren't in the sstable
        List<PrimaryKey> everyKey = IntStream.range(0, 1000).mapToObj(pk -> key(pk, 0)).sorted().collect(Collectors.toList());
        List<PrimaryKey> keys = IntStream.range(0, 200).mapToObj(i -> everyKey.get(2 * i)).collect(Collectors.toList());
        for (int pk = 1000, absent = 0; absent < 100; pk++)
        {
            PrimaryKey key = key(pk, 0);
            if (key.compareTo(everyKey.get(0)) > 0 && key.compareTo(everyKey.get(400)) < 0)
            {
                keys.add(key);
                absent++;
            }
        }
        keys.sort(Comparator.naturalOrder());
        sstableCollectors(orderer(0), 1).get(0).add(keys, everyKey.get(400));
        assertThat(recordedSelectivity).isEqualTo(0.5);
        assertThat(recordedLookupsLeft).isEqualTo(450);

        // the next key is the last row
        sstableCollectors(orderer(0), 1).get(0).add(keys, everyKey.get(999));
        assertThat(recordedLookupsLeft).isLessThan(1);
    }

    @Test
    public void testWholeGraphSearchPays()
    {
        assertThat(WholeGraphSearch.pays(128, 1000, 1, 1)).isTrue();
        // too few partitions, a large limit, a selective filter
        assertThat(WholeGraphSearch.pays(127, 1000, 1, 1)).isFalse();
        assertThat(WholeGraphSearch.pays(128, 1000, 1, 1000)).isFalse();
        assertThat(WholeGraphSearch.pays(128, 1000, 0.01, 1)).isFalse();
    }

    private static volatile double recordedLookupsLeft;

    public static void recordLookupsLeft(double lookupsLeft)
    {
        recordedLookupsLeft = lookupsLeft;
    }

    private static volatile double recordedSelectivity;

    public static void recordSelectivity(double selectivity)
    {
        recordedSelectivity = selectivity;
    }

    private static int partition(PrimaryKey key)
    {
        return Int32Type.instance.compose(key.partitionKey().getKey());
    }

    private static int firstPartition(OrderingCollector collector) throws Exception
    {
        try (CloseableIterator<PrimaryKeyWithSortKey> iterator = collector.orderResults())
        {
            return partition(iterator.next().primaryKey());
        }
    }

}
