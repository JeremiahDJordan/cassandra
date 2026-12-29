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
import java.util.ArrayList;
import java.util.List;
import java.util.Random;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.concurrent.ExecutorPlus;
import org.apache.cassandra.concurrent.SharedExecutorPool;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.dht.Murmur3Partitioner;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.RowKey;
import org.apache.cassandra.index.json.SortedEntries;
import org.apache.cassandra.index.json.SortedPlace;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class NearestInPartitionsTest
{
    private static final int THREADS = 8;

    private final ExecutorPlus executor = SharedExecutorPool.SHARED.newExecutor(THREADS, "request", "NearestInPartitionsTest");
    private final NodeSearches searches = new NodeSearches(executor);

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @After
    public void stopExecutor()
    {
        executor.shutdownNow();
    }

    private static List<AbstractBounds<PartitionPosition>> partitions(int count)
    {
        List<AbstractBounds<PartitionPosition>> partitions = new ArrayList<>();
        for (int i = 0; i < count; i++)
        {
            DecoratedKey key = Murmur3Partitioner.instance.decorateKey(ByteBufferUtil.bytes(i));
            partitions.add(AbstractBounds.bounds(key, true, key, true));
        }
        return partitions;
    }

    @Test
    public void testFailureAfterTheFirstRow() throws IOException
    {
        try (SortedEntries entries = new NearestInPartitions(partitions(2), null, 1, searches, (partition, after) -> {
            if (after != null)
                throw new IOException("next batch");
            return SortedEntries.of(List.of(new SortedPlace(SortedPlace.scoreKey(1), RowKey.of((DecoratedKey) partition.left))).iterator());
        }))
        {
            assertThat(entries.next()).isNotNull();
            assertThatThrownBy(entries::next).hasMessage("next batch");
        }
    }

    /**
     * More rows are asked for than are wanted, as if some of them were rejected.
     */
    @Test
    public void testAllRowsInTheirOrder() throws IOException
    {
        Random random = new Random(5);
        for (int count : new int[]{ 2, 3, 40 })
        {
            List<AbstractBounds<PartitionPosition>> partitions = partitions(count);
            TreeMap<SortedPlace, Integer> all = new TreeMap<>(SortedPlace.comparator(false));
            List<TreeMap<SortedPlace, Integer>> ofPartitions = new ArrayList<>();
            for (AbstractBounds<PartitionPosition> partition : partitions)
            {
                TreeMap<SortedPlace, Integer> places = new TreeMap<>(SortedPlace.comparator(false));
                for (int i = random.nextInt(30); i > 0; i--)
                    places.put(new SortedPlace(SortedPlace.scoreKey(random.nextInt(50)), RowKey.ofBytes((DecoratedKey) partition.left, new byte[]{ (byte) i })), i);
                ofPartitions.add(places);
                all.putAll(places);
            }
            for (int limit : new int[]{ 1, 7, 100 })
            {
                List<SortedPlace> found = new ArrayList<>();
                try (SortedEntries entries = new NearestInPartitions(partitions, null, limit, searches, (partition, after) -> {
                    TreeMap<SortedPlace, Integer> places = ofPartitions.get(partitions.indexOf(partition));
                    return SortedEntries.of((after == null ? places : places.tailMap(after, false)).keySet().iterator());
                }))
                {
                    for (SortedEntries.Entry entry = entries.next(); entry != null; entry = entries.next())
                        found.add(entry.place);
                }
                assertThat(found).as("%d partitions, limit %d", count, limit).isEqualTo(new ArrayList<>(all.keySet()));
            }
        }
    }

    /**
     * The rows of the others alone would be a wrong answer.
     */
    @Test
    public void testPartitionThatFails()
    {
        List<AbstractBounds<PartitionPosition>> partitions = partitions(20);
        for (int failing : new int[]{ 0, 7, 19 })
        {
            NearestInPartitions entries = new NearestInPartitions(partitions, null, 10, searches, (partition, after) -> {
                if (partition == partitions.get(failing))
                    throw new SearchTooExpensiveException("partition " + failing);
                return SortedEntries.of(List.of(new SortedPlace(SortedPlace.scoreKey(1), RowKey.of((DecoratedKey) partition.left))).iterator());
            });
            assertThatThrownBy(entries::next).isInstanceOf(SearchTooExpensiveException.class).hasMessage("partition " + failing);
        }
    }

    /**
     * One search has half of the places at most, and only those that nobody else has or waits for.
     */
    @Test
    public void testThreadsOfASearch() throws Exception
    {
        assertThat(threads(100)).isBetween(2, 1 + THREADS / 2);
        assertThat(threads(2)).isLessThanOrEqualTo(2);
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAX_THREADS_OF_A_SEARCH, 1))
        {
            assertThat(threads(100)).isEqualTo(1);
        }
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAX_THREADS_OF_A_SEARCH, 3))
        {
            assertThat(threads(100)).isBetween(2, 3);
        }

        CountDownLatch end = new CountDownLatch(1);
        for (int i = 0; i < THREADS; i++)
        {
            searches.submitRanked(FBUtilities.getBroadcastAddressAndPort(), i, new PageLimit(Long.MAX_VALUE, 0), 1, () -> {
                try
                {
                    return end.await(1, TimeUnit.MINUTES);
                }
                catch (InterruptedException e)
                {
                    throw new AssertionError(e);
                }
            });
        }
        try
        {
            assertThat(threads(100)).isEqualTo(1);
        }
        finally
        {
            end.countDown();
        }
    }

    /**
     * @return how many threads have searched at the same time
     */
    private int threads(int partitions) throws IOException
    {
        AtomicInteger running = new AtomicInteger();
        AtomicInteger most = new AtomicInteger();
        ConcurrentHashMap<AbstractBounds<PartitionPosition>, Integer> searched = new ConcurrentHashMap<>();
        NearestInPartitions entries = new NearestInPartitions(partitions(partitions), null, 10, searches, (partition, after) -> {
            searched.merge(partition, 1, Integer::sum);
            most.accumulateAndGet(running.incrementAndGet(), Math::max);
            try
            {
                Thread.sleep(5);
            }
            catch (InterruptedException e)
            {
                throw new AssertionError(e);
            }
            running.decrementAndGet();
            return SortedEntries.of(List.<SortedPlace>of().iterator());
        });
        assertThat(entries.next()).isNull();
        assertThat(searched).hasSize(partitions).allSatisfy((partition, times) -> assertThat(times).isEqualTo(1));
        return most.get();
    }
}
