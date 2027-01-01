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

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.function.Supplier;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.index.json.text.SearchLimit;
import org.apache.cassandra.index.json.text.SearchSteps;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.utils.FBUtilities;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.utils.MonotonicClock.Global.approxTime;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class PageLimitTest
{
    private long timeout;
    private long readTimeout;

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void saveTimeout()
    {
        timeout = DatabaseDescriptor.getRangeRpcTimeout(MILLISECONDS);
        readTimeout = DatabaseDescriptor.getReadRpcTimeout(MILLISECONDS);
    }

    @After
    public void restoreTimeout()
    {
        DatabaseDescriptor.setRangeRpcTimeout(timeout);
        DatabaseDescriptor.setReadRpcTimeout(readTimeout);
    }

    private static void assertLimit(long steps)
    {
        new PageLimit(Long.MAX_VALUE, steps - 1).spend(1);
        assertThatThrownBy(() -> new PageLimit(Long.MAX_VALUE, steps).spend(1)).isInstanceOf(SearchTooExpensiveException.class);
    }

    @Test
    public void testDefaultFollowsTheTimeout()
    {
        DatabaseDescriptor.setRangeRpcTimeout(12_000);
        long full = PageLimit.maxSteps();
        DatabaseDescriptor.setRangeRpcTimeout(1_500);
        assertThat(PageLimit.maxSteps()).isEqualTo(full / 8);
        assertLimit(full / 8);
    }

    /**
     * A read of a page without an order can end after the time of a single read.
     */
    @Test
    public void testReadWithoutAnOrderHasTheShorterTimeout()
    {
        DatabaseDescriptor.setRangeRpcTimeout(12_000);
        long full = PageLimit.maxSteps();
        for (int timeout : new int[]{ 1_500, 12_000, 24_000 })
        {
            DatabaseDescriptor.setReadRpcTimeout(timeout);
            PageLimit limit = PageLimit.ofSteps(-1, 0, 0);
            for (long left = timeout < 12_000 ? full / 8 : full; left > 0; left -= Integer.MAX_VALUE)
                limit.spend((int) Math.min(left, Integer.MAX_VALUE));
            assertThatThrownBy(() -> limit.spend(1)).isInstanceOf(SearchTooExpensiveException.class).hasMessageContaining("pattern_paths");
            assertLimit(full);
        }
    }

    /**
     * A search with a part of its steps is refused before its time is over, so that a client learns why. One with fewer steps has only been slow, and one that has
     * run for less than half of the time has waited.
     */
    @Test
    public void testLateSearch()
    {
        DatabaseDescriptor.setRangeRpcTimeout(100_000);
        DatabaseDescriptor.setReadRpcTimeout(50_000);
        long now = approxTime.now();
        // with and without an order, of 26,666,666,666 and half as many steps
        assertLate(() -> new PageLimit(now + SECONDS.toNanos(15), now - SECONDS.toNanos(85), 0), 533_333_333);
        assertLate(() -> PageLimit.ofSteps(now - SECONDS.toNanos(45), now - SECONDS.toNanos(45), SECONDS.toNanos(50)), 266_666_666);
        // it has less time, or has waited and then run for more than half of it
        assertLate(() -> PageLimit.ofSteps(now - SECONDS.toNanos(9), now - SECONDS.toNanos(9), SECONDS.toNanos(10)), 266_666_666);
        assertLate(() -> new PageLimit(now + SECONDS.toNanos(5), now - SECONDS.toNanos(55), 0), 533_333_333);
        assertLate(() -> PageLimit.ofSteps(now - SECONDS.toNanos(45), now - SECONDS.toNanos(30), SECONDS.toNanos(50)), 266_666_666);

        for (PageLimit notLate : new PageLimit[]{ new PageLimit(now + SECONDS.toNanos(60), now - SECONDS.toNanos(40), 0),
                                                  PageLimit.ofSteps(now - SECONDS.toNanos(10), now - SECONDS.toNanos(10), SECONDS.toNanos(50)),
                                                  new PageLimit(now + SECONDS.toNanos(5), now - SECONDS.toNanos(40), 0),
                                                  PageLimit.ofSteps(now - SECONDS.toNanos(45), now - SECONDS.toNanos(15), SECONDS.toNanos(50)),
                                                  new PageLimit(Long.MAX_VALUE, 0), PageLimit.ofSteps(-1, now, 0) })
            notLate.spend(1_000_000_000);
        assertThatThrownBy(() -> new PageLimit(now - SECONDS.toNanos(1), 0).spend(1_000_000_000)).isInstanceOf(AbortedOperationException.class);
    }

    private static void assertLate(Supplier<PageLimit> limit, int steps)
    {
        limit.get().spend(steps);
        assertThatThrownBy(() -> limit.get().spend(steps + 1)).isInstanceOf(SearchTooExpensiveException.class);
    }

    @Test
    public void testSettingInsteadOfTheDefault()
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 1_000))
        {
            assertLimit(1_000);
        }
    }

    /**
     * Of a text that has more words than an int has steps for.
     */
    @Test
    public void testStepsOfManyWords()
    {
        PageLimit work = new PageLimit(Long.MAX_VALUE, 0);
        for (int words : new int[]{ 7_200_000, 20_000_000, Integer.MAX_VALUE })
        {
            long before = work.usedSteps();
            try
            {
                work.spend(SearchSteps.wordsRead(words));
            }
            catch (SearchTooExpensiveException e)
            {
                // counted all the same
            }
            assertThat(work.usedSteps() - before).as("%d words", words).isGreaterThan(2_000_000_000L);
        }
    }

    @Test
    public void testMemoryOfAFilter()
    {
        Object segment = new Object();
        Object part = new Object();
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAX_MEMORY_OF_FILTERS, "64MiB"))
        {
            int queries = DatabaseDescriptor.getConcurrentReaders() + FBUtilities.getAvailableProcessors();
            int most = (64 << 20) / queries;
            PageLimit work = new PageLimit(Long.MAX_VALUE, 0);
            // the same part of the filter is searched again in the same segment
            for (int bytes : new int[]{ 1, most / 2, most / 2, 5 })
                work.hold(segment, part, bytes);
            work.withCheck(() -> {}).hold(segment, new Object(), most / 4);
            work.hold(new Object(), part, most / 8);
            assertThatThrownBy(() -> work.hold(new Object(), part, most / 4)).isInstanceOf(SearchTooExpensiveException.class)
                                                                             .hasMessageContaining("cassandra.index.json.max_memory_of_filters");
            // others have as much
            new PageLimit(Long.MAX_VALUE, 0).hold(segment, part, most);
        }
    }

    @Test
    public void testMemoryThatAFilterCanDoWithout()
    {
        Object part = new Object();
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAX_MEMORY_OF_FILTERS, "64MiB"))
        {
            int most = (64 << 20) / (DatabaseDescriptor.getConcurrentReaders() + FBUtilities.getAvailableProcessors());
            Object segment = new Object();
            SearchLimit work = new PageLimit(Long.MAX_VALUE, 0).withCheck(() -> {});
            assertThat(work.tryHold(segment, part, most / 2)).isTrue();
            assertThat(work.tryHold(new Object(), part, most)).isFalse();
            // that didn't count
            assertThat(work.tryHold(new Object(), part, most / 4)).isTrue();
            assertThat(work.tryHold(segment, part, most / 4)).isTrue();
            work.release(segment);
            assertThat(work.tryHold(segment, part, most / 2)).isTrue();
        }
    }

    @Test
    public void testSegmentsThatAFilterHasFinished()
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAX_MEMORY_OF_FILTERS, "64MiB"))
        {
            int most = (64 << 20) / (DatabaseDescriptor.getConcurrentReaders() + FBUtilities.getAvailableProcessors());
            PageLimit work = new PageLimit(Long.MAX_VALUE, 0);
            SearchLimit checked = work.withCheck(() -> {});
            Object open = new Object();
            checked.hold(open, new Object(), most / 8);
            for (int i = 0; i < 20; i++)
            {
                Object segment = new Object();
                checked.hold(segment, new Object(), most / 4);
                checked.hold(segment, new Object(), most / 4);
                checked.release(segment);
                checked.release(segment);
            }
            // the first one still counts
            assertThatThrownBy(() -> checked.hold(new Object(), new Object(), most)).isInstanceOf(SearchTooExpensiveException.class);
        }
    }

    @Test
    public void testPartsThatCanBeClosed() throws Exception
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_MAX_MEMORY_OF_FILTERS, "64MiB"))
        {
            int most = (64 << 20) / (DatabaseDescriptor.getConcurrentReaders() + FBUtilities.getAvailableProcessors());
            SearchLimit work = new PageLimit(Long.MAX_VALUE, 0).withCheck(() -> {});
            List<Integer> closed = new ArrayList<>();
            Object staysOpen = new Object();
            work.hold(staysOpen, new Object(), most / 4);
            Object[] segments = new Object[10];
            Object part = new Object();
            for (int i = 0; i < segments.length; i++)
            {
                int segment = i;
                segments[i] = new Object();
                work.hold(segments[i], part, most / 3);
                work.setClose(segments[i], part, () -> closed.add(segment));
            }
            // two fit beside the one that can't be closed
            assertThat(closed).containsExactly(0, 1, 2, 3, 4, 5, 6, 7);
            // one that was closed can be opened again
            work.hold(segments[0], part, most / 3);
            assertThat(closed).endsWith(8, 9);

            // a thread doesn't close what another one reads
            work.setClose(segments[0], part, () -> closed.add(0));
            closed.clear();
            CompletableFuture.runAsync(() -> assertThatThrownBy(() -> work.hold(new Object(), part, most / 2))
                                             .isInstanceOf(FilterTooLargeException.class)).get();
            assertThat(closed).isEmpty();
            // nor does one that was released count, or one that didn't fit
            work.release(segments[0]);
            work.hold(new Object(), part, most / 2);
            assertThat(closed).isEmpty();
        }
    }

    /**
     * Two questions for the statistics at the same time leave steps for the search. This ends its counts only with all of them, as it can't do without.
     */
    @Test
    public void testLimitOfCounts()
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 1_000_000))
        {
            long used = 0;
            for (int request = 0; request < 2; request++)
            {
                PageLimit work = PageLimit.ofStatistics(Long.MAX_VALUE, 0);
                // the walk has its own limit
                assertThat(work.spendOnWords(100_000, 1)).isTrue();
                while (work.spendOnCounts(1000))
                    assertThat(work.usedSteps()).isLessThan(500_000);
                assertThat(work.usedSteps()).isGreaterThan(400_000);
                used += work.usedSteps();
            }
            new PageLimit(Long.MAX_VALUE, used).spend(100_000);
            assertThat(new PageLimit(Long.MAX_VALUE, 0).spendOnCounts(900_000)).isTrue();
        }
    }

    /**
     * A search that looks for more rows than it needs, as other searches need them, doesn't fail by that.
     */
    @Test
    public void testLimitOfKeptRows()
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 1_600_000))
        {
            PageLimit work = new PageLimit(Long.MAX_VALUE, 0);
            assertThat(work.spendOnKeptRows(Integer.MAX_VALUE + 1L)).isFalse();
            assertThat(work.usedSteps()).isZero();
            work = new PageLimit(Long.MAX_VALUE, 0);
            assertThat(work.spendOnKeptRows(60_000)).isTrue();
            assertThat(work.spendOnKeptRows(60_000)).isFalse();
            assertThat(work.usedSteps()).isEqualTo(60_000);
            assertThat(work.spendOnKeptRows(40_000)).isTrue();

            // little is left
            work = new PageLimit(Long.MAX_VALUE, 1_500_000);
            assertThat(work.spendOnKeptRows(60_000)).isFalse();
            work.spend(100_000);
        }
    }

    /**
     * The rows that are read count for the page alone, as their number depends on its size.
     */
    @Test
    public void testLimitOfOtherWords()
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 1_000_000))
        {
            assertThat(PageLimit.maxOtherWords()).isEqualTo(5);
            PageLimit work = PageLimit.ofOtherWords(Long.MAX_VALUE, 500_000, 1000);
            SearchLimit checked = work.withCheck(() -> {});
            assertThat(checked.maxOpenLists()).isEqualTo(1000);
            work.spendOnRows(400_000);
            for (int i = 0; i < 20; i++)
            {
                checked.spend(10_000);
                checked.giveBack(10_000, 0, 0, 0);
            }
            checked.spend(10_000);
            assertThatThrownBy(() -> checked.spend(1)).isInstanceOf(SearchTooExpensiveException.class);
            assertThatThrownBy(() -> PageLimit.ofOtherWords(Long.MAX_VALUE, 999_999, 1000).spend(2)).isInstanceOf(SearchTooExpensiveException.class);
            assertThatThrownBy(() -> PageLimit.ofOtherWords(Long.MAX_VALUE, 999_999, 1000).spendOnRows(2)).isInstanceOf(SearchTooExpensiveException.class);
        }
    }

    /**
     * What a read has spent before it begins again doesn't count, with none of the limits.
     */
    @Test
    public void testStepsGivenBack()
    {
        try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 3000))
        {
            PageLimit work = PageLimit.ofStatistics(Long.MAX_VALUE, 0);
            SearchLimit checked = work.withCheck(() -> {});
            for (int i = 0; i < 20; i++)
            {
                assertThat(checked.spendOnWords(300, 1)).isTrue();
                assertThat(checked.spendOnCounts(1000)).isTrue();
                checked.giveBack(1300, 300, 1000, 1);
            }
            assertThat(work.usedSteps()).isZero();
        }
    }
}
