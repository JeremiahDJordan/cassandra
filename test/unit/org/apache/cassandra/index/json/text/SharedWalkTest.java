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

package org.apache.cassandra.index.json.text;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.BooleanSupplier;
import javax.annotation.Nullable;

import com.google.common.util.concurrent.Uninterruptibles;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.util.DataInputBuffer;
import org.apache.cassandra.net.MessagingService;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class SharedWalkTest
{
    private static final SearchLimit UNLIMITED = steps -> {};

    private final TextPaths paths = Texts.paths("whitespace", "a", "b");
    private final List<MemoryFiles> files = new ArrayList<>();
    private long nanosAlone;

    @BeforeClass
    public static void setUpClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void writeSegments() throws Exception
    {
        nanosAlone = SharedWalk.nanosAlone;
        SharedWalk.nanosAlone = 0;
        Random random = new Random(1);
        for (int i = 0; i < 4; i++)
        {
            TextBatch batch = new TextBatch(paths);
            for (int row = 0; row < 300; row++)
                batch.add(row, Texts.document(paths, "{\"a\": \"" + words(random, 3) + "\", \"b\": \"" + words(random, 30) + "\"}"));
            MemoryFiles ofSegment = new MemoryFiles();
            TextSegmentWriter.write(ofSegment, paths, 300, CheckedSources.of(List.of(batch), UNLIMITED), List.of(row -> row), UNLIMITED);
            files.add(ofSegment);
        }
    }

    @After
    public void resetNanos()
    {
        SharedWalk.nanosAlone = nanosAlone;
    }

    private static String words(Random random, int count)
    {
        StringBuilder words = new StringBuilder();
        for (int i = 0; i < count; i++)
        {
            for (int j = 4 + random.nextInt(4); j > 0; j--)
                words.append((char) ('a' + random.nextInt(4)));
            words.append(' ');
        }
        return words.toString();
    }

    /**
     * @return the statistics of a search of segments that nobody has searched before
     */
    private byte[] statistics(@Nullable SearchLimit limit, SearchLimit ofStatistics) throws Exception
    {
        List<TextSegment> segments = new ArrayList<>();
        try
        {
            for (MemoryFiles ofSegment : files)
                segments.add(TextSegment.open(ofSegment, paths));
            TextQuery query = paths.query("abcdab ddcabb", Map.of("a", 2f, "b", 1f), Texts.options(false, 2, false));
            PatternWords found = limit == null ? null : PatternWords.find(query, segments, limit);
            return Texts.bytes(TextStatistics.of(query, segments, found, false, ofStatistics), TextStatistics.serializer);
        }
        finally
        {
            for (TextSegment segment : segments)
                segment.close();
        }
    }

    /**
     * Counts what is spent, and has one thread that helps.
     */
    private static final class Limit implements SearchLimit
    {
        private final AtomicLong spent = new AtomicLong();
        private final AtomicInteger parts = new AtomicInteger();
        private final List<SharedWork> shared = new ArrayList<>();
        private final BooleanSupplier isWanted;
        private long mostOnWords = Long.MAX_VALUE;
        private final AtomicLong spentOnWords = new AtomicLong();
        private volatile boolean fails;
        private volatile boolean failsAlone;
        private volatile Thread helper;
        /** That the search waits for when it has asked for help, so that it can't take all segments before. */
        @Nullable
        private CountDownLatch isHelping;

        private Limit(BooleanSupplier isWanted)
        {
            this.isWanted = isWanted;
        }

        @Override
        public void spend(int steps)
        {
            spent.addAndGet(steps);
            if (fails && Thread.currentThread() == helper || failsAlone && steps > 0)
                throw new IllegalStateException("for the test");
        }

        @Override
        public boolean spendOnWords(int steps, int matching)
        {
            spend(steps);
            return spentOnWords.addAndGet(steps) <= mostOnWords;
        }

        @Override
        public void giveBack(long steps, long stepsOnWords, long stepsOnCounts, long matching)
        {
            spent.addAndGet(-steps);
            spentOnWords.addAndGet(-stepsOnWords);
        }

        @Override
        public void shareWork(SharedWork work)
        {
            shared.add(work);
            helper = new Thread(() -> {
                while (work.next(isWanted))
                    parts.incrementAndGet();
            });
            helper.start();
            if (isHelping != null)
                Uninterruptibles.awaitUninterruptibly(isHelping, 1, TimeUnit.MINUTES);
        }
    }

    @Test
    public void testStatisticsAfterSharedWalk() throws Exception
    {
        Limit alone = new Limit(() -> false);
        byte[] expected = statistics(null, alone);

        Limit limit = new Limit(() -> false);
        assertThat(statistics(limit, limit)).isEqualTo(expected);
        assertThat(limit.spent).hasValue(alone.spent.get());
        // one that begins after the end has nothing to do
        assertThat(limit.shared).hasSize(1);
        assertThat(limit.shared.get(0).next(() -> false)).isFalse();

        // neither one that fails nor one that has to leave changes the search
        Limit failing = new Limit(() -> false);
        failing.fails = true;
        assertThat(statistics(failing, failing)).isEqualTo(expected);
        assertThat(failing.spent).hasValue(alone.spent.get());
        Limit failingAlone = new Limit(() -> false);
        failingAlone.failsAlone = true;
        assertThat(statistics(failingAlone, UNLIMITED)).isEqualTo(expected);
        assertThatThrownBy(() -> statistics(failingAlone, failingAlone)).isInstanceOf(IllegalStateException.class);
        Limit leaving = new Limit(() -> true);
        assertThat(statistics(leaving, leaving)).isEqualTo(expected);
        assertThat(leaving.spent).hasValue(alone.spent.get());
        assertThat(leaving.parts).hasValue(0);
    }

    /**
     * The statistics tell that they are stopped by the same limit, and look themselves for what isn't held.
     */
    @Test
    public void testLimits() throws Exception
    {
        Limit all = new Limit(() -> false);
        byte[] expected = statistics(null, all);
        for (int part = 1; part < 4; part++)
        {
            Limit alone = new Limit(() -> false);
            alone.mostOnWords = all.spentOnWords.get() * part / 4;
            TextStatistics ofAlone = read(statistics(null, alone));
            Limit limit = new Limit(() -> false);
            limit.mostOnWords = alone.mostOnWords;
            TextStatistics helped = read(statistics(limit, limit));
            // a walk in several threads can notice the limit at another word
            assertThat(ofAlone.isStopped(1)).as("%d quarters", part).isTrue();
            assertThat(helped.isStopped(1)).as("%d quarters", part).isTrue();
        }

        int maxWords = PatternWords.maxWords;
        try
        {
            for (int most : new int[]{ 0, 1, 20, 100 })
            {
                PatternWords.maxWords = most;
                Limit limit = new Limit(() -> false);
                assertThat(statistics(limit, limit)).as("%d words", most).isEqualTo(expected);
                assertThat(limit.spent).as("%d words", most).hasValue(all.spent.get());
            }
        }
        finally
        {
            PatternWords.maxWords = maxWords;
        }
    }

    private static TextStatistics read(byte[] bytes) throws IOException
    {
        return TextStatistics.serializer.deserialize(new DataInputBuffer(bytes), MessagingService.current_version);
    }

    /**
     * The segments can be closed after the search, so it waits for a thread that still reads one.
     */
    @Test
    public void testEndWaitsForHelper() throws Exception
    {
        CountDownLatch isHelping = new CountDownLatch(1);
        CountDownLatch goesOn = new CountDownLatch(1);
        Limit limit = new Limit(() -> {
            isHelping.countDown();
            Uninterruptibles.awaitUninterruptibly(goesOn);
            return false;
        });
        limit.isHelping = isHelping;
        CompletableFuture<byte[]> search = CompletableFuture.supplyAsync(() -> {
            try
            {
                return statistics(limit, UNLIMITED);
            }
            catch (Exception e)
            {
                throw new AssertionError(e);
            }
        });
        assertThat(isHelping.await(1, TimeUnit.MINUTES)).isTrue();
        assertThatThrownBy(() -> search.get(200, TimeUnit.MILLISECONDS)).isInstanceOf(TimeoutException.class);
        goesOn.countDown();
        assertThat(search.get(1, TimeUnit.MINUTES)).isEqualTo(statistics(null, UNLIMITED));
    }
}
