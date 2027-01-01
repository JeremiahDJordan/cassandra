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

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.Test;

import org.apache.cassandra.locator.InetAddressAndPort;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.data.Offset.offset;

public class SearchScoresTest
{
    private static final AtomicLong elapsed = new AtomicLong();
    /** The last byte of the address of the only node whose times count, 0 for none. */
    private static volatile int slowNode;

    /**
     * All nodes are equally fast then, however busy the host is.
     */
    public static void reset()
    {
        elapsed.set(0);
        slowNode = 0;
        SearchScores.instance = new SearchScores(elapsed::get)
        {
            @Override
            public void record(Map<InetAddressAndPort, Long> times)
            {
                Map<InetAddressAndPort, Long> counted = new HashMap<>(times);
                counted.replaceAll((node, time) -> node.addressBytes[3] == slowNode ? time : 0L);
                super.record(counted);
            }
        };
    }

    public static void setSlowNode(int node)
    {
        slowNode = node;
    }

    public static void advance(long seconds)
    {
        elapsed.addAndGet(SECONDS.toNanos(seconds));
    }

    public static long millis(long millis)
    {
        return MILLISECONDS.toNanos(millis);
    }

    /**
     * Neither a node that is faster than the others nor a difference within a millisecond makes one slow.
     */
    @Test
    public void testNodesThatAreFastEnough() throws Exception
    {
        SearchScores scores = new SearchScores(() -> 0);
        InetAddressAndPort a = InetAddressAndPort.getByName("127.0.0.1");
        InetAddressAndPort b = InetAddressAndPort.getByName("127.0.0.2");
        InetAddressAndPort c = InetAddressAndPort.getByName("127.0.0.3");
        for (int i = 0; i < 100; i++)
        {
            scores.record(Map.of(a, millis(1), b, millis(10), c, millis(12)));
            scores.record(Map.of(a, 100L, b, 200L, c, millis(1)));
        }
        assertThat(scores.of(a)).isEqualTo(1);
        assertThat(scores.of(b)).isEqualTo(1);
        assertThat(scores.of(c)).isLessThan(1.2);
    }

    @Test
    public void testChoiceWithoutARequest() throws Exception
    {
        AtomicLong clock = new AtomicLong();
        SearchScores scores = new SearchScores(clock::get);
        InetAddressAndPort node = InetAddressAndPort.getByName("127.0.0.1");
        scores.onFailure(node);
        clock.set(SECONDS.toNanos(40));
        double first = scores.of(node);
        assertThat(first).isLessThan(2);
        clock.addAndGet(millis(999));
        assertThat(scores.of(node)).isEqualTo(10);
        clock.addAndGet(millis(1));
        double next = scores.of(node);
        assertThat(next).isLessThan(first);
        assertThat(scores.of(node)).isEqualTo(10);

        // An answer without a time to compare it with.
        scores.record(Map.of(node, millis(1)));
        assertThat(scores.of(node)).isEqualTo(next);
        assertThat(scores.of(node)).isEqualTo(next);
    }

    @Test
    public void testAnswerToARequestFromBeforeTheFailure() throws Exception
    {
        AtomicLong clock = new AtomicLong();
        SearchScores scores = new SearchScores(clock::get);
        InetAddressAndPort node = InetAddressAndPort.getByName("127.0.0.1");
        InetAddressAndPort other = InetAddressAndPort.getByName("127.0.0.2");
        scores.onFailure(node);
        clock.set(millis(100));
        scores.record(Map.of(node, millis(1), other, millis(1)));
        scores.record(Map.of(node, millis(1)));
        clock.set(SECONDS.toNanos(40));
        assertThat(scores.of(node)).isLessThan(2);
        assertThat(scores.of(node)).isEqualTo(10);
        scores.record(Map.of(node, millis(1), other, millis(1)));
        assertThat(scores.of(node)).isLessThan(2);
        assertThat(scores.of(node)).isLessThan(2);
    }

    @Test
    public void testRelativeTimes() throws Exception
    {
        AtomicLong clock = new AtomicLong();
        SearchScores scores = new SearchScores(clock::get);
        InetAddressAndPort a = InetAddressAndPort.getByName("127.0.0.1");
        InetAddressAndPort b = InetAddressAndPort.getByName("127.0.0.2");
        InetAddressAndPort c = InetAddressAndPort.getByName("127.0.0.3");
        InetAddressAndPort d = InetAddressAndPort.getByName("127.0.0.4");
        scores.record(Map.of(a, millis(100)));
        assertThat(scores.of(a)).isEqualTo(1);
        scores.record(Map.of(a, millis(1), b, millis(2), c, millis(8), d, millis(100)));
        assertThat(scores.of(a)).isEqualTo(1);
        assertThat(scores.of(b)).isEqualTo(1);
        assertThat(scores.of(c)).isCloseTo(1.3, offset(0.001));
        assertThat(scores.of(d)).isCloseTo(1.9, offset(0.001));
        scores.onFailure(b);
        clock.set(SECONDS.toNanos(10));
        assertThat(scores.of(b)).isEqualTo(5.5);
        scores.record(Map.of(c, millis(1), d, millis(1)));
        assertThat(scores.of(d)).isCloseTo(1.405, offset(0.001));
        clock.set(SECONDS.toNanos(40));
        assertThat(scores.of(b)).isLessThan(2);
    }
}
