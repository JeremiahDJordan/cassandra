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

package org.apache.cassandra.service;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.net.ResourceLimits;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.reads.thresholds.CoordinatorWarnings;
import org.apache.cassandra.service.reads.thresholds.WarningsSnapshot;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.Clock;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.concurrent.Future;
import org.apache.cassandra.utils.concurrent.SignallableCondition;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

public class AsyncRequestTest
{
    private final ResourceLimits.Limit inFlight = new ResourceLimits.Concurrent(10);
    private final AtomicInteger resolved = new AtomicInteger();
    private final AtomicInteger speculated = new AtomicInteger();
    // of the requests started after it is set
    private long speculateAfterNanos = Long.MAX_VALUE;
    private Runnable onResolve = () -> {};

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Before
    public void initWarnings()
    {
        CoordinatorWarnings.init();
        ClientWarn.instance.captureWarnings();
    }

    @After
    public void resetWarnings()
    {
        CoordinatorWarnings.reset();
        ClientWarn.instance.resetWarnings();
        await().atMost(30, TimeUnit.SECONDS).untilAsserted(() -> assertThat(inFlight.using()).isZero());
    }

    @Test
    public void testCompletesOnThreadOfLastResponse()
    {
        TestPart first = new TestPart();
        TestPart second = new TestPart();
        Future<String> result = start(true, TimeUnit.MINUTES.toNanos(1), first, second);

        second.decide(false);
        assertThat(result.isDone()).isFalse();
        first.decide(false);
        assertThat(result.getNow()).isEqualTo("resolved on " + Thread.currentThread().getName());
        assertThat(resolved).hasValue(1);
    }

    @Test
    public void testDecidedBeforeStart()
    {
        TestPart part = new TestPart();
        part.decide(false);
        // the request thread may block
        assertThat(start(false, TimeUnit.MINUTES.toNanos(1), part).getNow()).isEqualTo("resolved on " + Thread.currentThread().getName());
    }

    @Test
    public void testFailureDoesNotWaitForLaterParts()
    {
        TestPart first = new TestPart();
        TestPart second = new TestPart();
        Future<String> result = start(true, TimeUnit.MINUTES.toNanos(1), first, second);

        first.decide(true);
        assertThat(result.getNow()).isEqualTo("failed part 0");
        assertThat(inFlight.using()).isZero();
    }

    @Test
    public void testFailureWaitsForEarlierParts()
    {
        TestPart first = new TestPart();
        TestPart second = new TestPart();
        Future<String> result = start(true, TimeUnit.MINUTES.toNanos(1), first, second);

        second.decide(true);
        assertThat(result.isDone()).isFalse();
        first.decide(false);
        assertThat(result.getNow()).isEqualTo("failed part 1");
    }

    @Test
    public void testDeadline() throws Throwable
    {
        Future<String> result = start(true, TimeUnit.MILLISECONDS.toNanos(50), new TestPart(), new TestPart());
        assertThat(result.get(30, TimeUnit.SECONDS)).isEqualTo("failed part 0");
        assertThat(resolved).hasValue(1);
    }

    @Test
    public void testResultThatTakesLongIsMadeByRequestExecutor() throws Throwable
    {
        TestPart part = new TestPart();
        Future<String> result = start(false, TimeUnit.MINUTES.toNanos(1), part);
        part.decide(false);
        assertThat(result.get(30, TimeUnit.SECONDS)).startsWith("resolved on ").contains("Native-Transport-Requests");
        // with the client warnings of the thread that started the request
        assertThat(ClientWarn.instance.getWarnings()).containsExactly("resolved");
    }

    @Test
    public void testSpeculatesOnceBeforeDeadline() throws Throwable
    {
        speculateAfterNanos = TimeUnit.MILLISECONDS.toNanos(20);
        Future<String> result = start(true, TimeUnit.SECONDS.toNanos(1), new TestPart());
        assertThat(result.get(30, TimeUnit.SECONDS)).isEqualTo("failed part 0");
        assertThat(speculated).hasValue(1);
    }

    @Test
    public void testDoesNotSpeculateAfterDeadline()
    {
        speculateAfterNanos = -2;
        assertThat(start(true, -1, new TestPart()).getNow()).isEqualTo("failed part 0");
        assertThat(speculated).hasValue(0);
    }

    @Test
    public void testCancelHasNoEffect() throws Throwable
    {
        // the first completes on this thread, and the second on the request executor
        for (boolean isReady : new boolean[]{ true, false })
        {
            TestPart part = new TestPart();
            Future<String> result = start(isReady, TimeUnit.MINUTES.toNanos(1), part);
            assertThat(result.isCancellable()).isFalse();
            assertThat(result.cancel(true)).isFalse();
            assertThat(inFlight.using()).isOne();
            part.decide(false);
            assertThat(result.get(30, TimeUnit.SECONDS)).startsWith("resolved on ");
        }
    }

    @Test
    public void testWarningsStayWithTheirRequest()
    {
        ReadCommand firstRead = read(1);
        ReadCommand secondRead = read(2);
        ReadCommand nextRead = read(3);
        List<Object> seen = new ArrayList<>();
        onResolve = () -> seen.add(CoordinatorWarnings.capture().keySet());

        // each request takes the warnings that this thread has when it is created
        warn(firstRead);
        TestPart first = new TestPart();
        start(true, TimeUnit.MINUTES.toNanos(1), first);
        warn(secondRead);
        TestPart second = new TestPart();
        start(true, TimeUnit.MINUTES.toNanos(1), second);
        warn(nextRead);

        // this thread completes both, and then goes on with its own warnings
        second.decide(false);
        first.decide(false);
        assertThat(seen).containsExactly(Collections.singleton(secondRead), Collections.singleton(firstRead));
        assertThat(CoordinatorWarnings.capture()).containsOnlyKeys(nextRead);
    }

    private static ReadCommand read(int key)
    {
        TableMetadata table = TableMetadata.builder("ks", "t").addPartitionKeyColumn("k", Int32Type.instance).build();
        return SinglePartitionReadCommand.fullPartitionRead(table, 0, table.partitioner.decorateKey(ByteBufferUtil.bytes(key)));
    }

    private static void warn(ReadCommand command)
    {
        WarningsSnapshot.Counter none = WarningsSnapshot.Counter.create(Collections.emptySet(), new AtomicLong());
        WarningsSnapshot.Counter one = WarningsSnapshot.Counter.create(Collections.singleton(FBUtilities.getBroadcastAddressAndPort()), new AtomicLong(1));
        WarningsSnapshot.Warnings noWarnings = WarningsSnapshot.Warnings.create(none, none);
        CoordinatorWarnings.update(command, WarningsSnapshot.create(WarningsSnapshot.Warnings.create(one, none), noWarnings, noWarnings, noWarnings));
    }

    private Future<String> start(boolean isReady, long timeoutNanos, TestPart... parts)
    {
        List<TestPart> waitedFor = new ArrayList<>(Arrays.asList(parts));
        assertThat(inFlight.tryAllocate(parts.length)).isTrue();
        long now = Clock.Global.nanoTime();
        long speculationTime = speculateAfterNanos == Long.MAX_VALUE ? AsyncRequest.NO_SPECULATION : now + speculateAfterNanos;
        Runnable resolving = onResolve;
        AsyncRequest<String> request = new AsyncRequest<String>(waitedFor, now + timeoutNanos, inFlight)
        {
            {
                speculateAtNanos = speculationTime;
            }

            @Override
            protected void speculate()
            {
                speculated.incrementAndGet();
            }

            @Override
            protected boolean isReady()
            {
                return isReady;
            }

            @Override
            protected Object resolve()
            {
                resolved.incrementAndGet();
                resolving.run();
                for (int i = 0; i < parts.length; i++)
                {
                    if (parts[i].hasFailed())
                        throw new IllegalStateException("part " + i);
                }
                ClientWarn.instance.warn("resolved");
                return Thread.currentThread().getName();
            }
        };
        Future<String> result = AsyncRequest.map(request, name -> "resolved on " + name);
        request.start(failure -> "failed " + failure.getMessage());
        return result;
    }

    private static class TestPart implements AsyncRequest.Part
    {
        private final SignallableCondition condition = new SignallableCondition();
        private volatile boolean failed;

        private void decide(boolean fails)
        {
            failed = fails;
            condition.signalAll();
        }

        @Override
        public boolean whenDecided(Runnable task)
        {
            return condition.whenSignalled(task);
        }

        @Override
        public boolean hasFailed()
        {
            return failed || condition.isExpired();
        }

        @Override
        public void expire()
        {
            condition.expire();
        }
    }
}
