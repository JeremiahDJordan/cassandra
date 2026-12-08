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

package org.apache.cassandra.simulator.test;

import org.junit.Test;

import org.apache.cassandra.simulator.RandomSource;
import org.apache.cassandra.simulator.utils.ChanceRange;
import org.apache.cassandra.simulator.utils.KindOfSequence.Decision;
import org.apache.cassandra.simulator.utils.KindOfSequence.LinkLatency;
import org.apache.cassandra.simulator.utils.KindOfSequence.NetworkDecision;
import org.apache.cassandra.simulator.utils.KindOfSequence.Period;
import org.apache.cassandra.simulator.utils.LongRange;

import static org.apache.cassandra.simulator.utils.KindOfSequence.UNIFORM_STEP;
import static org.junit.Assert.assertTrue;

public class KindOfSequenceTest
{
    private static final LongRange RANGE = new LongRange(10, 1000);
    private static final ChanceRange CHANCES = new ChanceRange(RandomSource::uniformFloat, 0.01f, 0.1f);

    @Test
    public void testUniformStepPeriodStaysInRange()
    {
        RandomSource random = new RandomSource.Default();
        Period period = UNIFORM_STEP.period(RANGE, random);
        for (int i = 0 ; i < 100000 ; ++i)
            assertInRange(period.get(random));
    }

    @Test
    public void testUniformStepLinkLatencyStaysInRange()
    {
        RandomSource random = new RandomSource.Default();
        LinkLatency latency = UNIFORM_STEP.linkLatency(2, RANGE, random);
        for (int i = 0 ; i < 100000 ; ++i)
            assertInRange(latency.get(random, 1, 2));
    }

    @Test
    public void testUniformStepDecisionStaysInRange()
    {
        RandomSource random = new ChanceChecking();
        Decision decision = UNIFORM_STEP.decision(CHANCES, random);
        for (int i = 0 ; i < 100000 ; ++i)
            decision.get(random);
    }

    @Test
    public void testUniformStepNetworkDecisionStaysInRange()
    {
        RandomSource random = new ChanceChecking();
        NetworkDecision decision = UNIFORM_STEP.networkDecision(2, CHANCES, random);
        for (int i = 0 ; i < 100000 ; ++i)
            decision.get(random, 1, 2);
    }

    private static class ChanceChecking extends RandomSource.Default
    {
        @Override
        public boolean decide(float chance)
        {
            assertTrue(chance + " is outside " + CHANCES.min + ".." + CHANCES.max, chance >= CHANCES.min && chance <= CHANCES.max);
            return super.decide(chance);
        }
    }

    private static void assertInRange(long value)
    {
        assertTrue(value + " is outside " + RANGE.min + ".." + RANGE.max, value >= RANGE.min && value <= RANGE.max);
    }
}
