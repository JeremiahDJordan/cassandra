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
package org.apache.cassandra.service.reads;

import org.junit.Test;

import static org.assertj.core.api.Assertions.assertThat;

public class ReplicaLatencyWindowTest
{
    @Test
    public void testValuesLeaveAfterSlotsRotations()
    {
        ReplicaLatencyWindow window = new ReplicaLatencyWindow();
        for (int i = 0; i < 100; i++)
            window.update(100_000);
        window.rotate();
        for (int rotation = 1; rotation < ReplicaLatencyWindow.SLOTS; rotation++)
        {
            for (int i = 0; i < 100; i++)
                window.update(100);
            window.rotate();
            assertThat(window.snapshot(0).getValue(1.0)).isGreaterThanOrEqualTo(100_000);
        }

        for (int i = 0; i < 100; i++)
            window.update(100);
        window.rotate();
        assertThat(window.snapshot(0).size()).isEqualTo(100 * ReplicaLatencyWindow.SLOTS);
        assertThat(window.snapshot(0).getValue(1.0)).isLessThan(200);
    }

    @Test
    public void testValuesAboveTheLargestBucketAreCapped()
    {
        ReplicaLatencyWindow window = new ReplicaLatencyWindow();
        window.update(Long.MAX_VALUE);
        window.rotate();
        assertThat(window.snapshot(0).getValue(0.99)).isPositive();
        assertThat(window.snapshot(0).getMax()).isLessThan(Long.MAX_VALUE);
    }

    @Test
    public void testQuantileReduction()
    {
        ReplicaLatencyWindow window = new ReplicaLatencyWindow();
        for (int i = 0; i < 95; i++)
            window.update(1000);
        for (int i = 0; i < 5; i++)
            window.update(100_000);
        window.rotate();
        assertThat(window.snapshot(0).getValue(0.99)).isGreaterThanOrEqualTo(100_000);
        assertThat(window.snapshot(0.05).getValue(0.99)).isLessThan(1200);
        assertThat(window.snapshot(0.05).getValue(0.01)).isBetween(1000.0, 1200.0);
        assertThat(window.snapshot(1).getValue(0.04)).isBetween(1000.0, 1200.0);

        // never below half the quantile: 49.5 is in the slow 60%, 4 would be in the fast 40%
        ReplicaLatencyWindow halves = new ReplicaLatencyWindow();
        for (int i = 0; i < 40; i++)
            halves.update(1000);
        for (int i = 0; i < 60; i++)
            halves.update(100_000);
        halves.rotate();
        assertThat(halves.snapshot(0.95).getValue(0.99)).isGreaterThanOrEqualTo(100_000);
    }
}
