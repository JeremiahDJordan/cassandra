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

import com.google.common.util.concurrent.Uninterruptibles;

import org.junit.Test;

import org.apache.cassandra.simulator.ClusterSimulation;
import org.apache.cassandra.simulator.Simulation;
import org.apache.cassandra.simulator.SimulationException;
import org.apache.cassandra.simulator.SimulationRunner;

import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class SimulationRunnerTest
{
    @Test
    public void testErrorOutsideSimulationFailsSeed()
    {
        ClusterSimulation.Builder<Simulation> builder = new ClusterSimulation.Builder<Simulation>()
        {
            @Override
            public ClusterSimulation<Simulation> create(long seed)
            {
                throw new UnsupportedOperationException();
            }
        };
        assertThatThrownBy(() -> new Runner.ErrorOutsideSimulation().run(builder))
            .isInstanceOf(SimulationException.class)
            .hasCauseInstanceOf(AssertionError.class);
    }

    // reaches the protected BasicCommand without inheriting SimulationRunner's @BeforeClass, which swaps the global clock
    private static class Runner extends SimulationRunner
    {
        private static class ErrorOutsideSimulation extends BasicCommand<ClusterSimulation.Builder<Simulation>>
        {
            @Override
            protected void run(long seed, ClusterSimulation.Builder<Simulation> builder)
            {
                Thread thread = new Thread(() -> { throw new AssertionError(); });
                thread.start();
                Uninterruptibles.joinUninterruptibly(thread);
            }
        }
    }
}
