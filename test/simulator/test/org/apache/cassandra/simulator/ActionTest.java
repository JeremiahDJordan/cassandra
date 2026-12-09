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

package org.apache.cassandra.simulator;

import org.junit.Assert;
import org.junit.Test;

import org.apache.cassandra.simulator.systems.SimulatedTime;
import org.apache.cassandra.simulator.utils.LongRange;

import static java.util.concurrent.TimeUnit.MILLISECONDS;
import static java.util.concurrent.TimeUnit.NANOSECONDS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.apache.cassandra.simulator.Action.Modifiers.START_TIMEOUT_TASK;
import static org.apache.cassandra.simulator.utils.KindOfSequence.UNIFORM;

public class ActionTest
{
    @Test
    public void testScheduleDelayDoesNotOverflowDeadline()
    {
        RandomSource random = new RandomSource.Default();
        random.reset(0);
        SimulatedTime time = new SimulatedTime(1, random, 1577836800000L, new LongRange(1, 100, MILLISECONDS, NANOSECONDS),
                                               UNIFORM, UNIFORM.period(new LongRange(10L, 60L, SECONDS, NANOSECONDS), random), (kind, value) -> {});
        Action action = new Action("timeout", START_TIMEOUT_TASK)
        {
            protected ActionList performSimple()
            {
                return ActionList.empty();
            }
        };
        action.setDeadline(time, Long.MAX_VALUE);
        action.setScheduler(new RunnableActionScheduler.Immediate());
        action.schedule(time, new AlwaysDeliverNetworkScheduler(time));
        Assert.assertEquals(Long.MAX_VALUE, action.deadline());
    }
}
