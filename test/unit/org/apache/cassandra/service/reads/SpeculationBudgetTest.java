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

import java.net.UnknownHostException;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.locator.InetAddressAndPort;

import static org.apache.cassandra.service.reads.SpeculationBudget.Permit.AROUND_SLOW_REPLICA;
import static org.apache.cassandra.service.reads.SpeculationBudget.Permit.REFUSED;
import static org.apache.cassandra.service.reads.SpeculationBudget.Permit.WITHIN_LIMIT;
import static org.assertj.core.api.Assertions.assertThat;

public class SpeculationBudgetTest
{
    @BeforeClass
    public static void setUpClass() throws UnknownHostException
    {
        DatabaseDescriptor.daemonInitialization();
        EP1 = InetAddressAndPort.getByName("127.0.0.1");
        EP2 = InetAddressAndPort.getByName("127.0.0.2");
    }

    private static InetAddressAndPort EP1;
    private static InetAddressAndPort EP2;

    @After
    public void resetSettings()
    {
        DatabaseDescriptor.setSpeculativeRetryBudgetPercent(5);
    }

    @Test
    public void testMinimumWithFewReads()
    {
        SpeculationBudget budget = new SpeculationBudget(2);
        budget.readStarted();
        assertThat(budget.tryAcquire(null)).isEqualTo(WITHIN_LIMIT);
        assertThat(budget.tryAcquire(null)).isEqualTo(WITHIN_LIMIT);
        assertThat(budget.tryAcquire(null)).isEqualTo(REFUSED);

        budget.release(null);
        assertThat(budget.tryAcquire(null)).isEqualTo(WITHIN_LIMIT);
    }

    @Test
    public void testShareOfReadsInFlight()
    {
        SpeculationBudget budget = new SpeculationBudget(2);
        for (int i = 0; i < 200; i++)
            budget.readStarted();

        // 5% of 200
        for (int i = 0; i < 10; i++)
            assertThat(budget.tryAcquire(null)).isEqualTo(WITHIN_LIMIT);
        assertThat(budget.tryAcquire(null)).isEqualTo(REFUSED);

        DatabaseDescriptor.setSpeculativeRetryBudgetPercent(10);
        assertThat(budget.tryAcquire(null)).isEqualTo(WITHIN_LIMIT);

        for (int i = 0; i < 100; i++)
            budget.readFinished();
        // 10% of 100, and 11 in flight
        assertThat(budget.tryAcquire(null)).isEqualTo(REFUSED);
    }

    @Test
    public void testAroundSlowReplicaAboveLimit()
    {
        SpeculationBudget budget = new SpeculationBudget(4);
        for (int i = 0; i < 3; i++)
            assertThat(budget.tryAcquire(EP1)).isEqualTo(WITHIN_LIMIT);
        assertThat(budget.tryAcquire(EP2)).isEqualTo(WITHIN_LIMIT);
        // three of four in flight wait for EP1: not more than three quarters
        assertThat(budget.tryAcquire(EP1)).isEqualTo(REFUSED);
        assertThat(budget.tryAcquire(EP2)).isEqualTo(REFUSED);
        assertThat(budget.tryAcquire(null)).isEqualTo(REFUSED);

        budget.release(EP2);
        assertThat(budget.tryAcquire(EP1)).isEqualTo(WITHIN_LIMIT);
        // above the limit while more than three quarters wait for EP1
        assertThat(budget.tryAcquire(EP1)).isEqualTo(AROUND_SLOW_REPLICA);
        assertThat(budget.tryAcquire(EP1)).isEqualTo(AROUND_SLOW_REPLICA);
        assertThat(budget.tryAcquire(EP2)).isEqualTo(REFUSED);
        assertThat(budget.tryAcquire(null)).isEqualTo(REFUSED);

        for (int i = 0; i < 6; i++)
            budget.release(EP1);
        // replicas slow alike stay within the limit
        assertThat(budget.tryAcquire(EP1)).isEqualTo(WITHIN_LIMIT);
        assertThat(budget.tryAcquire(EP2)).isEqualTo(WITHIN_LIMIT);
        assertThat(budget.tryAcquire(EP1)).isEqualTo(WITHIN_LIMIT);
        assertThat(budget.tryAcquire(EP2)).isEqualTo(WITHIN_LIMIT);
        assertThat(budget.tryAcquire(EP1)).isEqualTo(REFUSED);
        assertThat(budget.tryAcquire(EP2)).isEqualTo(REFUSED);
    }
}
