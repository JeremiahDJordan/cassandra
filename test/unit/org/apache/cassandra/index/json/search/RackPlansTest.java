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

import java.net.UnknownHostException;
import java.util.List;
import java.util.Set;

import org.junit.After;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.RackInferringSnitch;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.service.reads.sorted.SearchScores;
import org.apache.cassandra.service.reads.sorted.SearchScoresTest;

import static org.assertj.core.api.Assertions.assertThat;

public class RackPlansTest
{
    private static final IEndpointSnitch SNITCH = new RackInferringSnitch();

    @BeforeClass
    public static void setupClass()
    {
        DatabaseDescriptor.daemonInitialization();
        DatabaseDescriptor.setDynamicUpdateInterval(1_000_000);
        DatabaseDescriptor.setEndpointSnitch(SNITCH);
        DatabaseDescriptor.setLocalDataCenter("0");
        StorageService.instance.unsafeInitialize();
    }

    @After
    public void restoreSnitch()
    {
        DatabaseDescriptor.setEndpointSnitch(SNITCH);
        SearchScoresTest.reset();
    }

    /** The address has the datacenter and the rack. */
    private static InetAddressAndPort node(int datacenter, int rack, int number)
    {
        try
        {
            return InetAddressAndPort.getByName("10." + datacenter + '.' + rack + '.' + number);
        }
        catch (UnknownHostException e)
        {
            throw new AssertionError(e);
        }
    }

    @Test
    public void testRackThatCounts()
    {
        InetAddressAndPort a = node(0, 0, 1);
        InetAddressAndPort b = node(0, 1, 2);
        InetAddressAndPort c = node(0, 2, 3);
        List<Set<InetAddressAndPort>> racks = List.of(Set.of(a), Set.of(b), Set.of(c));
        SearchScores.instance.onFailure(a);
        RackPlans choice = new RackPlans();
        assertThat(choice.countingRack(racks, 0)).doesNotContain(a);
        assertThat(choice.countingRack(racks, 1)).containsOnly(b);
        assertThat(choice.countingRack(racks, 2)).containsOnly(c);
    }
}
