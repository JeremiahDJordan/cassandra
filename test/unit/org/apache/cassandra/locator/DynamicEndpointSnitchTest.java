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

package org.apache.cassandra.locator;

import java.io.IOException;
import java.util.*;

import com.google.common.collect.ImmutableMap;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.Util;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.service.StorageService;
import org.apache.cassandra.utils.FBUtilities;

import static java.util.concurrent.TimeUnit.MICROSECONDS;
import static java.util.concurrent.TimeUnit.MILLISECONDS;

public class DynamicEndpointSnitchTest
{

    @BeforeClass
    public static void setupDD()
    {
        DatabaseDescriptor.daemonInitialization();
        // do this because SS needs to be initialized before DES can work properly.
        StorageService.instance.unsafeInitialize();
    }

    private static void setScores(DynamicEndpointSnitch dsnitch, int rounds, List<InetAddressAndPort> hosts, Integer... scores) throws InterruptedException
    {
        for (int round = 0; round < rounds; round++)
        {
            for (int i = 0; i < hosts.size(); i++)
                dsnitch.receiveTiming(hosts.get(i), scores[i], MILLISECONDS);
        }
        Thread.sleep(150);
    }

    private static EndpointsForRange full(InetAddressAndPort... endpoints)
    {
        EndpointsForRange.Builder rlist = EndpointsForRange.builder(ReplicaUtils.FULL_RANGE, endpoints.length);
        for (InetAddressAndPort endpoint: endpoints)
        {
            rlist.add(ReplicaUtils.full(endpoint));
        }
        return rlist.build();
    }

    @Test
    public void testSnitch() throws InterruptedException, IOException, ConfigurationException
    {
        DatabaseDescriptor.setDynamicBadnessThreshold(0.1);
        SimpleSnitch ss = new SimpleSnitch();
        DynamicEndpointSnitch dsnitch = new DynamicEndpointSnitch(ss, String.valueOf(ss.hashCode()));
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        InetAddressAndPort host1 = InetAddressAndPort.getByName("127.0.0.2");
        InetAddressAndPort host2 = InetAddressAndPort.getByName("127.0.0.3");
        InetAddressAndPort host3 = InetAddressAndPort.getByName("127.0.0.4");
        InetAddressAndPort host4 = InetAddressAndPort.getByName("127.0.0.5");
        List<InetAddressAndPort> hosts = Arrays.asList(host1, host2, host3);

        // first, make all hosts equal
        setScores(dsnitch, 1, hosts, 10, 10, 10);
        EndpointsForRange order = full(host1, host2, host3);
        Util.assertRCEquals(order, dsnitch.sortedByProximity(self, full(host1, host2, host3)));

        // make host1 a little worse
        setScores(dsnitch, 1, hosts, 20, 10, 10);
        order = full(host2, host3, host1);
        Util.assertRCEquals(order, dsnitch.sortedByProximity(self, full(host1, host2, host3)));

        // make host2 as bad as host1
        setScores(dsnitch, 2, hosts, 15, 20, 10);
        order = full(host3, host1, host2);
        Util.assertRCEquals(order, dsnitch.sortedByProximity(self, full(host1, host2, host3)));

        // make host3 the worst
        setScores(dsnitch, 3, hosts, 10, 10, 30);
        order = full(host1, host2, host3);
        Util.assertRCEquals(order, dsnitch.sortedByProximity(self, full(host1, host2, host3)));

        // make host3 equal to the others
        setScores(dsnitch, 5, hosts, 10, 10, 10);
        order = full(host1, host2, host3);
        Util.assertRCEquals(order, dsnitch.sortedByProximity(self, full(host1, host2, host3)));

        /// Tests CASSANDRA-6683 improvements
        // make the scores differ enough from the ideal order that we sort by score; under the old
        // dynamic snitch behavior (where we only compared neighbors), these wouldn't get sorted
        setScores(dsnitch, 20, hosts, 10, 70, 20);
        order = full(host1, host3, host2);
        Util.assertRCEquals(order, dsnitch.sortedByProximity(self, full(host1, host2, host3)));

        order = full(host4, host1, host3, host2);
        Util.assertRCEquals(order, dsnitch.sortedByProximity(self, full(host1, host2, host3, host4)));


        setScores(dsnitch, 20, hosts, 10, 10, 10);
        order = full(host4, host1, host2, host3);
        Util.assertRCEquals(order, dsnitch.sortedByProximity(self, full(host1, host2, host3, host4)));
    }

    @Test
    public void testSubMillisecondLatencies() throws IOException
    {
        SimpleSnitch ss = new SimpleSnitch();
        // scores are only updated by the test
        int updateInterval = DatabaseDescriptor.getDynamicUpdateInterval();
        DatabaseDescriptor.setDynamicUpdateInterval(1000000);
        DynamicEndpointSnitch dsnitch = new DynamicEndpointSnitch(ss, String.valueOf(ss.hashCode()));
        DatabaseDescriptor.setDynamicUpdateInterval(updateInterval);
        InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
        InetAddressAndPort host1 = InetAddressAndPort.getByName("127.0.0.2");
        InetAddressAndPort host2 = InetAddressAndPort.getByName("127.0.0.3");
        InetAddressAndPort host3 = InetAddressAndPort.getByName("127.0.0.4");
        for (int i = 0; i < 100; i++)
        {
            dsnitch.receiveTiming(self, 300, MICROSECONDS);
            dsnitch.receiveTiming(host1, 1200, MICROSECONDS);
            dsnitch.receiveTiming(host2, 900, MICROSECONDS);
            dsnitch.receiveTiming(host3, 5, MILLISECONDS);
        }
        dsnitch.updateScores();

        // latencies just under and just over a millisecond keep the subsnitch order, which puts the local replica first
        EndpointsForRange order = full(self, host1, host2);
        Util.assertRCEquals(order, dsnitch.sortedByProximity(self, full(host1, host2, self)));

        // a slow replica is still sorted last
        order = full(self, host1, host3);
        Util.assertRCEquals(order, dsnitch.sortedByProximity(self, full(host3, host1, self)));
    }

    @Test
    public void testScoreTies() throws InterruptedException, IOException
    {
        double badnessThreshold = DatabaseDescriptor.getDynamicBadnessThreshold();
        DatabaseDescriptor.setDynamicBadnessThreshold(0);
        try
        {
            SimpleSnitch ss = new SimpleSnitch();
            DynamicEndpointSnitch dsnitch = new DynamicEndpointSnitch(ss, String.valueOf(ss.hashCode()));
            InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
            InetAddressAndPort host1 = InetAddressAndPort.getByName("127.0.0.2");
            InetAddressAndPort host2 = InetAddressAndPort.getByName("127.0.0.3");
            setScores(dsnitch, 1, Arrays.asList(self, host1, host2), 10, 10, 10);

            // equal scores keep the subsnitch order, which puts the local replica first
            Util.assertRCEquals(full(self, host1, host2), dsnitch.sortedByProximity(self, full(host1, self, host2)));
        }
        finally
        {
            DatabaseDescriptor.setDynamicBadnessThreshold(badnessThreshold);
        }
    }

    @Test
    public void testSubsnitchTies() throws IOException
    {
        double badnessThreshold = DatabaseDescriptor.getDynamicBadnessThreshold();
        DatabaseDescriptor.setDynamicBadnessThreshold(0.2);
        try
        {
            InetAddressAndPort self = FBUtilities.getBroadcastAddressAndPort();
            InetAddressAndPort host1 = InetAddressAndPort.getByName("127.0.0.2");
            InetAddressAndPort host2 = InetAddressAndPort.getByName("127.0.0.3");
            InetAddressAndPort host3 = InetAddressAndPort.getByName("127.0.0.4");
            InetAddressAndPort host4 = InetAddressAndPort.getByName("127.0.0.5");
            Map<InetAddressAndPort, String> racks = ImmutableMap.of(self, "rack1", host1, "rack1", host2, "rack2", host3, "rack3", host4, "rack1");
            AbstractNetworkTopologySnitch subsnitch = new AbstractNetworkTopologySnitch()
            {
                public String getRack(InetAddressAndPort endpoint)
                {
                    return racks.get(endpoint);
                }

                public String getDatacenter(InetAddressAndPort endpoint)
                {
                    return "dc1";
                }
            };
            DynamicEndpointSnitch dsnitch = new DynamicEndpointSnitch(subsnitch, String.valueOf(subsnitch.hashCode()));
            for (int i = 0; i < 10; i++)
            {
                dsnitch.receiveTiming(self, 10, MILLISECONDS);
                dsnitch.receiveTiming(host1, 11, MILLISECONDS);
                dsnitch.receiveTiming(host2, 20, MILLISECONDS);
                dsnitch.receiveTiming(host3, 10, MILLISECONDS);
            }
            dsnitch.updateScores();

            // the replicas in other racks tie in the subsnitch, so they are in score order, after those in the local rack
            Util.assertRCEquals(full(self, host1, host3, host2), dsnitch.sortedByProximity(self, full(host1, host2, host3, self)));

            // a replica without timings scores 0, so it goes first and gets timed, in score order
            Util.assertRCEquals(full(host4, self, host3, host1, host2), dsnitch.sortedByProximity(self, full(host1, host2, host3, host4, self)));
            // and among the replicas that the subsnitch ranks equal
            Util.assertRCEquals(full(host4, host1, host3), dsnitch.sortedByProximity(self, full(host1, host4, host3)));
        }
        finally
        {
            DatabaseDescriptor.setDynamicBadnessThreshold(badnessThreshold);
        }
    }
}
