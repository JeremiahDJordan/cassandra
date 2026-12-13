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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;

import static org.apache.cassandra.locator.ReplicaUtils.full;
import static org.assertj.core.api.Assertions.assertThat;

public class ReplicaLoadTest
{
    private static Replica local;
    private static Replica r2;
    private static Replica r3;
    private static Replica r4;
    // the local node first, then the others as close as each other
    private static Comparator<Replica> proximity;

    @BeforeClass
    public static void setUpClass() throws UnknownHostException
    {
        DatabaseDescriptor.daemonInitialization();
        local = full(InetAddressAndPort.getByName("127.0.0.1"));
        r2 = full(InetAddressAndPort.getByName("127.0.0.2"));
        r3 = full(InetAddressAndPort.getByName("127.0.0.3"));
        r4 = full(InetAddressAndPort.getByName("127.0.0.4"));
        proximity = Comparator.comparing(r -> !r.equals(local));
    }

    @Test
    public void testFewerRequestsMoveAheadWithinTier()
    {
        ReplicaLoad load = load(local, 10, r2, 5);
        List<Replica> order = new ArrayList<>(Arrays.asList(local, r2, r3));
        assertThat(load.reorder(order, proximity, 1.0)).isTrue();
        assertThat(order).containsExactly(local, r3, r2);
    }

    @Test
    public void testMarginKeepsOrder()
    {
        ReplicaLoad load = load(r2, 1);
        List<Replica> order = new ArrayList<>(Arrays.asList(r2, r3));
        assertThat(load.reorder(order, proximity, 1.0)).isFalse();
        assertThat(order).containsExactly(r2, r3);

        load = load(r2, 2);
        assertThat(load.reorder(order, proximity, 1.0)).isTrue();
        assertThat(order).containsExactly(r3, r2);
    }

    @Test
    public void testOthersKeepTheirOrder()
    {
        ReplicaLoad load = load(r2, 5, r3, 3);
        List<Replica> order = new ArrayList<>(Arrays.asList(r2, r3, r4));
        assertThat(load.reorder(order, proximity, 1.0)).isTrue();
        assertThat(order).containsExactly(r4, r2, r3);
    }

    @Test
    public void testNoMoveAcrossAnotherTier()
    {
        // as the dynamic snitch may order them when the local node is slower than one remote replica
        ReplicaLoad load = load(r2, 5);
        List<Replica> order = new ArrayList<>(Arrays.asList(r2, local, r3));
        assertThat(load.reorder(order, proximity, 1.0)).isFalse();
        assertThat(order).containsExactly(r2, local, r3);
    }

    @Test
    public void testBackupTargetWithinTier()
    {
        ReplicaLoad load = load(r2, 4);
        assertThat(load.backupTarget(r2, Arrays.asList(r3, r4), proximity, 1.0)).isEqualTo(r3);
        assertThat(load.backupTarget(r2, Arrays.asList(local), proximity, 1.0)).isEqualTo(r2);

        load = load(r2, 1);
        assertThat(load.backupTarget(r2, Arrays.asList(r3), proximity, 1.0)).isEqualTo(r2);
    }

    private static ReplicaLoad load(Object... replicasAndCounts)
    {
        ReplicaLoad load = new ReplicaLoad();
        for (int i = 0; i < replicasAndCounts.length; i += 2)
        {
            for (int n = 0; n < (Integer) replicasAndCounts[i + 1]; n++)
                load.sent(((Replica) replicasAndCounts[i]).endpoint());
        }
        return load;
    }
}
