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

import java.util.Comparator;

import org.apache.cassandra.utils.Sortable;

/**
 * Puts the local node first and keeps the other nodes in Strategy order.
 */
public class NoOpProximity extends BaseProximity
{
    @Override
    public <C extends ReplicaCollection<? extends C>> C sortedByProximity(final InetAddressAndPort address, C unsortedAddress)
    {
        // Optimization to avoid copying the list unless the local node is a replica after the first
        if (unsortedAddress.isEmpty() || unsortedAddress.get(0).endpoint().equals(address))
            return unsortedAddress;
        for (int i = 1; i < unsortedAddress.size(); i++)
        {
            if (unsortedAddress.get(i).endpoint().equals(address))
                return super.sortedByProximity(address, unsortedAddress);
        }
        return unsortedAddress;
    }

    @Override
    public int compareEndpoints(InetAddressAndPort target, Replica r1, Replica r2)
    {
        return compareByEndpoint(target, r1, r2);
    }

    @Override
    public boolean supportCompareByEndpoint()
    {
        return true;
    }

    @Override
    public <C extends Sortable<? extends Endpoint, ? extends C>> Comparator<Endpoint> endpointComparator(InetAddressAndPort address, C addresses)
    {
        return (a, b) -> compareByEndpoint(address, a, b);
    }

    private static int compareByEndpoint(InetAddressAndPort target, Endpoint a, Endpoint b)
    {
        // The local node first; the stable sort keeps the other endpoints in their original order
        return Boolean.compare(!target.equals(a.endpoint()), !target.equals(b.endpoint()));
    }
}
