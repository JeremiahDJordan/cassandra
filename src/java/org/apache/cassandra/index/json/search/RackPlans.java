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

import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.locator.IEndpointSnitch;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.service.reads.sorted.SearchScores;

/**
 * Chooses the nodes that count for a search, by how fast they have answered before.
 */
final class RackPlans
{
    /** A node has the same score throughout the choice of replicas. */
    private final Map<InetAddressAndPort, Double> scores = new HashMap<>();

    double score(InetAddressAndPort node)
    {
        return scores.computeIfAbsent(node, key -> SearchScores.instance.of(key));
    }

    private double worst(Collection<InetAddressAndPort> nodes)
    {
        double worst = 0;
        for (InetAddressAndPort node : nodes)
            worst = Math.max(worst, score(node));
        return worst;
    }

    void prefer(List<Replica> replicas)
    {
        replicas.sort(SearchScores.byScore(replicas, replica -> score(replica.endpoint())));
    }

    Set<InetAddressAndPort> countingRack(Collection<Set<InetAddressAndPort>> racks, int hash)
    {
        List<Set<InetAddressAndPort>> ordered = new ArrayList<>(racks);
        Collections.rotate(ordered, -Math.floorMod(hash, ordered.size()));
        return Collections.min(ordered, SearchScores.byScore(ordered, this::worst));
    }

    /**
     * @return the name of the rack, with that of its datacenter
     */
    static String rack(InetAddressAndPort node)
    {
        IEndpointSnitch snitch = DatabaseDescriptor.getEndpointSnitch();
        return snitch.getDatacenter(node) + ':' + snitch.getRack(node);
    }
}
