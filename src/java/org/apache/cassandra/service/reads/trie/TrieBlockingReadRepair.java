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

package org.apache.cassandra.service.reads.trie;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Mutation;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.partitions.PartitionUpdate;
import org.apache.cassandra.db.partitions.TriePartitionUpdate;
import org.apache.cassandra.locator.Endpoints;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.metrics.ReadRepairMetrics;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.service.reads.repair.BlockingReadRepairs;
import org.apache.cassandra.service.reads.repair.ReadRepair;
import org.apache.cassandra.transport.Dispatcher;

/// The blocking read repair of a trie read. The updates that replicas miss are built as tries, without rows in between, and
/// sent and awaited like those of other reads.
public final class TrieBlockingReadRepair
{
    private final ReadCommand command;
    private final Dispatcher.RequestTime requestTime;
    /// The replicas whose data was compared.
    private final Set<InetAddressAndPort> sources;
    private final Map<DecoratedKey, Map<InetAddressAndPort, TriePartitionUpdate.Builder>> builders = new LinkedHashMap<>();

    TrieBlockingReadRepair(ReadCommand command, Dispatcher.RequestTime requestTime, Set<InetAddressAndPort> sources)
    {
        this.command = command;
        this.requestTime = requestTime;
        this.sources = sources;
    }

    TriePartitionUpdate.Builder builderFor(Replica replica, DecoratedKey key)
    {
        TableMetadata metadata = command.metadata();
        return builders.computeIfAbsent(key, k -> new HashMap<>())
                       .computeIfAbsent(replica.endpoint(), e -> new TriePartitionUpdate.Builder(metadata, key, metadata.regularAndStaticColumns()));
    }

    /// Sends the updates, and waits until as many replicas have them as the consistency level needs, or for the read timeout.
    <E extends Endpoints<E>, P extends ReplicaPlan.ForRead<E, P>> void sendAndAwaitWrites(ReplicaPlan.Shared<E, P> replicaPlan)
    {
        P sourcesPlan = replicaPlan.get().withContacts(replicaPlan.get().readCandidates().keep(sources));
        ReadRepair<E, P> readRepair = ReadRepair.create(command, replicaPlan, requestTime);
        boolean hasRepairs = false;
        for (Map.Entry<DecoratedKey, Map<InetAddressAndPort, TriePartitionUpdate.Builder>> partition : builders.entrySet())
        {
            Map<InetAddressAndPort, PartitionUpdate> updates = new HashMap<>();
            for (Map.Entry<InetAddressAndPort, TriePartitionUpdate.Builder> entry : partition.getValue().entrySet())
            {
                if (!entry.getValue().isEmpty())
                    updates.put(entry.getKey(), entry.getValue().build());
            }
            if (updates.isEmpty())
                continue;

            DecoratedKey key = partition.getKey();
            ReplicaPlan.ForWrite writePlan = ReplicaPlans.forReadRepair(key.getToken(), sourcesPlan);
            PartitionUpdate allUpdates = null;
            Map<Replica, Mutation> mutations = new HashMap<>();
            for (Replica replica : writePlan.contacts())
            {
                PartitionUpdate update = updates.get(replica.endpoint());
                if (!sources.contains(replica.endpoint()))
                {
                    // The data of this replica is not known. It may be about to take over the range.
                    if (allUpdates == null)
                        allUpdates = PartitionUpdate.merge(new ArrayList<>(updates.values()));
                    update = allUpdates;
                }
                Mutation mutation = BlockingReadRepairs.createRepairMutation(update, writePlan.consistencyLevel(), replica.endpoint(), false);
                if (mutation != null)
                    mutations.put(replica, mutation);
            }
            readRepair.repairPartition(key, mutations, writePlan);
            hasRepairs = true;
        }
        if (!hasRepairs)
            return;

        ReadRepairMetrics.repairedBlocking.mark();
        readRepair.maybeSendAdditionalWrites();
        readRepair.awaitWrites();
    }
}
