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

package org.apache.cassandra.service.reads.range;

import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.db.PartitionPosition;
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.dht.AbstractBounds;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.locator.EndpointsForRange;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;

/**
 * The replicas of a query that sends the whole data range to each of them, so that a replica answers for all the token
 * ranges that it has. One response is enough for a token range.
 */
public final class FullRangeReplicaPlan implements ReplicaPlan.Shared<EndpointsForRange, ReplicaPlan.ForRangeRead>
{
    private final List<ReplicaPlan.ForRangeRead> tokenRanges;
    private final AbstractBounds<PartitionPosition> dataRange;
    private final Map<InetAddressAndPort, RequestFailureReason> failed = new HashMap<>();
    private volatile ReplicaPlan.ForRangeRead plan;
    private boolean hasEnded;
    private int replacements;

    /**
     * @param tokenRanges the plans of the token ranges in the data range, at least one
     */
    FullRangeReplicaPlan(List<ReplicaPlan.ForRangeRead> tokenRanges, AbstractBounds<PartitionPosition> dataRange, int vnodeCount)
    {
        this.tokenRanges = tokenRanges;
        this.dataRange = dataRange;
        Set<InetAddressAndPort> candidates = new HashSet<>();
        Set<InetAddressAndPort> contacts = new HashSet<>();
        for (ReplicaPlan.ForRangeRead tokenRange : tokenRanges)
        {
            // There can be tens of thousands of ranges, so this avoids Endpoints#endpoints(), which builds a map
            EndpointsForRange rangeCandidates = tokenRange.readCandidates();
            for (int i = 0; i < rangeCandidates.size(); i++)
                candidates.add(rangeCandidates.endpoint(i));
            EndpointsForRange rangeContacts = tokenRange.contacts();
            for (int i = 0; i < rangeContacts.size(); i++)
                contacts.add(rangeContacts.endpoint(i));
        }
        ReplicaPlan.ForRangeRead first = tokenRanges.get(0);
        plan = ReplicaPlans.forFullRangeRead(first.keyspace(), first.consistencyLevel(), dataRange, candidates, contacts, vnodeCount);
    }

    @Override
    public ReplicaPlan.ForRangeRead get()
    {
        return plan;
    }

    /**
     * A node may still have data of ranges that it doesn't replicate anymore, so it has to know those it does.
     *
     * @return the ranges of each of the given replicas that has only a part of what the query reads
     */
    public Map<InetAddressAndPort, ReplicatedRanges> replicatedRanges(Set<InetAddressAndPort> replicas)
    {
        Map<InetAddressAndPort, ReplicatedRanges> replicatedRanges = new HashMap<>();
        for (ReplicaPlan.ForRangeRead tokenRange : tokenRanges)
        {
            EndpointsForRange candidates = tokenRange.readCandidates();
            for (int i = 0; i < candidates.size(); i++)
            {
                if (replicas.contains(candidates.endpoint(i)))
                    replicatedRanges.computeIfAbsent(candidates.endpoint(i), e -> new ReplicatedRanges()).add(tokenRange.range());
            }
        }
        ReplicatedRanges allRanges = new ReplicatedRanges();
        allRanges.add(dataRange);
        replicatedRanges.values().removeIf(allRanges::equals);
        return replicatedRanges;
    }

    @Override
    public void addToContacts(Replica replica)
    {
        throw new UnsupportedOperationException();
    }

    /**
     * Replaces a replica that has failed, in each token range that no other contacted replica has.
     *
     * @return the replicas to contact in addition, none if the query had ended before, or {@code null} if it fails
     * because another replica can't answer or there are none left for some token range
     */
    @Nullable
    public synchronized Set<InetAddressAndPort> replace(InetAddressAndPort endpoint, RequestFailureReason reason)
    {
        if (hasEnded)
            return Collections.emptySet();

        failed.put(endpoint, reason);
        Set<InetAddressAndPort> contacts = new HashSet<>(plan.contacts().endpoints());
        contacts.remove(endpoint);
        Set<InetAddressAndPort> added = canAnotherReplicaAnswer(reason) ? addOthers(contacts) : null;
        if (added == null)
        {
            hasEnded = true;
            return null;
        }
        plan = plan.withContacts(plan.readCandidates().keep(contacts));
        if (!added.isEmpty())
            replacements++;
        return added;
    }

    private static boolean canAnotherReplicaAnswer(RequestFailureReason failureReason)
    {
        switch (failureReason)
        {
            case TIMEOUT:
            case READ_TOO_MANY_TOMBSTONES:
            case READ_SIZE:
            case READ_TOO_MANY_INDEXES:
            case INDEX_SEARCH_TOO_EXPENSIVE:
                return false;
            default:
                return true;
        }
    }

    /**
     * Adds a replica to the given ones for each token range that none of them has.
     *
     * @return the replicas that were added, or {@code null} if there are none left for some token range
     */
    @Nullable
    private Set<InetAddressAndPort> addOthers(Set<InetAddressAndPort> contacts)
    {
        Set<InetAddressAndPort> added = new HashSet<>();
        for (ReplicaPlan.ForRangeRead tokenRange : tokenRanges)
        {
            EndpointsForRange candidates = tokenRange.readCandidates();
            boolean isContacted = false;
            InetAddressAndPort other = null;
            for (int i = 0; i < candidates.size() && !isContacted; i++)
            {
                InetAddressAndPort candidate = candidates.endpoint(i);
                isContacted = contacts.contains(candidate);
                if (other == null && !failed.containsKey(candidate))
                    other = candidate;
            }
            if (isContacted)
                continue;
            if (other == null)
                return null;
            contacts.add(other);
            added.add(other);
        }
        return added;
    }

    /**
     * @return the replicas that failed before the query ended
     */
    public synchronized Map<InetAddressAndPort, RequestFailureReason> failures()
    {
        return new HashMap<>(failed);
    }

    /**
     * To be called when nobody waits for the responses any more. The plan doesn't change after that.
     */
    synchronized void end()
    {
        hasEnded = true;
    }

    /**
     * @return how many times other replicas had to be contacted
     */
    synchronized int replacements()
    {
        return replacements;
    }
}
