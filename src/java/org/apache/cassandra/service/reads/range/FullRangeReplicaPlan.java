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

import com.google.common.collect.Lists;

import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReplicatedRanges;
import org.apache.cassandra.exceptions.ReadFailureException;
import org.apache.cassandra.exceptions.RequestFailureReason;
import org.apache.cassandra.exceptions.UnavailableException;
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
    private final Keyspace keyspace;
    private final PartitionRangeReadCommand command;
    private final FullRangeContacts contacts;
    /** The plans of the token ranges in the data range, null as long as they aren't needed. */
    @Nullable
    private List<ReplicaPlan.ForRangeRead> tokenRanges;
    private final Map<InetAddressAndPort, RequestFailureReason> failed = new HashMap<>();
    private volatile ReplicaPlan.ForRangeRead plan;
    private final int maxReplicas;
    private int askedReplicas;
    private boolean hasEnded;
    private int replacements;

    FullRangeReplicaPlan(Keyspace keyspace, PartitionRangeReadCommand command, FullRangeContacts contacts, @Nullable List<ReplicaPlan.ForRangeRead> tokenRanges)
    {
        this.keyspace = keyspace;
        this.command = command;
        this.contacts = contacts;
        this.tokenRanges = tokenRanges;
        plan = plan(contacts.endpoints);
        askedReplicas = contacts.endpoints.size();
        maxReplicas = Math.max(askedReplicas, keyspace.getReplicationStrategy().getTokenMetadata().getSizeOfAllEndpoints());
    }

    /**
     * @return how many replicas can be asked at most, as each is asked once
     */
    int maxReplicas()
    {
        return maxReplicas;
    }

    private ReplicaPlan.ForRangeRead plan(Set<InetAddressAndPort> endpoints)
    {
        return ReplicaPlans.forFullRangeRead(keyspace, contacts.consistencyLevel, command.dataRange().keyRange(), endpoints, contacts.rangeCount);
    }

    @Override
    public ReplicaPlan.ForRangeRead get()
    {
        return plan;
    }

    /**
     * @return the ranges of each of the given replicas, which {@link #replace} has returned, that has only a part of what the query reads
     */
    Map<InetAddressAndPort, ReplicatedRanges> replicatedRanges(Set<InetAddressAndPort> replicas)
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
        allRanges.add(command.dataRange().keyRange());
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
        Set<InetAddressAndPort> endpoints = new HashSet<>(plan.contacts().endpoints());
        endpoints.remove(endpoint);
        Set<InetAddressAndPort> added = canAnotherReplicaAnswer(reason) ? addOthers(endpoints) : null;
        // The cluster can have grown since the query began
        if (added == null || askedReplicas + added.size() > maxReplicas)
        {
            hasEnded = true;
            return null;
        }
        askedReplicas += added.size();
        plan = plan(endpoints);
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
        try
        {
            if (tokenRanges == null)
            {
                List<ReplicaPlan.ForRangeRead> planned = Lists.newArrayList(new ReplicaPlanIterator(command.dataRange().keyRange(), command.indexQueryPlan(), keyspace, this.contacts.consistencyLevel));
                // A contacted replica can have got more ranges since then, which it wasn't asked for. A change of the ring
                // or of the keyspace gives other objects
                if (keyspace.getReplicationStrategy().getRingReplicas() != this.contacts.ring)
                    return null;
                tokenRanges = planned;
            }
        }
        catch (UnavailableException | ReadFailureException e)
        {
            // No replica of some token range is alive, or can use the index
            return null;
        }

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
