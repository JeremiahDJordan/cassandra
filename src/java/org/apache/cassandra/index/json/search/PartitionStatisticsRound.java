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

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.index.json.search.StatisticsRequest.Question;
import org.apache.cassandra.index.json.text.RankedText;
import org.apache.cassandra.index.json.text.TextQuery;
import org.apache.cassandra.io.util.DataOutputBuffer;
import org.apache.cassandra.locator.AbstractReplicationStrategy;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.transport.Dispatcher;
import org.apache.cassandra.utils.FBUtilities;

/**
 * The questions about the partitions that a query names. Each of them has its own replicas, chosen by the ring and the words of the search, so that those of a
 * partition with many searches take turns. The first one counts its rows, at every consistency level, and the others only add the words that it lacks. When a
 * node fails, others are asked for its partitions alone.
 */
final class PartitionStatisticsRound extends StatisticsRound
{
    private static final Comparator<Replica> BY_RACK = Comparator.comparing(replica -> RackPlans.rack(replica.endpoint()));

    /** A partition with the nodes that have answered the current question for it. */
    private static final class Partition
    {
        final DecoratedKey key;
        @Nullable
        InetAddressAndPort counting;
        final Set<InetAddressAndPort> answered = new LinkedHashSet<>();

        Partition(DecoratedKey key)
        {
            this.key = key;
        }
    }

    /** What is asked at the same time, by node. */
    private final class Requests
    {
        final Map<InetAddressAndPort, List<Partition>> counting = new LinkedHashMap<>();
        final Map<InetAddressAndPort, List<Partition>> others = new LinkedHashMap<>();

        boolean isEmpty()
        {
            return counting.isEmpty() && others.isEmpty();
        }

        boolean send(Question question, @Nullable RankedText ranked, List<StatisticsAnswer> counts, List<StatisticsAnswer> words)
        {
            List<InetAddressAndPort> nodes = new ArrayList<>(counting.keySet());
            nodes.addAll(others.keySet());
            List<List<Partition>> asked = new ArrayList<>(counting.values());
            asked.addAll(others.values());
            List<NamedPartitions> partitions = new ArrayList<>(asked.size());
            for (List<Partition> ofNode : asked)
            {
                List<DecoratedKey> keys = new ArrayList<>(ofNode.size());
                for (Partition partition : ofNode)
                    keys.add(partition.key);
                partitions.add(NamedPartitions.ordered(keys));
            }

            List<StatisticsAnswer> answers = ask(question, ranked, nodes, partitions);
            boolean complete = true;
            for (int i = 0; i < nodes.size(); i++)
            {
                if (answers.get(i) == null)
                {
                    complete = false;
                    continue;
                }
                boolean isCounting = i < counting.size();
                (isCounting ? counts : words).add(answers.get(i));
                for (Partition partition : asked.get(i))
                {
                    partition.answered.add(nodes.get(i));
                    if (isCounting)
                        partition.counting = nodes.get(i);
                }
            }
            return complete;
        }
    }

    private final NamedPartitions named;
    private final List<Partition> partitions;

    PartitionStatisticsRound(PartitionRangeReadCommand command, NamedPartitions named, TextQuery query, ConsistencyLevel consistency, PageRequests requests,
                             Dispatcher.RequestTime requestTime, boolean isLocal)
    {
        super(command, query, consistency, requests, requestTime, isLocal);
        this.named = named;
        this.partitions = new ArrayList<>(named.keys.size());
        for (DecoratedKey key : named.keys)
            partitions.add(new Partition(key));
    }

    @Override
    boolean namesPartitions()
    {
        return true;
    }

    @Override
    int fewRows()
    {
        return NarrowSearch.fewRowsOfPartitions(answer(Question.FILTERED_ROWS, null));
    }

    @Override
    void writePartitions(DataOutputBuffer out) throws IOException
    {
        named.writeTo(out);
    }

    @Override
    StatisticsAnswer ask(Question question, @Nullable RankedText ranked)
    {
        for (Partition partition : partitions)
        {
            partition.counting = null;
            partition.answered.clear();
        }
        List<StatisticsAnswer> counts = new ArrayList<>();
        List<StatisticsAnswer> words = new ArrayList<>();
        for (Requests missing = missing(question); !missing.isEmpty(); missing = missing(question))
        {
            if (missing.send(question, ranked, counts, words))
                break;
            if (isLocal && !failures.isEmpty())
                throw failure();
        }

        StatisticsAnswer sum = sum(counts, words);
        if (question == Question.WORDS && !isLocal && !ranked.areKnown(sum.words))
        {
            // a replica that was asked for the page before can have the others
            words.clear();
            otherReplicas().send(question, ranked, counts, words);
            for (StatisticsAnswer answer : words)
                sum = sum.plusUnknownWords(answer);
            // a node that hasn't answered can have rows with the word
            if (!failures.isEmpty() && !ranked.areKnown(sum.words))
                throw failure();
        }
        if (!isLocal)
        {
            for (Partition partition : partitions)
                NamedPartitions.checkReplicas(command.metadata().keyspace, partition.key.getToken(), partition.answered, consistency);
        }
        return sum;
    }

    private static StatisticsAnswer sum(List<StatisticsAnswer> counts, List<StatisticsAnswer> words)
    {
        StatisticsSum sum = new StatisticsSum();
        for (StatisticsAnswer answer : counts)
            sum.add(answer);
        for (StatisticsAnswer answer : words)
            sum.addUnknownWords(answer);
        return sum.get();
    }

    /**
     * @return for each partition the node that counts it and those for its words, as far as they haven't answered
     */
    private Requests missing(Question question)
    {
        Requests requests = new Requests();
        isComplete = true;
        AbstractReplicationStrategy replication = Keyspace.open(command.metadata().keyspace).getReplicationStrategy();
        for (Partition partition : partitions)
        {
            List<Replica> replicas = replicas(partition);
            InetAddressAndPort counting = partition.counting;
            for (int i = 0; counting == null && i < replicas.size(); i++)
            {
                if (isLocal || canAnswer(replicas.get(i)))
                    counting = replicas.get(i).endpoint();
            }
            if (counting == null)
                throw failures.isEmpty() ? noReplica("a partition") : failure();
            if (partition.counting == null)
                requests.counting.computeIfAbsent(counting, node -> new ArrayList<>()).add(partition);

            Set<InetAddressAndPort> chosen = new LinkedHashSet<>(partition.answered);
            chosen.add(counting);
            Map<String, Integer> missing = new HashMap<>();
            int missingOfAll = this.replicas;
            for (Replica replica : replicas)
            {
                String datacenter = datacenter(replica);
                if (isInEachDatacenter)
                    missing.computeIfAbsent(datacenter, name -> ConsistencyLevel.localQuorumFor(replication, name));
                if (chosen.contains(replica.endpoint()))
                {
                    missingOfAll--;
                    missing.computeIfPresent(datacenter, (name, count) -> count - 1);
                }
            }
            for (Replica replica : replicas)
            {
                String datacenter = datacenter(replica);
                boolean isWanted = isInEachDatacenter ? missing.get(datacenter) > 0 : missingOfAll > 0;
                if (!isWanted || chosen.contains(replica.endpoint()) || !canAnswer(replica))
                    continue;
                missingOfAll--;
                missing.computeIfPresent(datacenter, (name, count) -> count - 1);
                // Both roles contribute the same union of terms when looking up hashes.
                (question == Question.WORDS ? requests.counting : requests.others).computeIfAbsent(replica.endpoint(), node -> new ArrayList<>()).add(partition);
            }
            if (missingOfAll > 0)
            {
                // the search itself fails if too few replicas are alive, but it can ask one that has failed here, whose words nobody would know
                for (Replica replica : replicas)
                {
                    if (failures.containsKey(replica.endpoint()))
                        throw failure();
                }
                isComplete = false;
            }
        }
        return requests;
    }

    /**
     * @return all that can answer for a partition and haven't
     */
    private Requests otherReplicas()
    {
        Requests requests = new Requests();
        for (Partition partition : partitions)
        {
            for (Replica replica : replicas(partition))
            {
                if (!partition.answered.contains(replica.endpoint()) && canAnswer(replica))
                    requests.others.computeIfAbsent(replica.endpoint(), node -> new ArrayList<>()).add(partition);
            }
        }
        return requests;
    }

    /**
     * @return the replicas of a partition that the consistency level reads, alive or not, in the order in which they are asked, which is the same for equal
     * searches at all coordinators of a datacenter. Its own ones come first
     */
    private List<Replica> replicas(Partition partition)
    {
        if (isLocal)
            return Collections.singletonList(Replica.fullReplica(FBUtilities.getBroadcastAddressAndPort(), partition.key.getToken(), partition.key.getToken()));
        List<Replica> ofLocalDatacenter = new ArrayList<>();
        List<Replica> others = new ArrayList<>();
        for (Replica replica : Keyspace.open(command.metadata().keyspace).getReplicationStrategy().getNaturalReplicasForToken(partition.key.getToken()))
        {
            if (datacenter(replica).equals(DatabaseDescriptor.getLocalDataCenter()))
                ofLocalDatacenter.add(replica);
            else if (!consistency.isDatacenterLocal())
                others.add(replica);
        }
        // so that all partitions have their first replica in the same rack if each rack has all of them, and few nodes walk through the words of a pattern
        ofLocalDatacenter.sort(BY_RACK);
        others.sort(BY_RACK);
        if (!ofLocalDatacenter.isEmpty())
            Collections.rotate(ofLocalDatacenter, Math.floorMod(hashOfSearch(), ofLocalDatacenter.size()));
        if (!others.isEmpty())
            Collections.rotate(others, Math.floorMod(hashOfSearch(), others.size()));
        RackPlans choice = new RackPlans();
        choice.prefer(ofLocalDatacenter);
        choice.prefer(others);
        ofLocalDatacenter.addAll(others);
        return ofLocalDatacenter;
    }
}
