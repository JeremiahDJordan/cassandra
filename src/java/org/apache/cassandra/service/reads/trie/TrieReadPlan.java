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
import java.util.List;
import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.ConsistencyLevel;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.PartitionRangeReadCommand;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.SinglePartitionReadCommand;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.locator.ReplicaPlans;
import org.apache.cassandra.service.reads.SpeculativeRetryPolicy;
import org.apache.cassandra.service.reads.range.RangeCommands;

/// Upfront eligibility planner for coordinator trie reads.
///
/// Computes replica plans and verifies all command, table, and peer constraints before any I/O starts
/// so ineligible queries fall through cleanly without partial execution.
public final class TrieReadPlan
{
    private TrieReadPlan()
    {
    }

    public static final class SinglePartitionPlan
    {
        public final SinglePartitionReadCommand command;
        public final ColumnFamilyStore cfs;
        public final SpeculativeRetryPolicy retryPolicy;
        public final ReplicaPlan.ForTokenRead replicaPlan;
        public final ConsistencyLevel consistencyLevel;
        /// Whether only the number of rows is used, not what is in them.
        final boolean countsRows;

        SinglePartitionPlan(SinglePartitionReadCommand command,
                            ColumnFamilyStore cfs,
                            SpeculativeRetryPolicy retryPolicy,
                            ReplicaPlan.ForTokenRead replicaPlan,
                            ConsistencyLevel consistencyLevel)
        {
            this(command, cfs, retryPolicy, replicaPlan, consistencyLevel, false);
        }

        private SinglePartitionPlan(SinglePartitionReadCommand command,
                                    ColumnFamilyStore cfs,
                                    SpeculativeRetryPolicy retryPolicy,
                                    ReplicaPlan.ForTokenRead replicaPlan,
                                    ConsistencyLevel consistencyLevel,
                                    boolean countsRows)
        {
            this.command = command;
            this.cfs = cfs;
            this.retryPolicy = retryPolicy;
            this.replicaPlan = replicaPlan;
            this.consistencyLevel = consistencyLevel;
            this.countsRows = countsRows;
        }
    }

    public static final class SinglePartitionGroupPlan
    {
        public final List<SinglePartitionPlan> plans;
        public final ConsistencyLevel consistencyLevel;

        SinglePartitionGroupPlan(List<SinglePartitionPlan> plans, ConsistencyLevel consistencyLevel)
        {
            this.plans = plans;
            this.consistencyLevel = consistencyLevel;
        }
    }

    public static final class RangeSubQueryPlan
    {
        public final PartitionRangeReadCommand command;
        public final ReplicaPlan.ForRangeRead replicaPlan;

        RangeSubQueryPlan(PartitionRangeReadCommand command, ReplicaPlan.ForRangeRead replicaPlan)
        {
            this.command = command;
            this.replicaPlan = replicaPlan;
        }
    }

    public static final class TopKRangePlan
    {
        public final PartitionRangeReadCommand command;
        public final ReplicaPlan.ForRangeRead replicaPlan;
        /// The command for each contact of the plan, in the same order (see [RangeCommands#scanAllRangesPlan]).
        public final List<ReadCommand> commands;
        public final ConsistencyLevel consistencyLevel;

        TopKRangePlan(PartitionRangeReadCommand command,
                      ReplicaPlan.ForRangeRead replicaPlan,
                      List<ReadCommand> commands,
                      ConsistencyLevel consistencyLevel)
        {
            this.command = command;
            this.replicaPlan = replicaPlan;
            this.commands = commands;
            this.consistencyLevel = consistencyLevel;
        }
    }

    @Nullable
    public static SinglePartitionPlan planSinglePartition(SinglePartitionReadCommand command,
                                                          ConsistencyLevel consistencyLevel)
    {
        return isEligible(command) ? planReplicas(command, consistencyLevel) : null;
    }

    private static boolean isEligible(ReadCommand command)
    {
        return DatabaseDescriptor.isTrieReadPathEnabled()
               && TrieReadEligibility.isCommandEligible(command)
               && TrieReadEligibility.isTableEligible(command.metadata());
    }

    /// Plans a read whose command and table are eligible.
    @Nullable
    private static SinglePartitionPlan planReplicas(SinglePartitionReadCommand command, ConsistencyLevel consistencyLevel)
    {
        Keyspace keyspace = Keyspace.open(command.metadata().keyspace);
        ColumnFamilyStore cfs = keyspace.getColumnFamilyStore(command.metadata().id);
        SpeculativeRetryPolicy retryPolicy = cfs.metadata().params.speculativeRetry;
        ReplicaPlan.ForTokenRead replicaPlan = ReplicaPlans.forRead(keyspace,
                                                                    command.partitionKey().getToken(),
                                                                    command.indexQueryPlan(),
                                                                    consistencyLevel,
                                                                    retryPolicy);
        boolean trackRepaired = DatabaseDescriptor.getRepairedDataTrackingForPartitionReadsEnabled();
        if (!TrieReadEligibility.isReplicaPlanEligible(command, replicaPlan, trackRepaired))
            return null;
        return new SinglePartitionPlan(command, cfs, retryPolicy, replicaPlan, consistencyLevel);
    }

    @Nullable
    public static SinglePartitionGroupPlan planSinglePartitionGroup(List<SinglePartitionReadCommand> commands,
                                                                    ConsistencyLevel consistencyLevel)
    {
        int cmdCount = commands.size();
        // The commands of a group only have different keys.
        if (cmdCount == 0 || !TrieReadEligibility.isGroupEligible(commands) || !isEligible(commands.get(0)))
            return null;

        List<SinglePartitionPlan> plans = new ArrayList<>(cmdCount);
        for (int i = 0; i < cmdCount; i++)
        {
            SinglePartitionPlan plan = planReplicas(commands.get(i), consistencyLevel);
            if (plan == null)
                return null;
            plans.add(plan);
        }
        return new SinglePartitionGroupPlan(plans, consistencyLevel);
    }

    @Nullable
    public static RangeSubQueryPlan planRangeSubQuery(PartitionRangeReadCommand rangeCommand,
                                                      ReplicaPlan.ForRangeRead replicaPlan,
                                                      boolean trackRepairedStatus)
    {
        if (!DatabaseDescriptor.isTrieReadPathEnabled())
            return null;
        if (!TrieReadEligibility.isEligible(rangeCommand, replicaPlan, trackRepairedStatus))
            return null;
        return new RangeSubQueryPlan(rangeCommand, replicaPlan);
    }

    @Nullable
    public static TopKRangePlan planTopKRange(PartitionRangeReadCommand command,
                                              ConsistencyLevel consistencyLevel)
    {
        if (!command.isTopK() || !DatabaseDescriptor.isTrieReadPathEnabled())
            return null;
        RangeCommands.ScanAllRangesPlan plan = RangeCommands.scanAllRangesPlan(command, consistencyLevel);
        if (plan == null || !TrieReadEligibility.isEligible(command, plan.replicaPlan, false))
            return null;
        return new TopKRangePlan(command, plan.replicaPlan, plan.commands, consistencyLevel);
    }
}
