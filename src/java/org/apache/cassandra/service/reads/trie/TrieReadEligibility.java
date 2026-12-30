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


import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.filter.DataLimits;
import org.apache.cassandra.db.memtable.TrieMemtable;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.trie.TrieTableReader;
import org.apache.cassandra.locator.InetAddressAndPort;
import org.apache.cassandra.locator.Replica;
import org.apache.cassandra.locator.ReplicaCollection;
import org.apache.cassandra.locator.ReplicaPlan;
import org.apache.cassandra.net.MessagingService;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.Schema;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.utils.FBUtilities;

/// Eligibility and mixed-version gates for the coordinator trie read path.
public final class TrieReadEligibility
{
    private TrieReadEligibility()
    {
    }

    public static boolean isEligible(ReadCommand command,
                                     ReplicaPlan.ForRead<?, ?> replicaPlan,
                                     boolean trackRepairedStatus)
    {
        return DatabaseDescriptor.isTrieReadPathEnabled()
               && isCommandEligible(command)
               && isReplicaPlanEligible(command, replicaPlan, trackRepairedStatus)
               && isTableEligible(command.metadata());
    }

    /// The part of [#isEligible] that depends on the replicas, for the plans of a query whose command and table were checked.
    static boolean isReplicaPlanEligible(ReadCommand command, ReplicaPlan.ForRead<?, ?> replicaPlan, boolean trackRepairedStatus)
    {
        if (trackRepairedStatus)
            return false;
        return allReplicasEligible(replicaPlan.readCandidates());
    }

    public static boolean isCommandEligible(ReadCommand command)
    {
        TableMetadata meta = command.metadata();
        if (meta.isCounter() || meta.isVirtual() || meta.enforceStrictLiveness())
            return false;
        if (command.indexQueryPlan() != null || !command.rowFilter().isEmpty())
            return false;
        if (command.limits().isGroupByLimit() || command.limits().isDistinct())
            return false;
        if (command.metadata().isCompactTable())
            return false;
        for (ColumnMetadata col : command.columnFilter().fetchedColumns())
        {
            if (col.isSynthetic())
                return false;
            // Selections of elements go through the cells of a trie in the order of their paths for the type.
            if (col.isComplex()
                && command.columnFilter().newTester(col) != null
                && !col.hasExactCellPathOrderInTries())
                return false;
        }
        return true;
    }

    /// Whether the responses to `command` are projected if they are not merged. They are if something of what it fetches is not
    /// queried and does not count towards a limit. The replicas can have limits of the local read size that this node does not
    /// know, but only apply them to reads that track warnings.
    static boolean isProjected(ReadCommand command)
    {
        if (command.limits().bytes() != DataLimits.NO_LIMIT || command.isTrackingWarnings())
            return false;
        ColumnFilter filter = command.columnFilter();
        for (ColumnMetadata column : filter.fetchedColumns())
        {
            if (!filter.fetchedColumnIsQueried(column) || filter.newTester(column) != null)
                return true;
        }
        return false;
    }

    public static boolean allReplicasEligible(ReplicaCollection<?> candidates)
    {
        if (candidates == null || candidates.isEmpty())
            return false;
        for (int i = 0; i < candidates.size(); i++)
        {
            if (!isReplicaEligible(candidates.get(i)))
                return false;
        }
        return true;
    }

    public static boolean isReplicaEligible(Replica r)
    {
        if (r == null || r.isTransient())
            return false;
        InetAddressAndPort ep = r.endpoint();
        if (ep.equals(FBUtilities.getBroadcastAddressAndPort()))
            return true;
        return MessagingService.exchangesTrieReadsWith(ep);
    }

    public static boolean isTableEligible(TableMetadata metadata)
    {
        if (metadata.isCounter() || metadata.isVirtual() || metadata.enforceStrictLiveness())
            return false;
        Keyspace ks = Schema.instance.getKeyspaceInstance(metadata.keyspace);
        if (ks != null)
        {
            ColumnFamilyStore cfs = ks.getColumnFamilyStore(metadata.id);
            if (cfs != null)
            {
                // The trie read path does not use the row cache. A prepared statement keeps its metadata when this is altered.
                if (cfs.metadata().params.caching.cacheRows())
                    return false;
                if (cfs.getTracker().getView().getCurrentMemtable() instanceof TrieMemtable)
                    return true;
                for (SSTableReader sstable : cfs.getLiveSSTables())
                {
                    if (sstable instanceof TrieTableReader)
                        return true;
                }
            }
        }
        return false;
    }
}
