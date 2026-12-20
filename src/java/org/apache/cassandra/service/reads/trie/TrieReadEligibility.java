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
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.AsciiType;
import org.apache.cassandra.db.marshal.BooleanType;
import org.apache.cassandra.db.marshal.ByteType;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.db.marshal.CollectionType;
import org.apache.cassandra.db.marshal.DecimalType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.IntegerType;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.marshal.MultiCellCapableType;
import org.apache.cassandra.db.marshal.ReversedType;
import org.apache.cassandra.db.marshal.ShortType;
import org.apache.cassandra.db.marshal.SimpleDateType;
import org.apache.cassandra.db.marshal.TimeType;
import org.apache.cassandra.db.marshal.TimeUUIDType;
import org.apache.cassandra.db.marshal.TimestampType;
import org.apache.cassandra.db.marshal.TupleType;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.db.marshal.UUIDType;
import org.apache.cassandra.db.marshal.UserType;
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
        if (!DatabaseDescriptor.isTrieReadPathEnabled())
            return false;
        if (trackRepairedStatus)
            return false;
        if (!isCommandEligible(command))
            return false;
        if (!allReplicasEligible(replicaPlan.readCandidates()))
            return false;
        return isTableEligible(command.metadata());
    }

    public static boolean isCommandEligible(ReadCommand command)
    {
        TableMetadata meta = command.metadata();
        if (meta.isCounter() || meta.isVirtual() || meta.enforceStrictLiveness())
            return false;
        if (command.isTopK() || command.indexQueryPlan() != null)
            return false;
        if (!command.rowFilter().isEmpty())
            return false;
        if (command.limits().isGroupByLimit() || command.limits().isDistinct())
            return false;
        if (command.metadata().isCompactTable())
            return false;
        for (ColumnMetadata col : command.columnFilter().fetchedColumns())
        {
            if (col.isSynthetic())
                return false;
        }
        return true;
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
        if (!MessagingService.instance().versions.knows(ep))
            return false;
        int version = MessagingService.instance().versions.getRaw(ep);
        return MessagingService.supportsTrieReads(version);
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

    /// Returns `true` only when the table currently writes into an active [TrieMemtable] (not merely because
    /// historical `TrieTable` SSTables exist on disk).
    public static boolean isWriteTableEligible(TableMetadata metadata)
    {
        if (metadata.isCounter() || metadata.isVirtual() || metadata.enforceStrictLiveness())
            return false;
        Keyspace ks = Schema.instance.getKeyspaceInstance(metadata.keyspace);
        if (ks != null)
        {
            ColumnFamilyStore cfs = ks.getColumnFamilyStore(metadata.id);
            if (cfs != null)
                return cfs.getTracker().getView().getCurrentMemtable() instanceof TrieMemtable;
        }
        return false;
    }

    public static boolean hasExactOss50KeyTypes(TableMetadata metadata)
    {
        for (ColumnMetadata pk : metadata.partitionKeyColumns())
        {
            if (!isExactOss50KeyType(pk.type))
                return false;
        }
        for (ColumnMetadata ck : metadata.clusteringColumns())
        {
            if (!isExactOss50KeyType(ck.type))
                return false;
        }
        for (ColumnMetadata col : metadata.regularAndStaticColumns())
        {
            if (col.isComplex() && col.type instanceof MultiCellCapableType)
            {
                if (!isExactOss50KeyType(((MultiCellCapableType<?>) col.type).nameComparator()))
                    return false;
            }
        }
        return true;
    }

    private static boolean isExactOss50KeyType(AbstractType<?> type)
    {
        AbstractType<?> t = type instanceof ReversedType ? ((ReversedType<?>) type).baseType : type;
        if (canonicalizesInOss50(t))
            return false;
        return t instanceof AsciiType
               || t instanceof UTF8Type
               || t instanceof BytesType
               || t instanceof Int32Type
               || t instanceof LongType
               || t instanceof ShortType
               || t instanceof ByteType
               || t instanceof TimestampType
               || t instanceof SimpleDateType
               || t instanceof TimeType
               || t instanceof UUIDType
               || t instanceof TimeUUIDType
               || t instanceof InetAddressType;
    }

    private static boolean canonicalizesInOss50(AbstractType<?> type)
    {
        AbstractType<?> t = type instanceof ReversedType ? ((ReversedType<?>) type).baseType : type;
        if (t instanceof DecimalType
            || t instanceof IntegerType
            || t instanceof FloatType
            || t instanceof DoubleType
            || t instanceof BooleanType
            || t instanceof TupleType
            || t instanceof UserType
            || (t instanceof CollectionType && !t.isMultiCell()))
        {
            return true;
        }
        for (AbstractType<?> sub : t.subTypes())
        {
            if (canonicalizesInOss50(sub))
                return true;
        }
        return false;
    }
}
