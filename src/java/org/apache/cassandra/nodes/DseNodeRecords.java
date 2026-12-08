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

package org.apache.cassandra.nodes;

import java.net.InetAddress;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.BiConsumer;
import javax.annotation.Nullable;

import com.google.common.base.Preconditions;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Directories;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.marshal.InetAddressType;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.DroppedColumn;
import org.apache.cassandra.schema.TableMetadata;
import org.apache.cassandra.schema.TableMetadataRef;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.StorageCompatibilityMode;

/**
 * The checks of what DSE records of the node and its peers: DSE 6 in its node files, which a node in a DSE mode keeps,
 * and DSE 5.1 in system.local and system.peers.
 */
public final class DseNodeRecords
{
    private static final String GRAPH = "Graph";
    private static final String ANALYTICS = "Analytics";
    // the columns DSE 5.1 adds to system.local and system.peers that the checks read
    private static final String DSE_VERSION_COLUMN = "dse_version";
    private static final String WORKLOADS_COLUMN = "workloads";
    private static final String GRAPH_COLUMN = "graph";

    private DseNodeRecords()
    {
    }

    /**
     * Throws, naming each problem, if this node runs in a DSE mode and DSE's records of the nodes show that it ran
     * another DSE release than the mode's, whose files it would write (a node from DSE 6.8 in DSE_6_9 writes SAI files
     * DSE 6.8 doesn't read), or that it or a peer runs DSE Graph or Analytics.
     */
    public static void validate()
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        if (!mode.isAnyDse())
            return;

        List<String> problems = new ArrayList<>();
        CC4NodesFileReader.CC4LocalInfo local = CC4NodesFileReader.tryReadLocal();
        if (local != null)
        {
            String release = releaseProblem(local.dseVersion, mode);
            if (release != null)
                problems.add("this node " + release);
            String features = runningFeatures(local.workloads, local.graph);
            if (features != null)
                problems.add("this node " + features);
        }
        for (CC4NodesFileReader.CC4PeerInfo peer : CC4NodesFileReader.tryReadPeerEntries())
        {
            String features = runningFeatures(peer.workloads, peer.graph);
            if (features != null)
                problems.add(peerProblem(peer.peer.getAddress(), peer.hostId, features));
        }
        // DSE 5.1 keeps its records in system.local and system.peers, and writes no node files
        boolean dse51Records = local == null;
        if (dse51Records)
        {
            forEachDse51Record(SystemKeyspace.Local, (key, record) -> {
                String release = releaseProblem(record.dseVersion, mode);
                if (release != null)
                    problems.add("this node " + release);
                String features = runningFeatures(record.workloads, record.graph);
                if (features != null)
                    problems.add("this node " + features);
            });
            forEachDse51Record(SystemKeyspace.LegacyPeers, (key, record) -> {
                String features = runningFeatures(record.workloads, record.graph);
                if (features != null)
                    problems.add(peerProblem(InetAddressType.instance.compose(key.getKey()), record.hostId, features));
            });
        }

        if (!problems.isEmpty())
            throw new ConfigurationException(String.format("storage_compatibility_mode %s doesn't start, as %s show that %s: start " +
                                                           "each node in the DSE mode that takes the release it ran, upgrading DSE first where " +
                                                           "said, and turn DSE Graph and Analytics " +
                                                           "off on every DSE node before the upgrade. DSE records a peer's workloads again " +
                                                           "once the peer runs on DSE with them off; remove a peer that has left with " +
                                                           "nodetool removenode on a DSE node first",
                                                           mode,
                                                           dse51Records ? "DSE's records of the nodes" : "DSE's node files",
                                                           String.join("; ", problems)),
                                             false);
    }

    private static String peerProblem(InetAddress address, @Nullable UUID hostId, String features)
    {
        return "node " + address.getHostAddress() + " (host id " + hostId + ") " + features;
    }

    /**
     * Why a node that ran DSE {@code dseVersion}, as DSE 6's nodes/local or DSE 5.1's system.local records it, doesn't
     * start in {@code mode}, a DSE mode: it ran another DSE release than the mode's, naming the mode of its release if
     * there is one; DSE_5_1 takes only DSE 5.1.51. Null if it starts, or without a recorded release.
     */
    @Nullable
    public static String releaseProblem(@Nullable String dseVersion, StorageCompatibilityMode mode)
    {
        Preconditions.checkArgument(mode.isAnyDse(), "%s isn't a DSE mode", mode);
        if (dseVersion == null || takes(mode, dseVersion))
            return null;
        String problem = "ran DSE " + dseVersion + ", not DSE " + mode.dseRelease;
        for (StorageCompatibilityMode other : StorageCompatibilityMode.values())
        {
            if (other.isAnyDse() && takes(other, dseVersion))
                return problem + "; its mode is " + other;
        }
        if (dseVersion.startsWith("5.1."))
            return problem + "; upgrade DSE to " + StorageCompatibilityMode.DSE_5_1.dseRelease + " first"
                   + (mode == StorageCompatibilityMode.DSE_5_1 ? "" : ", whose mode is " + StorageCompatibilityMode.DSE_5_1);
        return problem;
    }

    private static boolean takes(StorageCompatibilityMode mode, String dseVersion)
    {
        return mode.isDse() ? dseVersion.startsWith(mode.dseRelease + '.') : dseVersion.equals(mode.dseRelease);
    }

    /**
     * What a DSE node runs of DSE Graph and Analytics, which this release doesn't serve, by the workloads and the graph
     * flag DSE records for it; null if neither. Search keeps running on DSE nodes beside the indexes
     * upgraded nodes keep without maintaining them.
     */
    @Nullable
    public static String runningFeatures(@Nullable Set<String> workloads, @Nullable Boolean graph)
    {
        if (workloads != null)
        {
            for (String workload : workloads)
            {
                if (workload.contains(GRAPH) || workload.contains(ANALYTICS))
                    return "runs the workloads " + new TreeSet<>(workloads);
            }
        }
        if (Boolean.TRUE.equals(graph))
            return "runs DSE Graph";
        return null;
    }

    /**
     * Passes what DSE 5.1 recorded in each live row of {@code table}, system.local or system.peers, in the columns it
     * adds, which this release reads as dropped (see {@link SystemKeyspace}): read from the table's sstables before
     * the table opens.
     */
    @SuppressWarnings("unchecked")
    private static void forEachDse51Record(TableMetadata table, BiConsumer<DecoratedKey, Dse51Record> consumer)
    {
        Map<ByteBuffer, DroppedColumn> dropped = new HashMap<>(table.droppedColumns);
        TableMetadata.Builder builder = table.unbuild();
        for (String column : new String[]{ DSE_VERSION_COLUMN, WORKLOADS_COLUMN, GRAPH_COLUMN })
            builder.addRegularColumn(column, dropped.remove(ByteBufferUtil.bytes(column)).column.type);
        TableMetadata metadata = builder.droppedColumns(dropped).build();
        ColumnMetadata dseVersion = metadata.getColumn(ByteBufferUtil.bytes(DSE_VERSION_COLUMN));
        ColumnMetadata workloads = metadata.getColumn(ByteBufferUtil.bytes(WORKLOADS_COLUMN));
        ColumnMetadata graph = metadata.getColumn(ByteBufferUtil.bytes(GRAPH_COLUMN));
        ColumnMetadata hostId = metadata.getColumn(ByteBufferUtil.bytes("host_id"));

        List<SSTableReader> readers = new ArrayList<>();
        try
        {
            Directories.SSTableLister lister = new Directories(metadata).sstableLister(Directories.OnTxnErr.IGNORE).skipTemporary(true);
            // not the components a crash left without their data, which the scrub of the data directories removes later
            for (Descriptor descriptor : lister.list().keySet())
            {
                if (descriptor.fileFor(Components.DATA).length() > 0)
                    readers.add(SSTableReader.openNoValidation(null, descriptor, TableMetadataRef.forOfflineTools(metadata)));
            }
            if (readers.isEmpty())
                return;
            List<ISSTableScanner> scanners = new ArrayList<>();
            try
            {
                for (SSTableReader reader : readers)
                    scanners.add(reader.getScanner());
            }
            catch (RuntimeException e)
            {
                FileUtils.closeQuietly(scanners);
                throw e;
            }
            UnfilteredPartitionIterator merged = UnfilteredPartitionIterators.merge(scanners, UnfilteredPartitionIterators.MergeListener.NOOP);
            try (PartitionIterator partitions = UnfilteredPartitionIterators.filter(merged, FBUtilities.nowInSeconds()))
            {
                while (partitions.hasNext())
                {
                    try (RowIterator partition = partitions.next())
                    {
                        if (!partition.hasNext())
                            continue;
                        Row row = partition.next();
                        consumer.accept(partition.partitionKey(),
                                        new Dse51Record((UUID) value(row, hostId), (String) value(row, dseVersion),
                                                        (Set<String>) value(row, workloads), (Boolean) value(row, graph)));
                    }
                }
            }
        }
        finally
        {
            readers.forEach(reader -> reader.selfRef().release());
        }
    }

    @Nullable
    private static Object value(Row row, ColumnMetadata column)
    {
        Cell<?> cell = row.getCell(column);
        return cell == null ? null : column.type.compose(cell.buffer());
    }

    private static final class Dse51Record
    {
        @Nullable
        final UUID hostId;
        @Nullable
        final String dseVersion;
        @Nullable
        final Set<String> workloads;
        @Nullable
        final Boolean graph;

        Dse51Record(@Nullable UUID hostId, @Nullable String dseVersion, @Nullable Set<String> workloads, @Nullable Boolean graph)
        {
            this.hostId = hostId;
            this.dseVersion = dseVersion;
            this.workloads = workloads;
            this.graph = graph;
        }
    }
}
