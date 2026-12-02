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

package org.apache.cassandra.tcm.migration;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.Slices;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.db.filter.ColumnFilter;
import org.apache.cassandra.db.lifecycle.SSTableSet;
import org.apache.cassandra.db.lifecycle.View;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.db.marshal.LongType;
import org.apache.cassandra.db.partitions.PartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterator;
import org.apache.cassandra.db.partitions.UnfilteredPartitionIterators;
import org.apache.cassandra.db.rows.Cell;
import org.apache.cassandra.db.rows.Row;
import org.apache.cassandra.db.rows.RowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.UnfilteredRowIterators;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.sstable.ISSTableScanner;
import org.apache.cassandra.io.sstable.SSTableReadsListener;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileOutputStreamPlus;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.ColumnMetadata;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.tcm.ClusterMetadata;
import org.apache.cassandra.tcm.Epoch;
import org.apache.cassandra.tcm.MetadataSnapshots;
import org.apache.cassandra.tcm.Transformation;
import org.apache.cassandra.utils.ByteBufferUtil;
import org.apache.cassandra.utils.FBUtilities;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.Pair;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.SyncUtil;
import org.apache.cassandra.utils.Throwables;

/**
 * The storage compatibility mode in which a node first ran this release, that of the release it upgrades from, kept in
 * {@link #FILE} of its metadata directory from its first start in that mode until the local metadata log would replay
 * through the initialization of the metadata service. Until then, the system_schema tables keep that mode's layouts in
 * every mode the node starts in.
 */
public final class UpgradeSourceRecord
{
    private static final Logger logger = LoggerFactory.getLogger(UpgradeSourceRecord.class);

    public static final String FILE = "upgrade_source_mode";
    private static final String TEMPORARY_FILE = FILE + ".tmp";

    private static boolean loaded;
    @Nullable
    private static StorageCompatibilityMode atStartup;

    private UpgradeSourceRecord()
    {
    }

    /**
     * The mode the record held when this process first asked for it, which the schema keyspace does before it builds
     * the local keyspaces; null if there was no record. Writing or removing the record later doesn't change it.
     */
    @Nullable
    public static synchronized StorageCompatibilityMode atStartup()
    {
        if (!loaded && DatabaseDescriptor.getMetadataDirectory() != null)
        {
            atStartup = read();
            loaded = true;
        }
        return atStartup;
    }

    /**
     * The mode the record holds now, or null if there is none.
     */
    @Nullable
    public static StorageCompatibilityMode read()
    {
        File file = file();
        if (!file.exists())
            return null;

        String value = String.join("", FileUtils.readLines(file)).trim();
        StorageCompatibilityMode mode;
        try
        {
            mode = StorageCompatibilityMode.valueOf(value);
        }
        catch (IllegalArgumentException e)
        {
            mode = null;
        }
        if (mode == null || !mode.isBefore(6))
            throw new ConfigurationException(String.format("%s holds '%s', not a storage_compatibility_mode a node upgrades from", file, value), false);
        return mode;
    }

    /**
     * Records the mode of a start before the metadata service is initialized, one a node upgrades from, replacing the
     * record atomically: the new content is synced before the rename, and the directory after it.
     */
    public static synchronized void record(StorageCompatibilityMode mode)
    {
        Preconditions.checkArgument(mode.isBefore(6), "%s is not a storage_compatibility_mode a node upgrades from", mode);
        File directory = DatabaseDescriptor.getMetadataDirectory();
        File temporary = new File(directory, TEMPORARY_FILE);
        try (FileOutputStreamPlus out = new FileOutputStreamPlus(temporary))
        {
            out.write(mode.name().getBytes(StandardCharsets.UTF_8));
            out.flush();
            out.sync();
        }
        catch (IOException e)
        {
            throw new FSWriteError(e, temporary);
        }
        temporary.move(file());
        SyncUtil.trySyncDir(directory);
    }

    /**
     * Removes the record after this node has enacted the initialization of the metadata service: the local metadata log
     * and the metadata snapshots are flushed, then the record is removed as {@link #removeIfInitializationInSSTables()}
     * does. A failed flush leaves what it held out of the sstables, so the record stays unless they already hold the
     * initialization; a later start removes it then.
     *
     * @return whether there is no record left
     */
    public static synchronized boolean removeAfterInitialization()
    {
        try
        {
            for (String table : new String[]{ SystemKeyspace.METADATA_LOG, SystemKeyspace.SNAPSHOT_TABLE_NAME })
                store(table).forceBlockingFlush(ColumnFamilyStore.FlushReason.INTERNALLY_FORCED);
        }
        catch (Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
            logger.warn("Could not flush the local metadata tables before checking {}", file(), t);
        }
        return removeIfInitializationInSSTables();
    }

    /**
     * Removes the record if the replay of the sstables of the local metadata log reaches the initialization of the
     * metadata service. At startup, this runs before the commit log replay.
     *
     * @return whether there is no record left
     */
    public static synchronized boolean removeIfInitializationInSSTables()
    {
        File file = file();
        if (!file.exists())
            return true;
        if (!initializationInSSTables())
        {
            logger.info("Keeping {}: the sstables of the local metadata log don't hold the initialization of the metadata service yet", file);
            return false;
        }
        file.delete();
        SyncUtil.trySyncDir(file.parent());
        logger.info("Removed {}: the local metadata log holds the initialization of the metadata service", file);
        return true;
    }

    /**
     * Whether the replay of the live sstables of the local metadata log and the metadata snapshots reaches the
     * initialization of the metadata service: replay starts from the latest snapshot, which must be one after
     * {@link Epoch#FIRST}, or, if there is none or reading it fails with an IOException, from the entries, which must
     * hold {@link Epoch#FIRST} and the initialization after it; other read failures stop replay. Memtables aren't
     * read: an entry whose flush failed stays in a memtable that never reaches an sstable.
     */
    private static boolean initializationInSSTables()
    {
        ColumnFamilyStore snapshots = store(SystemKeyspace.SNAPSHOT_TABLE_NAME);
        Pair<Long, Row> latest = latestLiveRow(snapshots);
        if (latest != null)
        {
            ByteBuffer bytes = value(latest.right, snapshots.metadata().getColumn(ByteBufferUtil.bytes("snapshot")));
            try
            {
                ClusterMetadata snapshot = MetadataSnapshots.fromBytes(bytes);
                if (snapshot != null)
                    return snapshot.epoch.getEpoch() == latest.left && snapshot.epoch.isAfter(Epoch.FIRST);
            }
            catch (IOException e)
            {
                logger.warn("Can't read the metadata snapshot of epoch {}", latest.left, e);
            }
            catch (RuntimeException e)
            {
                // replay fails on it too
                logger.warn("Can't read the metadata snapshot of epoch {}", latest.left, e);
                return false;
            }
        }

        ColumnFamilyStore log = store(SystemKeyspace.METADATA_LOG);
        return entryKind(log, Epoch.FIRST) == Transformation.Kind.PRE_INITIALIZE_CMS
               && entryKind(log, Epoch.FIRST.nextEpoch()) == Transformation.Kind.INITIALIZE_CMS;
    }

    /**
     * The kind of the entry of an epoch in the live sstables of the local metadata log, if its transformation is read
     * as replay reads it.
     */
    @Nullable
    private static Transformation.Kind entryKind(ColumnFamilyStore log, Epoch epoch)
    {
        Row entry = liveRow(log, epoch.getEpoch());
        if (entry == null)
            return null;
        ByteBuffer entryId = value(entry, log.metadata().getColumn(ByteBufferUtil.bytes("entry_id")));
        ByteBuffer kindId = value(entry, log.metadata().getColumn(ByteBufferUtil.bytes("kind")));
        ByteBuffer transformation = value(entry, log.metadata().getColumn(ByteBufferUtil.bytes("transformation")));
        if (entryId == null || kindId == null || transformation == null)
            return null;
        try
        {
            Transformation.Kind kind = Transformation.Kind.fromId(Int32Type.instance.compose(kindId));
            kind.fromVersionedBytes(transformation);
            return kind;
        }
        catch (IOException | RuntimeException e)
        {
            logger.warn("Can't read the local metadata log entry of epoch {}", epoch, e);
            return null;
        }
    }

    /**
     * The live row of a partition of a system table keyed by a bigint epoch, read from its live sstables.
     */
    @Nullable
    private static Row liveRow(ColumnFamilyStore cfs, long epoch)
    {
        DecoratedKey key = cfs.decorateKey(LongType.instance.decompose(epoch));
        try (ColumnFamilyStore.RefViewFragment view = cfs.selectAndReference(View.selectFunction(SSTableSet.LIVE)))
        {
            if (view.sstables.isEmpty())
                return null;

            List<UnfilteredRowIterator> partitions = new ArrayList<>(view.sstables.size());
            try
            {
                for (SSTableReader sstable : view.sstables)
                    partitions.add(sstable.rowIterator(key, Slices.ALL, ColumnFilter.all(cfs.metadata()), false, SSTableReadsListener.NOOP_LISTENER));
            }
            catch (Throwable t)
            {
                throw Throwables.unchecked(Throwables.close(t, partitions));
            }

            try (RowIterator partition = UnfilteredRowIterators.filter(UnfilteredRowIterators.merge(partitions), FBUtilities.nowInSeconds()))
            {
                return partition.hasNext() ? partition.next() : null;
            }
        }
    }

    /**
     * The epoch and live row of the first partition with a live row of a system table keyed by a bigint epoch, read
     * from its live sstables: the latest epoch, as these tables order their partitions from the latest epoch.
     */
    @Nullable
    private static Pair<Long, Row> latestLiveRow(ColumnFamilyStore cfs)
    {
        try (ColumnFamilyStore.RefViewFragment view = cfs.selectAndReference(View.selectFunction(SSTableSet.LIVE)))
        {
            if (view.sstables.isEmpty())
                return null;

            List<ISSTableScanner> scanners = new ArrayList<>(view.sstables.size());
            try
            {
                for (SSTableReader sstable : view.sstables)
                    scanners.add(sstable.getScanner());
            }
            catch (Throwable t)
            {
                throw Throwables.unchecked(ISSTableScanner.closeAllAndPropagate(scanners, t));
            }

            try (UnfilteredPartitionIterator merged = UnfilteredPartitionIterators.merge(scanners, UnfilteredPartitionIterators.MergeListener.NOOP);
                 PartitionIterator partitions = UnfilteredPartitionIterators.filter(merged, FBUtilities.nowInSeconds()))
            {
                while (partitions.hasNext())
                {
                    try (RowIterator partition = partitions.next())
                    {
                        if (partition.hasNext())
                            return Pair.create(LongType.instance.compose(partition.partitionKey().getKey()), partition.next());
                    }
                }
            }
        }
        return null;
    }

    @Nullable
    private static ByteBuffer value(Row row, ColumnMetadata column)
    {
        Cell<?> cell = row.getCell(column);
        return cell == null ? null : cell.buffer();
    }

    private static ColumnFamilyStore store(String table)
    {
        return Keyspace.open(SchemaConstants.SYSTEM_KEYSPACE_NAME).getColumnFamilyStore(table);
    }

    private static File file()
    {
        return new File(DatabaseDescriptor.getMetadataDirectory(), FILE);
    }

    @VisibleForTesting
    public static synchronized void resetForTesting()
    {
        loaded = false;
        atStartup = null;
    }
}
