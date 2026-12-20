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
import java.nio.charset.StandardCharsets;

import javax.annotation.Nullable;

import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Preconditions;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.Keyspace;
import org.apache.cassandra.db.SystemKeyspace;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.FSWriteError;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileOutputStreamPlus;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.schema.SchemaConstants;
import org.apache.cassandra.utils.JVMStabilityInspector;
import org.apache.cassandra.utils.StorageCompatibilityMode;
import org.apache.cassandra.utils.SyncUtil;

/**
 * The storage compatibility mode in which a node first ran this release, that of the release it upgrades from, kept in
 * {@link #FILE} of its metadata directory from its first start in that mode until the local metadata log holds the
 * initialization of the metadata service. Until then, the system_schema tables keep that mode's layouts in every mode
 * the node starts in.
 */
public final class UpgradeSourceRecord
{
    private static final Logger logger = LoggerFactory.getLogger(UpgradeSourceRecord.class);

    public static final String FILE = "upgrade_source_mode";
    private static final String TEMPORARY_FILE = FILE + ".tmp";

    private static volatile boolean loaded;
    @Nullable
    private static volatile StorageCompatibilityMode atStartup;

    private UpgradeSourceRecord()
    {
    }

    /**
     * The mode the record held when this process first asked for it, which the schema keyspace does before it builds
     * the local keyspaces; null if there was no record. Writing or removing the record later doesn't change it.
     */
    @Nullable
    public static StorageCompatibilityMode atStartup()
    {
        if (loaded)
            return atStartup;
        synchronized (UpgradeSourceRecord.class)
        {
            if (!loaded && DatabaseDescriptor.getMetadataDirectory() != null)
            {
                atStartup = read();
                loaded = true;
            }
            return atStartup;
        }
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
        if (mode == null || !mode.isBefore(6) || !mode.isSupported())
            throw new ConfigurationException(String.format("%s holds '%s', not a storage_compatibility_mode a node upgrades from", file, value), false);
        return mode;
    }

    /**
     * Records the mode of a start before the metadata service is initialized, one a node upgrades from, replacing the
     * record atomically: the new content is synced before the rename, and the directory after it.
     */
    public static synchronized void record(StorageCompatibilityMode mode)
    {
        Preconditions.checkArgument(mode.isBefore(6) && mode.isSupported(), "%s is not a storage_compatibility_mode a node upgrades from", mode);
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
     * Removes the record after this node has enacted the initialization of the metadata service, once the local
     * metadata log and the metadata snapshots are flushed. If the flush fails, the record stays until a start whose
     * local metadata log is complete.
     */
    public static synchronized void removeAfterInitialization()
    {
        try
        {
            for (String table : new String[]{ SystemKeyspace.METADATA_LOG, SystemKeyspace.SNAPSHOT_TABLE_NAME })
                store(table).forceBlockingFlush(ColumnFamilyStore.FlushReason.INTERNALLY_FORCED);
        }
        catch (Throwable t)
        {
            JVMStabilityInspector.inspectThrowable(t);
            logger.warn("Could not flush the local metadata tables; keeping {} until a later start", file(), t);
            return;
        }
        remove();
    }

    /**
     * Removes the record, if there is one, as the local metadata log holds the initialization of the metadata service.
     */
    public static synchronized void remove()
    {
        File file = file();
        if (!file.exists())
            return;
        file.delete();
        SyncUtil.trySyncDir(file.parent());
        logger.info("Removed {}: the local metadata log holds the initialization of the metadata service", file);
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
