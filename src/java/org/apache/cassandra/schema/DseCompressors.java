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

package org.apache.cassandra.schema;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import javax.annotation.Nullable;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.exceptions.StartupException;
import org.apache.cassandra.io.compress.DeflateCompressor;
import org.apache.cassandra.io.compress.ICompressor;
import org.apache.cassandra.io.compress.LZ4Compressor;
import org.apache.cassandra.io.compress.SnappyCompressor;
import org.apache.cassandra.net.DseCompatRefusals;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.DseCompatibilityConfig.dseRelease;
import static org.apache.cassandra.net.DseCompatRefusals.Reason.ROLLBACK_UNREADABLE;

/**
 * In the DSE compatibility modes, refuses the start while a table is compressed with a compressor DSE does not read:
 * the node flushes and compacts with each table's compressor, and DSE cannot open such an sstable after a rollback.
 * Also refuses an encrypted table, which the upgrade from DSE does not support. Runs once the schema is loaded, before
 * the keyspaces are opened; a schema statement, a compression set over JMX and the table of a {@code CQLSSTableWriter}
 * are checked when they are given.
 */
public final class DseCompressors
{
    /** The compressors DSE 5.1, 6.8 and 6.9 read, encryption aside; they take the options this software does. */
    private static final Set<Class<? extends ICompressor>> READ_BY_DSE = Set.of(LZ4Compressor.class,
                                                                                SnappyCompressor.class,
                                                                                DeflateCompressor.class);

    private DseCompressors()
    {
    }

    /** @throws StartupException naming every table found, in a DSE mode only */
    public static void verifyAtStartup() throws StartupException
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        if (!mode.isDse())
            return;
        // this software's own local keyspaces use the default compressor
        List<String> unreadable = unreadable(Schema.instance.distributedKeyspacesWithLocalStrategy());
        if (!unreadable.isEmpty())
            throw new StartupException(StartupException.ERR_WRONG_CONFIG,
                                       DseCompatRefusals.refuse("starting with " + compressorsNotReadIn(mode),
                                                                ROLLBACK_UNREADABLE, unreadable));
    }

    /**
     * In a DSE mode, refuses a schema change after which a table is compressed with a compressor DSE does not read, or
     * encrypted, even under {@code allow_ddl}.
     * @throws InvalidRequestException naming those tables
     */
    public static void checkSchemaChange(Keyspaces after)
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        if (!mode.isDse())
            return;
        List<String> refused = unreadable(after);
        if (!refused.isEmpty())
            throw new InvalidRequestException(DseCompatRefusals.refuse(compressorsNotReadIn(mode),
                                                                       ROLLBACK_UNREADABLE, refused));
    }

    /**
     * Refuses to write {@code table} with a compressor DSE does not read, or encrypted, in a DSE mode of the node or
     * of the client.
     * @throws ConfigurationException naming the table
     */
    public static void checkTable(TableMetadata table)
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getOnDiskStorageCompatibilityMode();
        if (!mode.isDse())
            return;
        String refused = unreadable(table);
        if (refused != null)
            throw new ConfigurationException(DseCompatRefusals.refuse(compressorsNotReadIn(mode), ROLLBACK_UNREADABLE,
                                                                      List.of(refused)), false);
    }

    private static String compressorsNotReadIn(StorageCompatibilityMode mode)
    {
        return "compressors " + dseRelease(mode) + " does not read";
    }

    /** Every table or view of {@code keyspaces} DSE could not read, sorted. */
    private static List<String> unreadable(Iterable<KeyspaceMetadata> keyspaces)
    {
        List<String> tables = new ArrayList<>();
        for (KeyspaceMetadata keyspace : keyspaces)
        {
            for (TableMetadata table : keyspace.tablesAndViews())
            {
                String unreadable = unreadable(table);
                if (unreadable != null)
                    tables.add(unreadable);
            }
        }
        tables.sort(null);
        return tables;
    }

    /**
     * {@code table} as {@code keyspace.table (class)}, a compressor of another package than DSE's named in full, or
     * null when DSE reads its compressor.
     */
    @Nullable
    private static String unreadable(TableMetadata table)
    {
        CompressionParams compression = table.params.compression;
        if (!compression.isEnabled())
            return null;
        Class<?> klass = compression.klass();
        boolean encrypted = compression.getSstableCompressor().encryptionOnly() != null;
        if (!encrypted && READ_BY_DSE.contains(klass))
            return null;
        String compressor = LZ4Compressor.class.getPackage().equals(klass.getPackage()) ? klass.getSimpleName()
                                                                                        : klass.getName();
        return table.keyspace + '.' + table.name + " (" + compressor + (encrypted ? ", encrypted)" : ")");
    }
}
