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

package org.apache.cassandra.io.sstable;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import javax.annotation.Nullable;

import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.StorageAttachedIndex;
import org.apache.cassandra.index.sai.StorageAttachedIndexGroup;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.format.Version;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.sstable.format.big.BigFormat;
import org.apache.cassandra.io.sstable.format.bti.BtiFormat;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.schema.SchemaCompatibility;
import org.apache.cassandra.utils.StorageCompatibilityMode;

/**
 * Checks SSTable versions, checksums, compression and SAI components against the Apache rollback target.
 */
public final class ApacheReadability
{
    // The rollback targets do not change when a newer format becomes writable here.
    private static final String BIG_60 = "pa";
    private static final String BTI_50 = "da";
    private static final String BTI_60 = "ea";

    private ApacheReadability()
    {
    }

    public static boolean readsBti(StorageCompatibilityMode mode, String version)
    {
        return BTI_50.equals(version) || (mode == StorageCompatibilityMode.CASSANDRA_6 && BTI_60.equals(version));
    }

    /**
     * The reasons the Apache rollback target can't read the files of an sstable of {@code version} with {@code components},
     * compressed with {@code compression} unless it is null; empty if it can.
     */
    public static List<String> unreadable(StorageCompatibilityMode mode,
                                          org.apache.cassandra.io.sstable.format.Version version,
                                          Collection<Component> components,
                                          @Nullable CompressionParams compression)
    {
        List<String> reasons = new ArrayList<>();
        if (BigFormat.is(version.format) && version.version.compareTo(mode.isBefore(6) ? BigFormat.STORAGE_COMPATIBILITY_5_VERSION : BIG_60) > 0)
            reasons.add("big version " + version.version);
        if (BtiFormat.is(version.format) && !readsBti(mode, version.version))
            reasons.add("bti version " + version.version + ", while Apache Cassandra " + mode.major + ".0 reads only " +
                        (mode.isBefore(6) ? BTI_50 : BTI_50 + " and " + BTI_60));
        // Apache's sstableloader can send an entire SSTable without a digest.
        if (components.contains(Components.DIGEST_CRC32C))
            reasons.add("checksum type CRC32C");
        else if (components.contains(Components.DIGEST_CRC64NVME))
            reasons.add("checksum type CRC64NVME");
        if (compression != null)
            reasons.addAll(SchemaCompatibility.forApache(mode).compressionIncompatibilities("compression", compression));
        return reasons;
    }

    /**
     * The SAI components among {@code components} that Apache Cassandra didn't write.
     */
    public static List<String> dataStaxSAIComponents(Collection<Component> components)
    {
        List<String> names = new ArrayList<>();
        for (Component component : components)
        {
            if (!Version.isApacheComponentFileName(component.name) && Version.tryParseFileName(component.name).isPresent())
                names.add(component.name);
        }
        return names;
    }

    /**
     * Whether {@code sstable} has a complete group of components in Apache format for each SAI index of its table.
     * An Apache node needs all of them to receive the whole SSTable.
     */
    public static boolean hasCompleteAaGroups(SSTableReader sstable)
    {
        ColumnFamilyStore cfs = ColumnFamilyStore.getIfExists(sstable.metadata().id);
        StorageAttachedIndexGroup group = cfs == null ? null : StorageAttachedIndexGroup.getIndexGroup(cfs);
        if (group == null || group.getIndexes().isEmpty())
            return true;

        Set<IndexContext> contexts = new HashSet<>();
        for (StorageAttachedIndex index : group.getIndexes())
            contexts.add(index.getIndexContext());
        IndexDescriptor descriptor = IndexDescriptor.load(sstable, contexts);
        if (!isCompleteAa(descriptor.perSSTableComponents()))
            return false;
        for (IndexContext context : contexts)
        {
            if (!isCompleteAa(descriptor.perIndexComponents(context)))
                return false;
        }
        return true;
    }

    private static boolean isCompleteAa(IndexComponents.ForRead components)
    {
        return components.isComplete() && components.version().equals(Version.APACHE_AA);
    }
}
