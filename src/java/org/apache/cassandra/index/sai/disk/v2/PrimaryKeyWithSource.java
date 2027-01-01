/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.sai.disk.v2;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import javax.annotation.Nullable;

import io.github.jbellis.jvector.util.RamUsageEstimator;
import org.apache.cassandra.db.Clustering;
import org.apache.cassandra.db.DecoratedKey;
import org.apache.cassandra.dht.Token;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.PrimaryKeyMap;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.index.sai.utils.PrimaryKeyWithSortKey;
import org.apache.cassandra.utils.bytecomparable.ByteComparable;
import org.apache.cassandra.utils.bytecomparable.ByteSource;

public class PrimaryKeyWithSource implements PrimaryKey
{
    // see PrimaryKeyMap#rowIdSpace: the row id is only meaningful in maps of the same row id space
    private final Object sourceRowIdSpace;
    private final long sourceRowId;
    private PrimaryKey delegatePrimaryKey;
    // null once the whole key is loaded
    @Nullable
    private PrimaryKeyMap primaryKeyMap;
    private final PrimaryKey sourceSstableMinKey;
    private final PrimaryKey sourceSstableMaxKey;

    public PrimaryKeyWithSource(PrimaryKeyMap primaryKeyMap, long sstableRowId, PrimaryKey sourceSstableMinKey, PrimaryKey sourceSstableMaxKey)
    {
        this.primaryKeyMap = primaryKeyMap;
        this.sourceRowIdSpace = primaryKeyMap.rowIdSpace();
        this.sourceRowId = sstableRowId;
        this.sourceSstableMinKey = sourceSstableMinKey;
        this.sourceSstableMaxKey = sourceSstableMaxKey;
    }

    PrimaryKey primaryKey()
    {
        if (delegatePrimaryKey == null)
        {
            delegatePrimaryKey = primaryKeyMap.primaryKeyWithTokenFromRowId(sourceRowId);
        }

        return delegatePrimaryKey;
    }

    /**
     * @return of how many rows the keys can be loaded at the same time as this key now, 1 if it is loaded alone
     */
    public static int rowsAtOnce(PrimaryKeyWithSortKey key)
    {
        PrimaryKeyWithSource unread = unreadKey(key);
        return unread == null ? 1 : unread.primaryKeyMap.rowsAtOnce();
    }

    /**
     * Loads the keys for which {@link #rowsAtOnce} is more than 1, those of all SSTables at the same time.
     */
    public static void loadTogether(Collection<? extends PrimaryKeyWithSortKey> keys, QueryContext context)
    {
        Map<PrimaryKeyMap, KeysOfMap> byMap = new IdentityHashMap<>(4);
        for (PrimaryKeyWithSortKey key : keys)
        {
            PrimaryKeyWithSource unread = unreadKey(key);
            if (unread != null && unread.primaryKeyMap.rowsAtOnce() > 1)
                byMap.computeIfAbsent(unread.primaryKeyMap, map -> new KeysOfMap()).keys.add(unread);
        }

        for (Map.Entry<PrimaryKeyMap, KeysOfMap> ofMap : byMap.entrySet())
            ofMap.getValue().open(ofMap.getKey());

        boolean hasNext = true;
        while (hasNext)
        {
            hasNext = false;
            for (KeysOfMap ofMap : byMap.values())
                hasNext |= ofMap.load.askForNext();
        }

        for (KeysOfMap ofMap : byMap.values())
        {
            for (int i = 0; i < ofMap.keys.size(); i++)
            {
                context.checkpoint();
                PrimaryKeyWithSource key = ofMap.keys.get(i);
                key.delegatePrimaryKey = ofMap.load.key(i);
                key.primaryKeyMap = null;
            }
        }
    }

    @Nullable
    private static PrimaryKeyWithSource unreadKey(PrimaryKeyWithSortKey key)
    {
        if (!(key.primaryKey() instanceof PrimaryKeyWithSource))
            return null;
        PrimaryKeyWithSource withSource = (PrimaryKeyWithSource) key.primaryKey();
        return withSource.primaryKeyMap == null ? null : withSource;
    }

    private static final class KeysOfMap
    {
        private final List<PrimaryKeyWithSource> keys = new ArrayList<>();
        private PrimaryKeyMap.KeysOfRows load;

        private void open(PrimaryKeyMap map)
        {
            keys.sort(Comparator.comparingLong(PrimaryKeyWithSource::getSourceRowId));
            long[] rows = new long[keys.size()];
            for (int i = 0; i < rows.length; i++)
                rows[i] = keys.get(i).sourceRowId;
            load = map.keysOfRows(rows);
        }
    }

    private PrimaryKey loadedPrimaryKey()
    {
        if (primaryKeyMap != null)
        {
            delegatePrimaryKey = delegatePrimaryKey == null ? primaryKeyMap.loadedPrimaryKeyFromRowId(sourceRowId)
                                                            : delegatePrimaryKey.loadDeferred();
            primaryKeyMap = null; // Removes the no longer needed reference to the primary key map.
        }

        return delegatePrimaryKey;
    }

    public long getSourceRowId()
    {
        return sourceRowId;
    }

    /**
     * @return whether the source row id of this key is a row id of the provided map (see
     * {@link PrimaryKeyMap#rowIdSpace()}), so the map doesn't need to look the key up
     */
    public boolean hasRowIdsOf(PrimaryKeyMap primaryKeyMap)
    {
        return sourceRowIdSpace.equals(primaryKeyMap.rowIdSpace());
    }

    public boolean hasRowIdsOf(Object rowIdSpace)
    {
        return sourceRowIdSpace.equals(rowIdSpace);
    }

    @Override
    public PrimaryKey forStaticRow()
    {
        // We cannot use row awareness if we need a static row.
        return primaryKey().forStaticRow();
    }

    @Override
    public Token token()
    {
        return primaryKey().token();
    }

    @Override
    public DecoratedKey partitionKey()
    {
        return loadedPrimaryKey().partitionKey();
    }

    @Override
    public Clustering<?> clustering()
    {
        return loadedPrimaryKey().clustering();
    }

    @Override
    public PrimaryKey loadDeferred()
    {
        loadedPrimaryKey().loadDeferred();
        return this;
    }

    @Override
    public ByteSource asComparableBytes(ByteComparable.Version version)
    {
        return primaryKey().asComparableBytes(version);
    }

    @Override
    public ByteSource asComparableBytesMinPrefix(ByteComparable.Version version)
    {
        return primaryKey().asComparableBytesMinPrefix(version);
    }

    @Override
    public ByteSource asComparableBytesMaxPrefix(ByteComparable.Version version)
    {
        return primaryKey().asComparableBytesMaxPrefix(version);
    }

    @Override
    public int compareTo(PrimaryKey o)
    {
        if (o instanceof PrimaryKeyWithSource)
        {
            PrimaryKeyWithSource other = (PrimaryKeyWithSource) o;
            if (sourceRowIdSpace.equals(other.sourceRowIdSpace))
                return Long.compare(sourceRowId, other.sourceRowId);
            // Compare to the other source sstable's min and max keys to determine if the keys are comparable.
            // Note that these are already loaded into memory as part of the segment's metadata, so the comparison
            // is cheaper than loading the actual keys.
            if (sourceSstableMinKey.compareTo(other.sourceSstableMaxKey) > 0)
                return 1;
            if (sourceSstableMaxKey.compareTo(other.sourceSstableMinKey) < 0)
                return -1;
            // The comparison needs the whole keys then, and the other one loads its own
            if (token().equals(other.token()))
                return loadedPrimaryKey().compareTo(o);
        }
        else
        {
            if (sourceSstableMinKey.compareTo(o) > 0)
                return 1;
            if (sourceSstableMaxKey.compareTo(o) < 0)
                return -1;
        }

        return primaryKey().compareTo(o);
    }

    @Override
    public boolean equals(Object o)
    {
        if (o instanceof PrimaryKeyWithSource)
        {
            var other = (PrimaryKeyWithSource) o;
            // If they are from the same source sstable (and row ids, see PrimaryKeyMap#rowIdSpace), we can compare the
            // row ids directly.
            if (sourceRowIdSpace.equals(other.sourceRowIdSpace))
                return sourceRowId == other.sourceRowId;

            // If the source sstable primary key ranges do not intersect, the keys cannot be equal.
            if (sourceSstableMinKey.compareTo(other.sourceSstableMaxKey) > 0
                || sourceSstableMaxKey.compareTo(other.sourceSstableMinKey) < 0)
                return false;
        }

        return primaryKey().equals(o);
    }

    @Override
    public int hashCode()
    {
        return primaryKey().hashCode();
    }

    @Override
    public String toString()
    {
        return String.format("%s (source sstable: %s, %s)", delegatePrimaryKey, sourceRowIdSpace, sourceRowId);
    }

    @Override
    public long ramBytesUsed()
    {
        // Object header + 2 references (primaryKey, sourceRowIdSpace) + long value
        return RamUsageEstimator.NUM_BYTES_OBJECT_HEADER +
               2L * RamUsageEstimator.NUM_BYTES_OBJECT_REF +
               Long.BYTES +
               primaryKey().ramBytesUsed();
    }
}
