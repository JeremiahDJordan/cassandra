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

package org.apache.cassandra.index.sai;

import java.util.List;
import java.util.function.LongSupplier;
import javax.annotation.Nullable;

import org.apache.cassandra.index.Index;
import org.apache.cassandra.io.sstable.format.SSTableReader;

/**
 * An index that has its own files beside those of each sstable, with what the virtual tables show of it. A value is
 * {@code null} if it has no meaning for this kind of index.
 */
public interface AttachedIndex extends Index
{
    enum SSTableStatus
    {
        READY,
        MISSING,
        /** The files were there and can't be used. */
        DAMAGED,
        /** The sstable has a row that the index can't have, so another build would fail as well. */
        REFUSED
    }

    /** What the index has of an sstable. */
    final class SSTableState
    {
        public final SSTableReader sstable;
        public final SSTableStatus status;
        @Nullable
        public final String version;
        @Nullable
        public final Long cellCount;
        @Nullable
        public final Long minRowId;
        @Nullable
        public final Long maxRowId;
        /** Ask for the lengths of files, which is only done if somebody wants to know. */
        @Nullable
        private final LongSupplier sharedDiskSize;
        @Nullable
        private final LongSupplier diskSize;

        private SSTableState(SSTableReader sstable, SSTableStatus status, @Nullable String version, @Nullable Long cellCount, @Nullable Long minRowId, @Nullable Long maxRowId,
                             @Nullable LongSupplier sharedDiskSize, @Nullable LongSupplier diskSize)
        {
            this.sstable = sstable;
            this.status = status;
            this.version = version;
            this.cellCount = cellCount;
            this.minRowId = minRowId;
            this.maxRowId = maxRowId;
            this.sharedDiskSize = sharedDiskSize;
            this.diskSize = diskSize;
        }

        public static SSTableState ready(SSTableReader sstable, String version, long cellCount, @Nullable Long minRowId, @Nullable Long maxRowId,
                                         @Nullable LongSupplier sharedDiskSize, LongSupplier diskSize)
        {
            return new SSTableState(sstable, SSTableStatus.READY, version, cellCount, minRowId, maxRowId, sharedDiskSize, diskSize);
        }

        public static SSTableState without(SSTableReader sstable, SSTableStatus status)
        {
            return new SSTableState(sstable, status, null, null, null, null, null, null);
        }

        /**
         * @return the size of the files that the indexes of the table share
         */
        @Nullable
        public Long sharedDiskSize()
        {
            return sharedDiskSize == null ? null : sharedDiskSize.getAsLong();
        }

        /**
         * @return the size of the files that only this index has
         */
        @Nullable
        public Long diskSize()
        {
            return diskSize == null ? null : diskSize.getAsLong();
        }

        /**
         * @return whether nothing in the sstable has a value for the index
         */
        public boolean isEmpty()
        {
            return status == SSTableStatus.READY && cellCount == 0;
        }
    }

    String columnName();

    @Nullable
    Boolean isString();

    @Nullable
    String analyzer();

    /**
     * @return the size of the files that the indexes of the table share
     */
    @Nullable
    Long sharedDiskSize();

    /**
     * @return whether some sstables are built in the background, which the index manager doesn't know of
     */
    default boolean isBuildingInBackground()
    {
        return false;
    }

    /**
     * @return one for each complete sstable that a search reads. One that was just added can be missing for a moment
     */
    List<SSTableState> sstables();
}
