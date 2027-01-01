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

package org.apache.cassandra.index.sai.disk;

import java.io.Closeable;
import java.io.IOException;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.disk.v2.PrimaryKeyWithSource;
import org.apache.cassandra.index.sai.utils.PrimaryKey;
import org.apache.cassandra.io.sstable.SSTableId;

/**
 * A bidirectional map of {@link PrimaryKey} to row Id. Implementations of this interface
 * are not expected to be threadsafe.
 * <p>
 * The lookups of a key ({@link #exactRowIdOrInvertedCeiling}, {@link #ceiling}, {@link #floor}) can only go forward:
 * to look up a key before an earlier lookup's, use a new map.
 */
@NotThreadSafe
public interface PrimaryKeyMap extends Closeable
{
    /**
     * A factory for creating {@link PrimaryKeyMap} instances. Implementations of this
     * interface are expected to be threadsafe.
     */
    interface Factory extends Closeable
    {
        /**
         * Creates a new {@link PrimaryKeyMap} instance
         *
         * @return a {@link PrimaryKeyMap}
         */
        PrimaryKeyMap newPerSSTablePrimaryKeyMap();

        /**
         * The same for a query, which can load several pages of a key at the same time.
         *
         * @param context of the query, whose thread is the only one that uses the map
         */
        default PrimaryKeyMap newPerSSTablePrimaryKeyMap(QueryContext context)
        {
            return newPerSSTablePrimaryKeyMap();
        }

        /**
         * The same for the best rows of a segment in the order of their rank. Nothing of their keys may be read until they
         * are needed, so that those of several rows can be loaded at the same time, see
         * {@link PrimaryKeyWithSource#loadTogether}.
         *
         * @param minKey of the segment
         * @param maxKey of the segment
         */
        default PrimaryKeyMap newPerSSTablePrimaryKeyMapForRanking(QueryContext context, PrimaryKey minKey, PrimaryKey maxKey)
        {
            return newPerSSTablePrimaryKeyMap(context);
        }

        /**
         * Returns the number of primary keys in the map. This is part of the factory because
         * it can be retrieved without opening the map.
         * @return the number of primary keys in the map
         */
        default long count()
        {
            try (PrimaryKeyMap map = newPerSSTablePrimaryKeyMap())
            {
                return map.count();
            }
            catch (IOException e)
            {
                throw new RuntimeException(e);
            }
        }

        /**
         * Returns the row id space shared by maps created by this factory, or {@code null} if unknown
         * without opening a map.
         */
        @Nullable
        default Object rowIdSpace()
        {
            return null;
        }

        /**
         * Whether per-SSTable metadata verified that the SSTable has no partition-level deletions or range tombstones.
         */
        default boolean hasNoCoveringDeletions()
        {
            return false;
        }

        @Override
        default void close() throws IOException
        {
        }
    }

    /**
     * Returns the {@link SSTableId} associated with this {@link PrimaryKeyMap}
     * @return an {@link SSTableId}
     */
    SSTableId<?> getSSTableId();

    /**
     * Identifies the row ids of this map: maps with equal row id spaces give the same row id to the same key.
     * The SSTable id by default; the components written by Apache Cassandra skip the rows without live data, so they
     * use {@link ApacheRowIdSpace}.
     */
    default Object rowIdSpace()
    {
        return getSSTableId();
    }

    final class ApacheRowIdSpace
    {
        private final SSTableId<?> sstableId;

        public ApacheRowIdSpace(SSTableId<?> sstableId)
        {
            this.sstableId = sstableId;
        }

        @Override
        public boolean equals(Object o)
        {
            return o instanceof ApacheRowIdSpace && sstableId.equals(((ApacheRowIdSpace) o).sstableId);
        }

        @Override
        public int hashCode()
        {
            return sstableId.hashCode() * 31 + 1;
        }

        @Override
        public String toString()
        {
            return sstableId + "(apache)";
        }
    }

    /**
     * Returns a {@link PrimaryKey} for a row ID
     *
     * @param sstableRowId the row Id to lookup
     * @return the {@link PrimaryKey} associated with the row Id
     */
    PrimaryKey primaryKeyFromRowId(long sstableRowId);

    /**
     * The same as {@link #primaryKeyFromRowId(long)}, whose token is read.
     */
    default PrimaryKey primaryKeyWithTokenFromRowId(long sstableRowId)
    {
        return primaryKeyFromRowId(sstableRowId);
    }

    /**
     * Loads the keys of several rows, as several steps whose pages don't depend on each other.
     */
    interface KeysOfRows
    {
        /**
         * Asks for the pages of the next step, after it has read those of the one before.
         *
         * @return false if there is no more step
         */
        boolean askForNext();

        /**
         * To be called after the last step.
         *
         * @param index of the row
         */
        PrimaryKey key(int index);
    }

    /**
     * @return of how many rows the keys can be loaded at the same time now, 1 if they are read one after the other
     */
    default int rowsAtOnce()
    {
        return 1;
    }

    /**
     * Only if {@link #rowsAtOnce()} can be more than 1.
     *
     * @param sstableRowIds in ascending order
     */
    default KeysOfRows keysOfRows(long[] sstableRowIds)
    {
        throw new UnsupportedOperationException();
    }

    /**
     * The same as {@link #primaryKeyFromRowId(long)} for a key of which more than the token is needed.
     */
    default PrimaryKey loadedPrimaryKeyFromRowId(long sstableRowId)
    {
        return primaryKeyFromRowId(sstableRowId).loadDeferred();
    }

    /**
     * Returns a {@link PrimaryKey} for a row Id
     *
     * Note: the lower and upper bounds are used to avoid reading the primary key from disk in the event
     * that compared primary keys are in non-overlapping ranges. The ranges can be within the table, and must
     * contain the row id. This requirement is not validated, as validation would remove the performance benefit
     * of this optimization.
     *
     * @param sstableRowId the row Id to lookup
     * @param lowerBound the inclusive lower bound of the primary key being created
     * @param upperBound the inclusive upper bound of the primary key being created
     * @return the {@link PrimaryKey} associated with the row Id
     */
    default PrimaryKey primaryKeyFromRowId(long sstableRowId, @Nonnull PrimaryKey lowerBound, @Nonnull PrimaryKey upperBound)
    {
        return primaryKeyFromRowId(sstableRowId);
    }

    /**
     * Returns a row Id for a {@link PrimaryKey}. If there is no such term, returns the `-(next row id) - 1` where
     * `next row id` is the row id of the next greatest {@link PrimaryKey} in the map.
     *
     * @param key the {@link PrimaryKey} to lookup
     * @return the row Id associated with the {@link PrimaryKey}
     */
    long exactRowIdOrInvertedCeiling(PrimaryKey key);

    /**
     * Returns the sstable row id associated with the least {@link PrimaryKey} greater than or equal to the given
     * {@link PrimaryKey}. If the {@link PrimaryKey} is a prefix of multiple {@link PrimaryKey}s in the map, e.g. it is
     * just a token or a token and a partition key, the row id associated with the least {@link PrimaryKey} will be
     * returned. If there is no {@link PrimaryKey} in the map that meets this definition, returns a negative value.
     *
     * @param key the {@link PrimaryKey} to lookup
     * @return an sstable row id or a negative value if no row is found
     */
    long ceiling(PrimaryKey key);

    /**
     * Returns the row id a skip to the given key starts from: {@link #ceiling} of the key, or the first row of its
     * token where telling the keys of a token apart requires reading them. {@link #isBefore} says which of the rows
     * from there on are before the key.
     *
     * @param key the {@link PrimaryKey} to lookup
     * @return a row id, negative only if no row is at or after the key
     */
    default long ceilingOfToken(PrimaryKey key)
    {
        return ceiling(key);
    }

    /**
     * Whether a row at or after {@link #ceilingOfToken} of the given key is before that key.
     */
    default boolean isBefore(long sstableRowId, PrimaryKey key)
    {
        return false;
    }

    /**
     * Returns the sstable row id associated with the greatest {@link PrimaryKey} less than or equal to the given
     * {@link PrimaryKey}. If the {@link PrimaryKey} is a prefix of multiple {@link PrimaryKey}s in the map, e.g. it is
     * just a token or a token and a partition key, the row id associated with the greatest {@link PrimaryKey} will be
     * returned. If there is no {@link PrimaryKey} in the map that meets this definition, returns a negative value.
     *
     * @param key the {@link PrimaryKey} to lookup
     * @return an sstable row id or a negative value if no row is found
     */
    long floor(PrimaryKey key);

    /**
     * Returns the number of primary keys in the map
     */
    long count();

    @Override
    default void close() throws IOException
    {
    }

    /**
     * When SAI_INDEX_READS_DISABLED is true, this is used to avoid loading SAI files to reduce disk access and memory usage
     */
    class DummyThrowingFactory implements Factory
    {
        @Override
        public PrimaryKeyMap newPerSSTablePrimaryKeyMap()
        {
            throw new UnsupportedOperationException("EmptyFactory doesn't support newPerSSTablePrimaryKeyMap()");
        }

        @Override
        public long count()
        {
            throw new UnsupportedOperationException("EmptyFactory doesn't support count()");
        }

        @Override
        public void close() throws IOException
        {
            // no-op
        }
    }
}
