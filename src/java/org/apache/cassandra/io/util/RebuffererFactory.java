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

package org.apache.cassandra.io.util;

import javax.annotation.Nullable;

/**
 * Interface for the classes that can be used to instantiate rebufferers over a given file.
 *
 * These are one of two types:
 *  - chunk sources (e.g. SimpleReadRebufferer) which instantiate a buffer managing rebufferer referencing
 *    themselves.
 *  - thread-safe shared rebufferers (e.g. MmapRebufferer) which directly return themselves.
 */
public interface RebuffererFactory extends ReaderFileProxy
{
    Rebufferer instantiateRebufferer(boolean isScan);

    /**
     * Returns a rebufferer that bypasses the chunk cache without enabling sequential read-ahead buffers.
     */
    default Rebufferer instantiateUncachedRebufferer()
    {
        return instantiateRebufferer(false);
    }

    /**
     * A factory for the same file that bypasses the chunk cache, and whose rebufferers check the checksum of every chunk
     * they read that has one, whatever {@code crc_check_chance} is. It is only valid while this factory is.
     */
    default RebuffererFactory verifying()
    {
        return this;
    }

    /**
     * Like {@link #verifying()}, with chunks of the smallest size that has a checksum, so that not more than necessary cannot
     * be read of damaged data.
     */
    default RebuffererFactory verifyingSmallestChunks()
    {
        return verifying();
    }

    /**
     * A factory for the same file that bypasses the chunk cache, and whose rebufferers also give uncompressed data whose
     * checksum is wrong. It is only valid while this factory is.
     */
    default RebuffererFactory withoutChecksums()
    {
        return this;
    }

    /**
     * Returns true when rebufferers returned by {@link #instantiateRebufferer(boolean)} for {@code isScan} satisfy
     * {@link Rebufferer#supportsConcurrentHolders()}.
     */
    default boolean supportsConcurrentHolders(boolean isScan)
    {
        return false;
    }

    /**
     * If the {@link Rebufferer} created by this factory rebuffered in "chunks" of a fixed size, the size (> 0) of those
     * chunks. Otherwise, this should return a value <= 0.
     */
    int chunkSize();

    void invalidateIfCached(long position);

    /**
     * @return whether the chunks are kept in the chunk cache, so that they can be loaded before they are needed
     */
    default boolean usesChunkCache()
    {
        return false;
    }

    /**
     * @return whether the chunk at the position can be read without waiting for its load, as far as this factory knows.
     * It doesn't count as a use of the chunk.
     */
    default boolean isLoaded(long position)
    {
        return true;
    }

    /**
     * @return the position of the first chunk of a part of the file that is neither in memory nor being loaded, or the
     * end of the part if there is none. A factory without chunks in memory has none.
     */
    default long firstMissingChunk(long from, long to)
    {
        return to;
    }

    /**
     * Loads chunks into memory that a reader will need soon, with one read, except for those that are there. What lies
     * between them is read, but not kept.
     *
     * @param positions of the chunks in order, all between two multiples of {@link #prefetchSize}
     */
    default void prefetch(long[] positions)
    {
    }

    /**
     * @return what compares the pages of the file before a reader gets them, {@code null} if nothing does
     */
    @Nullable
    default PageCheck pageCheck()
    {
        return null;
    }

    /**
     * Lets the system read a part of a mapped file that a reader will need soon.
     */
    default void willNeed(long from, long to)
    {
    }

    /**
     * @return how much can be loaded with one read, the size of a chunk or a larger power of 2
     */
    default int prefetchSize()
    {
        return chunkSize();
    }
}
