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

package org.apache.cassandra.io.util;

import java.nio.ByteBuffer;
import javax.annotation.Nullable;

import org.apache.cassandra.io.sstable.CorruptSSTableException;

/**
 * Compares the pages of a file with checksums that are kept somewhere else, see {@link FileHandle.Builder#comparePages}. It is closed with the file, and mustn't have a
 * reference to it, or nobody would notice if it isn't closed.
 */
public interface PageCheck extends AutoCloseable
{
    /**
     * @param position of the first page in the file
     * @param pages what was read from there on, whole pages up to the end of the file. Its position and its limit stay as they are
     * @return whether all of them are as they were written
     */
    boolean fits(long position, ByteBuffer pages);

    /**
     * Called when a page doesn't fit, also when it is read again.
     *
     * @return the exception for the reader
     */
    CorruptSSTableException damaged(long position);

    /**
     * Asks for the checksums of a part of the file that is read soon.
     *
     * @param prefetches of the request that reads it, {@code null} if the files are mapped
     * @param file that is read, {@code null} without these
     */
    void ask(@Nullable Prefetches prefetches, @Nullable FileHandle file, long from, long to);

    @Override
    default void close()
    {
    }
}
