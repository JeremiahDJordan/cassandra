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

package org.apache.cassandra.index.sai.disk.v10.dict;

import java.io.IOException;
import java.nio.ByteBuffer;

import org.apache.cassandra.io.util.PageAware;

/**
 * Page-oriented big-endian random-access source backing {@link V10PageCursor}.
 * Implementations own page lifetime and invalidation.
 */
public interface V10PageSource
{
    /**
     * @return the byte size of one cached page or chunk held by a cursor on this source
     */
    default int pageSize()
    {
        return PageAware.PAGE_SIZE;
    }

    /**
     * @return the byte offset in {@link #bigEndianPage()} when {@code length} bytes at {@code place} are
     *         already in the currently loaded page without loading another page, or {@code -1} otherwise
     */
    default int loadedOffset(long place, int length)
    {
        return -1;
    }

    /**
     * Loads the page of {@code place} if needed and returns its byte offset in {@link #bigEndianPage()} when
     * {@code length} bytes fit inside that page, or {@code -1} when they cross its end.
     */
    int contiguousOffset(long place, int length) throws IOException;

    /**
     * @return the loaded page in big-endian byte order, limited to this source's end
     */
    ByteBuffer bigEndianPage();

    int pageRemaining(long place);

    long length();

    String filePath();

    void readBytes(long place, byte[] dst, int dstOff, int length) throws IOException;

    V10PageSource clone();

    void release();
}
