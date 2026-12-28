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

package org.apache.cassandra.index.sai.disk.json;

import java.util.function.Function;

import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.io.util.ReadPattern;
import org.apache.cassandra.io.util.WrappingRebufferer;

/**
 * A trie as far as it is in memory. A look-up asks for the first page that isn't, and ends.
 */
final class LoadedPages extends WrappingRebufferer
{
    private final FileHandle file;
    private final Prefetches prefetches;
    private final Function<String, CorruptSSTableException> damaged;

    LoadedPages(FileHandle file, Prefetches prefetches, Function<String, CorruptSSTableException> damaged)
    {
        super(file.instantiateRebufferer(null, ReadPattern.RANDOM));
        this.file = file;
        this.prefetches = prefetches;
        this.damaged = damaged;
    }

    @Override
    public BufferHolder rebuffer(long position)
    {
        if (position < 0 || position >= fileLength())
            throw damaged.apply("Nothing is at " + position);
        if (!file.rebuffererFactory().isLoaded(position))
        {
            prefetches.ask(file, position, position + 1);
            throw new NotLoadedException(position);
        }
        return super.rebuffer(position);
    }

    static final class NotLoadedException extends RuntimeException
    {
        final long position;

        private NotLoadedException(long position)
        {
            super(null, null, false, false);
            this.position = position;
        }
    }
}
