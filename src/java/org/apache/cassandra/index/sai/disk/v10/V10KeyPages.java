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
package org.apache.cassandra.index.sai.disk.v10;

import java.io.Closeable;
import javax.annotation.Nullable;
import javax.annotation.concurrent.NotThreadSafe;

import com.google.common.primitives.Ints;

import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.Prefetches;
import org.apache.cassandra.io.util.RebuffererFactory;

/**
 * Loads pages of the key files that a primary key map of a query reads soon, while it reads others.
 */
@NotThreadSafe
final class V10KeyPages implements Closeable
{
    private final QueryContext context;
    @Nullable
    private Prefetches prefetches;

    private V10KeyPages(QueryContext context)
    {
        this.context = context;
    }

    /**
     * @return {@code null} if no page can be loaded before it is read
     */
    @Nullable
    static V10KeyPages of(@Nullable QueryContext context, FileHandle file)
    {
        return context != null && file.rebuffererFactory().usesChunkCache() ? new V10KeyPages(context) : null;
    }

    /**
     * @param file one of the files, whose pages are as large as those of the others
     * @param pagesOfRow how many a step loads at most for a row
     * @return for how many rows the query can load the pages at the same time now
     */
    int rowsAtOnce(FileHandle file, int pagesOfRow)
    {
        long bytesOfRow = (long) pagesOfRow * Math.max(PageAware.PAGE_SIZE, file.rebuffererFactory().chunkSize());
        return Ints.saturatedCast(Math.max(1, context.prefetches().available() / bytesOfRow));
    }

    /**
     * For loops over many rows, which read a page themselves if it couldn't be asked for.
     */
    void checkpoint()
    {
        context.checkpoint();
    }

    /**
     * Starts to load what was asked for.
     */
    void start()
    {
        if (prefetches != null)
            prefetches.start();
    }

    @Override
    public void close()
    {
        if (prefetches != null)
            prefetches.close();
    }

    /**
     * One of the files.
     */
    final class OfFile
    {
        private final FileHandle file;
        private final RebuffererFactory pages;
        private final long pageMask;
        /** The last one asked about, which the reader of the file still has or reads next. */
        private long lastPage = -1;

        OfFile(FileHandle file)
        {
            this.file = file;
            this.pages = file.rebuffererFactory();
            this.pageMask = -pages.chunkSize();
        }

        /**
         * Asks for the page at the position if it has to be loaded.
         *
         * @param position negative if nothing is read from the file
         */
        void ask(long position)
        {
            long page = position & pageMask;
            if (position < 0 || page == lastPage)
                return;
            lastPage = page;
            if (pages.firstMissingChunk(position, position + 1) > position)
                return;
            if (prefetches == null)
                prefetches = context.prefetches().part();
            prefetches.ask(file, position, position + 1);
        }
    }
}
