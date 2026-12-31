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

/**
 * A file as far as its chunks are in the chunk cache, for a look-up that goes from page to page. It ends at the first
 * page that would have to be loaded, so that the pages which several look-ups miss can be asked for together.
 */
public final class LoadedPages extends WrappingRebufferer
{
    private final FileHandle file;
    private boolean isWaiting;
    private boolean isClosed;

    public LoadedPages(FileHandle file)
    {
        this(file, file.instantiateRebufferer(null, ReadPattern.RANDOM));
    }

    /**
     * @param rebufferer of the file, which is closed with this one
     */
    public LoadedPages(FileHandle file, Rebufferer rebufferer)
    {
        super(rebufferer);
        this.file = file;
    }

    /**
     * @return a reader of these pages, which are closed with it
     */
    public RandomAccessReader createReader()
    {
        return new RandomAccessReader(this, file.order, Rebufferer.EMPTY);
    }

    /**
     * @param isWaiting whether missing pages are loaded from now on, as by any other reader
     */
    public void setWaiting(boolean isWaiting)
    {
        this.isWaiting = isWaiting;
    }

    /**
     * @throws NotLoadedException if the page is missing
     */
    @Override
    public BufferHolder rebuffer(long position)
    {
        if (isWaiting)
            return super.rebuffer(position);
        BufferHolder page = super.rebufferIfLoaded(position);
        if (page == null)
            throw new NotLoadedException(this, position, position + 1);
        return page;
    }

    /**
     * Ends this reader, also after a look-up that failed and has still a page. A second call does nothing.
     */
    @Override
    public void closeReader()
    {
        if (isClosed)
            return;
        isClosed = true;
        if (buffer != null)
            release();
        super.closeReader();
    }

    /**
     * Does the same. The file stays open, whose mapping all readers share.
     */
    @Override
    public void close()
    {
        closeReader();
    }

    public static final class NotLoadedException extends RuntimeException
    {
        private final LoadedPages pages;
        public final long position;
        private final long end;

        private NotLoadedException(LoadedPages pages, long position, long end)
        {
            super(null, null, false, false);
            this.pages = pages;
            this.position = position;
            this.end = end;
        }

        /**
         * @return the same for a reader that goes on up to the end
         */
        public NotLoadedException upTo(long end)
        {
            return new NotLoadedException(pages, position, end);
        }

        /**
         * Asks for the page that is missing.
         *
         * @return false if no more can be asked for now
         */
        public boolean ask(Prefetches prefetches)
        {
            return prefetches.ask(pages.file, position, end) > position;
        }

        /**
         * Waits until the page is there.
         */
        public void load()
        {
            // the reader that missed it can be closed
            Rebufferer reader = pages.file.instantiateRebufferer(null, ReadPattern.RANDOM);
            try
            {
                reader.rebuffer(position).release();
            }
            finally
            {
                reader.closeReader();
            }
        }
    }
}
