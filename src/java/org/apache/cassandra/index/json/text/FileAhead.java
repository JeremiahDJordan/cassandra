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
package org.apache.cassandra.index.json.text;

import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.Prefetches;

/**
 * Asks for parts of a file on disk.
 */
public final class FileAhead implements TextFiles.Ahead
{
    private final FileHandle file;
    /** Of this part in the file. */
    private final long start;
    private final long length;

    /**
     * @param file which stays that of the caller
     * @param start of the part that is asked for in the file
     */
    public FileAhead(FileHandle file, long start, long length)
    {
        this.start = start;
        this.length = length;
        this.file = file;
    }

    @Override
    public void ask(long from, long to)
    {
        file.rebuffererFactory().willNeed(start + from, start + Math.min(to, length));
    }

    @Override
    public long length()
    {
        return length;
    }

    @Override
    public long start()
    {
        return start;
    }

    @Override
    public boolean isCached()
    {
        return file.rebuffererFactory().chunkSize() > 0;
    }

    @Override
    public long ask(Prefetches loads, long from, long to)
    {
        if (isCached())
            return loads.ask(file, start + from, start + Math.min(to, length)) == start + Math.min(to, length) ? to : from;
        ask(from, to);
        return to;
    }
}
