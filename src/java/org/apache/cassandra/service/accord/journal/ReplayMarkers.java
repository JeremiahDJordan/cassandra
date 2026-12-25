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

package org.apache.cassandra.service.accord.journal;

import java.io.IOException;
import java.io.UncheckedIOException;

import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileInputStreamPlus;
import org.apache.cassandra.io.util.FileOutputStreamPlus;
import org.apache.cassandra.utils.SyncUtil;

import static org.apache.cassandra.config.DatabaseDescriptor.getAccordJournalDirectory;

public class ReplayMarkers
{
    public static File startMarker()
    {
        return new File(getAccordJournalDirectory(), "started");
    }

    public static File safeStopMarker()
    {
        return new File(getAccordJournalDirectory(), "stopped");
    }

    // TODO (required): add checksummed version and default to this (but support unchecksummed for manual editing)
    static void writeMarker(File file, long timestamp)
    {
        File directory = file.parent();
        File tmpFile = new File(directory, file.name() + ".tmp");
        try (FileOutputStreamPlus out = new FileOutputStreamPlus(tmpFile))
        {
            out.writeBytes(Long.toString(timestamp));
            out.flush();
            out.sync();
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
        // new segment files have to be durable before a stop marker is
        SyncUtil.trySyncDir(directory);
        tmpFile.move(file);
        SyncUtil.trySyncDir(directory);
    }

    public static long readStartMarker()
    {
        return readMarker(startMarker());
    }

    public static long readStopMarker()
    {
        return readMarker(safeStopMarker());
    }

    public static long readMarker(File file)
    {
        if (!file.exists())
            return -1L;

        try (FileInputStreamPlus in = new FileInputStreamPlus(file))
        {
            StringBuilder sb = new StringBuilder(8);
            for (int b = in.read(); b >= 0 ; b = in.read())
                sb.append((char)b);
            return Long.parseLong(sb.toString());
        }
        catch (IOException e)
        {
            throw new UncheckedIOException(e);
        }
    }

    public static File saveDirectory()
    {
        return new File(getAccordJournalDirectory(), "save_state");
    }
}
