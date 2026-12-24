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
package org.apache.cassandra.stress.generate.values;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.io.util.FileUtils;

/** Texts that are the lines of a UTF-8 file, one after the other. */
public class FileTexts extends Generator<String>
{
    private static final Map<String, TextFile> FILES = new ConcurrentHashMap<>();

    private final TextFile file;

    public FileTexts(String name, GeneratorConfig config)
    {
        super(UTF8Type.instance, config, name, String.class);
        file = FILES.computeIfAbsent(config.file, TextFile::new);
    }

    @Override
    public String generate()
    {
        return file.next();
    }

    /** Closes the files, which are opened again if they are needed. */
    public static void closeFiles()
    {
        for (TextFile file : FILES.values())
            FileUtils.closeQuietly(file.channel);
        FILES.clear();
    }

    private static final class TextFile
    {
        private final FileChannel channel;
        /** Where each line starts, and where one after the last would. */
        private long[] offsets = new long[1 << 20];
        private int count;
        private final AtomicLong used = new AtomicLong();

        private TextFile(String path)
        {
            channel = FileVectors.VectorFile.open(path);
            boolean isValid = false;
            try
            {
                ByteBuffer data = ByteBuffer.allocate(1 << 20);
                long position = 0;
                while (channel.read(data, position) > 0)
                {
                    for (int i = 0; i < data.position(); i++)
                    {
                        if (data.get(i) != '\n')
                            continue;
                        addLine(position + i + 1);
                    }
                    position += data.position();
                    data.clear();
                }
                // the last line need not end with a line feed
                if (position > offsets[count])
                    addLine(position + 1);
                if (count == 0)
                    throw new IllegalArgumentException(path + " has no lines");
                isValid = true;
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
            finally
            {
                if (!isValid)
                    FileUtils.closeQuietly(channel);
            }
        }

        private void addLine(long next)
        {
            if (++count == offsets.length)
                offsets = Arrays.copyOf(offsets, count * 2);
            offsets[count] = next;
        }

        private String next()
        {
            int line = (int) (used.getAndIncrement() % count);
            byte[] text = new byte[(int) (offsets[line + 1] - offsets[line] - 1)];
            ByteBuffer data = ByteBuffer.wrap(text);
            try
            {
                while (data.hasRemaining() && channel.read(data, offsets[line] + data.position()) > 0)
                {
                    // read the rest
                }
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
            return new String(text, StandardCharsets.UTF_8);
        }
    }
}
