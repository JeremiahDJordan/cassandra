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

import java.io.EOFException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.FileChannel;
import java.nio.charset.StandardCharsets;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import org.apache.cassandra.db.marshal.FloatType;
import org.apache.cassandra.db.marshal.VectorType;
import org.apache.cassandra.io.util.FileUtils;

/**
 * Vectors of floats from an .fvecs file or an .npy file of a two-dimensional array of 32-bit floats. Each one is used once
 * before any is repeated, whatever the row, in an order in which neighbours in the file are far apart.
 */
public class FileVectors extends Generator<List<Float>>
{
    private static final Map<String, VectorFile> FILES = new ConcurrentHashMap<>();

    private final VectorFile file;
    private final ByteBuffer buffer;

    public FileVectors(String name, int dimension, GeneratorConfig config)
    {
        super(VectorType.getInstance(FloatType.instance, dimension), config, name, List.class);
        file = FILES.computeIfAbsent(config.file, VectorFile::new);
        if (file.dimension != dimension)
            throw new IllegalArgumentException(config.file + " has vectors of dimension " + file.dimension + ", not " + dimension);
        buffer = ByteBuffer.allocateDirect(dimension * Float.BYTES).order(ByteOrder.LITTLE_ENDIAN);
    }

    @Override
    public List<Float> generate()
    {
        file.readNext(buffer);
        List<Float> vector = new ArrayList<>(file.dimension);
        for (int i = 0; i < file.dimension; i++)
            vector.add(buffer.getFloat(i * Float.BYTES));
        return vector;
    }

    /** Closes the files, which are opened again if they are needed. */
    public static void closeFiles()
    {
        for (VectorFile file : FILES.values())
            FileUtils.closeQuietly(file.channel);
        FILES.clear();
    }

    static final class VectorFile
    {
        private static final Pattern NPY_HEADER = Pattern.compile("'descr': '<f4', 'fortran_order': False, 'shape': \\((\\d+), (\\d+)\\)");

        private final FileChannel channel;
        private final int dimension;
        private final long count;
        /** Where the floats of the first vector start, and how far apart vectors are. */
        private final long offset;
        private final long recordLength;
        /** Has no divisor in common with the count, so that its multiples go through all vectors. */
        private final long step;
        private final AtomicLong used = new AtomicLong();

        private VectorFile(String path)
        {
            channel = open(path);
            boolean isValid = false;
            try
            {
                if (path.endsWith(".fvecs"))
                {
                    dimension = read(0, Integer.BYTES).getInt(0);
                    offset = Integer.BYTES;
                    if (dimension <= 0)
                        throw new IllegalArgumentException(path + " has vectors of dimension " + dimension);
                    recordLength = Integer.BYTES + (long) dimension * Float.BYTES;
                    count = channel.size() / recordLength;
                    if (channel.size() % recordLength != 0)
                        throw new IllegalArgumentException(path + " is not an .fvecs file of complete vectors");
                }
                else
                {
                    int headerLength = read(8, Short.BYTES).getShort(0) & 0xFFFF;
                    Matcher header = NPY_HEADER.matcher(StandardCharsets.ISO_8859_1.decode(read(10, headerLength)));
                    if (!header.find())
                        throw new IllegalArgumentException(path + " is not an .npy file of rows of 32-bit floats");
                    count = Long.parseLong(header.group(1));
                    dimension = Integer.parseInt(header.group(2));
                    offset = 10 + headerLength;
                    recordLength = (long) dimension * Float.BYTES;
                }
                if (count <= 0 || dimension <= 0)
                    throw new IllegalArgumentException(path + " has no vectors");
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
            long candidate = (long) (count * 0.6180339887);
            while (gcd(candidate, count) != 1)
                ++candidate;
            step = candidate;
        }

        static FileChannel open(String path)
        {
            try
            {
                return FileChannel.open(Paths.get(path));
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }

        private static long gcd(long a, long b)
        {
            return b == 0 ? a : gcd(b, a % b);
        }

        private ByteBuffer read(long position, int length) throws IOException
        {
            ByteBuffer data = ByteBuffer.allocate(length).order(ByteOrder.LITTLE_ENDIAN);
            read(data, position);
            return data;
        }

        private void read(ByteBuffer data, long position) throws IOException
        {
            data.clear();
            while (data.hasRemaining())
            {
                if (channel.read(data, position + data.position()) < 0)
                    throw new EOFException();
            }
            data.flip();
        }

        private void readNext(ByteBuffer data)
        {
            long index = used.getAndIncrement() % count * step % count;
            try
            {
                read(data, offset + index * recordLength);
            }
            catch (IOException e)
            {
                throw new UncheckedIOException(e);
            }
        }
    }
}
