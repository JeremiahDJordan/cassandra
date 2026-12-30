/*
 * Copyright IBM Corp.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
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

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.util.Arrays;
import java.util.Random;

import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.utils.ChecksumType;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class SimpleChunkReaderTest
{
    private static final int KIB = 1024;
    private static final int LENGTH = 200 * KIB + 100;

    private final byte[] data = new byte[LENGTH];
    private final File dataFile = FileUtils.createTempFile("SimpleChunkReaderTest", "data");
    private final File crcFile = FileUtils.createTempFile("SimpleChunkReaderTest", "crc");
    private double crcCheckChance = 1.0;

    @BeforeClass
    public static void setupDD()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testChecksumsOfSmallerChunks() throws IOException
    {
        write(4 * KIB);
        for (int readSize : new int[]{ 4 * KIB, 16 * KIB, 64 * KIB })
            assertReads(readSize, SliceDescriptor.NONE, true);
    }

    @Test
    public void testChecksumsOfLargerChunksAreNotUsed() throws IOException
    {
        write(64 * KIB);
        assertReads(64 * KIB, SliceDescriptor.NONE, true);
        assertReads(4 * KIB, SliceDescriptor.NONE, false);
    }

    @Test
    public void testChecksumsOfAnotherFileAreNotUsed() throws IOException
    {
        write(4 * KIB);
        byte[] checksums = Files.readAllBytes(crcFile.toPath());
        for (int length : new int[]{ 0, 2, checksums.length - Integer.BYTES, checksums.length + Integer.BYTES })
        {
            Files.write(crcFile.toPath(), Arrays.copyOf(checksums, length));
            assertReads(4 * KIB, SliceDescriptor.NONE, false);
        }
        assertTrue(crcFile.tryDelete());
        assertReads(4 * KIB, SliceDescriptor.NONE, false);
    }

    @Test
    public void testSliceWithChecksumsOfOriginalFile() throws IOException
    {
        write(4 * KIB);
        // in the middle of the file, and up to its end
        for (SliceDescriptor slice : new SliceDescriptor[]{ new SliceDescriptor(70 * KIB + 5, 101 * KIB + 7, 16 * KIB),
                                                            new SliceDescriptor(70 * KIB + 5, LENGTH, 16 * KIB) })
        {
            Files.write(dataFile.toPath(), Arrays.copyOfRange(data, (int) slice.sliceStart, (int) Math.min(LENGTH, slice.sliceEnd)));
            assertReads(16 * KIB, slice, true);
        }
        // not at the start of a chunk
        SliceDescriptor unaligned = new SliceDescriptor(70 * KIB, 100 * KIB, 2 * KIB);
        Files.write(dataFile.toPath(), Arrays.copyOfRange(data, (int) unaligned.sliceStart, (int) unaligned.sliceEnd));
        assertReads(2 * KIB, unaligned, false);
    }

    @Test
    public void testDamagedData() throws IOException
    {
        write(4 * KIB);
        // in the second part with a checksum of a chunk, and in the last one, which is short
        for (int damaged : new int[]{ 21 * KIB, LENGTH - 1 })
        {
            byte[] damagedData = data.clone();
            damagedData[damaged] ^= 1;
            Files.write(dataFile.toPath(), damagedData);
            long chunk = damaged & -(16 * KIB);
            try (FileHandle handle = open(16 * KIB, SliceDescriptor.NONE))
            {
                Rebufferer reader = handle.instantiateRebufferer(null, ReadPattern.RANDOM);
                try
                {
                    assertThrows(CorruptSSTableException.class, () -> reader.rebuffer(damaged));
                    assertTrue(reader.rebuffer(chunk - 1).isCrcVerified());

                    crcCheckChance = 0.0;
                    Rebufferer.BufferHolder unchecked = reader.rebuffer(damaged);
                    assertFalse(unchecked.isCrcVerified());
                    assertEquals(damagedData[damaged], unchecked.buffer().get((int) (damaged - chunk)));

                    crcCheckChance = 1.0;
                    assertThrows(CorruptSSTableException.class, () -> reader.rebuffer(damaged));
                }
                finally
                {
                    reader.closeReader();
                }
            }
        }
    }

    @Test
    public void testVerifyingReadersOfDamagedData() throws IOException
    {
        write(4 * KIB);
        int damaged = 21 * KIB;
        byte[] damagedData = data.clone();
        damagedData[damaged] ^= 1;
        Files.write(dataFile.toPath(), damagedData);
        crcCheckChance = 0.0;
        for (boolean mmapped : new boolean[]{ false, true })
        {
            try (FileHandle handle = builder(16 * KIB, SliceDescriptor.NONE).mmapped(mmapped).complete())
            {
                assertDamagedPart(handle.rebuffererFactory().verifying(), 16 * KIB, 32 * KIB, LENGTH);
                assertDamagedPart(handle.rebuffererFactory().verifyingSmallestChunks(), 20 * KIB, 24 * KIB, LENGTH);
            }
        }
    }

    /** The chunks that are left are checked, and the last one is damaged if it is not whole. */
    @Test
    public void testVerifyingReadersOfTruncatedData() throws IOException
    {
        write(4 * KIB);
        for (int length : new int[]{ 160 * KIB, 150 * KIB + 100 })
        {
            Files.write(dataFile.toPath(), Arrays.copyOf(data, length));
            assertReads(4 * KIB, SliceDescriptor.NONE, false, length);
            for (boolean mmapped : new boolean[]{ false, true })
            {
                try (FileHandle handle = builder(16 * KIB, SliceDescriptor.NONE).mmapped(mmapped).complete())
                {
                    assertDamagedPart(handle.rebuffererFactory().verifyingSmallestChunks(), length & -(4 * KIB), length, length);
                }
            }
        }
    }

    /** Checks that all but the data from {@code start} to {@code end} can be read. */
    private static void assertDamagedPart(RebuffererFactory factory, int start, int end, int length)
    {
        Rebufferer reader = factory.instantiateRebufferer(false);
        try
        {
            for (int position = 0; position < length; position += KIB)
            {
                int current = position;
                if (position >= start && position < end)
                    assertThrows(CorruptSSTableException.class, () -> reader.rebuffer(current));
                else
                    assertTrue(reader.rebuffer(position).isCrcVerified());
            }
        }
        finally
        {
            reader.closeReader();
        }
    }

    private void write(int crcChunkSize) throws IOException
    {
        new Random(1).nextBytes(data);
        try (SequentialWriter writer = new ChecksummedSequentialWriter(dataFile, crcFile, crcChunkSize, null, ChecksumType.CRC32, SequentialWriterOption.DEFAULT))
        {
            writer.write(data);
            writer.finish();
        }
    }

    private FileHandle open(int readSize, SliceDescriptor slice)
    {
        return builder(readSize, slice).complete();
    }

    private FileHandle.Builder builder(int readSize, SliceDescriptor slice)
    {
        return new FileHandle.Builder(dataFile).bufferSize(readSize)
                                               .slice(slice)
                                               .withCrcFile(new FileHandle.Builder(crcFile))
                                               .withCrcCheckChance(() -> crcCheckChance);
    }

    /** Reads all of the file or slice, whose data must be right and verified or not as given. */
    private void assertReads(int readSize, SliceDescriptor slice, boolean isVerified)
    {
        assertReads(readSize, slice, isVerified, LENGTH);
    }

    private void assertReads(int readSize, SliceDescriptor slice, boolean isVerified, int fileLength)
    {
        try (FileHandle handle = open(readSize, slice))
        {
            Rebufferer reader = handle.instantiateRebufferer(null, ReadPattern.RANDOM);
            try
            {
                for (long position = slice.sliceStart; position < slice.dataEndOr(fileLength); position += readSize)
                {
                    Rebufferer.BufferHolder holder = reader.rebuffer(position);
                    assertEquals(isVerified, holder.isCrcVerified());
                    assertEquals(position, holder.offset());
                    int length = (int) Math.min(readSize, fileLength - position);
                    assertEquals(ByteBuffer.wrap(data, (int) position, length), holder.buffer());
                }
            }
            finally
            {
                reader.closeReader();
            }
        }
    }
}
