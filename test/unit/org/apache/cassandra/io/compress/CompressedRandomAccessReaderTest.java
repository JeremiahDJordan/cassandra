/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.cassandra.io.compress;

import java.io.EOFException;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.util.Arrays;
import java.util.Random;

import org.assertj.core.api.Assertions;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ClusteringComparator;
import org.apache.cassandra.db.marshal.BytesType;
import org.apache.cassandra.exceptions.ConfigurationException;
import org.apache.cassandra.io.sstable.CorruptSSTableException;
import org.apache.cassandra.io.sstable.metadata.MetadataCollector;
import org.apache.cassandra.io.util.DataPosition;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.FileUtils;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.io.util.SequentialWriter;
import org.apache.cassandra.io.util.SequentialWriterOption;
import org.apache.cassandra.schema.CompressionParams;
import org.apache.cassandra.utils.ChecksumType;
import org.apache.cassandra.utils.SyncUtil;

import static org.apache.cassandra.config.Config.DiskAccessMode;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class CompressedRandomAccessReaderTest
{
    @BeforeClass
    public static void setupDD()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testResetAndTruncate() throws IOException
    {
        // test reset in current buffer or previous one
        testResetAndTruncate(FileUtils.createTempFile("normal", "1"), false, DiskAccessMode.standard, 10);
        testResetAndTruncate(FileUtils.createTempFile("normal", "2"), false, DiskAccessMode.standard, CompressionParams.DEFAULT_CHUNK_LENGTH);
    }

    @Test
    public void testResetAndTruncateCompressed() throws IOException
    {
        // test reset in current buffer or previous one
        testResetAndTruncate(FileUtils.createTempFile("compressed", "1"), true, DiskAccessMode.standard, 10);
        testResetAndTruncate(FileUtils.createTempFile("compressed", "2"), true, DiskAccessMode.standard, CompressionParams.DEFAULT_CHUNK_LENGTH);
    }

    @Test
    public void testResetAndTruncateCompressedMmap() throws IOException
    {
        // test reset in current buffer or previous one
        testResetAndTruncate(FileUtils.createTempFile("compressed_mmap", "1"), true, DiskAccessMode.mmap, 10);
        testResetAndTruncate(FileUtils.createTempFile("compressed_mmap", "2"), true, DiskAccessMode.mmap, CompressionParams.DEFAULT_CHUNK_LENGTH);
    }

    @Test
    public void testResetAndTruncateCompressedUncompressedChunks() throws IOException
    {
        // test reset in current buffer or previous one
        testResetAndTruncate(FileUtils.createTempFile("compressed_uchunks", "1"), true, DiskAccessMode.standard, 10);
        testResetAndTruncate(FileUtils.createTempFile("compressed_uchunks", "2"), true, DiskAccessMode.standard, CompressionParams.DEFAULT_CHUNK_LENGTH);
    }

    @Test
    public void testResetAndTruncateCompressedUncompressedChunksMmap() throws IOException
    {
        // test reset in current buffer or previous one
        testResetAndTruncate(FileUtils.createTempFile("compressed_uchunks_mmap", "1"), true, DiskAccessMode.mmap, 10);
        testResetAndTruncate(FileUtils.createTempFile("compressed_uchunks_mmap", "2"), true, DiskAccessMode.mmap, CompressionParams.DEFAULT_CHUNK_LENGTH);
    }

    @Test
    public void test6791() throws IOException, ConfigurationException
    {
        File f = FileUtils.createTempFile("compressed6791_", "3");
        String filename = f.absolutePath();
        MetadataCollector sstableMetadataCollector = new MetadataCollector(new ClusteringComparator(BytesType.instance));
        try(CompressedSequentialWriter writer = new CompressedSequentialWriter(f, new File(filename + ".metadata"),
                                                                               null, ChecksumType.CRC32, SequentialWriterOption.DEFAULT,
                                                                               CompressionParams.snappy(32),
                                                                               sstableMetadataCollector))
        {

            for (int i = 0; i < 20; i++)
                writer.write("x".getBytes());

            DataPosition mark = writer.mark();
            // write enough garbage to create new chunks:
            for (int i = 0; i < 40; ++i)
                writer.write("y".getBytes());

            writer.resetAndTruncate(mark);

            for (int i = 0; i < 20; i++)
                writer.write("x".getBytes());
            writer.finish();
        }

        try (CompressionMetadata compressionMetadata = CompressionMetadata.open(new File(filename + ".metadata"), f.length(), true);
             FileHandle fh = new FileHandle.Builder(f).withCompressionMetadata(compressionMetadata).complete();
             RandomAccessReader reader = fh.createReader())
        {
            String res = reader.readLine();
            assertEquals(res, "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx");
            assertEquals(40, res.length());
        }
        finally
        {
            if (f.exists())
                assertTrue(f.tryDelete());
            File metadata = new File(filename+ ".metadata");
            if (metadata.exists())
                metadata.tryDelete();
        }
    }

    /**
     * An early-open reader of a compressed file has a length (the data length of its compression metadata) in the
     * middle of a chunk, which is decompressed in full: reads and skips stop at length(), bytesRemaining() is the
     * number of bytes reads return, and seeking past length() is an error.
     */
    @Test
    public void testReadsStopAtMidChunkLength() throws IOException
    {
        int chunkLength = 4096;
        long length = chunkLength + 50;
        File f = FileUtils.createTempFile("compressed_mid_chunk_length", "1");
        File metadataFile = new File(f.absolutePath() + ".metadata");
        MetadataCollector sstableMetadataCollector = new MetadataCollector(new ClusteringComparator(BytesType.instance));
        try (CompressedSequentialWriter writer = new CompressedSequentialWriter(f, metadataFile, null, ChecksumType.CRC32,
                                                                               SequentialWriterOption.DEFAULT,
                                                                               CompressionParams.snappy(chunkLength),
                                                                               sstableMetadataCollector))
        {
            for (int i = 0; i < 4 * chunkLength + 10; ++i)
                writer.writeByte(i);

            for (boolean mmapped : new boolean[]{ false, true })
            {
                // what an early open does
                try (CompressionMetadata metadata = writer.open(length);
                     FileHandle fh = new FileHandle.Builder(f).withDiskAccessMode(mmapped ? DiskAccessMode.mmap : DiskAccessMode.standard).withCompressionMetadata(metadata).complete();
                     RandomAccessReader reader = fh.createReader())
                {
                    assertEquals(length, reader.length());

                    reader.seek(length - 10);
                    assertEquals(10, reader.bytesRemaining());
                    byte[] read = new byte[20];
                    assertEquals(10, reader.read(read, 0, read.length));
                    for (int i = 0; i < 10; ++i)
                        assertEquals((byte) (length - 10 + i), read[i]);
                    assertEquals(length, reader.getFilePointer());
                    assertTrue(reader.isEOF());
                    assertEquals(0, reader.bytesRemaining());
                    assertEquals(-1, reader.read());

                    reader.seek(length - 10);
                    assertThrows(EOFException.class, () -> reader.readFully(new byte[11]));

                    reader.seek(length - 10);
                    assertEquals(10, reader.skipBytes(chunkLength));
                    assertEquals(length, reader.getFilePointer());

                    assertThrows(IllegalArgumentException.class, () -> reader.seek(length + 1));
                }
            }
            writer.finish();
        }
        finally
        {
            if (f.exists())
                f.tryDelete();
            if (metadataFile.exists())
                metadataFile.tryDelete();
        }
    }

    /**
     * JIRA: CASSANDRA-15595 verify large position with small chunk length won't overflow chunk index
     */
    @Test
    public void testChunkIndexOverflow() throws IOException
    {
        File file = FileUtils.createTempFile("chunk_idx_overflow", "1");
        String filename = file.absolutePath();
        int chunkLength = 4096; // 4k

        try
        {
            writeSSTable(file, CompressionParams.snappy(chunkLength), 10);
            CompressionMetadata metadata = CompressionMetadata.open(new File(filename + ".metadata"), file.length(), true);

            long chunks = 2761628520L;
            long midPosition = (chunks / 2L) * chunkLength;
            int idx = 8 * (int) (midPosition / chunkLength); // before patch
            assertTrue("Expect integer overflow", idx < 0);

            Throwable thrown = Assertions.catchThrowable(() -> metadata.chunkFor(midPosition));
            assertThat(thrown).isInstanceOf(CorruptSSTableException.class)
                              .hasCauseInstanceOf(EOFException.class);
        }
        finally
        {
            if (file.exists())
                assertTrue(file.tryDelete());
            File metadata = new File(filename + ".metadata");
            if (metadata.exists())
                metadata.tryDelete();
        }
    }

    @Test
    public void testCorruptCompressionInfo() throws IOException
    {
        File file = FileUtils.createTempFile("corrupt_compression_info", "1");
        File metadata = new File(file.absolutePath() + ".metadata");
        try
        {
            writeSSTable(file, CompressionParams.snappy(16), 10);
            CompressionMetadata.open(metadata, file.length(), true).close();
            long offsetsPosition = chunkOffsetsPosition(metadata);

            // data file shorter than the start of its last chunk
            assertThatThrownBy(() -> CompressionMetadata.open(metadata, 1, true)).isInstanceOf(CorruptSSTableException.class);

            try (RandomAccessFile raf = new RandomAccessFile(metadata.toJavaIOFile(), "rw"))
            {
                // first chunk not at offset 0
                raf.seek(offsetsPosition);
                raf.writeLong(1);
                assertThatThrownBy(() -> CompressionMetadata.open(metadata, file.length(), true)).isInstanceOf(CorruptSSTableException.class);
                raf.seek(offsetsPosition);
                raf.writeLong(0);

                // more bytes of data than the chunks can hold
                raf.seek(offsetsPosition - 4 - 8);
                long dataLength = raf.readLong();
                raf.seek(offsetsPosition - 4 - 8);
                raf.writeLong(Long.MAX_VALUE);
                assertThatThrownBy(() -> CompressionMetadata.open(metadata, file.length(), true)).isInstanceOf(CorruptSSTableException.class);
                // fewer bytes of data than the chunks hold
                raf.seek(offsetsPosition - 4 - 8);
                raf.writeLong(1);
                assertThatThrownBy(() -> CompressionMetadata.open(metadata, file.length(), true)).isInstanceOf(CorruptSSTableException.class);
                raf.seek(offsetsPosition - 4 - 8);
                raf.writeLong(dataLength);

                // second chunk at the offset of the first one
                raf.seek(offsetsPosition + 8);
                long secondOffset = raf.readLong();
                raf.seek(offsetsPosition + 8);
                raf.writeLong(0);
                assertThatThrownBy(() -> CompressionMetadata.open(metadata, file.length(), true)).isInstanceOf(CorruptSSTableException.class);
                raf.seek(offsetsPosition + 8);
                raf.writeLong(secondOffset);

                // negative option count
                raf.seek(0);
                raf.readUTF();
                raf.writeInt(-1);
                assertThatThrownBy(() -> CompressionMetadata.open(metadata, file.length(), true)).isInstanceOf(CorruptSSTableException.class);
            }
        }
        finally
        {
            if (file.exists())
                assertTrue(file.tryDelete());
            if (metadata.exists())
                metadata.tryDelete();
        }
    }

    private static long chunkOffsetsPosition(File metadata) throws IOException
    {
        try (RandomAccessFile raf = new RandomAccessFile(metadata.toJavaIOFile(), "r"))
        {
            raf.readUTF();
            int optionCount = raf.readInt();
            for (int i = 0; i < optionCount; i++)
            {
                raf.readUTF();
                raf.readUTF();
            }
            // chunk length, max compressed length, data length and chunk count
            raf.skipBytes(4 + 4 + 8 + 4);
            return raf.getFilePointer();
        }
    }

    @Test
    public void testSeekToEndWhenLengthIsMultipleOfChunkLength() throws IOException
    {
        testSeekToEndWhenLengthIsMultipleOfChunkLength(DiskAccessMode.standard);
        testSeekToEndWhenLengthIsMultipleOfChunkLength(DiskAccessMode.mmap);
    }

    private static void testSeekToEndWhenLengthIsMultipleOfChunkLength(DiskAccessMode diskAccessMode) throws IOException
    {
        File file = FileUtils.createTempFile("seek_to_end", "1");
        String filename = file.absolutePath();
        int chunkLength = 4096;
        byte[] data = new byte[2 * chunkLength];
        new Random(42).nextBytes(data);

        try
        {
            MetadataCollector sstableMetadataCollector = new MetadataCollector(new ClusteringComparator(BytesType.instance));
            try (CompressedSequentialWriter writer = new CompressedSequentialWriter(file, new File(filename + ".metadata"),
                                                                                    null, ChecksumType.CRC32, SequentialWriterOption.DEFAULT,
                                                                                    CompressionParams.lz4(chunkLength),
                                                                                    sstableMetadataCollector))
            {
                writer.write(data);
                writer.finish();
            }

            try (CompressionMetadata compressionMetadata = CompressionMetadata.open(new File(filename + ".metadata"), file.length(), true);
                 FileHandle fh = new FileHandle.Builder(file)
                                 .withCompressionMetadata(compressionMetadata)
                                 .withDiskAccessMode(diskAccessMode)
                                 .complete();
                 RandomAccessReader reader = fh.createReader())
            {
                String mode = diskAccessMode.name();
                assertEquals(mode, data.length, reader.length());

                // Seek to the end from a position outside the last chunk.
                reader.seek(reader.length());
                assertTrue(mode, reader.isEOF());
                assertEquals(mode, reader.length(), reader.getFilePointer());
                assertEquals(mode, -1, reader.read());

                // Seek back to the last byte and read it.
                reader.seek(reader.length() - 1);
                assertEquals(mode, data[data.length - 1] & 0xff, reader.read());
                assertTrue(mode, reader.isEOF());

                // Seek back and read everything, then seek to the end again.
                reader.seek(0);
                byte[] read = new byte[data.length];
                reader.readFully(read);
                assertArrayEquals(mode, data, read);
                reader.seek(reader.length());
                assertTrue(mode, reader.isEOF());
                assertEquals(mode, -1, reader.read());
            }
        }
        finally
        {
            if (file.exists())
                assertTrue(file.tryDelete());
            File metadata = new File(filename + ".metadata");
            if (metadata.exists())
                metadata.tryDelete();
        }
    }

    private static void testResetAndTruncate(File f, boolean compressed, DiskAccessMode diskAccessMode, int junkSize) throws IOException
    {
        final String filename = f.absolutePath();
        writeSSTable(f, compressed ? CompressionParams.snappy() : null, junkSize);

        try (CompressionMetadata compressionMetadata = compressed ? CompressionMetadata.open(new File(filename + ".metadata"), f.length(), true) : null;
             FileHandle fh = new FileHandle.Builder(f)
                             .withCompressionMetadata(compressionMetadata)
                             .withDiskAccessMode(diskAccessMode)
                             .complete();
             RandomAccessReader reader = fh.createReader())
        {
            String expected = "The quick brown fox jumps over the lazy dog";
            assertEquals(expected.length(), reader.length());
            byte[] b = new byte[expected.length()];
            reader.readFully(b);
            assert new String(b).equals(expected) : "Expecting '" + expected + "', got '" + new String(b) + '\'';
        }
        finally
        {
            if (f.exists())
                assertTrue(f.tryDelete());
            File metadata = new File(filename + ".metadata");
            if (compressed && metadata.exists())
                metadata.tryDelete();
        }
    }

    private static void writeSSTable(File f, CompressionParams params, int junkSize) throws IOException
    {
        final String filename = f.absolutePath();
        MetadataCollector sstableMetadataCollector = new MetadataCollector(new ClusteringComparator(BytesType.instance));
        try(SequentialWriter writer = params != null
                ? new CompressedSequentialWriter(f, new File(filename + ".metadata"),
                                                 null, ChecksumType.CRC32, SequentialWriterOption.DEFAULT,
                                                 params, sstableMetadataCollector)
                : new SequentialWriter(f))
        {
            writer.write("The quick ".getBytes());
            DataPosition mark = writer.mark();
            writer.write("blue fox jumps over the lazy dog".getBytes());

            // write enough to be sure to change chunk
            for (int i = 0; i < junkSize; ++i)
            {
                writer.write((byte) 1);
            }

            writer.resetAndTruncate(mark);
            writer.write("brown fox jumps over the lazy dog".getBytes());
            writer.finish();
        }
        assert f.exists();
    }

    /**
     * If the data read out doesn't match the checksum, an exception should be thrown
     */
    @Test
    public void testDataCorruptionDetection() throws IOException
    {
        String CONTENT = "Lorem ipsum dolor sit amet, consectetur adipiscing elit. Etiam vitae.";

        File file = new File("testDataCorruptionDetection");
        file.deleteOnExit();

        File metadata = new File(file.path() + ".meta");
        metadata.deleteOnExit();

        assertTrue(file.createFileIfNotExists());
        assertTrue(metadata.createFileIfNotExists());

        MetadataCollector sstableMetadataCollector = new MetadataCollector(new ClusteringComparator(BytesType.instance));
        try (SequentialWriter writer = new CompressedSequentialWriter(file, metadata,
                                                                      null, ChecksumType.CRC32, SequentialWriterOption.DEFAULT,
                                                                      CompressionParams.snappy(), sstableMetadataCollector))
        {
            writer.write(CONTENT.getBytes());
            writer.finish();
        }

        // open compression metadata and get chunk information
        try (CompressionMetadata meta = CompressionMetadata.open(metadata, file.length(), true);
             FileHandle fh = new FileHandle.Builder(file).withCompressionMetadata(meta).complete();
             RandomAccessReader reader = fh.createReader())
        {// read and verify compressed data
            assertEquals(CONTENT, reader.readLine());
            Random random = new Random();
            CompressionMetadata.Chunk chunk = meta.chunkFor(0);
            try (RandomAccessFile checksumModifier = new RandomAccessFile(file.toJavaIOFile(), "rw"))
            {
                byte[] checksum = new byte[4];

                // seek to the end of the compressed chunk
                checksumModifier.seek(chunk.length);
                // read checksum bytes
                checksumModifier.read(checksum);

                byte[] corruptChecksum = new byte[4];
                do
                {
                    random.nextBytes(corruptChecksum);
                } while (Arrays.equals(corruptChecksum, checksum));

                updateChecksum(checksumModifier, chunk.length, corruptChecksum);

                try (final RandomAccessReader r = fh.createReader())
                {
                    Throwable exception = null;
                    try
                    {
                        r.readLine();
                    }
                    catch (Throwable t)
                    {
                        exception = t;
                    }
                    assertNotNull(exception);
                    assertSame(exception.getClass(), CorruptSSTableException.class);
                    assertSame(exception.getCause().getClass(), CorruptBlockException.class);
                }

                // lets write original checksum and check if we can read data
                updateChecksum(checksumModifier, chunk.length, checksum);

                // read and verify compressed data
                try (RandomAccessReader cr = fh.createReader())
                {
                    assertEquals(CONTENT, cr.readLine());
                }
            }
        }
    }

    private static void updateChecksum(RandomAccessFile file, long checksumOffset, byte[] checksum) throws IOException
    {
        file.seek(checksumOffset);
        file.write(checksum);
        SyncUtil.sync(file.getFD());
    }
}
