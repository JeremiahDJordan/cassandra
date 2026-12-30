/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.cassandra.io.util;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import java.util.Random;

import org.junit.After;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.utils.ChecksumType;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;

public class ChecksummedSequentialWriterTest extends SequentialWriterTest
{

    private final List<TestableCSW> writers = new ArrayList<>();

    @BeforeClass
    public static void setupDD()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @After
    public void cleanup()
    {
        for (TestableSW sw : writers)
            sw.file.tryDelete();
        writers.clear();
    }

    protected TestableTransaction newTest() throws IOException
    {
        TestableCSW sw = new TestableCSW();
        writers.add(sw);
        return sw;
    }

    @Test
    public void testChecksumsAfterTruncationAndSync() throws IOException
    {
        testChecksumsAfterTruncationAndSync(PageAware.PAGE_SIZE);
        testChecksumsAfterTruncationAndSync(SequentialWriterOption.DEFAULT.bufferSize());
    }

    private static void testChecksumsAfterTruncationAndSync(int crcChunkSize) throws IOException
    {
        File file = FileUtils.createDeletableTempFile("checksummedsequentialwriter", ".data");
        File crcFile = FileUtils.createDeletableTempFile("checksummedsequentialwriter", ".checksum");
        File digestFile = FileUtils.createDeletableTempFile("checksummedsequentialwriter", ".digest");
        byte[] kept = new byte[200_000];
        byte[] dropped = new byte[300_000];
        new Random(1).nextBytes(kept);
        new Random(2).nextBytes(dropped);

        try (SequentialWriter writer = new ChecksummedSequentialWriter(file, crcFile, crcChunkSize, digestFile, ChecksumType.CRC32, SequentialWriterOption.DEFAULT))
        {
            int written = 0;
            for (int length : new int[]{ 70_001, 10, 65_536 })
            {
                writer.write(kept, written, length);
                written += length;
                DataPosition mark = writer.mark();
                writer.write(dropped);
                writer.resetAndTruncate(mark);
                assertEquals(written, writer.position());
            }
            writer.write(kept, written, 1000);
            writer.sync();
            writer.write(kept, written + 1000, kept.length - written - 1000);
            writer.finish();
        }

        try (RandomAccessReader reader = ChecksummedRandomAccessReader.open(file, crcFile))
        {
            byte[] read = new byte[kept.length];
            reader.readFully(read);
            assertArrayEquals(kept, read);
        }
        assertEquals(Integer.BYTES * (1 + (kept.length + crcChunkSize - 1) / crcChunkSize), crcFile.length());
        new DataIntegrityMetadata.FileDigestValidator(file, digestFile, ChecksumType.CRC32).validate();
    }

    private static class TestableCSW extends TestableSW
    {
        final File crcFile;

        private TestableCSW() throws IOException
        {
            this(tempFile("compressedsequentialwriter"),
                 tempFile("compressedsequentialwriter.checksum"));
        }

        private TestableCSW(File file, File crcFile) throws IOException
        {
            this(file, crcFile, new ChecksummedSequentialWriter(file, crcFile, SequentialWriterOption.newBuilder()
                                                                                                           .bufferSize(BUFFER_SIZE)
                                                                                                           .build()));
        }

        private TestableCSW(File file, File crcFile, SequentialWriter sw) throws IOException
        {
            super(file, sw);
            this.crcFile = crcFile;
        }

        protected void assertInProgress() throws Exception
        {
            super.assertInProgress();
            Assert.assertTrue(crcFile.exists());
            Assert.assertEquals(0, crcFile.length());
        }

        protected void assertPrepared() throws Exception
        {
            super.assertPrepared();
            Assert.assertTrue(crcFile.exists());
            Assert.assertFalse(0 == crcFile.length());
        }

        protected void assertAborted() throws Exception
        {
            super.assertAborted();
        }
    }
}
