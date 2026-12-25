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

package org.apache.cassandra.io.sstable;

import java.nio.ByteBuffer;
import java.nio.file.Files;

import org.junit.After;
import org.junit.Test;

import org.apache.cassandra.config.Config;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.WrappingUnfilteredRowIterator;
import org.apache.cassandra.io.sstable.format.SSTableFormat.Components;
import org.apache.cassandra.io.sstable.format.SSTableReader;
import org.apache.cassandra.io.util.DataIntegrityMetadata;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * If a partition fails after a part of it was written to disk, as in a scrub, and is written again, the data, length,
 * compression ratio, digest and checksums of the sstable are the same as without the failure.
 */
public class SSTableRewriterFailedAppendTest extends CQLTester
{
    private static final String COMPRESSED = "{'class': 'LZ4Compressor', 'chunk_length_in_kb': 16}";
    private static final String UNCOMPRESSED = "{'enabled': false}";
    private static final int PARTITIONS = 10;
    private static final int ROWS = 70;

    private final Config.DiskAccessMode diskAccessMode = DatabaseDescriptor.getDiskAccessMode();

    @After
    public void restoreDiskAccessMode()
    {
        DatabaseDescriptor.setDiskAccessMode(diskAccessMode);
    }

    @Test
    public void testCompressed() throws Throwable
    {
        testFailedAppend(COMPRESSED, Config.DiskAccessMode.standard);
    }

    @Test
    public void testCompressedMmap() throws Throwable
    {
        testFailedAppend(COMPRESSED, Config.DiskAccessMode.mmap);
    }

    @Test
    public void testUncompressed() throws Throwable
    {
        testFailedAppend(UNCOMPRESSED, Config.DiskAccessMode.standard);
    }

    private void testFailedAppend(String compression, Config.DiskAccessMode mode) throws Throwable
    {
        DatabaseDescriptor.setDiskAccessMode(mode);
        createTable("CREATE TABLE %s (k int, c int, v blob, PRIMARY KEY (k, c)) WITH compression = " + compression);
        disableCompaction();
        for (int k = 0; k < PARTITIONS; k++)
            for (int c = 0; c < ROWS; c++)
                execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", k, c, SSTableWriterTestBase.random(c, 1000));
        flush();

        SSTableReader expected = rewrite(false);
        byte[] data = read(expected, Components.DATA);
        byte[] digest = read(expected, Components.DIGEST);
        byte[] compressionInfo = expected.compression ? read(expected, Components.COMPRESSION_INFO) : null;

        SSTableReader actual = rewrite(true);
        assertThat(read(actual, Components.DATA)).isEqualTo(data);
        assertThat(read(actual, Components.DIGEST)).isEqualTo(digest);
        if (actual.compression)
            assertThat(read(actual, Components.COMPRESSION_INFO)).isEqualTo(compressionInfo);
        else
            validateChecksums(actual, data);
        assertThat(actual.uncompressedLength()).isEqualTo(expected.uncompressedLength());
        assertThat(actual.getCompressionRatio()).isEqualTo(expected.getCompressionRatio());
        assertThat(execute("SELECT c FROM %s").size()).isEqualTo(PARTITIONS * ROWS);
    }

    /** Rewrites the sstable of the table. If {@code fail} is set, each partition fails after its last row at first. */
    private SSTableReader rewrite(boolean fail)
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader source = cfs.getLiveSSTables().iterator().next();
        try (LifecycleTransaction txn = cfs.getTracker().tryModify(source, OperationType.SCRUB);
             ISSTableScanner failing = source.getScanner();
             ISSTableScanner scanner = source.getScanner();
             SSTableRewriter rewriter = SSTableRewriter.construct(cfs, txn, false, 1000))
        {
            rewriter.switchWriter(SSTableWriterTestBase.getWriter(cfs, source.descriptor.directory, txn));
            while (scanner.hasNext())
            {
                if (fail)
                {
                    try (UnfilteredRowIterator partition = new FailingAtEnd(failing.next()))
                    {
                        assertThatThrownBy(() -> rewriter.tryAppend(partition)).hasMessage("Injected failure!");
                    }
                }
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    rewriter.append(partition);
                }
            }
            return rewriter.finish().get(0);
        }
    }

    private static void validateChecksums(SSTableReader sstable, byte[] data) throws Throwable
    {
        try (DataIntegrityMetadata.ChecksumValidator validator = sstable.maybeGetChecksumValidator())
        {
            for (int start = 0; start < data.length; start += validator.chunkSize)
                validator.validate(ByteBuffer.wrap(data, start, Math.min(validator.chunkSize, data.length - start)));
        }
    }

    private static byte[] read(SSTableReader sstable, Component component) throws Throwable
    {
        return Files.readAllBytes(sstable.descriptor.fileFor(component).toPath());
    }

    private static class FailingAtEnd implements WrappingUnfilteredRowIterator
    {
        private final UnfilteredRowIterator wrapped;

        private FailingAtEnd(UnfilteredRowIterator wrapped)
        {
            this.wrapped = wrapped;
        }

        @Override
        public UnfilteredRowIterator wrapped()
        {
            return wrapped;
        }

        @Override
        public boolean hasNext()
        {
            if (!wrapped.hasNext())
                throw new RuntimeException("Injected failure!");
            return true;
        }
    }
}
