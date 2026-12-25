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

import java.nio.file.Files;

import org.junit.Test;

import org.apache.cassandra.cql3.CQLTester;
import org.apache.cassandra.db.ColumnFamilyStore;
import org.apache.cassandra.db.compaction.OperationType;
import org.apache.cassandra.db.lifecycle.LifecycleTransaction;
import org.apache.cassandra.db.rows.UnfilteredRowIterator;
import org.apache.cassandra.db.rows.WrappingUnfilteredRowIterator;
import org.apache.cassandra.io.sstable.format.SSTableReader;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * If a partition fails after a part of it was written to disk, as in a scrub, the digest and the checksums of the sstable
 * are those of the partitions that are left.
 */
public class SSTableRewriterFailedAppendTest extends CQLTester
{
    private static final int PARTITIONS = 10;
    private static final int ROWS = 70;

    @Test
    public void testUncompressed() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, v blob, PRIMARY KEY (k, c)) WITH compression = {'enabled': false}");
        disableCompaction();
        for (int k = 0; k < PARTITIONS; k++)
            for (int c = 0; c < ROWS; c++)
                execute("INSERT INTO %s (k, c, v) VALUES (?, ?, ?)", k, c, SSTableWriterTestBase.random(c, 1000));
        flush();

        SSTableReader sstable = rewrite(true);
        assertThat(execute("SELECT c FROM %s").size()).isEqualTo(PARTITIONS / 2 * ROWS);
        byte[] data = read(sstable, Component.DATA);
        byte[] digest = read(sstable, Component.DIGEST);
        byte[] checksums = read(sstable, Component.CRC);

        // the same partitions, written without a failure
        SSTableReader expected = rewrite(false);
        assertThat(data).isEqualTo(read(expected, Component.DATA));
        assertThat(digest).isEqualTo(read(expected, Component.DIGEST));
        assertThat(checksums).isEqualTo(read(expected, Component.CRC));
    }

    /** Rewrites the sstable of the table. If {@code fail} is set, every other partition fails after its last row. */
    private SSTableReader rewrite(boolean fail)
    {
        ColumnFamilyStore cfs = getCurrentColumnFamilyStore();
        SSTableReader source = cfs.getLiveSSTables().iterator().next();
        try (LifecycleTransaction txn = cfs.getTracker().tryModify(source, OperationType.SCRUB);
             ISSTableScanner scanner = source.getScanner();
             SSTableRewriter rewriter = SSTableRewriter.construct(cfs, txn, false, 1000))
        {
            rewriter.switchWriter(SSTableWriterTestBase.getWriter(cfs, source.descriptor.directory, txn));
            for (int i = 0; scanner.hasNext(); i++)
            {
                try (UnfilteredRowIterator partition = scanner.next())
                {
                    if (fail && i % 2 == 1)
                        assertThatThrownBy(() -> rewriter.tryAppend(new FailingAtEnd(partition))).hasMessage("Injected failure!");
                    else
                        rewriter.append(partition);
                }
            }
            return rewriter.finish().get(0);
        }
    }

    private static byte[] read(SSTableReader sstable, Component component) throws Throwable
    {
        return Files.readAllBytes(sstable.descriptor.fileFor(component).toPath());
    }

    private static class FailingAtEnd extends WrappingUnfilteredRowIterator
    {
        private FailingAtEnd(UnfilteredRowIterator wrapped)
        {
            super(wrapped);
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
