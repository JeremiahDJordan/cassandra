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

package org.apache.cassandra.index.sai.cql;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.marshal.Int32Type;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.SSTableIndex;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.v1.Segment;
import org.apache.cassandra.index.sai.disk.v10.V10OnDiskFormat;
import org.apache.cassandra.index.sai.disk.v10.V10RebuffererPageSource;
import org.apache.cassandra.index.sai.disk.v10.dict.V10DictionaryReader;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.io.filesystem.NetworkFileSystem;
import org.apache.cassandra.io.filesystem.StorageReads;
import org.apache.cassandra.io.sstable.format.SSTableFormat;
import org.apache.cassandra.io.storage.NetworkStorageProvider;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageAware;
import org.apache.cassandra.io.util.PrefetchingRebufferer;
import org.apache.cassandra.io.util.RandomAccessReader;
import org.apache.cassandra.io.util.Rebufferer;
import org.apache.cassandra.io.util.SliceDescriptor;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * {@link FormatJASegmentMergeTest} on index files that are read through the chunk cache.
 */
@RunWith(NetworkStorageProvider.Runner.class)
public class FormatJASegmentMergeNetworkStorageTest
{
    public static class WithServer extends FormatJASegmentMergeTest
    {
        @BeforeClass
        public static void setUpClass()
        {
            CassandraRelevantProperties.READ_PREFETCHING_SIZE_KB.setInt(64);
            SAITester.setUpClass();
        }
        @Override
        protected SSTableFormat<?, ?> otherFormat()
        {
            return DatabaseDescriptor.getSelectedSSTableFormat();
        }

        @Override
        protected Path backingPath(File file)
        {
            return NetworkStorageProvider.fileSystem().local(file.toPath());
        }

        @Test
        public void testCompactionSegmentReadsBypassChunkCacheWithPrefetching() throws Throwable
        {
            assertThat(PrefetchingRebufferer.metrics).isNotNull();

            createTable("CREATE TABLE %s (pk int PRIMARY KEY, body text) WITH " + NO_COMPACTION);
            String bodyIdx = createIndex("CREATE INDEX ON %s (body)" + ANALYZED);

            int rowsPerSSTable = V10PostingsWriter.MAX_INLINE_ROWS + 100;
            int totalRows = rowsPerSSTable * 2;
            int expectedRed = 0;
            for (int i = 0; i < totalRows; i++)
            {
                if (i % 5 == 0)
                    execute("INSERT INTO %s (pk) VALUES (?)", i);
                else
                {
                    execute("INSERT INTO %s (pk, body) VALUES (?, ?)", i, "red blue tok" + i);
                    expectedRed++;
                }
                if (i == rowsPerSSTable - 1 || i == totalRows - 1)
                    flush();
            }

            List<SSTableIndex> inputs = new ArrayList<>();
            try
            {
                for (SSTableIndex index : getIndexContext(bodyIdx).getView().getIndexes())
                {
                    assertThat(index.reference()).isTrue();
                    inputs.add(index);
                }
                assertThat(inputs).hasSize(2);
                ChunkCache.instance.clear();
                assertThat(compactTable()).isZero();

                for (SSTableIndex input : inputs)
                {
                    for (Segment segment : input.getSegments())
                    {
                        assertThat(segment.indexFiles.getFile(IndexComponentType.TERMS_DATA).rebuffererFactory().isLoaded(0)).isFalse();
                        assertThat(segment.indexFiles.getFile(IndexComponentType.POSTING_LISTS).rebuffererFactory().isLoaded(0)).isFalse();
                        assertThat(segment.indexFiles.getFile(IndexComponentType.DOC_LENGTHS).rebuffererFactory().isLoaded(0)).isFalse();
                    }
                }
            }
            finally
            {
                for (SSTableIndex input : inputs)
                    input.release();
            }

            assertThat(execute("SELECT pk FROM %s WHERE body : 'red'").size()).isEqualTo(expectedRed);
        }

        @Test
        public void testCompactionSegmentReadsAreBuffered() throws Throwable
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, body text) WITH " + NO_COMPACTION);
            String bodyIdx = createIndex("CREATE INDEX ON %s (body)" + ANALYZED);

            int externalTerms = 20;
            int externalTermsPerRow = 4;
            int rowsPerSSTable = 4_500;
            int totalRows = rowsPerSSTable * 2;
            for (int i = 0; i < totalRows; i++)
            {
                StringBuilder body = new StringBuilder();
                for (int t = 0; t < externalTermsPerRow; t++)
                {
                    if (t > 0)
                        body.append(' ');
                    body.append("ext").append((i + t) % externalTerms);
                }
                body.append(" uniq").append(i).append(" tail").append(i);
                execute("INSERT INTO %s (pk, body) VALUES (?, ?)", i, body.toString());
                if (i == rowsPerSSTable - 1 || i == totalRows - 1)
                    flush();
            }

            List<SSTableIndex> inputs = new ArrayList<>();
            long totalTermsPages = 0;
            long totalPostingsPages = 0;
            String termsKind = null;
            String postingsKind = null;
            String docLengthsKind = null;
            int deletedFirstPk;
            StorageReads.Recording recording;
            try
            {
                for (SSTableIndex index : getIndexContext(bodyIdx).getView().getIndexes())
                {
                    assertThat(index.reference()).isTrue();
                    inputs.add(index);
                    for (Segment segment : index.getSegments())
                    {
                        File termsFile = segment.indexFiles.getFile(IndexComponentType.TERMS_DATA).file();
                        File postingsFile = segment.indexFiles.getFile(IndexComponentType.POSTING_LISTS).file();
                        File docLengthsFile = segment.indexFiles.getFile(IndexComponentType.DOC_LENGTHS).file();
                        totalTermsPages += PageAware.numPages(Math.toIntExact(segment.indexFiles.getFile(IndexComponentType.TERMS_DATA).dataLength()));
                        totalPostingsPages += PageAware.numPages(Math.toIntExact(segment.indexFiles.getFile(IndexComponentType.POSTING_LISTS).dataLength()));
                        termsKind = NetworkFileSystem.kindOf(termsFile.name());
                        postingsKind = NetworkFileSystem.kindOf(postingsFile.name());
                        docLengthsKind = NetworkFileSystem.kindOf(docLengthsFile.name());
                    }
                }
                assertThat(inputs).hasSize(2);
                assertThat(totalTermsPages).isGreaterThanOrEqualTo(16);
                assertThat(totalPostingsPages).isGreaterThanOrEqualTo(4);

                // Delete the first row of one input SSTable so compaction calls postings.advance(first) with first > 0.
                deletedFirstPk = Int32Type.instance.compose(inputs.get(0).getSSTable().getFirst().getKey());
                execute("DELETE FROM %s WHERE pk = ?", deletedFirstPk);
                flush();

                recording = NetworkStorageProvider.readsOf(() -> {
                    assertThat(compactTable()).isZero();
                    return null;
                });

                for (SSTableIndex input : inputs)
                {
                    for (Segment segment : input.getSegments())
                    {
                        assertThat(segment.indexFiles.getFile(IndexComponentType.TERMS_DATA).rebuffererFactory().isLoaded(0)).isFalse();
                        assertThat(segment.indexFiles.getFile(IndexComponentType.POSTING_LISTS).rebuffererFactory().isLoaded(0)).isFalse();
                        assertThat(segment.indexFiles.getFile(IndexComponentType.DOC_LENGTHS).rebuffererFactory().isLoaded(0)).isFalse();
                    }
                }
            }
            finally
            {
                for (SSTableIndex input : inputs)
                    input.release();
            }

            boolean deletedHadExt0 = false;
            for (int t = 0; t < externalTermsPerRow; t++)
            {
                if ((deletedFirstPk + t) % externalTerms == 0)
                    deletedHadExt0 = true;
            }
            int expectedExt0 = (totalRows / externalTerms) * externalTermsPerRow - (deletedHadExt0 ? 1 : 0);

            Map<String, Integer> readsByKind = recording.countBy(read -> read.kind);
            assertThat(readsByKind.getOrDefault(postingsKind, 0)).isGreaterThan(0).isLessThanOrEqualTo(4);
            assertThat(readsByKind.getOrDefault(termsKind, 0)).isGreaterThan(0).isLessThan((int) (totalTermsPages / 4));
            assertThat(readsByKind.getOrDefault(docLengthsKind, 0)).isGreaterThan(0).isLessThanOrEqualTo(4);
            assertThat(execute("SELECT pk FROM %s WHERE body : 'ext0'").size()).isEqualTo(expectedExt0);
        }

        @Test
        public void testTermsCursorPositionsScanReadsAreBuffered() throws Throwable
        {
            createTable("CREATE TABLE %s (pk int PRIMARY KEY, body text) WITH " + NO_COMPACTION);
            String bodyIdx = createIndex("CREATE INDEX ON %s (body)" + SAI + " WITH OPTIONS = {'index_analyzer': 'standard', 'positions': 'true'}");

            int rows = 4_000;
            for (int i = 0; i < rows; i++)
            {
                StringBuilder body = new StringBuilder();
                for (int r = 0; r < 6; r++)
                {
                    if (r > 0)
                        body.append(' ');
                    body.append("ext").append((i + r) % 10).append(" ext").append((i + r) % 10);
                }
                int inl = i % 150;
                body.append(" inl").append(inl).append(" inl").append(inl).append(" inl").append(inl)
                    .append(" inl").append(inl).append(" inl").append(inl).append(" inl").append(inl)
                    .append(" uniq").append(i).append(" uniq").append(i);
                execute("INSERT INTO %s (pk, body) VALUES (?, ?)", i, body.toString());
            }
            flush();

            IndexContext context = getIndexContext(bodyIdx);
            List<SSTableIndex> inputs = new ArrayList<>();
            long totalPositionsPages = 0;
            String positionsKind = null;
            long[] totalPositionsRead = new long[1];
            StorageReads.Recording recording;
            try
            {
                for (SSTableIndex index : context.getView().getIndexes())
                {
                    assertThat(index.reference()).isTrue();
                    inputs.add(index);
                    for (Segment segment : index.getSegments())
                    {
                        FileHandle posHandle = segment.indexFiles.getFile(IndexComponentType.POSTING_POSITIONS);
                        totalPositionsPages += PageAware.numPages(Math.toIntExact(posHandle.dataLength()));
                        positionsKind = NetworkFileSystem.kindOf(posHandle.file().name());
                    }
                }
                assertThat(inputs).hasSize(1);
                assertThat(totalPositionsPages).isGreaterThanOrEqualTo(16);

                recording = NetworkStorageProvider.readsOf(() -> {
                    int[] posBuf = new int[32];
                    for (Segment segment : inputs.get(0).getSegments())
                    {
                        try (V10DictionaryReader reader = V10OnDiskFormat.openDictionaryReader(context, segment.indexFiles, segment.metadata);
                             V10DictionaryReader.TermsCursor tc = reader.terms())
                        {
                            while (tc.next())
                            {
                                PostingList pl = tc.postings(true, true);
                                while (pl.nextPosting() != PostingList.END_OF_STREAM)
                                {
                                    int read = pl.readPositions(posBuf);
                                    assertThat(read).isEqualTo(pl.frequency());
                                    totalPositionsRead[0] += read;
                                }
                            }
                        }
                    }
                    return null;
                });

                for (Segment segment : inputs.get(0).getSegments())
                    assertThat(segment.indexFiles.getFile(IndexComponentType.POSTING_POSITIONS).rebuffererFactory().isLoaded(0)).isFalse();
            }
            finally
            {
                for (SSTableIndex input : inputs)
                    input.release();
            }

            assertThat(totalPositionsRead[0]).isEqualTo((long) rows * 20);
            Map<String, Integer> readsByKind = recording.countBy(read -> read.kind);
            assertThat(readsByKind.getOrDefault(positionsKind, 0)).isGreaterThan(0).isLessThan((int) (totalPositionsPages / 4));
        }

        @Test
        public void testScanBufferCapHonoredBelowChunkSize() throws Throwable
        {
            Path largePath = Files.createTempFile("scan-buffer-cap-large", ".tmp");
            Path smallPath = Files.createTempFile("scan-buffer-cap-small", ".tmp");
            Path slicedPath = Files.createTempFile("scan-buffer-cap-sliced", ".tmp");
            try
            {
                byte[] largeBytes = new byte[128 << 10];
                byte[] smallBytes = new byte[12 << 10];
                byte[] slicedBytes = new byte[4096];
                for (int i = 0; i < slicedBytes.length; i++)
                    slicedBytes[i] = (byte) (i & 0xFF);
                Files.write(largePath, largeBytes);
                Files.write(smallPath, smallBytes);
                Files.write(slicedPath, slicedBytes);

                try (FileHandle handle = new FileHandle.Builder(new File(largePath))
                                         .mmapped(false)
                                         .bufferSize(64 << 10)
                                         .withChunkCache(ChunkCache.instance)
                                         .complete())
                {
                    Rebufferer scan = handle.instantiateScanRebufferer(V10RebuffererPageSource.SMALL_SCAN_BUFFER_BYTES);
                    try
                    {
                        Rebufferer.BufferHolder holder = scan.rebuffer(0L);
                        try
                        {
                            assertThat(holder.buffer().limit()).isEqualTo(V10RebuffererPageSource.SMALL_SCAN_BUFFER_BYTES);
                            assertThat(handle.rebuffererFactory().isLoaded(0L)).isFalse();
                        }
                        finally
                        {
                            holder.release();
                        }
                    }
                    finally
                    {
                        scan.closeReader();
                    }
                    try (V10RebuffererPageSource scanSource = V10RebuffererPageSource.forScan(handle, V10RebuffererPageSource.SMALL_SCAN_BUFFER_BYTES);
                         V10RebuffererPageSource cloned = scanSource.clone())
                    {
                        assertThat(scanSource.pageSize()).isEqualTo(V10RebuffererPageSource.SMALL_SCAN_BUFFER_BYTES);
                        assertThat(cloned.pageSize()).isEqualTo(V10RebuffererPageSource.SMALL_SCAN_BUFFER_BYTES);
                    }
                }

                try (FileHandle handle = new FileHandle.Builder(new File(smallPath))
                                         .mmapped(false)
                                         .bufferSize(64 << 10)
                                         .withChunkCache(ChunkCache.instance)
                                         .complete())
                {
                    Rebufferer scan = handle.instantiateScanRebufferer(V10RebuffererPageSource.SMALL_SCAN_BUFFER_BYTES);
                    try
                    {
                        Rebufferer.BufferHolder holder = scan.rebuffer(0L);
                        try
                        {
                            assertThat(holder.buffer().capacity()).isEqualTo(16 << 10);
                            assertThat(holder.buffer().limit()).isEqualTo(smallBytes.length);
                        }
                        finally
                        {
                            holder.release();
                        }
                    }
                    finally
                    {
                        scan.closeReader();
                    }
                    try (V10RebuffererPageSource scanSource = V10RebuffererPageSource.forScan(handle, V10RebuffererPageSource.SMALL_SCAN_BUFFER_BYTES);
                         V10RebuffererPageSource cloned = scanSource.clone())
                    {
                        assertThat(scanSource.pageSize()).isEqualTo(16 << 10);
                        assertThat(cloned.pageSize()).isEqualTo(16 << 10);
                    }
                }

                SliceDescriptor slice = new SliceDescriptor(4096 + 17, 8192, 4096);
                try (FileHandle handle = new FileHandle.Builder(new File(slicedPath))
                                         .mmapped(false)
                                         .slice(slice)
                                         .withLengthOverride(4096)
                                         .complete();
                     RandomAccessReader reader = handle.createScanReader(V10RebuffererPageSource.SMALL_SCAN_BUFFER_BYTES))
                {
                    assertThat(reader.getFilePointer()).isEqualTo(slice.dataStart);
                    assertThat(reader.readByte()).isEqualTo((byte) 17);
                }
            }
            finally
            {
                Files.deleteIfExists(largePath);
                Files.deleteIfExists(smallPath);
                Files.deleteIfExists(slicedPath);
            }
        }
    }
}
