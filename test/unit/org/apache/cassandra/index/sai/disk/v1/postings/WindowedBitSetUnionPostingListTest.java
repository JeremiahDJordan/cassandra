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

package org.apache.cassandra.index.sai.disk.v1.postings;

import java.io.IOException;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicInteger;
import javax.annotation.Nullable;

import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import org.apache.cassandra.cache.ChunkCache;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.db.ReadCommand;
import org.apache.cassandra.db.marshal.UTF8Type;
import org.apache.cassandra.index.sai.IndexContext;
import org.apache.cassandra.index.sai.QueryContext;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.disk.format.IndexComponentType;
import org.apache.cassandra.index.sai.disk.format.IndexComponents;
import org.apache.cassandra.index.sai.disk.format.IndexDescriptor;
import org.apache.cassandra.index.sai.disk.v10.V10IndexOutputs;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingList;
import org.apache.cassandra.index.sai.disk.v10.postings.V10PostingsWriter;
import org.apache.cassandra.index.sai.utils.AbortedOperationException;
import org.apache.cassandra.io.sstable.Descriptor;
import org.apache.cassandra.io.sstable.SequenceBasedSSTableId;
import org.apache.cassandra.io.util.File;
import org.apache.cassandra.io.util.FileHandle;
import org.apache.cassandra.io.util.PageChecksums;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.Assert.assertEquals;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

public class WindowedBitSetUnionPostingListTest
{
    @Rule
    public final TemporaryFolder tempFolder = new TemporaryFolder();

    @BeforeClass
    public static void initDD()
    {
        DatabaseDescriptor.daemonInitialization();
    }

    @Test
    public void testCombineThresholdsAndCloseCleanup() throws IOException
    {
        assertEquals(PostingList.EMPTY, WindowedBitSetUnionPostingList.combine(Collections.emptyList(), 100, null));

        AtomicInteger closed = new AtomicInteger();
        PostingList single = new TrackingPostingList(new int[] { 2, 7, 11 }, closed);
        PostingList combinedSingle = WindowedBitSetUnionPostingList.combine(Collections.singletonList(single), 100, null);
        assertEquals(Arrays.asList(2, 7, 11), drain(combinedSingle));
        combinedSingle.close();
        assertEquals(1, closed.get());

        for (int count : new int[] { 2, 4, 5, 25 })
        {
            closed.set(0);
            List<PostingList> lists = new ArrayList<>(count);
            TreeSet<Integer> expected = new TreeSet<>();
            for (int i = 0; i < count; i++)
            {
                int[] rows = new int[] { i, i + 10, i * 3 + 100 };
                for (int r : rows)
                    expected.add(r);
                lists.add(new TrackingPostingList(rows, closed));
            }
            PostingList combined = WindowedBitSetUnionPostingList.combine(lists, 500, null);
            assertEquals(new ArrayList<>(expected), drain(combined));
            combined.close();
            assertEquals(count, closed.get());
            if (combined instanceof WindowedBitSetUnionPostingList)
            {
                combined.close();
                assertEquals(count, closed.get());
            }
        }
    }

    @Test
    public void testWindowGrowthAcrossMaxWindowBoundary() throws IOException
    {
        int rowCount = WindowedBitSetUnionPostingList.MAX_WINDOW_ROWS + 300_000;
        Random rng = new Random(42L);
        int listCount = 64;
        List<PostingList> lists = new ArrayList<>(listCount);
        TreeSet<Integer> expected = new TreeSet<>();

        for (int i = 0; i < listCount; i++)
        {
            int len = 10 + rng.nextInt(40);
            TreeSet<Integer> perList = new TreeSet<>();
            for (int j = 0; j < len; j++)
            {
                int row = rng.nextInt(rowCount);
                perList.add(row);
                expected.add(row);
            }
            int[] arr = new int[perList.size()];
            int idx = 0;
            for (int r : perList)
                arr[idx++] = r;
            lists.add(V10PostingList.ofArray(arr, arr.length));
        }

        try (WindowedBitSetUnionPostingList union = new WindowedBitSetUnionPostingList(lists, rowCount, null))
        {
            assertEquals(new ArrayList<>(expected), drain(union));
        }

        List<PostingList> lists2 = new ArrayList<>(listCount);
        rng = new Random(42L);
        for (int i = 0; i < listCount; i++)
        {
            int len = 10 + rng.nextInt(40);
            TreeSet<Integer> perList = new TreeSet<>();
            for (int j = 0; j < len; j++)
                perList.add(rng.nextInt(rowCount));
            int[] arr = new int[perList.size()];
            int idx = 0;
            for (int r : perList)
                arr[idx++] = r;
            lists2.add(V10PostingList.ofArray(arr, arr.length));
        }

        List<Integer> expectedList = new ArrayList<>(expected);
        try (WindowedBitSetUnionPostingList union = new WindowedBitSetUnionPostingList(lists2, rowCount, null))
        {
            int cursor = 0;
            int expIdx = 0;
            Random jumpRng = new Random(99L);
            while (cursor < rowCount)
            {
                int target = cursor + jumpRng.nextInt(50_000);
                int got = union.advance(target);
                while (expIdx < expectedList.size() && expectedList.get(expIdx) < target)
                    expIdx++;
                int exp = expIdx < expectedList.size() ? expectedList.get(expIdx) : PostingList.END_OF_STREAM;
                assertEquals(exp, got);
                if (got == PostingList.END_OF_STREAM)
                    break;
                cursor = got + 1;
                expIdx++;
            }
        }
    }

    @Test
    public void testAbortedQueryContextCancelsExternalPostingsAndReleasesResources() throws IOException
    {
        if (QueryContext.DISABLE_TIMEOUT)
            return;

        IndexContext ctx = SAITester.createIndexContext("cancel_idx", UTF8Type.instance);
        Descriptor sstableDesc = new Descriptor(new File(tempFolder.newFolder()), "ks", "tbl", new SequenceBasedSSTableId(1));
        IndexDescriptor desc = IndexDescriptor.empty(sstableDesc, SAITester.EMPTY_COMPARATOR);
        IndexComponents.ForWrite writeComps = desc.newPerIndexComponentsForWrite(ctx);

        int listCount = 6;
        int rowsPerList = 640; // 5 full BP128 blocks per external posting list
        int rowCount = rowsPerList * listCount + 100;
        long[] starts = new long[listCount];
        long[] footers = new long[listCount];
        try (V10IndexOutputs outputs = new V10IndexOutputs(writeComps);
             V10PostingsWriter writer = new V10PostingsWriter(outputs.postingsOutput(), outputs.version(), false))
        {
            for (int l = 0; l < listCount; l++)
            {
                int[] rows = new int[rowsPerList];
                for (int i = 0; i < rowsPerList; i++)
                    rows[i] = l + i * listCount;
                assertThat(writer.write(rows, null, rows.length)).isTrue();
                starts[l] = writer.lastBlocksStart();
                footers[l] = writer.lastFooterOffset();
            }
            writer.complete();
            outputs.finish();
        }

        File postFile = writeComps.get(IndexComponentType.POSTING_LISTS).file();
        File crcFile = writeComps.get(IndexComponentType.PAGE_CHECKSUMS).file();

        try (FileHandle fh = openChecked(postFile, crcFile))
        {
            // Direct V10PostingList#markInto cancels across BP128 block boundaries.
            QueryContext blockAbortCtx = abortedAfterCheckpoints(2);
            try (V10PostingList external = V10PostingList.openExternal(fh, starts[0], footers[0], rowsPerList, false, false, null))
            {
                int firstRow = external.advance(0);
                long[] bits = new long[(rowCount + 63) >>> 6];
                assertThatThrownBy(() -> external.markInto(firstRow, rowCount, bits, 0, blockAbortCtx))
                    .isInstanceOf(AbortedOperationException.class);
                assertThat(blockAbortCtx.snapshot().queryTimedOut).isTrue();
            }

            // WindowedBitSetUnionPostingList cancels during initial child advance and closes every external child.
            AtomicInteger closed = new AtomicInteger();
            QueryContext advanceAbortCtx = abortedAfterCheckpoints(3);
            List<PostingList> externalLists = new ArrayList<>(listCount);
            for (int l = 0; l < listCount; l++)
            {
                V10PostingList pl = V10PostingList.openExternal(fh, starts[l], footers[l], rowsPerList, false, false, null);
                externalLists.add(new TrackingPostingList(pl, closed));
            }
            try (WindowedBitSetUnionPostingList union = new WindowedBitSetUnionPostingList(externalLists, rowCount, advanceAbortCtx))
            {
                assertThatThrownBy(union::nextPosting).isInstanceOf(AbortedOperationException.class);
                assertThat(advanceAbortCtx.snapshot().queryTimedOut).isTrue();
            }
            assertEquals(listCount, closed.get());

            // WindowedBitSetUnionPostingList cancels during bulk markInto (after all initial child advances) and closes every child.
            closed.set(0);
            QueryContext markAbortCtx = abortedAfterCheckpoints(listCount + 3);
            List<PostingList> markExternalLists = new ArrayList<>(listCount);
            for (int l = 0; l < listCount; l++)
            {
                V10PostingList pl = V10PostingList.openExternal(fh, starts[l], footers[l], rowsPerList, false, false, null);
                markExternalLists.add(new TrackingPostingList(pl, closed));
            }
            try (WindowedBitSetUnionPostingList union = new WindowedBitSetUnionPostingList(markExternalLists, rowCount, markAbortCtx))
            {
                assertThatThrownBy(union::nextPosting).isInstanceOf(AbortedOperationException.class);
                assertThat(markAbortCtx.snapshot().queryTimedOut).isTrue();
            }
            assertEquals(listCount, closed.get());
        }
    }

    private static QueryContext abortedAfterCheckpoints(int allowedCheckpoints)
    {
        AtomicInteger checks = new AtomicInteger();
        ReadCommand cmd = mock(ReadCommand.class);
        when(cmd.isAborted()).thenAnswer(inv -> checks.incrementAndGet() > allowedCheckpoints);
        return new QueryContext(cmd);
    }

    private static FileHandle openChecked(File file, File crcFile)
    {
        FileHandle.Builder crcBuilder = new FileHandle.Builder(crcFile)
                                        .order(ByteOrder.LITTLE_ENDIAN)
                                        .mmapped(false)
                                        .bufferSize(4096)
                                        .comparePages(PageChecksums.selfCheck(crcFile, 0L, crcFile.length(), null));
        if (ChunkCache.instance != null)
            crcBuilder.withChunkCache(ChunkCache.instance);
        try (FileHandle crcHandle = crcBuilder.complete())
        {
            FileHandle.Builder b = new FileHandle.Builder(file)
                                   .order(ByteOrder.BIG_ENDIAN)
                                   .mmapped(false)
                                   .bufferSize(4096)
                                   .comparePages(new PageChecksums(file, crcHandle.sharedCopy(), 0L, 0L, file.length(), null));
            if (ChunkCache.instance != null)
                b.withChunkCache(ChunkCache.instance);
            return b.complete();
        }
    }

    private static List<Integer> drain(PostingList list) throws IOException
    {
        List<Integer> out = new ArrayList<>();
        int row = list.nextPosting();
        while (row != PostingList.END_OF_STREAM)
        {
            out.add(row);
            row = list.nextPosting();
        }
        return out;
    }

    private static final class TrackingPostingList implements PostingList
    {
        private final PostingList delegate;
        private final AtomicInteger closedCounter;

        TrackingPostingList(int[] rows, AtomicInteger closedCounter)
        {
            this(V10PostingList.ofArray(rows, rows.length), closedCounter);
        }

        TrackingPostingList(PostingList delegate, AtomicInteger closedCounter)
        {
            this.delegate = delegate;
            this.closedCounter = closedCounter;
        }

        @Override
        public int nextPosting() throws IOException
        {
            return delegate.nextPosting();
        }

        @Override
        public int advance(int targetRowID) throws IOException
        {
            return delegate.advance(targetRowID);
        }

        @Override
        public int markInto(int firstRow, int endRow, long[] bits, int bitBase, @Nullable QueryContext queryContext) throws IOException
        {
            return delegate.markInto(firstRow, endRow, bits, bitBase, queryContext);
        }

        @Override
        public int size()
        {
            return delegate.size();
        }

        @Override
        public void close() throws IOException
        {
            closedCounter.incrementAndGet();
            delegate.close();
        }
    }
}
