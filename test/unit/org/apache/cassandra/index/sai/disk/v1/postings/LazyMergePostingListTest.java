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
import java.lang.management.ManagementFactory;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.TreeSet;
import java.util.stream.Collectors;

import com.sun.management.ThreadMXBean;
import org.junit.Test;

import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.postings.IntArrayPostingList;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;

public class LazyMergePostingListTest
{
    @Test
    public void testDuplicateHeadsBeyondCapacity() throws IOException
    {
        // More lists start at row 5 than the capacity: the closed ones must still contribute their later row ids.
        assertMerges(new int[][]{ { 5, 10 }, { 5, 11 }, { 5, 12 }, { 5, 13 } }, 1);
        assertMerges(new int[][]{ { 5, 10 }, { 5, 11 }, { 5, 12 }, { 5, 13 } }, 2);
    }

    @Test
    public void testRandomizedNextPosting() throws IOException
    {
        Random random = new Random(1);
        for (int iteration = 0; iteration < 2000; iteration++)
        {
            int[][] lists = randomLists(random);
            int maxCapacity = 1 + random.nextInt(7);
            int expectedRows = random.nextBoolean() ? Integer.MAX_VALUE : 1 + random.nextInt(10);
            TreeSet<Integer> expected = union(lists);
            InstrumentedSource source = new InstrumentedSource(lists, maxCapacity);
            source.lastRow = random.nextInt(source.lastRow + 1);
            // vary reported list size to exercise both partial and final windows
            source.listSize = random.nextBoolean() ? 100_000 : -1;
            List<Integer> actual = new ArrayList<>();
            try (PostingList merged = LazyMergePostingList.merge(source, expectedRows, maxCapacity))
            {
                for (int row = merged.nextPosting(); row != PostingList.END_OF_STREAM; row = merged.nextPosting())
                    actual.add(row);
                assertEquals(PostingList.END_OF_STREAM, merged.nextPosting());
            }
            // every row up to the last row, and possibly rows after it
            List<Integer> upToLastRow = actual.stream().filter(row -> row <= source.lastRow).collect(Collectors.toList());
            assertEquals(new ArrayList<>(expected.headSet(source.lastRow, true)), upToLastRow);
            assertEquals(new ArrayList<>(new TreeSet<>(actual)), actual);
            assertTrue(expected.containsAll(actual));
            source.assertAllClosed();
        }
    }

    @Test
    public void testRandomizedAdvance() throws IOException
    {
        Random random = new Random(2);
        for (int iteration = 0; iteration < 2000; iteration++)
        {
            int[][] lists = randomLists(random);
            int maxCapacity = 1 + random.nextInt(7);
            int expectedRows = random.nextBoolean() ? Integer.MAX_VALUE : 1 + random.nextInt(10);

            TreeSet<Integer> expected = union(lists);
            InstrumentedSource source = new InstrumentedSource(lists, maxCapacity);
            // the reads start at or after the first row, and select the rows up to the last row
            source.firstRow = random.nextInt(25);
            source.lastRow = random.nextInt(source.lastRow + 1);
            // vary reported list size to exercise both partial and final windows
            source.listSize = random.nextBoolean() ? 100_000 : -1;
            try (PostingList merged = LazyMergePostingList.merge(source, expectedRows, maxCapacity))
            {
                int target = source.firstRow;
                while (true)
                {
                    target += random.nextInt(8);
                    Integer expectedNext = expected.ceiling(target);
                    int actual = merged.advance(target);
                    if (expectedNext == null || expectedNext > source.lastRow)
                    {
                        // past the last row, the merge may return rows of the lists
                        assertTrue(actual == PostingList.END_OF_STREAM || actual >= target && expected.contains(actual));
                        if (actual == PostingList.END_OF_STREAM)
                            assertEquals(PostingList.END_OF_STREAM, merged.nextPosting());
                        break;
                    }
                    assertEquals((int) expectedNext, actual);
                    expected = new TreeSet<>(expected.tailSet(actual, false));
                    target = actual + 1;
                }
            }
            source.assertAllClosed();
        }
    }

    @Test
    public void testEmptyPostingLists() throws IOException
    {
        assertMerges(new int[][]{ {}, { 10, 20 } }, 4);
        assertMerges(new int[][]{}, 4);
    }

    @Test
    public void testDuplicates() throws IOException
    {
        // the same row ids in several lists, within and above the maximum capacity
        int[][] lists = { { 5, 10, 15 }, { 5, 10, 20 }, { 10, 15 } };
        assertMerges(lists, 4);
        assertMerges(lists, 2);
        // a list of an older version can have a row id twice
        assertMerges(new int[][]{ { 5, 5, 10 }, { 5, 10, 10 }, { 15, 15 } }, 2);
    }

    /** A read of all the rows opens each list of one row once, also when it is closed before its row is read. */
    @Test
    public void testFullReadOfSingletonLists() throws IOException
    {
        Random random = new Random(3);
        int[][] lists = new int[1000][];
        for (int i = 0; i < lists.length; i++)
            lists[i] = new int[]{ random.nextInt(100_000) };

        InstrumentedSource source = assertMerges(lists, 64);
        assertEquals(lists.length, source.opened.size());
    }

    /** Not more lists than the maximum capacity are merged with every list open. */
    @Test
    public void testListsWithinMaxCapacity() throws IOException
    {
        int[][] lists = { { 30, 40 }, { 10, 50 }, { 20, 60 } };
        InstrumentedSource source = new InstrumentedSource(lists, 3);
        try (PostingList merged = LazyMergePostingList.merge(source, 3))
        {
            assertEquals(10, merged.nextPosting());
            assertEquals(60, merged.advance(55));
            assertEquals(lists.length, source.opened.size());
        }
        source.assertAllClosed();
    }

    /** Above the maximum capacity, a read of all the rows of lists with a few rows opens each list once. */
    @Test
    public void testFullReadOfMultiRowLists() throws IOException
    {
        Random random = new Random(4);
        int[][] lists = new int[1000][];
        for (int i = 0; i < lists.length; i++)
        {
            TreeSet<Integer> rows = new TreeSet<>();
            while (rows.size() < 5)
                rows.add(random.nextInt(100_000));
            lists[i] = rows.stream().mapToInt(Integer::intValue).toArray();
        }

        InstrumentedSource source = assertMerges(lists, 64);
        assertEquals(lists.length, source.opened.size());
    }

    /** A read whose last row is before the end of the segment returns every row up to its last row. */
    @Test
    public void testReadToLastRow() throws IOException
    {
        int[][] lists = interleavedLists(new Random(5), 17, 2000);
        InstrumentedSource source = new InstrumentedSource(lists, 16);
        source.lastRow = 3999;
        try (PostingList merged = LazyMergePostingList.merge(source, 16))
        {
            for (int row = 0; row <= 3999; row++)
                assertEquals(row, merged.nextPosting());
        }
        source.assertAllClosed();
    }

    /** A read that skips rows of contiguous lists opens only the lists that it gets to again, and returns every row. */
    @Test
    public void testSkippedListsAreNotReopened() throws IOException
    {
        int[][] lists = new int[600][500];
        for (int i = 0; i < lists.length; i++)
            for (int j = 0; j < 500; j++)
                lists[i][j] = i * 1000 + 2 * j;
        // the order of the lists is not the order of their rows
        Collections.shuffle(Arrays.asList(lists), new Random(9));

        InstrumentedSource source = new InstrumentedSource(lists, 32);
        try (PostingList merged = LazyMergePostingList.merge(source, 32))
        {
            // the middle of every tenth list
            for (int row = 300_500; row < 500_500; row += 10_000)
                assertEquals(row, merged.advance(row));
            int reopened = source.opened.size() - lists.length;
            assertTrue("reopened " + reopened + " lists", reopened > 0 && reopened < 40);
            for (int row = 490_502; row < 600_000; row += 2)
                assertEquals(row, merged.nextPosting());
            assertEquals(PostingList.END_OF_STREAM, merged.nextPosting());
        }
        source.assertAllClosed();
    }

    /** Lists whose only posting after the first window is their last one are not opened again. */
    @Test
    public void testLastRemainingPostingIsNotReopened() throws IOException
    {
        int[][] lists = new int[100][64];
        for (int i = 0; i < lists.length; i++)
        {
            for (int j = 0; j < 63; j++)
                lists[i][j] = i + j * 100;
            lists[i][63] = 100_000 + i;
        }

        InstrumentedSource source = assertMerges(lists, 4);
        assertEquals(lists.length, source.opened.size());
    }

    /** A merge above the maximum capacity whose lists have no row at or after the first row is empty and closed. */
    @Test
    public void testOverCapacityMergeBeforeFirstRow() throws IOException
    {
        int[][] lists = { { 1, 2 }, { 3 }, { 4, 5 } };
        InstrumentedSource source = new InstrumentedSource(lists, 1);
        source.firstRow = 10;
        source.lastRow = 20;
        try (PostingList merged = LazyMergePostingList.merge(source, 1))
        {
            source.assertAllClosed();
            assertTrue(merged.isEmpty());
            assertEquals(PostingList.END_OF_STREAM, merged.nextPosting());
        }
        source.assertAllClosed();
    }

    /** Above the maximum capacity, a read from the first row of the source opens each list once. */
    @Test
    public void testReadFromFirstRow() throws IOException
    {
        int[][] lists = new int[1000][];
        for (int i = 0; i < lists.length; i++)
            lists[i] = new int[]{ i, 1000 + i, 2000 + i, 3000 + i, 4000 + i };
        InstrumentedSource source = new InstrumentedSource(lists, 64);
        source.firstRow = 2500;
        try (PostingList merged = LazyMergePostingList.merge(source, 64))
        {
            assertEquals(2500, merged.advance(2500));
            for (int row = 2501; row < 2550; row++)
                assertEquals(row, merged.nextPosting());
        }
        assertEquals(lists.length, source.opened.size());
        source.assertAllClosed();
    }

    /** The read of a window counts each closed list as a step for the abort checks. */
    @Test
    public void testReadOfClosedListsChecksForAbort() throws IOException
    {
        int[][] lists = interleavedLists(new Random(6), 50, 100);
        InstrumentedSource source = new InstrumentedSource(lists, 4);
        try (PostingList merged = LazyMergePostingList.merge(source, 4))
        {
            // the first window has about 16 rows per list
            for (int row = 0; row < 100; row++)
                assertEquals(row, merged.nextPosting());
            source.failOnCheckpoint = true;
            assertFails(() -> merged.advance(4000), "Simulated abort");
            assertEquals(lists.length, source.opened.size());
        }
        source.assertAllClosed();
    }

    /** A read of long lists fails partway through the lists when the query is aborted. */
    @Test
    public void testReadOfLongListsChecksForAbort() throws IOException
    {
        // every third row of the first 210,000 rows
        int[][] lists = new int[3][70_000];
        for (int i = 0; i < lists.length; i++)
            for (int j = 0; j < lists[i].length; j++)
                lists[i][j] = 3 * j + i;
        for (int abortAfter : new int[]{ 10_000, 150_000 })
        {
            InstrumentedSource source = new InstrumentedSource(lists, 2);
            source.abortAfterPostings = abortAfter;
            try (PostingList merged = LazyMergePostingList.merge(source, 2))
            {
                assertFails(() -> readAll(merged), "Simulated abort");
            }
            assertTrue("The read stops soon after the abort", source.postingsRead <= abortAfter + 1);
            source.assertAllClosed();
        }
    }

    /**
     * Many lists tied at a row, past which one list goes on alone for many rows: the read takes time linear in the
     * rows, not in the rows times the tied lists.
     */
    @Test(timeout = 30_000)
    public void testReadPastManyTiedLists() throws IOException
    {
        int rows = 1_000_000;
        int[][] lists = new int[4000][];
        lists[0] = new int[rows];
        for (int row = 0; row < rows; row++)
            lists[0][row] = row;
        for (int i = 1; i < lists.length; i++)
            lists[i] = new int[]{ 0, rows + i };
        InstrumentedSource source = new InstrumentedSource(lists, 256);
        try (PostingList merged = LazyMergePostingList.merge(source, 256))
        {
            for (int row = 0; row < rows; row++)
                assertEquals(row, merged.nextPosting());
            for (int i = 1; i < lists.length; i++)
                assertEquals(rows + i, merged.nextPosting());
            assertEquals(PostingList.END_OF_STREAM, merged.nextPosting());
        }
        source.assertAllClosed();
    }

    /** A merge above the maximum capacity whose read selects no row is empty, and doesn't walk the rest of the lists. */
    @Test
    public void testOverCapacityMergeWithoutRows() throws IOException
    {
        int[][] lists = new int[100][];
        for (int i = 0; i < lists.length; i++)
            lists[i] = new int[]{ i };
        InstrumentedSource source = new InstrumentedSource(lists, 4);
        source.firstRow = 50;
        source.lastRow = 49;
        try (PostingList merged = LazyMergePostingList.merge(source, 4))
        {
            assertEquals(PostingList.END_OF_STREAM, merged.nextPosting());
        }
        source.assertAllClosed();
        assertTrue("opened " + source.opened.size(), source.opened.size() < lists.length);
    }

    /** An advance past the last row of the read ends the merge without opening the closed lists again. */
    @Test
    public void testAdvancePastLastRow() throws IOException
    {
        int[][] lists = new int[1000][];
        for (int i = 0; i < lists.length; i++)
            lists[i] = new int[]{ i, 5000 + i };
        InstrumentedSource source = new InstrumentedSource(lists, 64);
        source.lastRow = 3000;
        try (PostingList merged = LazyMergePostingList.merge(source, 64))
        {
            assertEquals(0, merged.nextPosting());
            assertEquals(PostingList.END_OF_STREAM, merged.advance(3001));
            assertEquals(PostingList.END_OF_STREAM, merged.nextPosting());
        }
        assertEquals(lists.length, source.opened.size());
        source.assertAllClosed();
    }

    /** A read of all the rows of many times more lists than the maximum capacity opens each list at most twice. */
    @Test
    public void testManyTimesMaxCapacity() throws IOException
    {
        int[][] lists = new int[100][40];
        for (int i = 0; i < lists.length; i++)
            for (int j = 0; j < 40; j++)
                lists[i][j] = i + j * 100;
        InstrumentedSource source = assertMerges(lists, 2);
        assertTrue("opened " + source.opened.size(), source.opened.size() <= 2 * lists.length);
    }

    /** A read of a few rows far apart takes memory for the rows, not for the span between them. */
    @Test
    public void testSparseReadOfLargeSegment() throws IOException
    {
        int[][] lists = new int[10][];
        for (int i = 0; i < lists.length; i++)
            lists[i] = new int[]{ i, Integer.MAX_VALUE - 10 + i };
        ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        long threadId = Thread.currentThread().getId();
        long allocated = threads.getThreadAllocatedBytes(threadId);
        assertMerges(lists, 2);
        allocated = threads.getThreadAllocatedBytes(threadId) - allocated;
        // a bit per row of the span takes 250 MB
        assertTrue("allocated " + allocated, allocated > 0 && allocated < 50_000_000);
    }

    /** The walk doesn't read long lists to their end because the first lists are short. */
    @Test
    public void testLongListsAfterShortOnes() throws IOException
    {
        int[][] lists = new int[100][];
        for (int i = 0; i < lists.length; i++)
        {
            lists[i] = new int[i < 80 ? 1 : 10_000];
            for (int j = 0; j < lists[i].length; j++)
                lists[i][j] = i < 80 ? i * 9000 + 1 : 3 * (i + j * 20);
        }

        InstrumentedSource source = new InstrumentedSource(lists, 64);
        try (PostingList merged = LazyMergePostingList.merge(source, 64))
        {
            assertTrue("read " + source.postingsRead, source.postingsRead < 20_000);
            assertEquals(new ArrayList<>(union(lists)), readAll(merged));
        }
        source.assertAllClosed();
    }

    /** The windows grow although the walk cuts the first one to its first rows. */
    @Test
    public void testDenseRowsBeforeDistantOnes() throws IOException
    {
        int[][] lists = new int[3][3001];
        for (int i = 0; i < lists.length; i++)
        {
            for (int j = 0; j < 3000; j++)
                lists[i][j] = j;
            lists[i][3000] = 100_000_000 + i;
        }

        InstrumentedSource source = assertMerges(lists, 2);
        assertTrue("opened " + source.opened.size(), source.opened.size() < 10 * lists.length);
    }

    /** A read of a range of rows that has all the postings of the lists doesn't cut the first window to a few rows. */
    @Test
    public void testDenseRowsFromFirstRow() throws IOException
    {
        int[][] lists = interleavedLists(new Random(10), 500, 100);
        for (int[] list : lists)
            for (int j = 0; j < list.length; j++)
                list[j] += 300_000;

        InstrumentedSource source = new InstrumentedSource(lists, 32);
        source.firstRow = 300_000;
        try (PostingList merged = LazyMergePostingList.merge(source, 32))
        {
            assertEquals(new ArrayList<>(union(lists)), readAll(merged));
        }
        source.assertAllClosed();
        assertTrue("opened " + source.opened.size(), source.opened.size() <= 2 * lists.length);
    }

    /** Reads and skips in a window check for abort. */
    @Test
    public void testReadsAndSkipsInWindowCheckForAbort() throws IOException
    {
        InstrumentedSource source = new InstrumentedSource(interleavedLists(new Random(7), 5, 10), 4);
        try (PostingList merged = LazyMergePostingList.merge(source, 4))
        {
            assertEquals(0, merged.nextPosting());
            source.failOnCheckpoint = true;
            assertFails(merged::nextPosting, "Simulated abort");
            assertFails(() -> merged.advance(20), "Simulated abort");
        }
        source.assertAllClosed();
    }

    /** A read that is expected to need a few rows reads a few postings of each list, and keeps no list open. */
    @Test
    public void testExpectedRowsLimitPostingsRead() throws IOException
    {
        int[][] lists = new int[200][5];
        for (int i = 0; i < lists.length; i++)
            for (int j = 0; j < 5; j++)
                lists[i][j] = i + j * 200;

        InstrumentedSource source = new InstrumentedSource(lists, 64);
        try (PostingList merged = LazyMergePostingList.merge(source, 4, 64))
        {
            assertEquals(0, source.openCount);
            for (int row = 0; row < 10; row++)
                assertEquals(row, merged.nextPosting());
            assertEquals(lists.length, source.opened.size());
            assertTrue("read " + source.postingsRead, source.postingsRead < 2 * lists.length);
        }
        source.assertAllClosed();
    }

    @Test
    public void testSizeIsClamped() throws IOException
    {
        InstrumentedSource source = new InstrumentedSource(new int[][]{ { 10 }, { 20 }, { 30 } }, 1);
        source.listSize = Integer.MAX_VALUE / 2;
        try (PostingList merged = LazyMergePostingList.merge(source, 1))
        {
            assertEquals(Integer.MAX_VALUE, merged.size());
        }
        source.assertAllClosed();
    }

    @Test
    public void testFailureOnOpen()
    {
        InstrumentedSource source = new InstrumentedSource(new int[][]{ { 10 }, { 20 }, { 30 } }, 4);
        source.failOnOpen = 1;
        assertFails(() -> LazyMergePostingList.merge(source, 4), "Simulated open failure");
        assertEquals(1, source.opened.size());
        source.assertAllClosed();
    }

    @Test
    public void testFailureOnWalk()
    {
        InstrumentedSource source = new InstrumentedSource(new int[][]{ { 10 }, { 20 }, { 30 } }, 1);
        source.failOnWalk = 2;
        assertFails(() -> LazyMergePostingList.merge(source, 1), "Simulated walk failure");
        source.assertAllClosed();
    }

    @Test
    public void testFailureOnCloseOfEmptyMerge()
    {
        InstrumentedSource source = new InstrumentedSource(new int[][]{ {} }, 4);
        source.failOnClose = true;
        assertFails(() -> LazyMergePostingList.merge(source, 4), "Simulated close failure");
        source.assertAllClosed();
    }

    /** A merge of one list closes the source also when the list fails to close. */
    @Test
    public void testFailureOnCloseOfSingleList() throws IOException
    {
        InstrumentedSource source = new InstrumentedSource(new int[][]{ { 10, 20 } }, 4);
        source.failOnListClose = true;
        PostingList merged = LazyMergePostingList.merge(source, 4);
        assertEquals(10, merged.nextPosting());
        assertFails(() -> { merged.close(); return null; }, "Simulated list close failure");
        source.assertAllClosed();
    }

    @Test
    public void testFailureOnReadOfClosedLists() throws IOException
    {
        InstrumentedSource source = new InstrumentedSource(interleavedLists(new Random(8), 3, 100), 2);
        try (PostingList merged = LazyMergePostingList.merge(source, 2))
        {
            assertEquals(0, merged.nextPosting());
            source.failOnOpen = 3;
            assertFails(() -> readAll(merged), "Simulated open failure");
        }
        source.assertAllClosed();
    }

    private interface Action
    {
        Object run() throws IOException;
    }

    private static void assertFails(Action action, String message)
    {
        try
        {
            action.run();
            fail("Expected " + message);
        }
        catch (Exception e)
        {
            assertEquals(message, e.getMessage());
        }
    }

    private static class InstrumentedPostingList implements OrdinalPostingList
    {
        private final OrdinalPostingList delegate;
        private final InstrumentedSource source;
        final int id;
        final int size;
        private final boolean failOnClose;
        int closes;

        InstrumentedPostingList(OrdinalPostingList delegate, InstrumentedSource source, int id, int size, boolean failOnClose)
        {
            this.delegate = delegate;
            this.source = source;
            this.id = id;
            this.size = size;
            this.failOnClose = failOnClose;
        }

        @Override
        public int nextPosting() throws IOException
        {
            return track(delegate.nextPosting());
        }

        @Override
        public int size()
        {
            return size >= 0 ? size : delegate.size();
        }

        @Override
        public int getOrdinal()
        {
            return delegate.getOrdinal();
        }

        @Override
        public int lastPosting()
        {
            return delegate.lastPosting();
        }

        @Override
        public int advance(int targetRowID) throws IOException
        {
            return track(delegate.advance(targetRowID));
        }

        private int track(int posting)
        {
            if (posting == END_OF_STREAM)
                source.exhausted[id] = true;
            source.postingsRead++;
            return posting;
        }

        @Override
        public void close() throws IOException
        {
            if (closes++ == 0)
                source.openCount--;
            delegate.close();
            if (failOnClose)
                throw new IOException("Simulated list close failure");
        }
    }

    /**
     * Checks that the merge walks it once and never opens an exhausted list again, unless it resets the walk, keeps at
     * most the max capacity of lists open, and closes every list and itself once.
     */
    private static class InstrumentedSource implements LazyMergePostingList.Source
    {
        private final int[][] lists;
        private final int maxCapacity;
        final List<InstrumentedPostingList> opened = new ArrayList<>();
        private final boolean[] exhausted;
        private int openCount;
        private int walked;
        private boolean walkEnded;
        int closes;
        int failOnOpen = -1;
        int failOnWalk = -1;
        boolean failOnCheckpoint;
        /** The checkpoints fail once the lists have returned more postings than this. */
        long abortAfterPostings = Long.MAX_VALUE;
        long postingsRead;
        boolean failOnClose;
        boolean failOnListClose;
        int listSize = -1;
        int firstRow;
        int lastRow;

        InstrumentedSource(int[][] lists, int maxCapacity)
        {
            this.lists = lists;
            this.maxCapacity = maxCapacity;
            this.exhausted = new boolean[lists.length];
            for (int[] list : lists)
                for (int row : list)
                    lastRow = Math.max(lastRow, row);
        }

        @Override
        public long nextPostingListId()
        {
            assertFalse("The merge walks the lists once per reset", walkEnded);
            if (walked == failOnWalk)
                throw new RuntimeException("Simulated walk failure");
            if (walked < lists.length)
                return walked++;
            walkEnded = true;
            return -1;
        }

        @Override
        public void resetWalk()
        {
            walked = 0;
            walkEnded = false;
            Arrays.fill(exhausted, false);
        }

        @Override
        public int firstRow()
        {
            return firstRow;
        }

        @Override
        public int lastRow()
        {
            return lastRow;
        }

        @Override
        public void checkpoint()
        {
            if (failOnCheckpoint || postingsRead > abortAfterPostings)
                throw new RuntimeException("Simulated abort");
        }

        @Override
        public OrdinalPostingList open(long postingListId) throws IOException
        {
            if (opened.size() == failOnOpen)
                throw new IOException("Simulated open failure");
            int id = (int) postingListId;
            assertFalse("An exhausted list is never opened again", exhausted[id]);
            assertTrue("At most the capacity of lists are open", openCount < maxCapacity);
            InstrumentedPostingList list = new InstrumentedPostingList(new IntArrayPostingList(lists[id]), this, id, listSize, failOnListClose);
            opened.add(list);
            openCount++;
            return list;
        }

        @Override
        public void close() throws IOException
        {
            closes++;
            if (failOnClose)
                throw new IOException("Simulated close failure");
        }

        void assertAllClosed()
        {
            assertEquals("The source is closed once", 1, closes);
            for (InstrumentedPostingList list : opened)
                assertEquals("Each posting list is closed once", 1, list.closes);
        }
    }

    /** @return the given number of lists of the given size, which share the rows from 0 on at random */
    private static int[][] interleavedLists(Random random, int count, int size)
    {
        int[][] lists = new int[count][size];
        int[] sizes = new int[count];
        for (int row = 0; row < count * size; row++)
        {
            int list;
            do
            {
                list = random.nextInt(count);
            }
            while (sizes[list] == size);
            lists[list][sizes[list]++] = row;
        }
        return lists;
    }

    private static int[][] randomLists(Random random)
    {
        // up to more lists than the merge records for the smallest capacity
        int[][] lists = new int[random.nextInt(50)][];
        // rows far apart are read into a sparse bit set
        int spread = random.nextBoolean() ? 1 : 1000;
        for (int i = 0; i < lists.length; i++)
        {
            TreeSet<Integer> ids = new TreeSet<>();
            int count = 1 + random.nextInt(6);
            for (int j = 0; j < count; j++)
                ids.add(spread * random.nextInt(25));
            lists[i] = ids.stream().mapToInt(Integer::intValue).toArray();
        }
        return lists;
    }

    private static TreeSet<Integer> union(int[][] lists)
    {
        TreeSet<Integer> expected = new TreeSet<>();
        for (int[] list : lists)
            for (int rowId : list)
                expected.add(rowId);
        return expected;
    }

    private static List<Integer> readAll(PostingList postings) throws IOException
    {
        List<Integer> rows = new ArrayList<>();
        for (int row = postings.nextPosting(); row != PostingList.END_OF_STREAM; row = postings.nextPosting())
            rows.add(row);
        return rows;
    }

    private static InstrumentedSource assertMerges(int[][] lists, int maxCapacity) throws IOException
    {
        InstrumentedSource source = new InstrumentedSource(lists, maxCapacity);
        try (PostingList merged = LazyMergePostingList.merge(source, maxCapacity))
        {
            assertEquals(new ArrayList<>(union(lists)), readAll(merged));
        }
        source.assertAllClosed();
        return source;
    }
}
