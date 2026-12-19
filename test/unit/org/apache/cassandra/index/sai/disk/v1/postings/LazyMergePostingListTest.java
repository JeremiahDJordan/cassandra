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
import java.util.List;
import java.util.Random;
import java.util.TreeSet;
import java.util.stream.Collectors;

import org.junit.Test;

import com.sun.management.ThreadMXBean;

import org.apache.cassandra.index.sai.disk.PostingList;
import org.apache.cassandra.index.sai.postings.IntArrayPostingList;
import org.apache.cassandra.io.util.FileUtils;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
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
            int initCapacity = 1 + random.nextInt(maxCapacity);
            TreeSet<Integer> expected = union(lists);
            InstrumentedSource source = new InstrumentedSource(lists, initCapacity);
            source.lastRow = random.nextInt(source.lastSegmentRow + 1);
            // vary reported list size to exercise both partial and final windows
            source.listSize = random.nextBoolean() ? 100_000 : -1;
            List<Integer> actual = new ArrayList<>();
            try (PostingList merged = LazyMergePostingList.merge(source, initCapacity, maxCapacity))
            {
                for (int row = merged.nextPosting(); row != PostingList.END_OF_STREAM; row = merged.nextPosting())
                    actual.add(row);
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
            int initCapacity = 1 + random.nextInt(maxCapacity);

            TreeSet<Integer> expected = union(lists);
            InstrumentedSource source = new InstrumentedSource(lists, initCapacity);
            // the reads start at or after the first row, and select the rows up to the last row
            source.firstRow = random.nextInt(25);
            source.lastRow = random.nextInt(source.lastSegmentRow + 1);
            // vary reported list size to exercise both partial and final windows
            source.listSize = random.nextBoolean() ? 100_000 : -1;
            try (PostingList merged = LazyMergePostingList.merge(source, initCapacity, maxCapacity))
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
            for (InstrumentedPostingList list : source.opened)
                assertEquals(0, list.closes);
        }
        source.assertAllClosed();
    }

    /**
     * Above the maximum capacity, a read of all the rows opens each list in the walk and at most once per window it
     * overlaps: at most twice per list here.
     */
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
        assertTrue("opened " + source.opened.size(), source.opened.size() <= 2 * lists.length);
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

    /**
     * An advance into the middle of contiguous lists skips closed lists that end before the target without reopening
     * them, reads only the first window, and returns all remaining rows when drained.
     */
    @Test
    public void testAdvanceToMiddleOfContiguousListsSkipsDeadLists() throws IOException
    {
        int[][] lists = new int[400][1000];
        for (int i = 0; i < lists.length; i++)
            for (int j = 0; j < 1000; j++)
                lists[i][j] = i * 1000 + j;

        InstrumentedSource source = new InstrumentedSource(lists, 16);
        try (PostingList merged = LazyMergePostingList.merge(source, 16))
        {
            assertEquals(200_000, merged.advance(200_000));
            for (int row = 200_001; row < 200_010; row++)
                assertEquals(row, merged.nextPosting());
            int reopened = source.opened.size() - lists.length;
            assertTrue("reopened " + reopened + " lists", reopened > 0 && reopened < 150);
            for (int i = lists.length; i < source.opened.size(); i++)
                assertTrue("reopened dead list " + source.opened.get(i).id, source.opened.get(i).id >= 200);
            for (int row = 200_010; row < 400_000; row++)
                assertEquals(row, merged.nextPosting());
            assertEquals(PostingList.END_OF_STREAM, merged.nextPosting());
        }
        source.assertAllClosed();
    }

    /** Multi-row lists whose only posting at or after firstRow is their last posting are not reopened. */
    @Test
    public void testLastRemainingPostingIsNotReopened() throws IOException
    {
        int[][] lists = new int[100][5];
        for (int i = 0; i < lists.length; i++)
            lists[i] = new int[]{ i, 100 + i, 200 + i, 300 + i, 400 + i };

        InstrumentedSource source = new InstrumentedSource(lists, 4);
        source.firstRow = 400;
        try (PostingList merged = LazyMergePostingList.merge(source, 4))
        {
            for (int row = 400; row < 500; row++)
                assertEquals(row, merged.nextPosting());
            assertEquals(PostingList.END_OF_STREAM, merged.nextPosting());
            assertEquals(lists.length, source.opened.size());
        }
        source.assertAllClosed();
    }

    /** A few rows spread across a very large segment use a sparse array instead of a span-sized bit set. */
    @Test
    public void testSparseRowsOverLargeSegmentStayBounded() throws IOException
    {
        int span = 1 << 28; // 268M rows -> a full-span bit set would be 32 MiB
        int count = 500;
        int[][] lists = new int[count][2];
        int step = span / (2 * count);
        for (int i = 0; i < count; i++)
        {
            lists[i][0] = i * step;
            lists[i][1] = (i + count) * step;
        }
        ThreadMXBean threads = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        assertTrue("The thread allocation is counted", threads.isThreadAllocatedMemoryEnabled());
        // Warm class initialization so standalone runs measure only merge allocations.
        FileUtils.closeQuietly((AutoCloseable) null);

        InstrumentedSource source = new InstrumentedSource(lists, 64);
        source.lastRow = source.lastSegmentRow = span - 1;
        long allocated = threads.getCurrentThreadAllocatedBytes();
        try (PostingList merged = LazyMergePostingList.merge(source, 64))
        {
            for (int i = 0; i < 2 * count; i++)
                assertEquals(i * step, merged.nextPosting());
            assertEquals(PostingList.END_OF_STREAM, merged.nextPosting());
        }
        allocated = threads.getCurrentThreadAllocatedBytes() - allocated;
        assertTrue("allocated " + allocated, allocated < (2 << 20));
        source.assertAllClosed();

        InstrumentedSource advSource = new InstrumentedSource(lists, 64);
        advSource.lastRow = advSource.lastSegmentRow = span - 1;
        try (PostingList merged = LazyMergePostingList.merge(advSource, 64))
        {
            for (int i = 0; i < 2 * count; i += 7)
                assertEquals(i * step, merged.advance(i * step));
            assertEquals(PostingList.END_OF_STREAM, merged.advance(span));
        }
        advSource.assertAllClosed();
    }

    /** A merge above the maximum capacity whose lists have no row at or after the first row is empty and closed. */
    @Test
    public void testOverCapacityMergeBeforeFirstRow() throws IOException
    {
        int[][] lists = { { 1, 2 }, { 3 }, { 4, 5 } };
        InstrumentedSource source = new InstrumentedSource(lists, 1);
        source.firstRow = 10;
        PostingList merged = LazyMergePostingList.merge(source, 1);
        source.assertAllClosed();
        assertSame(PostingList.EMPTY, merged);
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

    /**
     * Closed lists that a windowed read processes count as steps of the walk for the abort checks, also lists of one
     * row.
     */
    @Test
    public void testReadOfClosedListsChecksForAbort() throws IOException
    {
        int[][] lists = new int[50][];
        for (int i = 0; i < lists.length; i++)
            lists[i] = new int[]{ i };
        for (int listSize : new int[]{ 1_000_000, -1 })
        {
            InstrumentedSource source = new InstrumentedSource(lists, 4);
            source.listSize = listSize;
            try (PostingList merged = LazyMergePostingList.merge(source, 4))
            {
                for (int row = 0; row < 4; row++)
                    assertEquals(row, merged.nextPosting());
                source.failOnCheckpoint = true;
                assertFails(merged::nextPosting, "Simulated abort");
            }
            source.assertAllClosed();
        }
    }

    /** A read of long lists into the bit set fails partway through the lists when the query is aborted. */
    @Test
    public void testReadOfLongListsChecksForAbort() throws IOException
    {
        // every third row of the first 210,000 rows of a large segment, so the read reads the lists into the bit set
        int[][] lists = new int[3][70_000];
        for (int i = 0; i < lists.length; i++)
            for (int j = 0; j < lists[i].length; j++)
                lists[i][j] = 3 * j + i;
        // abort while reading the open lists, then while reading the recorded one
        for (int abortAfter : new int[]{ 10_000, 150_000 })
        {
            InstrumentedSource source = new InstrumentedSource(lists, 2);
            source.lastSegmentRow = 1_000_000_000;
            source.abortAfterPostings = abortAfter;
            try (PostingList merged = LazyMergePostingList.merge(source, 2))
            {
                assertEquals(0, merged.nextPosting());
                assertEquals(1, merged.nextPosting());
                assertFails(merged::nextPosting, "Simulated abort");
            }
            assertTrue("The read stops soon after the abort", source.postingsRead <= abortAfter + lists[0].length / 4);
            source.assertAllClosed();
        }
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
        assertSame(PostingList.EMPTY, LazyMergePostingList.merge(source, 4));
        source.assertAllClosed();
        assertTrue("opened " + source.opened.size(), source.opened.size() < lists.length);
    }

    /** Reads and skips through the open lists check for abort without waiting for a window switch. */
    @Test
    public void testOpenListReadsAndSkipsCheckForAbort() throws IOException
    {
        int[][] lists = new int[5][200];
        for (int i = 0; i < 4; i++)
            for (int j = 0; j < 200; j++)
                lists[i][j] = i + 4 * j;
        // fifth list starts past all rows of the first four, so reads stay in the open lists
        for (int j = 0; j < 200; j++)
            lists[4][j] = 10_000 + j;

        InstrumentedSource readSource = new InstrumentedSource(lists, 4);
        try (PostingList merged = LazyMergePostingList.merge(readSource, 4))
        {
            assertEquals(0, merged.nextPosting());
            readSource.failOnCheckpoint = true;
            assertFails(merged::nextPosting, "Simulated abort");
        }
        readSource.assertAllClosed();

        InstrumentedSource skipSource = new InstrumentedSource(lists, 4);
        try (PostingList merged = LazyMergePostingList.merge(skipSource, 4))
        {
            assertEquals(0, merged.nextPosting());
            skipSource.failOnCheckpoint = true;
            assertFails(() -> merged.advance(500), "Simulated abort");
        }
        skipSource.assertAllClosed();
    }

    /** A short read with initCapacity below maxCapacity keeps at most initCapacity lists open and opens each once. */
    @Test
    public void testInitialCapacityLimitsOpenListsOnShortRead() throws IOException
    {
        int[][] lists = new int[200][5];
        for (int i = 0; i < lists.length; i++)
            for (int j = 0; j < 5; j++)
                lists[i][j] = i + j * 200;

        InstrumentedSource source = new InstrumentedSource(lists, 4);
        try (PostingList merged = LazyMergePostingList.merge(source, 4, 64))
        {
            for (int row = 0; row < 4; row++)
                assertEquals(row, merged.nextPosting());
            assertEquals(lists.length, source.opened.size());
        }
        source.assertAllClosed();
    }

    /** Exceeding the retained-record cap drops records and re-walks while returning exact rows across partial windows. */
    @Test
    public void testRecordCapDropsRecordsAndRewalks() throws IOException
    {
        // 400 single-row lists at maxCapacity 4 exceed the 32 * 4 = 128 record cap; without dropping records,
        // single-row lists would never be reopened (opened.size() == count).
        int count = 400;
        int[][] lists = new int[count][1];
        for (int i = 0; i < count; i++)
            lists[i][0] = i;
        InstrumentedSource source = new InstrumentedSource(lists, 4);
        source.listSize = 100_000;
        try (PostingList merged = LazyMergePostingList.merge(source, 4))
        {
            for (int row = 0; row < count; row++)
                assertEquals(row, merged.nextPosting());
            assertEquals(PostingList.END_OF_STREAM, merged.nextPosting());
            assertTrue("expected re-walk above record cap, opened " + source.opened.size(),
                       source.opened.size() > count);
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
        InstrumentedSource source = new InstrumentedSource(new int[][]{ { 10, 40 }, { 20, 50 }, { 30, 60 } }, 2);
        try (PostingList merged = LazyMergePostingList.merge(source, 2))
        {
            assertEquals(10, merged.nextPosting());
            assertEquals(20, merged.nextPosting());
            source.failOnOpen = 3;
            assertFails(merged::nextPosting, "Simulated open failure");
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

    private static class InstrumentedPostingList implements PostingList
    {
        private final PostingList delegate;
        private final InstrumentedSource source;
        final int id;
        final int size;
        private final boolean failOnClose;
        int closes;

        InstrumentedPostingList(PostingList delegate, InstrumentedSource source, int id, int size, boolean failOnClose)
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
     * Checks that the merge walks it once, never opens an exhausted list again, keeps at most the max capacity of
     * lists open plus the one it is opening, and closes every list and itself once.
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
        private boolean reset;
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
        int lastSegmentRow;

        InstrumentedSource(int[][] lists, int maxCapacity)
        {
            this.lists = lists;
            this.maxCapacity = maxCapacity;
            this.exhausted = new boolean[lists.length];
            for (int[] list : lists)
                for (int row : list)
                    lastSegmentRow = Math.max(lastSegmentRow, row);
            lastRow = lastSegmentRow;
        }

        @Override
        public long nextPostingListId()
        {
            assertFalse("The merge walks the lists once", walkEnded);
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
            reset = true;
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
        public int lastSegmentRow()
        {
            return lastSegmentRow;
        }

        @Override
        public void checkpoint()
        {
            if (failOnCheckpoint || postingsRead > abortAfterPostings)
                throw new RuntimeException("Simulated abort");
        }

        @Override
        public PostingList open(long postingListId) throws IOException
        {
            if (opened.size() == failOnOpen)
                throw new IOException("Simulated open failure");
            int id = (int) postingListId;
            if (!reset)
                assertFalse("An exhausted list is never opened again", exhausted[id]);
            assertTrue("At most the capacity of lists are open, plus the one being opened", openCount <= maxCapacity);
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

        int openLists()
        {
            return openCount;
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
        int[][] lists = new int[random.nextInt(12)][];
        for (int i = 0; i < lists.length; i++)
        {
            TreeSet<Integer> ids = new TreeSet<>();
            int count = 1 + random.nextInt(6);
            for (int j = 0; j < count; j++)
                ids.add(random.nextInt(25));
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

    private static InstrumentedSource assertMerges(int[][] lists, int maxCapacity) throws IOException
    {
        return assertMerges(lists, maxCapacity, -1);
    }

    private static InstrumentedSource assertMerges(int[][] lists, int maxCapacity, int listSize) throws IOException
    {
        List<Integer> actual = new ArrayList<>();
        InstrumentedSource source = new InstrumentedSource(lists, maxCapacity);
        source.listSize = listSize;
        try (PostingList merged = LazyMergePostingList.merge(source, maxCapacity))
        {
            int rowId;
            while ((rowId = merged.nextPosting()) != PostingList.END_OF_STREAM)
                actual.add(rowId);
        }
        assertEquals(new ArrayList<>(union(lists)), actual);
        source.assertAllClosed();
        return source;
    }
}
