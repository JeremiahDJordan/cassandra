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

package org.apache.cassandra.index.sai.disk.json;

import java.nio.ByteBuffer;
import java.util.BitSet;
import java.util.Random;
import java.util.TreeSet;
import java.util.concurrent.atomic.AtomicLong;

import org.junit.Test;

import org.apache.cassandra.index.json.text.RowIterator;
import org.apache.cassandra.index.json.text.SearchLimit;

import static org.assertj.core.api.Assertions.assertThat;

public class RowSetTest
{
    private static final SearchLimit NO_LIMIT = steps -> {};

    private final long seed = System.nanoTime();
    private final Random random = new Random(seed);

    /**
     * Sets with few rows, which are lists, and with many, which have bits, in all combinations.
     */
    @Test
    public void testRandomSets() throws Exception
    {
        for (int i = 0; i < 3000; i++)
        {
            int rowCount = random.nextInt(4) == 0 ? 1 + random.nextInt(200) : 4097 + random.nextInt(5000);
            TreeSet<Integer> expected = new TreeSet<>();
            RowSet rows = anySet(rowCount, expected);
            for (int j = random.nextInt(4); j >= 0; j--)
            {
                TreeSet<Integer> ofOther = new TreeSet<>();
                RowSet other = anySet(rowCount, ofOther);
                switch (random.nextInt(4))
                {
                    case 0:
                        rows.retainAll(other);
                        expected.retainAll(ofOther);
                        break;
                    case 1:
                        rows.removeAll(other);
                        expected.removeAll(ofOther);
                        break;
                    case 2:
                        int part = 2 + random.nextInt(5);
                        rows.retain(row -> row % part != 0);
                        expected.removeIf(row -> row % part == 0);
                        break;
                    default:
                        rows.retainLiving(new TableRowsWithDead(ofOther));
                        expected.removeAll(ofOther);
                }
                // it isn't changed
                assertRows(other, ofOther, rowCount);
                assertRows(rows.copy(NO_LIMIT, this), expected, rowCount);
            }
            assertRows(rows, expected, rowCount);
        }
    }

    @Test
    public void testRowsThatComeManyTimes()
    {
        int rowCount = 1000;
        AtomicLong held = new AtomicLong();
        RowSet.Builder rows = new RowSet.Builder(rowCount, bytes -> {
            held.accumulateAndGet(bytes, Math::max);
            return true;
        }, 0);
        for (int i = 0; i < 100 * rowCount; i++)
            rows.add(i % rowCount);
        assertThat(rows.build().size()).isEqualTo(rowCount);
        assertThat(held.get()).isLessThanOrEqualTo((long) rowCount * Integer.BYTES);
    }

    private RowSet anySet(int rowCount, TreeSet<Integer> expected)
    {
        RowSet.Builder rows = new RowSet.Builder(rowCount, NO_LIMIT, this);
        int parts = random.nextInt(4);
        for (int i = 0; i < parts; i++)
        {
            // there can be later rows
            int[] part = random.ints(random.nextInt(random.nextBoolean() ? 20 : 2 * rowCount), 0, rowCount + 10).distinct().sorted().toArray();
            for (int row : part)
            {
                if (row < rowCount)
                    expected.add(row);
            }
            if (random.nextBoolean())
            {
                rows.add(part, 0, part.length);
                continue;
            }
            RowSet.Builder one = new RowSet.Builder(rowCount, NO_LIMIT, this);
            for (int row : part)
                one.add(row);
            rows.add(one.build());
        }
        return rows.build();
    }

    private void assertRows(RowSet rows, TreeSet<Integer> expected, int rowCount) throws Exception
    {
        String message = "seed " + seed;
        assertThat(rows.size()).as(message).isEqualTo(expected.size());
        assertThat(rows.isEmpty()).as(message).isEqualTo(expected.isEmpty());
        assertThat(rows.toArray()).as(message).isEqualTo(expected.stream().mapToInt(Integer::intValue).toArray());
        RowIterator iterator = rows.iterator();
        for (int from = 0; from != RowIterator.END; )
        {
            int row = random.nextBoolean() ? iterator.next() : iterator.advance(from += random.nextInt(3));
            Integer next = expected.ceiling(from);
            assertThat(row).as(message).isEqualTo(next == null ? RowIterator.END : next);
            from = row == RowIterator.END ? row : row + 1;
        }
        assertMarks(rows, expected, rowCount, message);
        for (int i = 0; i < 20; i++)
        {
            int row = random.nextInt(rowCount);
            assertThat(rows.contains(row)).as(message).isEqualTo(expected.contains(row));
        }
    }

    private void assertMarks(RowSet rows, TreeSet<Integer> expected, int rowCount, String message) throws Exception
    {
        RowIterator iterator = rows.iterator();
        int next = -1;
        for (int first = random.nextInt(rowCount); first < rowCount; first += random.nextInt(300))
        {
            if (next < first)
                next = iterator.advance(first);
            // the last one goes on after the rows
            int end = first + 1 + random.nextInt(500);
            long[] marks = new long[(end - first + Long.SIZE - 1) / Long.SIZE];
            next = iterator.mark(marks, first, end, next);
            int from = first;
            assertThat(BitSet.valueOf(marks).stream().map(bit -> from + bit).toArray())
                      .as(message).isEqualTo(expected.subSet(first, end).stream().mapToInt(row -> row).toArray());
            Integer after = expected.ceiling(end);
            assertThat(next).as(message).isEqualTo(after == null ? RowIterator.END : after);
            if (next != RowIterator.END && random.nextInt(4) == 0)
            {
                Integer second = expected.higher(next);
                next = iterator.next();
                assertThat(next).as(message).isEqualTo(second == null ? RowIterator.END : second);
                end = next;
            }
            if (next == RowIterator.END)
                return;
            first = end;
        }
    }

    private static final class TableRowsWithDead implements TableRows
    {
        private final TreeSet<Integer> dead;

        private TableRowsWithDead(TreeSet<Integer> dead)
        {
            this.dead = dead;
        }

        @Override
        public long token(int row)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public ByteBuffer key(int row)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public int firstRowAfter(long token, ByteBuffer key)
        {
            throw new UnsupportedOperationException();
        }

        @Override
        public int withoutDead(int[] rows, int size)
        {
            int kept = 0;
            for (int i = 0; i < size; i++)
            {
                if (!dead.contains(rows[i]))
                    rows[kept++] = rows[i];
            }
            return kept;
        }
    }
}
