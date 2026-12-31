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

import java.util.Arrays;
import javax.annotation.Nullable;

/**
 * For the rows of an input of a merge, which row of the outputs has the document. Only the part of the input is in memory that the
 * outputs cover.
 */
public final class RowNumbers
{
    /** In a map: the document of the row is in no output. */
    public static final int DROPPED = -1;

    /** On the heap, for each row from the first one with a number to the last. */
    public static final long MAX_BYTES_PER_ROW = 2L * Integer.BYTES;

    private int first;
    /** The number of the first row, as long as each other row has the next one. */
    private int firstNumber;
    /** {@code null} for consecutive numbers, which most sstables have for all of their rows. */
    @Nullable
    private int[] numbers;
    private int size;
    private boolean isEmpty = true;

    public RowNumbers()
    {
    }

    public static RowNumbers consecutive(int rows, int firstNumber)
    {
        RowNumbers map = new RowNumbers();
        map.size = rows;
        map.firstNumber = firstNumber;
        map.isEmpty = rows == 0;
        return map;
    }

    /**
     * For rows that are set in any order.
     *
     * @param rows the number of rows of the input
     */
    public RowNumbers(int rows)
    {
        this.numbers = new int[rows];
        this.size = rows;
        Arrays.fill(numbers, DROPPED);
    }

    /**
     * @param numbers by row of the input, or {@link #DROPPED}; kept
     */
    RowNumbers(int[] numbers)
    {
        this.numbers = numbers;
        this.size = numbers.length;
        this.isEmpty = false;
    }

    /**
     * @param row greater than the last one that was set, unless the number of rows was given
     */
    public void set(int row, int number)
    {
        if (numbers == null)
        {
            if (size == 0)
            {
                first = row;
                firstNumber = number;
            }
            isEmpty = false;
            if (row == first + size && number == firstNumber + size)
            {
                size++;
                return;
            }
            numbers = new int[capacity(size)];
            for (int i = 0; i < size; i++)
                numbers[i] = firstNumber + i;
        }
        int index = row - first;
        if (index >= numbers.length)
            numbers = Arrays.copyOf(numbers, capacity(index + 1));
        if (index >= size)
        {
            Arrays.fill(numbers, size, index, DROPPED);
            size = index + 1;
        }
        numbers[index] = number;
        isEmpty = false;
    }

    /**
     * Adds those of a later output.
     *
     * @param shift added to each number
     */
    public void add(RowNumbers later, int shift)
    {
        for (int i = 0; i < later.size; i++)
        {
            int number = later.number(i);
            if (number != DROPPED)
                set(later.first + i, number + shift);
        }
    }

    /**
     * Adds those of an input that comes after this one.
     *
     * @param firstRow the row that the first one of the other input has among the rows of both
     */
    public void append(RowNumbers next, int firstRow)
    {
        for (int i = 0; i < next.size; i++)
        {
            int number = next.number(i);
            if (number != DROPPED)
                set(firstRow + next.first + i, number);
        }
    }

    /**
     * @return a row that isn't after the first one with a number
     */
    public int firstRow()
    {
        return first;
    }

    /**
     * @return the row after the last one with a number
     */
    public int endRow()
    {
        return first + size;
    }

    public boolean isEmpty()
    {
        return isEmpty;
    }

    /**
     * @return {@link #DROPPED} for a row without a number
     */
    public int get(int row)
    {
        int index = row - first;
        return index < 0 || index >= size ? DROPPED : number(index);
    }

    private static int capacity(int size)
    {
        return (int) Math.min(Integer.MAX_VALUE - 8, Math.max(1024, 2L * size));
    }

    private int number(int index)
    {
        return numbers == null ? firstNumber + index : numbers[index];
    }
}
