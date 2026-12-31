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

package org.apache.cassandra.index.sai.geo;

import java.util.ArrayList;
import java.util.List;

import static org.apache.cassandra.index.sai.geo.GeoKeys.MAX_LEVEL;

/**
 * Finds the key ranges to read for a {@link GeoPredicate}. Starts with the few cells that cover its area and divides
 * those on the edge into four, until reading what they hold is cheaper than dividing them further.
 */
public final class GeoCover
{
    /**
     * What this needs to know of a sorted set of keys.
     */
    public interface Keys
    {
        /**
         * Tells which ranges, bounds included, have so few keys that reading them is cheaper than looking up the bounds
         * of their parts. The ranges are in order and come together, so that slow storage can look them up at once.
         *
         * @param first the first key of each range
         * @param last the last key of each range
         */
        boolean[] areSmall(long[] first, long[] last);

        /**
         * Called for every cell that is divided, to end a search that takes too long.
         */
        void checkpoint();
    }

    private static final int MAX_START_CELLS = 4;
    // enough for the few cells on the edge to matter little in an estimate
    private static final int MAX_CELLS_OF_ESTIMATE = 1024;

    private final GeoPredicate predicate;
    private final Keys keys;
    private final int maxCells;

    private GeoCover(GeoPredicate predicate, Keys keys, int maxCells)
    {
        this.predicate = predicate;
        this.keys = keys;
        this.maxCells = maxCells;
    }

    public static GeoKeyRanges of(GeoPredicate predicate, Keys keys)
    {
        return new GeoCover(predicate, keys, Integer.MAX_VALUE).ranges();
    }

    /**
     * Same as {@link #of}, but stops at a number of cells, as the edge of a large area can need very many.
     */
    public static GeoKeyRanges forEstimate(GeoPredicate predicate, Keys keys)
    {
        return new GeoCover(predicate, keys, MAX_CELLS_OF_ESTIMATE).ranges();
    }

    /**
     * Divides the cells of one size after the other. They stay in the order of their keys.
     */
    private GeoKeyRanges ranges()
    {
        List<Cell> cells = startCells();
        while (cells.size() < maxCells && findDivided(cells))
        {
            List<Cell> next = new ArrayList<>(2 * cells.size());
            for (Cell cell : cells)
            {
                if (cell.isDivided)
                    addChildren(cell, next);
                else
                    next.add(cell);
            }
            cells = next;
        }

        GeoKeyRanges ranges = new GeoKeyRanges();
        for (Cell cell : cells)
            ranges.add(cell.firstKey(), cell.lastKey(), cell.relation == AreaRelation.INSIDE);
        return ranges;
    }

    /**
     * The smallest cells of the same size that cover the area, without looking at the keys, as cells much larger than
     * the area aren't worth it.
     */
    private List<Cell> startCells()
    {
        List<Cell> cells = List.of(new Cell(0, 0, 0, predicate));
        while (cells.get(0).level < MAX_LEVEL)
        {
            List<Cell> next = new ArrayList<>(4 * MAX_START_CELLS);
            for (Cell cell : cells)
                addChildren(cell, next);
            if (next.isEmpty() || next.size() > MAX_START_CELLS)
                break;
            cells = next;
        }
        return cells;
    }

    private void addChildren(Cell cell, List<Cell> cells)
    {
        keys.checkpoint();
        for (int i = 0; i < 4; i++)
        {
            Cell child = new Cell(cell.level + 1, cell.x << 1 | i >> 1, cell.y << 1 | i & 1, predicate);
            if (child.relation != AreaRelation.OUTSIDE)
                cells.add(child);
        }
    }

    /**
     * Decides which of the cells to divide.
     *
     * @return whether there are any
     */
    private boolean findDivided(List<Cell> cells)
    {
        List<Cell> undecided = new ArrayList<>();
        for (Cell cell : cells)
        {
            if (cell.relation == AreaRelation.ON_EDGE && !cell.isSmall && cell.level < MAX_LEVEL)
                undecided.add(cell);
        }
        if (undecided.isEmpty())
            return false;

        long[] first = new long[undecided.size()];
        long[] last = new long[undecided.size()];
        for (int i = 0; i < first.length; i++)
        {
            first[i] = undecided.get(i).firstKey();
            last[i] = undecided.get(i).lastKey();
        }
        boolean[] small = keys.areSmall(first, last);
        boolean isAnyDivided = false;
        for (int i = 0; i < small.length; i++)
        {
            undecided.get(i).isSmall = small[i];
            undecided.get(i).isDivided = !small[i];
            isAnyDivided |= !small[i];
        }
        return isAnyDivided;
    }

    /**
     * The area of the keys whose first {@code 2 * level} bits are those of {@code x} and {@code y}.
     */
    private static final class Cell
    {
        private final int level;
        private final long x;
        private final long y;
        private final AreaRelation relation;
        private boolean isSmall;
        private boolean isDivided;

        private Cell(int level, long x, long y, GeoPredicate predicate)
        {
            this.level = level;
            this.x = x;
            this.y = y;
            long size = 1L << MAX_LEVEL - level;
            this.relation = predicate.relate(x * size, y * size, (x + 1) * size, (y + 1) * size);
        }

        private long firstKey()
        {
            return GeoKeys.key(x << MAX_LEVEL - level, y << MAX_LEVEL - level);
        }

        private long lastKey()
        {
            long size = 1L << MAX_LEVEL - level;
            return GeoKeys.key((x + 1) * size - 1, (y + 1) * size - 1);
        }
    }
}
