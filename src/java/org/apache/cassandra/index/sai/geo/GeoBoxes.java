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

import java.nio.ByteBuffer;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.TreeMap;

/**
 * The boxes that lines and polygons are indexed by: a shape is covered with a few cells of different sizes, and its row is
 * listed under the number of each.
 * <p>
 * The number of a cell of level n, the area whose {@link GeoKeys} start with the same 2n bits, is these bits followed by
 * a 1 and zeros, 63 bits together. The numbers of all cells inside a cell are one range around its own. This is the
 * on-disk format of the index, but how many cells a shape has isn't part of it.
 */
public final class GeoBoxes
{
    /** The smallest cells, about 4 cm wide at the equator. */
    static final int MAX_LEVEL = 30;

    public static final int MAX_BOXES_OF_SHAPE = 16;
    private static final int MAX_BOXES_OF_SEARCH = 32;

    private GeoBoxes()
    {
    }

    static long number(int level, long x, long y)
    {
        return (GeoKeys.key(x, y) << 1 | 1) << 62 - 2 * level;
    }

    // how far the numbers of the cells inside one are from its own
    private static long halfRange(int level)
    {
        return (1L << 62 - 2 * level) - 1;
    }

    /**
     * @return the numbers of the boxes that cover a stored line or polygon, one after the other, or an empty buffer if no
     * condition can match it
     */
    public static ByteBuffer termsOf(ByteBuffer value)
    {
        GeoShape shape = GeoShape.parse(value);
        if (!shape.canMatch())
            return ByteBuffer.allocate(0);
        long[] numbers = ofShape(shape);
        ByteBuffer terms = ByteBuffer.allocate(numbers.length * GeoKeys.KEY_SIZE);
        for (int i = 0; i < numbers.length; i++)
            terms.putLong(i * GeoKeys.KEY_SIZE, numbers[i]);
        return terms;
    }

    /**
     * @return the parts of the result of {@link #termsOf}, each an index term of its own
     */
    public static List<ByteBuffer> split(ByteBuffer terms)
    {
        List<ByteBuffer> result = new ArrayList<>(terms.remaining() / GeoKeys.KEY_SIZE);
        for (int position = terms.position(); position < terms.limit(); position += GeoKeys.KEY_SIZE)
        {
            ByteBuffer term = terms.duplicate();
            term.position(position).limit(position + GeoKeys.KEY_SIZE);
            result.add(term);
        }
        return result;
    }

    static long[] ofShape(GeoArea shape)
    {
        List<Box> boxes = cover(shape, MAX_BOXES_OF_SHAPE);
        long[] numbers = new long[boxes.size()];
        for (int i = 0; i < numbers.length; i++)
            numbers[i] = boxes.get(i).number();
        return numbers;
    }

    /**
     * @return the ranges of the numbers of the boxes that can have a point in common with the given area. Those of the boxes
     * that cover it are {@link GeoKeyRanges#isInside}, and the others are the number of a box around them each. A shape
     * can be in several.
     */
    public static GeoKeyRanges touching(GeoArea area)
    {
        TreeMap<Long, Long> ranges = new TreeMap<>();
        for (Box box : cover(area, MAX_BOXES_OF_SEARCH))
        {
            ranges.put(box.number() - halfRange(box.level), box.number() + halfRange(box.level));
            for (int level = box.level - 1; level >= 0; level--)
            {
                long number = number(level, box.x >> box.level - level, box.y >> box.level - level);
                if (ranges.put(number, number) != null)
                    break;
            }
        }
        GeoKeyRanges result = new GeoKeyRanges();
        // numbers have 63 bits, so they are never negative
        for (Map.Entry<Long, Long> range : ranges.entrySet())
            result.add(range.getKey(), range.getValue(), range.getKey() < range.getValue());
        return result;
    }

    /**
     * Divides the largest box that isn't inside the area, as long as there aren't more than the given number.
     */
    private static List<Box> cover(GeoArea area, int maxBoxes)
    {
        List<Box> boxes = new ArrayList<>(maxBoxes);
        // they are divided level by level, so the first one is always one of the largest
        Queue<Box> onEdge = new ArrayDeque<>();
        onEdge.add(new Box(0, 0, 0));
        while (!onEdge.isEmpty() && onEdge.peek().level < MAX_LEVEL)
        {
            Box box = onEdge.peek();
            Box[] parts = new Box[4];
            AreaRelation[] relations = new AreaRelation[4];
            int count = 0;
            for (int i = 0; i < 4; i++)
            {
                Box part = new Box(box.level + 1, box.x << 1 | i >> 1, box.y << 1 | i & 1);
                AreaRelation relation = part.relation(area);
                if (relation == AreaRelation.OUTSIDE)
                    continue;
                parts[count] = part;
                relations[count++] = relation;
            }
            if (count > 1 && boxes.size() + onEdge.size() - 1 + count > maxBoxes)
                break;
            onEdge.remove();
            for (int i = 0; i < count; i++)
                (relations[i] == AreaRelation.INSIDE ? boxes : onEdge).add(parts[i]);
        }
        boxes.addAll(onEdge);
        return boxes;
    }

    private static final class Box
    {
        private final int level;
        private final long x;
        private final long y;

        private Box(int level, long x, long y)
        {
            this.level = level;
            this.x = x;
            this.y = y;
        }

        private long number()
        {
            return GeoBoxes.number(level, x, y);
        }

        /**
         * Of the box widened by a step for the rounding of coordinates, and by a margin.
         */
        private AreaRelation relation(GeoArea area)
        {
            long size = 1L << GeoKeys.MAX_LEVEL - level;
            double west = Math.max(-180, GeoKeys.longitude(x * size - 1) - GeoShape.MARGIN);
            double east = Math.min(180, GeoKeys.longitude((x + 1) * size + 1) + GeoShape.MARGIN);
            double south = Math.max(-90, GeoKeys.latitude(y * size - 1) - GeoShape.MARGIN);
            double north = Math.min(90, GeoKeys.latitude((y + 1) * size + 1) + GeoShape.MARGIN);
            return area.relate(west, south, east, north);
        }
    }
}
