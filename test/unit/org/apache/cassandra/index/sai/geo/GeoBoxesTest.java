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
import java.util.List;
import java.util.Random;

import org.junit.Test;

import org.apache.cassandra.db.marshal.LineStringType;
import org.apache.cassandra.db.marshal.PolygonType;
import org.apache.lucene.geo.Component2D;
import org.apache.lucene.geo.LatLonGeometry;
import org.apache.lucene.geo.Polygon;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class GeoBoxesTest
{
    @Test
    public void testNumbersOnDisk()
    {
        assertEquals(0x4000000000000000L, GeoBoxes.number(0, 0, 0));
        assertEquals(0x1000000000000000L, GeoBoxes.number(1, 0, 0));
        assertEquals(0x3000000000000000L, GeoBoxes.number(1, 0, 1));
        assertEquals(0x5000000000000000L, GeoBoxes.number(1, 1, 0));
        assertEquals(0x7000000000000000L, GeoBoxes.number(1, 1, 1));
        assertEquals(0x4L, GeoBoxes.number(30, 0, 0));
        assertEquals(0x7ffffffffffffffcL, GeoBoxes.number(30, (1 << 30) - 1, (1 << 30) - 1));
    }

    @Test
    public void testEveryShapeThatTouchesIsFound()
    {
        Random random = new Random(17);
        int touching = 0;
        for (int i = 0; i < 3000; i++)
        {
            double longitude = 340 * random.nextDouble() - 170;
            double latitude = 160 * random.nextDouble() - 80;
            double size = Math.pow(10, 5 * random.nextDouble() - 4);
            GeoPredicate window = GeoPredicate.withinBox(GeoUtils.toPoint(longitude, latitude), GeoUtils.toPoint(Math.min(180, longitude + size), Math.min(90, latitude + size)));
            Component2D area = polygon(longitude, latitude, Math.min(180, longitude + size), Math.min(90, latitude + size));

            // a line that starts in the window, one that starts on its corner, and one somewhere near
            double otherSize = Math.pow(10, 5 * random.nextDouble() - 4);
            double[] starts = { random.nextDouble(), 0, 3 * random.nextGaussian() };
            for (double start : starts)
            {
                double x = clamp(longitude + start * size, 180);
                double y = clamp(latitude + start * size, 90);
                double x2 = clamp(x + otherSize * random.nextGaussian(), 180);
                double y2 = clamp(y + otherSize * random.nextGaussian(), 90);
                long[] boxes = GeoBoxes.ofShape(GeoShape.parse(LineStringType.instance.fromString("LINESTRING(" + x + ' ' + y + ", " + x2 + ' ' + y2 + ')')));
                assertTrue(boxes.length >= 1 && boxes.length <= 16);
                if (area.intersectsLine(x, y, x2, y2))
                {
                    touching++;
                    assertTrue(window + " and a line from " + x + ' ' + y + " to " + x2 + ' ' + y2, isAnyIn(boxes, GeoBoxes.touching(window)));
                }
            }

            // a polygon around the window and a point in it
            double[] xs = { clamp(longitude - otherSize, 180), clamp(longitude + size + otherSize, 180), longitude + size / 2, clamp(longitude - otherSize, 180) };
            double[] ys = { clamp(latitude - otherSize, 90), clamp(latitude - otherSize, 90), clamp(latitude + size + otherSize, 90), clamp(latitude - otherSize, 90) };
            long[] boxes = GeoBoxes.ofShape(GeoShape.parse(PolygonType.instance.fromString(polygonText(xs[0], ys[0], xs[1], ys[1], xs[2], ys[2]))));
            assertTrue(isAnyIn(boxes, GeoBoxes.touching(window)));
            assertTrue(isAnyIn(boxes, GeoBoxes.touching(GeoPredicate.contains(GeoUtils.toPoint(longitude + size / 2, latitude)))));
        }
        assertTrue(touching > 5000);
    }

    /**
     * Shapes with a tiny gap between them can touch each other for the library that compares them.
     */
    @Test
    public void testTinyGaps()
    {
        Random random = new Random(3);
        int touching = 0;
        int within = 0;
        for (int i = 0; i < 5000; i++)
        {
            double x = 300 * random.nextDouble() - 150;
            double y = 140 * random.nextDouble() - 70;
            double size = Math.pow(10, 4 * random.nextDouble() - 3);
            double gap = Math.pow(10, 6 * random.nextDouble() - 14);
            GeoPredicate square = GeoPredicate.intersects(PolygonType.instance.fromString(polygonText(x, y, x + size, y, x + size, y + size, x, y + size)));
            // a tip that points to its western side
            ByteBuffer beside = PolygonType.instance.fromString(polygonText(x - gap - size, y + 0.1 * size, x - gap, y + 0.2 * size, x - gap - size, y + 0.5 * size));
            if (square.matches(PolygonType.instance, beside))
            {
                touching++;
                assertTrue(isFound(beside, square));
            }

            // a tip that reaches over the edge
            GeoPredicate around = GeoPredicate.withinPolygon(PolygonType.instance.fromString(polygonText(x, y, x + size, y, x + size, y + size, x, y + size)));
            ByteBuffer over = PolygonType.instance.fromString(polygonText(x - gap, y + 0.2 * size, x + 0.5 * size, y + 0.1 * size, x + 0.5 * size, y + 0.5 * size));
            if (around.matches(PolygonType.instance, over))
            {
                within++;
                assertTrue(isFound(over, around));
            }
        }
        assertTrue(touching + " touching and " + within + " within", touching > 500 && touching < 4500 && within > 500 && within < 4500);
    }

    private static String polygonText(double... corners)
    {
        StringBuilder text = new StringBuilder("POLYGON((");
        for (int i = 0; i < corners.length; i += 2)
            text.append(corners[i]).append(' ').append(corners[i + 1]).append(", ");
        return text.append(corners[0]).append(' ').append(corners[1]).append("))").toString();
    }

    private static boolean isFound(ByteBuffer shape, GeoPredicate predicate)
    {
        List<ByteBuffer> terms = GeoBoxes.split(GeoBoxes.termsOf(shape));
        long[] boxes = new long[terms.size()];
        for (int i = 0; i < boxes.length; i++)
            boxes[i] = terms.get(i).getLong(terms.get(i).position());
        return isAnyIn(boxes, GeoBoxes.touching(predicate));
    }

    @Test
    public void testRangesAreInOrder()
    {
        GeoKeyRanges ranges = GeoBoxes.touching(GeoPredicate.withinBox(GeoUtils.toPoint(-1, 50), GeoUtils.toPoint(6, 53)));
        assertTrue(ranges.size() > 1);
        for (int i = 0; i < ranges.size(); i++)
        {
            assertTrue(ranges.first(i) > 0 && ranges.first(i) <= ranges.last(i));
            assertTrue(i == 0 || ranges.last(i - 1) < ranges.first(i));
        }
    }

    private static Component2D polygon(double west, double south, double east, double north)
    {
        return LatLonGeometry.create(new Polygon(new double[]{ south, south, north, north, south }, new double[]{ west, east, east, west, west }));
    }

    private static boolean isAnyIn(long[] boxes, GeoKeyRanges ranges)
    {
        for (long box : boxes)
        {
            for (int i = 0; i < ranges.size(); i++)
            {
                if (box >= ranges.first(i) && box <= ranges.last(i))
                    return true;
            }
        }
        return false;
    }

    private static double clamp(double value, double limit)
    {
        return Math.max(-limit, Math.min(limit, value));
    }
}
