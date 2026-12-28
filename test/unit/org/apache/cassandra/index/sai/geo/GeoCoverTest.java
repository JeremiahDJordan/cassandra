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
import java.util.Random;
import java.util.TreeSet;

import org.junit.Test;

import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.PolygonType;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

public class GeoCoverTest
{
    @Test
    public void testKeysOnDisk()
    {
        assertKey(0xc000000000000000L, 0, 0);
        assertKey(0L, -180, -90);
        assertKey(-1L, 180, 90);
        assertKey(0xaaaaaaaaaaaaaaaaL, 180, -90);
        assertKey(0x8000000000000000L, 0, -90);
        assertKey(0xd04e3fd8b53ecd66L, 4.8932, 52.3731);
        assertEquals(0, GeoKeys.keyOf(GeoUtils.toPoint(180.1, 0)).remaining());
        assertEquals(0, GeoKeys.keyOf(GeoUtils.toPoint(0, Double.NEGATIVE_INFINITY)).remaining());
    }

    private static void assertKey(long expected, double longitude, double latitude)
    {
        assertEquals(expected, GeoKeys.key(longitude, latitude));
        ByteBuffer key = GeoKeys.keyOf(GeoUtils.toPoint(longitude, latitude));
        assertEquals(expected, key.getLong(key.position()));
    }

    /**
     * No place that matches may be left out, whatever its distance to the edge.
     */
    @Test
    public void testPlacesNearTheEdge()
    {
        Random random = new Random(42);
        for (int i = 0; i < 2000; i++)
        {
            double longitude = pick(random, -180, 180);
            double latitude = pick(random, -90, 90);
            double scale = 1e-9 * Math.pow(10, 11 * random.nextDouble());
            double otherLongitude = clamp(longitude + scale * random.nextGaussian(), 180);
            double otherLatitude = clamp(latitude + scale * random.nextGaussian(), 90);

            // the edge of the circle, the corners and the sides go exactly through the other place
            ByteBuffer place = GeoUtils.toPoint(longitude, latitude);
            double distance = GeoUtils.distance(longitude, latitude, otherLongitude, otherLatitude);
            GeoPredicate circle = GeoPredicate.distance(place, DoubleType.instance.decompose(distance), true);
            assertFound(circle, otherLongitude, otherLatitude);
            assertFound(circle, longitude, latitude);

            GeoPredicate box = box(longitude, latitude, otherLongitude, otherLatitude);
            assertFound(box, otherLongitude, otherLatitude);
            assertFound(box, longitude, latitude);
            assertFound(box, longitude, otherLatitude);
            assertFound(box, (longitude + otherLongitude) / 2, latitude);

            // the type refuses polygons that are about as small as its tolerance
            if (Math.abs(longitude - otherLongitude) > 1e-6 && Math.abs(latitude - otherLatitude) > 1e-6 && Math.abs(longitude - otherLongitude) < 180)
            {
                GeoPredicate triangle = triangle(longitude, latitude, otherLongitude, otherLatitude);
                assertFound(triangle, longitude, latitude);
                assertFound(triangle, otherLongitude, otherLatitude);
                assertFound(triangle, otherLongitude, latitude);
            }
        }
    }

    @Test
    public void testPlacesAroundCentimetersAway()
    {
        // all four corners of the area of the key are farther than the place
        GeoPredicate circle = GeoPredicate.distance(GeoUtils.toPoint(0, 0), DoubleType.instance.decompose(0.15), true);
        assertTrue(circle.matches(-0.00000076, -0.00000109));
        assertFound(circle, -0.00000076, -0.00000109);
        GeoPredicate polygon = GeoPredicate.withinPolygon(PolygonType.instance.fromString("POLYGON((-1 -1, -1e-15 -1, -1e-15 1, -1 1, -1 -1))"));
        assertTrue(polygon.matches(-2e-15, 0));
        assertFound(polygon, -2e-15, 0);
    }

    @Test
    public void testPlacesOnTheOppositeSideOfTheEarth()
    {
        Random random = new Random(5);
        for (int i = 0; i < 1000; i++)
        {
            double longitude = 180 * random.nextDouble();
            double latitude = 180 * random.nextDouble() - 90;
            GeoPredicate everywhere = GeoPredicate.distance(GeoUtils.toPoint(longitude, latitude), DoubleType.instance.decompose(25_000_000.0), true);
            assertTrue(everywhere.matches(longitude - 180, -latitude));
            assertFound(everywhere, longitude - 180, -latitude);
        }
    }

    /**
     * A range that is said to be inside must not have places that are clearly outside.
     */
    @Test
    public void testRangesInside()
    {
        Random random = new Random(11);
        for (int i = 0; i < 300; i++)
        {
            double longitude = i % 3 == 0 ? -90 : pick(random, -180, 180);
            double latitude = i % 3 == 0 ? 0 : pick(random, -90, 90);
            double radius = i % 2 == 0 ? 10_000_000 + 10_000_000 * random.nextDouble() : Math.pow(10, 2 + 5 * random.nextDouble());
            GeoPredicate circle = GeoPredicate.distance(GeoUtils.toPoint(longitude, latitude), DoubleType.instance.decompose(radius), true);
            TreeSet<Long> keys = new TreeSet<>(Long::compareUnsigned);
            for (int j = 0; j < 500; j++)
            {
                double otherLongitude = pick(random, -180, 180);
                double otherLatitude = pick(random, -90, 90);
                if (GeoUtils.distance(longitude, latitude, otherLongitude, otherLatitude) > radius + 10)
                    keys.add(GeoKeys.key(otherLongitude, otherLatitude));
            }
            GeoKeyRanges ranges = GeoCover.of(circle, keysOf(keys));
            for (int range = 0; range < ranges.size(); range++)
            {
                if (ranges.isInside(range))
                    assertTrue(circle.toString(), keys.subSet(ranges.first(range), true, ranges.last(range), true).isEmpty());
            }
        }
    }

    /**
     * The ranges must not have more keys than needed: those of a small circle in a dense set.
     */
    @Test
    public void testRangesAreClose()
    {
        TreeSet<Long> keys = new TreeSet<>(Long::compareUnsigned);
        Random random = new Random(7);
        while (keys.size() < 100_000)
            keys.add(GeoKeys.key(4 + random.nextDouble(), 52 + random.nextDouble()));

        GeoPredicate circle = GeoPredicate.distance(GeoUtils.toPoint(4.5, 52.5), DoubleType.instance.decompose(5000.0), true);
        GeoKeyRanges ranges = GeoCover.of(circle, keysOf(keys));
        int read = 0;
        for (int i = 0; i < ranges.size(); i++)
        {
            assertTrue(Long.compareUnsigned(ranges.first(i), ranges.last(i)) <= 0);
            if (i > 0)
                assertTrue(Long.compareUnsigned(ranges.last(i - 1), ranges.first(i)) < 0);
            read += keys.subSet(ranges.first(i), true, ranges.last(i), true).size();
        }
        int matching = 0;
        for (long key : keys)
        {
            if (circle.mayMatch(key))
                matching++;
        }
        assertTrue(matching > 1000);
        assertTrue("Read " + read + " keys for " + matching, read < 2 * matching);
    }

    /**
     * An estimate must not divide the edge of a large area without end, but still cover it.
     */
    @Test
    public void testRangesOfEstimate()
    {
        GeoPredicate circle = GeoPredicate.distance(GeoUtils.toPoint(0, 0), DoubleType.instance.decompose(1_000_000.0), true);
        GeoKeyRanges ranges = GeoCover.forEstimate(circle, new GeoCover.Keys()
        {
            @Override
            public boolean[] areSmall(long[] first, long[] last)
            {
                return new boolean[first.length];
            }

            @Override
            public void checkpoint()
            {
            }
        });
        assertTrue("Has " + ranges.size() + " ranges", ranges.size() < 5000);
        for (int degrees = 0; degrees < 360; degrees++)
        {
            double longitude = 8.99 * Math.cos(Math.toRadians(degrees));
            double latitude = 8.99 * Math.sin(Math.toRadians(degrees));
            assertTrue(circle.matches(longitude, latitude));
            assertTrue(isIn(ranges, GeoKeys.key(longitude, latitude)));
        }
    }

    private static void assertFound(GeoPredicate predicate, double longitude, double latitude)
    {
        if (!predicate.matches(GeoUtils.toPoint(longitude, latitude)))
            return;

        long key = GeoKeys.key(longitude, latitude);
        String message = predicate + " at " + longitude + ", " + latitude;
        assertTrue(message, predicate.mayMatch(key));
        TreeSet<Long> keys = new TreeSet<>(Long::compareUnsigned);
        keys.add(key);
        // with large and with the smallest possible ranges
        assertTrue(message, isIn(GeoCover.of(predicate, keysOf(keys)), key));
        assertTrue(message, isIn(GeoCover.of(predicate, new GeoCover.Keys()
        {
            @Override
            public boolean[] areSmall(long[] first, long[] last)
            {
                boolean[] small = new boolean[first.length];
                for (int i = 0; i < small.length; i++)
                    small[i] = Long.compareUnsigned(key, first[i]) < 0 || Long.compareUnsigned(key, last[i]) > 0;
                return small;
            }

            @Override
            public void checkpoint()
            {
            }
        }), key));
    }

    private static boolean isIn(GeoKeyRanges ranges, long key)
    {
        for (int i = 0; i < ranges.size(); i++)
        {
            if (Long.compareUnsigned(key, ranges.first(i)) >= 0 && Long.compareUnsigned(key, ranges.last(i)) <= 0)
                return true;
        }
        return false;
    }

    private static GeoCover.Keys keysOf(TreeSet<Long> keys)
    {
        return new GeoCover.Keys()
        {
            @Override
            public boolean[] areSmall(long[] first, long[] last)
            {
                boolean[] small = new boolean[first.length];
                for (int i = 0; i < small.length; i++)
                    small[i] = keys.subSet(first[i], true, last[i], true).size() <= 16;
                return small;
            }

            @Override
            public void checkpoint()
            {
            }
        };
    }

    private static GeoPredicate box(double longitude1, double latitude1, double longitude2, double latitude2)
    {
        return GeoPredicate.withinBox(GeoUtils.toPoint(Math.min(longitude1, longitude2), Math.min(latitude1, latitude2)),
                                      GeoUtils.toPoint(Math.max(longitude1, longitude2), Math.max(latitude1, latitude2)));
    }

    private static GeoPredicate triangle(double longitude1, double latitude1, double longitude2, double latitude2)
    {
        String corners = longitude1 + " " + latitude1 + ", " + longitude2 + " " + latitude1 + ", " + longitude2 + " " + latitude2;
        return GeoPredicate.withinPolygon(PolygonType.instance.fromString("POLYGON((" + corners + ", " + longitude1 + " " + latitude1 + "))"));
    }

    // places anywhere, and more of them where the coordinates end and at round numbers
    private static double pick(Random random, double min, double max)
    {
        switch (random.nextInt(6))
        {
            case 0:
                return min;
            case 1:
                return max;
            case 2:
                return Math.round(min + (max - min) * random.nextDouble());
            default:
                return min + (max - min) * random.nextDouble();
        }
    }

    private static double clamp(double value, double limit)
    {
        return Math.max(-limit, Math.min(limit, value));
    }
}
