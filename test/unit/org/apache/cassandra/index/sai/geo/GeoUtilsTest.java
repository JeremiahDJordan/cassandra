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

import org.junit.Test;

import org.apache.cassandra.db.marshal.PointType;
import org.apache.cassandra.db.marshal.PolygonType;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class GeoUtilsTest
{
    @Test
    public void testDistance()
    {
        // expected values computed with 40 digits
        assertDistance(431619.323688932062, 4.8932, 52.3731, 2.2945, 48.8584, 1e-6);
        assertDistance(0.011119508103, 4.8932, 52.3731, 4.8932, 52.3731001, 1e-8);
        assertDistance(20015114.240991294966, 0, 0, 179.999999, 0, 1e-6);
        assertDistance(21901.154988559195, 179.9, 10, -179.9, 10, 1e-6);
        assertDistance(15989699.169442890990, 151.2153, -33.8568, -73.9857, 40.7484, 1e-6);
    }

    @Test
    public void testDistanceOfTheSamePlace()
    {
        assertDistance(0, 4.8932, 52.3731, 4.8932, 52.3731, 0);
        assertDistance(0, 180, 12.5, -180, 12.5, 0);
        assertDistance(0, 10, 90, -100, 90, 0);
        assertDistance(0, 10, -90, -100, -90, 0);
    }

    @Test
    public void testDistancesThatAreExactlyTheSame()
    {
        Random random = new Random(3);
        for (int i = 0; i < 1000; i++)
        {
            double lon1 = 360 * random.nextDouble() - 180;
            double lat1 = 180 * random.nextDouble() - 90;
            double lon2 = 360 * random.nextDouble() - 180;
            double lat2 = i % 2 == 0 ? lat1 + 1e-6 * random.nextGaussian() : 180 * random.nextDouble() - 90;
            lat2 = Math.max(-90, Math.min(90, lat2));
            assertEquals(GeoUtils.distance(lon1, lat1, lon2, lat2), GeoUtils.distance(lon2, lat2, lon1, lat1), 0);
            assertEquals(GeoUtils.distance(lon1, lat1, 180, lat2), GeoUtils.distance(lon1, lat1, -180, lat2), 0);
            // and from a pole at any longitude
            assertEquals(GeoUtils.distance(0, 90, lon1, lat1), GeoUtils.distance(lon2, 90, lon1, lat1), 0);
            assertEquals(GeoUtils.distance(0, -90, lon1, lat1), GeoUtils.distance(lon1, lat1, lon2, -90), 0);
        }
    }

    private static void assertDistance(double expected, double lon1, double lat1, double lon2, double lat2, double error)
    {
        assertEquals(expected, GeoUtils.distance(lon1, lat1, lon2, lat2), error);
        assertEquals(expected, GeoUtils.distance(lon2, lat2, lon1, lat1), error);
    }

    @Test
    public void testPointValue()
    {
        ByteBuffer point = GeoUtils.toPoint(4.8932, 52.3731);
        assertEquals(PointType.instance.fromString("POINT(4.8932 52.3731)"), point);
        PointType.instance.validate(point);
        assertEquals(4.8932, GeoUtils.longitude(point), 0);
        assertEquals(52.3731, GeoUtils.latitude(point), 0);
    }

    @Test
    public void testPolygonContains()
    {
        GeoPolygon polygon = polygon("POLYGON((0 0, 10 0, 10 10, 0 10, 0 0), (4 4, 4 6, 6 6, 6 4, 4 4))");
        assertTrue(polygon.contains(1, 1));
        assertTrue(polygon.contains(5, 3.999));
        assertFalse(polygon.contains(5, 5));
        assertFalse(polygon.contains(-0.0000000001, 5));
        assertFalse(polygon.contains(5, 10.0000000001));
        assertFalse(polygon.contains(11, 0));
        // corners and edges, of the hole too
        assertTrue(polygon.contains(0, 0));
        assertTrue(polygon.contains(10, 10));
        assertTrue(polygon.contains(5, 0));
        assertTrue(polygon.contains(10, 5));
        assertTrue(polygon.contains(4, 5));
        assertTrue(polygon.contains(6, 6));
    }

    @Test
    public void testPolygonContainsBesideCornersAndSlopes()
    {
        // the parallel of latitude 5 passes through corners on both sides and through the tip at (8, 5)
        GeoPolygon polygon = polygon("POLYGON((0 5, 4 0, 8 5, 12 0, 16 5, 8 10, 0 5))");
        assertFalse(polygon.contains(-1, 5));
        assertTrue(polygon.contains(3, 5));
        assertTrue(polygon.contains(12, 5));
        assertFalse(polygon.contains(17, 5));
        assertFalse(polygon.contains(8, 4));
        assertTrue(polygon.contains(2, 2.5));
        assertTrue(polygon.contains(4, 7.5));
        assertFalse(polygon.contains(4, 7.5000001));
    }

    @Test
    public void testPolygonContainsItsSlopingEdges()
    {
        // all of them have x = 3y, but the coordinates can't be multiplied without rounding
        GeoPolygon polygon = polygon("POLYGON((0.18 0.06, 3 1, 0 1, 0.18 0.06))");
        assertTrue(polygon.contains(0.75, 0.25));
        assertFalse(polygon.contains(0.75, Math.nextDown(0.25)));
        assertTrue(polygon.contains(0.75, Math.nextUp(0.25)));
    }

    private static GeoPolygon polygon(String text)
    {
        return GeoPolygon.parse(PolygonType.instance.fromString(text));
    }
}
