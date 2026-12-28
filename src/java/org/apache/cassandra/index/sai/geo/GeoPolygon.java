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

import java.math.BigDecimal;
import java.nio.ByteBuffer;

import org.apache.cassandra.serializers.MarshalException;
import org.apache.lucene.geo.Component2D;
import org.apache.lucene.geo.LatLonGeometry;
import org.apache.lucene.geo.Polygon;

/**
 * The rings of a {@link org.apache.cassandra.db.marshal.PolygonType} value. Edges are straight lines in longitude and
 * latitude.
 */
public final class GeoPolygon
{
    private static final int WKB_POLYGON = 3;
    private static final int WKB_HEADER_SIZE = Byte.BYTES + 2 * Integer.BYTES;
    private static final double MAX_ROUNDING = 4 * 0x1p-53;

    // the longitudes and latitudes of the points of each ring, whose last point is its first one
    private final double[][] longitudes;
    private final double[][] latitudes;

    // for the search in an index, made when it is first used
    private volatile Component2D component;

    private GeoPolygon(double[][] longitudes, double[][] latitudes)
    {
        this.longitudes = longitudes;
        this.latitudes = latitudes;
    }

    public static GeoPolygon parse(ByteBuffer value)
    {
        ByteBuffer wkb = GeoUtils.wkb(value, WKB_HEADER_SIZE);
        if (GeoUtils.wkbType(wkb) != WKB_POLYGON)
            throw new MarshalException("Only polygons without measures are supported");
        wkb.position(wkb.position() + Byte.BYTES + Integer.BYTES);
        int rings = readCount(wkb, Integer.BYTES);
        double[][] longitudes = new double[rings][];
        double[][] latitudes = new double[rings][];
        for (int ring = 0; ring < rings; ring++)
        {
            int points = readCount(wkb, 2 * Double.BYTES);
            if (points < 4)
                throw new MarshalException("A ring needs at least 4 points, got " + points);
            longitudes[ring] = new double[points];
            latitudes[ring] = new double[points];
            for (int i = 0; i < points; i++)
            {
                longitudes[ring][i] = wkb.getDouble();
                latitudes[ring][i] = wkb.getDouble();
            }
            if (longitudes[ring][0] != longitudes[ring][points - 1] || latitudes[ring][0] != latitudes[ring][points - 1])
                throw new MarshalException("The last point of a ring must be its first one");
        }
        if (wkb.hasRemaining())
            throw new MarshalException("Unexpected bytes after a polygon: " + wkb.remaining());
        return new GeoPolygon(longitudes, latitudes);
    }

    private static int readCount(ByteBuffer wkb, int elementSize)
    {
        int count = wkb.remaining() < Integer.BYTES ? -1 : wkb.getInt();
        if (count < 0 || count > wkb.remaining() / elementSize)
            throw new MarshalException("Not enough bytes for a polygon");
        return count;
    }

    public boolean isEmpty()
    {
        return longitudes.length == 0;
    }

    /**
     * Whether all the points are places on the earth.
     */
    public boolean isValid()
    {
        for (int ring = 0; ring < longitudes.length; ring++)
            for (int i = 0; i < longitudes[ring].length; i++)
                if (!GeoUtils.isValid(longitudes[ring][i], latitudes[ring][i]))
                    return false;
        return true;
    }

    /**
     * Whether an edge spans more than 180 degrees of longitude, without being an edge around the whole earth. Such an
     * edge is nearly always meant to cross the date line, the short way round.
     */
    public boolean hasEdgeOverHalfTheEarth()
    {
        for (double[] ring : longitudes)
        {
            for (int i = 1; i < ring.length; i++)
            {
                double span = Math.abs(ring[i] - ring[i - 1]);
                if (span > 180 && span < 360)
                    return true;
            }
        }
        return false;
    }

    /**
     * The polygon as Lucene's tree of edges, whose relations to boxes are cheap for many corners. It treats the edges of
     * holes differently from {@link #contains}.
     */
    Component2D component()
    {
        Component2D result = component;
        if (result == null)
        {
            Polygon[] holes = new Polygon[longitudes.length - 1];
            for (int i = 0; i < holes.length; i++)
                holes[i] = new Polygon(latitudes[i + 1], longitudes[i + 1]);
            result = LatLonGeometry.create(new Polygon(latitudes[0], longitudes[0], holes));
            component = result;
        }
        return result;
    }

    /**
     * Whether the place is inside the polygon or on one of its edges, those of the holes included.
     */
    public boolean contains(double longitude, double latitude)
    {
        boolean inside = false;
        for (int ring = 0; ring < longitudes.length; ring++)
        {
            double[] x = longitudes[ring];
            double[] y = latitudes[ring];
            for (int i = 1; i < x.length; i++)
            {
                double x1 = x[i - 1];
                double y1 = y[i - 1];
                double x2 = x[i];
                double y2 = y[i];
                if (latitude < Math.min(y1, y2) || latitude > Math.max(y1, y2))
                    continue;

                int side = side(x1, y1, x2, y2, longitude, latitude);
                if (side == 0 && longitude >= Math.min(x1, x2) && longitude <= Math.max(x1, x2))
                    return true;

                // counts the edges that a line to the east crosses, each with its lower end but not its upper one
                boolean upwards = y2 > y1;
                if ((y1 > latitude) != (y2 > latitude) && (side > 0) == upwards)
                    inside = !inside;
            }
        }
        return inside;
    }

    /**
     * On which side of the line from the first place to the second one the third one is, 0 if it is on the line. The result
     * is exact, so that a place on an edge is always inside.
     */
    private static int side(double x1, double y1, double x2, double y2, double x, double y)
    {
        double left = (x2 - x1) * (y - y1);
        double right = (y2 - y1) * (x - x1);
        double side = left - right;
        // more than the largest error that rounding can make
        if (Math.abs(side) > MAX_ROUNDING * (Math.abs(left) + Math.abs(right)) + Double.MIN_NORMAL)
            return side > 0 ? 1 : -1;

        BigDecimal exactX1 = new BigDecimal(x1);
        BigDecimal exactY1 = new BigDecimal(y1);
        BigDecimal exactLeft = new BigDecimal(x2).subtract(exactX1).multiply(new BigDecimal(y).subtract(exactY1));
        BigDecimal exactRight = new BigDecimal(y2).subtract(exactY1).multiply(new BigDecimal(x).subtract(exactX1));
        return exactLeft.compareTo(exactRight);
    }
}
