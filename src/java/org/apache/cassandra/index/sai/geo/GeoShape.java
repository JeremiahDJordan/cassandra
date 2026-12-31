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

import com.esri.core.geometry.Envelope2D;
import com.esri.core.geometry.Geometry;
import com.esri.core.geometry.OperatorImportFromWkb;
import com.esri.core.geometry.OperatorIntersects;
import com.esri.core.geometry.OperatorRelate;
import com.esri.core.geometry.ProgressTracker;
import org.apache.cassandra.db.marshal.LineStringType;
import org.apache.cassandra.db.marshal.PolygonType;
import org.apache.cassandra.serializers.MarshalException;
import org.apache.lucene.geo.Component2D;
import org.apache.lucene.geo.LatLonGeometry;
import org.apache.lucene.geo.Line;
import org.apache.lucene.geo.Polygon;

/**
 * A {@link LineStringType} or {@link PolygonType} value. Edges are straight lines in longitude and latitude.
 */
public final class GeoShape implements GeoArea
{
    /** How far boxes are widened, in degrees, to be sure that no rounding makes a shape seem to be outside. */
    static final double MARGIN = 1e-7;

    private static final int WKB_LINE = 2;
    private static final int WKB_POLYGON = 3;
    private static final int WKB_HEADER_SIZE = Byte.BYTES + 2 * Integer.BYTES;

    /** No point of the first shape is outside of the second one: "covered by", which includes the edge. */
    private static final String WITHIN = "**F**F***";

    private static final double MAX_ROUNDING = 4 * 0x1p-53;

    private final ByteBuffer value;
    private final boolean isPolygon;
    // the longitudes and latitudes of the points of a line, or of each ring, whose last point is its first one
    private final double[][] longitudes;
    private final double[][] latitudes;

    // for the search in an index, made when it is first used
    private volatile Component2D component;
    // for the comparison with another shape, made when it is first used
    private volatile Geometry geometry;

    private GeoShape(ByteBuffer value, boolean isPolygon, double[][] longitudes, double[][] latitudes)
    {
        this.value = value;
        this.isPolygon = isPolygon;
        this.longitudes = longitudes;
        this.latitudes = latitudes;
    }

    /**
     * @param value a {@link LineStringType} or {@link PolygonType} value. The types accept any bytes after the shape.
     */
    public static GeoShape parse(ByteBuffer value)
    {
        ByteBuffer wkb = GeoUtils.wkb(value, WKB_HEADER_SIZE);
        int type = GeoUtils.wkbType(wkb);
        switch (type)
        {
            case WKB_LINE:
            case WKB_POLYGON:
                return parse(value, wkb, type == WKB_POLYGON, 2 * Double.BYTES);
            case WKB_LINE + GeoUtils.WKB_MEASURED:
            case WKB_POLYGON + GeoUtils.WKB_MEASURED:
                return parse(value, wkb, type == WKB_POLYGON + GeoUtils.WKB_MEASURED, 3 * Double.BYTES);
            default:
                throw new MarshalException("Unexpected type of geometry: " + type);
        }
    }

    /**
     * @param value the polygon of a query, which can't have measures or other bytes after it
     */
    public static GeoShape parsePolygon(ByteBuffer value)
    {
        ByteBuffer wkb = GeoUtils.wkb(value, WKB_HEADER_SIZE);
        if (GeoUtils.wkbType(wkb) != WKB_POLYGON)
            throw new MarshalException("Only polygons without measures are supported");
        GeoShape polygon = parse(value, wkb, true, 2 * Double.BYTES);
        if (wkb.hasRemaining())
            throw new MarshalException("Unexpected bytes after a polygon: " + wkb.remaining());
        return polygon;
    }

    private static GeoShape parse(ByteBuffer value, ByteBuffer wkb, boolean isPolygon, int pointSize)
    {
        wkb.position(wkb.position() + Byte.BYTES + Integer.BYTES);
        int rings = isPolygon ? readCount(wkb, Integer.BYTES) : 1;
        double[][] longitudes = new double[rings][];
        double[][] latitudes = new double[rings][];
        for (int ring = 0; ring < rings; ring++)
        {
            int points = readCount(wkb, pointSize);
            if (isPolygon && points < 4)
                throw new MarshalException("A ring needs at least 4 points, got " + points);
            longitudes[ring] = new double[points];
            latitudes[ring] = new double[points];
            for (int i = 0; i < points; i++)
            {
                longitudes[ring][i] = wkb.getDouble();
                latitudes[ring][i] = wkb.getDouble();
                wkb.position(wkb.position() + pointSize - 2 * Double.BYTES);
            }
            if (isPolygon && (longitudes[ring][0] != longitudes[ring][points - 1] || latitudes[ring][0] != latitudes[ring][points - 1]))
                throw new MarshalException("The last point of a ring must be its first one");
        }
        return new GeoShape(value, isPolygon, longitudes, latitudes);
    }

    private static int readCount(ByteBuffer wkb, int elementSize)
    {
        int count = wkb.remaining() < Integer.BYTES ? -1 : wkb.getInt();
        if (count < 0 || count > wkb.remaining() / elementSize)
            throw new MarshalException("Not enough bytes for a geometry");
        return count;
    }

    public boolean isEmpty()
    {
        return longitudes.length == 0 || longitudes[0].length == 0;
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
     * Whether a condition can match this shape. An empty one and one with a point that isn't on the earth match none.
     */
    public boolean canMatch()
    {
        return !isEmpty() && isValid();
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
     * @return the rings as the coordinates of a GeoJSON Polygon
     */
    public String geoJsonCoordinates()
    {
        StringBuilder coordinates = new StringBuilder("[");
        for (int ring = 0; ring < longitudes.length; ring++)
        {
            if (ring > 0)
                coordinates.append(',');
            coordinates.append('[');
            for (int i = 0; i < longitudes[ring].length; i++)
            {
                if (i > 0)
                    coordinates.append(',');
                coordinates.append('[').append(longitudes[ring][i]).append(',').append(latitudes[ring][i]).append(']');
            }
            coordinates.append(']');
        }
        return coordinates.append(']').toString();
    }

    /**
     * The shape as Lucene's tree of edges, whose relations to boxes are cheap for many corners. It treats the edges of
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
            result = LatLonGeometry.create(isPolygon ? new Polygon(latitudes[0], longitudes[0], holes)
                                                     : new Line(latitudes[0], longitudes[0]));
            component = result;
        }
        return result;
    }

    @Override
    public AreaRelation relate(double west, double south, double east, double north)
    {
        switch (component().relate(west, east, south, north))
        {
            case CELL_OUTSIDE_QUERY:
                return AreaRelation.OUTSIDE;
            case CELL_INSIDE_QUERY:
                return AreaRelation.INSIDE;
            default:
                return AreaRelation.ON_EDGE;
        }
    }

    private Geometry geometry()
    {
        Geometry result = geometry;
        if (result == null)
        {
            // it reads from the start of the buffer, not from its position
            result = OperatorImportFromWkb.local().execute(0, Geometry.Type.Unknown, value.slice(), null);
            // computed on first use without synchronization, but a condition can be used by several threads
            result.queryEnvelope2D(new Envelope2D());
            result.calculateArea2D();
            geometry = result;
        }
        return result;
    }

    /**
     * Whether this shape is completely inside the polygon, on its edge included.
     */
    public boolean isWithin(GeoShape polygon)
    {
        if (relateBounds(polygon) == AreaRelation.INSIDE)
            return true;

        // the library takes milliseconds for a large polygon
        for (int i = 0; i < longitudes[0].length; i++)
        {
            double x = longitudes[0][i];
            double y = latitudes[0][i];
            if (polygon.relate(x - MARGIN, y - MARGIN, x + MARGIN, y + MARGIN) == AreaRelation.OUTSIDE)
                return false;
        }
        return OperatorRelate.local().execute(geometry(), polygon.geometry(), null, WITHIN, new StepLimit());
    }

    /**
     * Whether this shape has a point in common with the polygon.
     */
    public boolean intersects(GeoShape polygon)
    {
        AreaRelation relation = relateBounds(polygon);
        if (relation != AreaRelation.ON_EDGE)
            return relation == AreaRelation.INSIDE;

        return OperatorIntersects.local().execute(geometry(), polygon.geometry(), null, new StepLimit());
    }

    /**
     * How the box around this shape lies to the polygon.
     */
    private AreaRelation relateBounds(GeoShape polygon)
    {
        double west = Double.POSITIVE_INFINITY;
        double south = Double.POSITIVE_INFINITY;
        double east = Double.NEGATIVE_INFINITY;
        double north = Double.NEGATIVE_INFINITY;
        // the holes are inside the first ring
        for (int i = 0; i < longitudes[0].length; i++)
        {
            west = Math.min(west, longitudes[0][i]);
            south = Math.min(south, latitudes[0][i]);
            east = Math.max(east, longitudes[0][i]);
            north = Math.max(north, latitudes[0][i]);
        }
        return polygon.relate(west - MARGIN, south - MARGIN, east + MARGIN, north + MARGIN);
    }

    /**
     * Whether this shape is completely inside the box, on its edge included.
     */
    public boolean isWithinBox(double west, double south, double east, double north)
    {
        // the holes are inside the first ring
        for (int i = 0; i < longitudes[0].length; i++)
        {
            if (longitudes[0][i] < west || longitudes[0][i] > east || latitudes[0][i] < south || latitudes[0][i] > north)
                return false;
        }
        return true;
    }

    /**
     * Whether this is a polygon and the place is inside or on one of its edges, those of the holes included.
     */
    public boolean contains(double longitude, double latitude)
    {
        if (!isPolygon)
            return false;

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

    /**
     * Ends a comparison that the library would go on with forever. It counts instead of measuring the time, so that all
     * nodes give the same answer.
     */
    private static final class StepLimit extends ProgressTracker
    {
        // the largest shapes need some hundreds
        private static final int MAX_STEPS = 100_000;

        private int steps;

        @Override
        public boolean progress(int step, int totalExpectedSteps)
        {
            return ++steps < MAX_STEPS;
        }
    }
}
