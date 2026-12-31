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
package org.apache.cassandra.index.json.geo;

import java.nio.ByteBuffer;
import javax.annotation.Nullable;

import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.sai.geo.GeoPredicate;
import org.apache.cassandra.index.sai.geo.GeoUtils;

/**
 * The circle, box or polygon of a {@code $geoWithin}, with the edge unless a circle excludes it. {@link GeoPredicate} decides about the points, as for the points of CQL.
 * <p>
 * A point is an object with the numbers {@code lat} and {@code lon}, or a GeoJSON one. Anything else is no point, also if one of its coordinates isn't on the earth.
 */
public final class PointArea
{
    public static final String LATITUDE = "lat";
    public static final String LONGITUDE = "lon";
    public static final String TYPE = "type";
    public static final String COORDINATES = "coordinates";

    /** A tenth of a millimeter, far more than rounding can make. */
    private static final double MARGIN_DEGREES = 1e-9;
    private static final double MARGIN_METERS = 1e-3;

    private final GeoPredicate predicate;
    private final double south;
    private final double north;
    /** The west and the east of each range. */
    private final double[][] longitudes;

    /**
     * @param west greater than the east if the area crosses the date line
     */
    private PointArea(GeoPredicate predicate, double west, double south, double east, double north)
    {
        this.predicate = predicate;
        this.south = Math.max(-90, south - MARGIN_DEGREES);
        this.north = Math.min(90, north + MARGIN_DEGREES);
        double from = Math.max(-180, west - MARGIN_DEGREES);
        double to = Math.min(180, east + MARGIN_DEGREES);
        this.longitudes = west <= east ? new double[][]{ { from, to } } : new double[][]{ { -180, to }, { from, 180 } };
    }

    /**
     * @param radius in meters
     */
    public static PointArea circle(double longitude, double latitude, double radius)
    {
        return circle(longitude, latitude, radius, true);
    }

    /**
     * @param radius in meters
     * @param inclusive whether points at the exact radius are inside
     */
    public static PointArea circle(double longitude, double latitude, double radius, boolean inclusive)
    {
        GeoPredicate predicate = GeoPredicate.distance(GeoUtils.toPoint(longitude, latitude), DoubleType.instance.decompose(radius), inclusive);
        double angle = (radius + MARGIN_METERS) / GeoUtils.EARTH_RADIUS_METERS;
        double degrees = Math.toDegrees(angle);
        // the farthest meridian that it touches, all of them if a pole is inside
        double sine = Math.abs(latitude) + degrees >= 90 ? 1 : Math.sin(angle) / Math.cos(Math.toRadians(latitude));
        // rounding makes much more of a difference to the angle of a sine that is nearly 1
        double width = sine >= 1 - 1e-10 ? 180 : Math.toDegrees(Math.asin(sine));
        double west = longitude - width;
        double east = longitude + width;
        if (width >= 180)
            return new PointArea(predicate, -180, latitude - degrees, 180, latitude + degrees);
        // a place on the date line can be written with either sign
        if (west <= -180)
            west += 360;
        else if (east >= 180)
            east -= 360;
        return new PointArea(predicate, west, latitude - degrees, east, latitude + degrees);
    }

    /**
     * @param west greater than the east if the box crosses the date line
     */
    public static PointArea box(double west, double south, double east, double north)
    {
        return new PointArea(GeoPredicate.withinBox(GeoUtils.toPoint(west, south), GeoUtils.toPoint(east, north)), west, south, east, north);
    }

    /**
     * @param wkb the polygon as well-known binary, in the byte order of the machine
     */
    public static PointArea polygon(ByteBuffer wkb, double west, double south, double east, double north)
    {
        return new PointArea(GeoPredicate.withinPolygon(wkb), west, south, east, north);
    }

    /**
     * @return the longitude and the latitude, or {@code null} if the value isn't a point
     */
    @Nullable
    public static double[] point(JsonValue value)
    {
        if (value.kind() != Kind.OBJECT)
            return null;
        ObjectValue object = (ObjectValue) value;
        JsonValue type = object.get(TYPE);
        if (type == null || type.kind() != Kind.STRING || !((TextValue) type).text().equals("Point"))
            return point(object.get(LONGITUDE), object.get(LATITUDE));
        JsonValue coordinates = object.get(COORDINATES);
        return coordinates == null ? null : position(coordinates);
    }

    /**
     * @return the longitude and the latitude of a GeoJSON position, or {@code null} if the value isn't one
     */
    @Nullable
    public static double[] position(JsonValue value)
    {
        if (value.kind() != Kind.ARRAY || value.size() < 2)
            return null;
        ArrayValue array = (ArrayValue) value;
        return point(array.element(0), array.element(1));
    }

    @Nullable
    private static double[] point(@Nullable JsonValue longitude, @Nullable JsonValue latitude)
    {
        double[] point = { number(longitude), number(latitude) };
        return GeoUtils.isValid(point[0], point[1]) ? point : null;
    }

    private static double number(@Nullable JsonValue value)
    {
        Number number = value == null || value.kind() != Kind.NUMBER ? null : ((NumberValue) value).canonical();
        return number == null ? Double.NaN : number.doubleValue();
    }

    /**
     * @return whether the value is a point in the area
     */
    public boolean contains(JsonValue value)
    {
        double[] point = point(value);
        // the comparison with a polygon goes through all of its corners
        return point != null && isInBounds(point[0], point[1]) && predicate.matches(point[0], point[1]);
    }

    private boolean isInBounds(double longitude, double latitude)
    {
        if (latitude < south || latitude > north)
            return false;
        for (double[] range : longitudes)
        {
            if (longitude >= range[0] && longitude <= range[1])
                return true;
        }
        return false;
    }

    /**
     * @return a latitude that no point in the area is south of
     */
    public double south()
    {
        return south;
    }

    /**
     * @return a latitude that no point in the area is north of
     */
    public double north()
    {
        return north;
    }

    /**
     * @return the first and the last longitude of each range that a point in the area can be in, two if it crosses the date line
     */
    public double[][] longitudes()
    {
        return longitudes;
    }

    /**
     * @return whether points at all longitudes can be in the area
     */
    public boolean hasAllLongitudes()
    {
        return longitudes.length == 1 && longitudes[0][0] == -180 && longitudes[0][1] == 180;
    }
}
