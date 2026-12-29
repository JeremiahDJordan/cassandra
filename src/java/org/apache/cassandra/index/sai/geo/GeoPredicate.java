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
import javax.annotation.Nullable;

import org.apache.cassandra.cql3.ColumnIdentifier;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.DoubleType;
import org.apache.cassandra.db.marshal.LineStringType;
import org.apache.cassandra.db.marshal.PointType;
import org.apache.cassandra.db.marshal.PolygonType;
import org.apache.cassandra.db.marshal.Redaction;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.serializers.MarshalException;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_GEO_MAX_POLYGON_BYTES;
import static org.apache.cassandra.cql3.statements.RequestValidations.invalidRequest;

/**
 * A condition on the place of a {@link PointType}, {@link LineStringType} or {@link PolygonType} column. The same code
 * decides with and without an index.
 * <p>
 * Its {@link #serialized} form is sent to replicas: the code of the function and the arguments, numbers in big-endian
 * order and points as longitude and latitude.
 */
public abstract class GeoPredicate implements GeoArea
{
    public static final String GEO_DISTANCE = "GEO_DISTANCE";
    public static final String GEO_WITHIN = "GEO_WITHIN";
    public static final String GEO_WITHIN_BOX = "GEO_WITHIN_BOX";
    public static final String GEO_INTERSECTS = "GEO_INTERSECTS";
    public static final String GEO_CONTAINS = "GEO_CONTAINS";

    private static final byte DISTANCE_LT = 1;
    private static final byte DISTANCE_LTE = 2;
    private static final byte WITHIN_POLYGON = 3;
    private static final byte WITHIN_BOX = 4;
    private static final byte INTERSECTS = 5;
    private static final byte CONTAINS = 6;
    private static final byte NEAREST = 7;

    private final ByteBuffer serialized;
    // made when an index of lines or polygons is first searched, for all of its parts
    private volatile GeoKeyRanges boxes;

    private GeoPredicate(ByteBuffer serialized)
    {
        this.serialized = serialized;
    }

    /**
     * @param point the center, a {@link PointType} value
     * @param radius the radius in meters, a {@link DoubleType} value
     */
    public static GeoPredicate distance(ByteBuffer point, ByteBuffer radius, boolean inclusive)
    {
        double meters = DoubleType.instance.compose(radius);
        if (!(meters >= 0) || Double.isInfinite(meters))
            throw invalidRequest("The radius of %s must be a finite number that isn't negative, got %s", GEO_DISTANCE, meters);
        ByteBuffer serialized = ByteBuffer.allocate(Byte.BYTES + 3 * Double.BYTES);
        serialized.put(inclusive ? DISTANCE_LTE : DISTANCE_LT);
        putPoint(serialized, point, GEO_DISTANCE);
        serialized.putDouble(meters).flip();
        return deserialize(serialized);
    }

    /**
     * @param polygon a {@link PolygonType} value
     */
    public static GeoPredicate withinPolygon(ByteBuffer polygon)
    {
        return polygon(WITHIN_POLYGON, GEO_WITHIN, polygon);
    }

    /**
     * @param polygon a {@link PolygonType} value
     */
    public static GeoPredicate intersects(ByteBuffer polygon)
    {
        return polygon(INTERSECTS, GEO_INTERSECTS, polygon);
    }

    private static GeoPredicate polygon(byte code, String function, ByteBuffer polygon)
    {
        int maxBytes = SAI_GEO_MAX_POLYGON_BYTES.getInt();
        if (polygon.remaining() > maxBytes)
            throw invalidRequest("The polygon of %s is too large: %d bytes, the maximum is %d", function, polygon.remaining(), maxBytes);
        GeoShape rings;
        try
        {
            rings = GeoShape.parsePolygon(polygon);
        }
        catch (MarshalException e)
        {
            throw invalidRequest("Invalid polygon of %s: %s", function, e.getMessage());
        }
        if (rings.isEmpty())
            throw invalidRequest("The polygon of %s must not be empty", function);
        if (!rings.isValid())
            throw invalidRequest("The polygon of %s must have longitudes between -180 and 180 degrees and latitudes between -90 and 90", function);
        if (rings.hasEdgeOverHalfTheEarth())
            throw invalidRequest("The polygon of %s has an edge that spans more than 180 degrees of longitude. For an area " +
                                 "across the date line use two polygons, one on each side, with OR. For a wider area add " +
                                 "a point in the middle of the edge", function);
        ByteBuffer serialized = ByteBuffer.allocate(Byte.BYTES + polygon.remaining());
        serialized.put(code).put(polygon.duplicate()).flip();
        return new Polygon(serialized, rings, code == INTERSECTS);
    }

    /**
     * @param point a {@link PointType} value
     */
    public static GeoPredicate contains(ByteBuffer point)
    {
        return ofPoint(CONTAINS, GEO_CONTAINS, point);
    }

    /**
     * @param southwest a {@link PointType} value
     * @param northeast a {@link PointType} value; the box crosses the date line if it is west of the other corner
     */
    public static GeoPredicate withinBox(ByteBuffer southwest, ByteBuffer northeast)
    {
        ByteBuffer serialized = ByteBuffer.allocate(Byte.BYTES + 4 * Double.BYTES);
        serialized.put(WITHIN_BOX);
        putPoint(serialized, southwest, GEO_WITHIN_BOX);
        putPoint(serialized, northeast, GEO_WITHIN_BOX);
        serialized.flip();
        if (GeoUtils.latitude(southwest) > GeoUtils.latitude(northeast))
            throw invalidRequest("The first corner of %s must be the southwest one and the second one the northeast one, " +
                                 "got latitudes %s and %s", GEO_WITHIN_BOX, GeoUtils.latitude(southwest), GeoUtils.latitude(northeast));
        return deserialize(serialized);
    }

    /**
     * Matches every place, for an order by the distance to a point.
     *
     * @param point a {@link PointType} value
     */
    public static GeoPredicate nearest(ByteBuffer point)
    {
        return ofPoint(NEAREST, GEO_DISTANCE, point);
    }

    private static GeoPredicate ofPoint(byte code, String function, ByteBuffer point)
    {
        ByteBuffer serialized = ByteBuffer.allocate(Byte.BYTES + 2 * Double.BYTES);
        serialized.put(code);
        putPoint(serialized, point, function);
        serialized.flip();
        return deserialize(serialized);
    }

    private static void putPoint(ByteBuffer out, ByteBuffer point, String function) throws InvalidRequestException
    {
        double longitude = GeoUtils.longitude(point);
        double latitude = GeoUtils.latitude(point);
        if (!GeoUtils.isValid(longitude, latitude))
            throw invalidRequest("The points of %s must have a longitude between -180 and 180 degrees and a latitude " +
                                 "between -90 and 90, got longitude %s and latitude %s", function, longitude, latitude);
        out.putDouble(longitude).putDouble(latitude);
    }

    /**
     * @throws MarshalException if the arguments aren't ones that this class accepts
     */
    public static GeoPredicate deserialize(ByteBuffer serialized)
    {
        ByteBuffer in = serialized.duplicate();
        byte code = in.hasRemaining() ? in.get() : 0;
        switch (code)
        {
            case DISTANCE_LT:
            case DISTANCE_LTE:
                checkArguments(in.remaining() == 3 * Double.BYTES);
                Circle circle = new Circle(serialized, in.getDouble(), in.getDouble(), in.getDouble(), code == DISTANCE_LTE);
                checkArguments(GeoUtils.isValid(circle.longitude, circle.latitude) && circle.radius >= 0 && circle.radius <= Double.MAX_VALUE);
                return circle;
            case WITHIN_POLYGON:
            case INTERSECTS:
                GeoShape rings = GeoShape.parsePolygon(in);
                checkArguments(!rings.isEmpty() && rings.isValid());
                return new Polygon(serialized, rings, code == INTERSECTS);
            case WITHIN_BOX:
                checkArguments(in.remaining() == 4 * Double.BYTES);
                Box box = new Box(serialized, in.getDouble(), in.getDouble(), in.getDouble(), in.getDouble());
                checkArguments(GeoUtils.isValid(box.west, box.south) && GeoUtils.isValid(box.east, box.north) && box.south <= box.north);
                return box;
            case CONTAINS:
                checkArguments(in.remaining() == 2 * Double.BYTES);
                Place place = new Place(serialized, in.getDouble(), in.getDouble());
                checkArguments(GeoUtils.isValid(place.longitude, place.latitude));
                return place;
            case NEAREST:
                checkArguments(in.remaining() == 2 * Double.BYTES);
                Nearest nearest = new Nearest(serialized, in.getDouble(), in.getDouble());
                checkArguments(GeoUtils.isValid(nearest.longitude, nearest.latitude));
                return nearest;
            default:
                throw new MarshalException("Unknown geo function: " + code);
        }
    }

    private static void checkArguments(boolean valid)
    {
        if (!valid)
            throw new MarshalException("Invalid arguments of a geo function");
    }

    public ByteBuffer serialized()
    {
        return serialized.duplicate();
    }

    /**
     * Whether the given value of a column matches. A text that isn't a place, an empty shape and one with a point that isn't on the earth never do.
     */
    public boolean matches(AbstractType<?> type, ByteBuffer value)
    {
        if (GeoText.isText(type))
        {
            ByteBuffer point = GeoText.toPoint(value);
            return point != null && matches(PointType.instance, point);
        }
        if (type instanceof PointType)
        {
            double longitude = GeoUtils.longitude(value);
            double latitude = GeoUtils.latitude(value);
            return GeoUtils.isValid(longitude, latitude) && matches(longitude, latitude);
        }
        GeoShape shape = GeoShape.parse(value);
        return shape.canMatch() && matches(shape);
    }

    /**
     * Whether the given line or polygon matches.
     */
    protected boolean matches(GeoShape shape)
    {
        throw new MarshalException(function() + " is not supported on lines and polygons");
    }

    /**
     * Whether the given place on the earth matches.
     */
    public abstract boolean matches(double longitude, double latitude);

    /**
     * How the area between the given {@link GeoKeys} steps lies to the one this matches. A key stands for all the places
     * that are rounded to it, and its conversion to degrees rounds again, so the area is widened by a step on each side.
     */
    final AreaRelation relate(long x1, long y1, long x2, long y2)
    {
        return relate(Math.max(-180, GeoKeys.longitude(x1 - 1)), Math.max(-90, GeoKeys.latitude(y1 - 1)),
                      Math.min(180, GeoKeys.longitude(x2 + 1)), Math.min(90, GeoKeys.latitude(y2 + 1)));
    }

    @Override
    public abstract AreaRelation relate(double west, double south, double east, double north);

    /**
     * @return {@link GeoBoxes#touching} of the area that this matches
     */
    public GeoKeyRanges boxes()
    {
        GeoKeyRanges result = boxes;
        if (result == null)
        {
            result = GeoBoxes.touching(this);
            boxes = result;
        }
        return result;
    }

    /**
     * Whether a place with the given key can match. Only {@link #matches} tells if it does.
     */
    public boolean mayMatch(long key)
    {
        long x = GeoKeys.x(key);
        long y = GeoKeys.y(key);
        return relate(x, y, x + 1, y + 1) != AreaRelation.OUTSIDE;
    }

    /**
     * @return what the rows are ordered by, if this is for an ordering
     */
    @Nullable
    public GeoOrder order()
    {
        return null;
    }

    /**
     * @return the CQL function
     */
    public abstract String function();

    public abstract String toCQLString(ColumnIdentifier column, Redaction redaction);

    private static String valueToCQLString(AbstractType<?> type, ByteBuffer value, Redaction redaction)
    {
        // as text, not as the hexadecimal literal of a custom type
        return redaction.shouldRedact() ? type.toCQLString(value, redaction) : '\'' + type.getString(value) + '\'';
    }

    private static String pointToCQLString(double longitude, double latitude, Redaction redaction)
    {
        return valueToCQLString(PointType.instance, GeoUtils.toPoint(longitude, latitude), redaction);
    }

    @Override
    public boolean equals(Object o)
    {
        return o instanceof GeoPredicate && serialized.equals(((GeoPredicate) o).serialized);
    }

    @Override
    public int hashCode()
    {
        return serialized.hashCode();
    }

    private static final class Circle extends GeoPredicate
    {
        private final double longitude;
        private final double latitude;
        private final double radius;
        private final boolean inclusive;
        private final Haversine haversine;
        private final double maxHaversine;
        private final double maxHaversineOfCenter;

        private Circle(ByteBuffer serialized, double longitude, double latitude, double radius, boolean inclusive)
        {
            super(serialized);
            this.longitude = longitude;
            this.latitude = latitude;
            this.radius = radius;
            this.inclusive = inclusive;
            this.haversine = new Haversine(longitude, latitude);
            this.maxHaversine = Haversine.ofDistance(radius);
            this.maxHaversineOfCenter = Haversine.ofDistance(radius + GeoKeys.CELL_METERS);
        }

        @Override
        public boolean matches(double longitude, double latitude)
        {
            double distance = GeoUtils.distance(this.longitude, this.latitude, longitude, latitude);
            return inclusive ? distance <= radius : distance < radius;
        }

        @Override
        public AreaRelation relate(double west, double south, double east, double north)
        {
            if (haversine.lowerBound(west, south, east, north) > maxHaversine)
                return AreaRelation.OUTSIDE;
            return haversine.upperBound(west, south, east, north) <= maxHaversine ? AreaRelation.INSIDE : AreaRelation.ON_EDGE;
        }

        @Override
        public boolean mayMatch(long key)
        {
            return haversine.of(GeoKeys.centerLongitude(key), GeoKeys.centerLatitude(key)) <= maxHaversineOfCenter;
        }

        @Override
        public String function()
        {
            return GEO_DISTANCE;
        }

        @Override
        public String toCQLString(ColumnIdentifier column, Redaction redaction)
        {
            return String.format("%s(%s, %s) %s %s", GEO_DISTANCE, column.toCQLString(),
                                 pointToCQLString(longitude, latitude, redaction), inclusive ? "<=" : "<",
                                 DoubleType.instance.toCQLString(DoubleType.instance.decompose(radius), redaction));
        }
    }

    private static final class Polygon extends GeoPredicate
    {
        private final GeoShape rings;
        private final boolean intersects;

        private Polygon(ByteBuffer serialized, GeoShape rings, boolean intersects)
        {
            super(serialized);
            this.rings = rings;
            this.intersects = intersects;
        }

        @Override
        protected boolean matches(GeoShape shape)
        {
            return intersects ? shape.intersects(rings) : shape.isWithin(rings);
        }

        @Override
        public boolean matches(double longitude, double latitude)
        {
            return rings.contains(longitude, latitude);
        }

        @Override
        public AreaRelation relate(double west, double south, double east, double north)
        {
            return rings.relate(west, south, east, north);
        }

        @Override
        public boolean mayMatch(long key)
        {
            // much cheaper than relate, and enough for most places inside
            return rings.component().contains(GeoKeys.centerLongitude(key), GeoKeys.centerLatitude(key))
                   || super.mayMatch(key);
        }

        @Override
        public String function()
        {
            return intersects ? GEO_INTERSECTS : GEO_WITHIN;
        }

        @Override
        public String toCQLString(ColumnIdentifier column, Redaction redaction)
        {
            ByteBuffer polygon = serialized();
            polygon.get();
            return String.format("%s(%s, %s)", function(), column.toCQLString(), valueToCQLString(PolygonType.instance, polygon, redaction));
        }
    }

    private static final class Box extends GeoPredicate
    {
        private final double west;
        private final double south;
        private final double east;
        private final double north;

        private Box(ByteBuffer serialized, double west, double south, double east, double north)
        {
            super(serialized);
            this.west = west;
            this.south = south;
            this.east = east;
            this.north = north;
        }

        @Override
        public boolean matches(double longitude, double latitude)
        {
            boolean between = west <= east ? longitude >= west && longitude <= east
                                           : longitude >= west || longitude <= east;
            return between && latitude >= south && latitude <= north;
        }

        @Override
        protected boolean matches(GeoShape shape)
        {
            // no line or polygon crosses the date line
            return west <= east ? shape.isWithinBox(west, south, east, north)
                                : shape.isWithinBox(west, south, 180, north) || shape.isWithinBox(-180, south, east, north);
        }

        @Override
        public AreaRelation relate(double west, double south, double east, double north)
        {
            if (north < this.south || south > this.north)
                return AreaRelation.OUTSIDE;

            boolean insideLatitudes = south >= this.south && north <= this.north;
            if (this.west <= this.east)
                return relate(this.west, this.east, west, east, insideLatitudes);

            AreaRelation toWest = relate(this.west, 180, west, east, insideLatitudes);
            return toWest == AreaRelation.OUTSIDE ? relate(-180, this.east, west, east, insideLatitudes) : toWest;
        }

        private static AreaRelation relate(double boxWest, double boxEast, double west, double east, boolean insideLatitudes)
        {
            if (east < boxWest || west > boxEast)
                return AreaRelation.OUTSIDE;
            return insideLatitudes && west >= boxWest && east <= boxEast ? AreaRelation.INSIDE : AreaRelation.ON_EDGE;
        }

        @Override
        public String function()
        {
            return GEO_WITHIN_BOX;
        }

        @Override
        public String toCQLString(ColumnIdentifier column, Redaction redaction)
        {
            return String.format("%s(%s, %s, %s)", GEO_WITHIN_BOX, column.toCQLString(),
                                 pointToCQLString(west, south, redaction), pointToCQLString(east, north, redaction));
        }
    }

    private static final class Place extends GeoPredicate
    {
        private final double longitude;
        private final double latitude;

        private Place(ByteBuffer serialized, double longitude, double latitude)
        {
            super(serialized);
            this.longitude = longitude;
            this.latitude = latitude;
        }

        @Override
        public boolean matches(double longitude, double latitude)
        {
            return longitude == this.longitude && latitude == this.latitude;
        }

        @Override
        protected boolean matches(GeoShape shape)
        {
            return shape.contains(longitude, latitude);
        }

        @Override
        public AreaRelation relate(double west, double south, double east, double north)
        {
            return longitude >= west && longitude <= east && latitude >= south && latitude <= north
                   ? AreaRelation.ON_EDGE
                   : AreaRelation.OUTSIDE;
        }

        @Override
        public String function()
        {
            return GEO_CONTAINS;
        }

        @Override
        public String toCQLString(ColumnIdentifier column, Redaction redaction)
        {
            return String.format("%s(%s, %s)", GEO_CONTAINS, column.toCQLString(), pointToCQLString(longitude, latitude, redaction));
        }
    }

    private static final class Nearest extends GeoPredicate
    {
        private final double longitude;
        private final double latitude;
        private final GeoOrder order;

        private Nearest(ByteBuffer serialized, double longitude, double latitude)
        {
            super(serialized);
            this.longitude = longitude;
            this.latitude = latitude;
            this.order = new GeoOrder(longitude, latitude);
        }

        @Override
        public GeoOrder order()
        {
            return order;
        }

        @Override
        public boolean matches(double longitude, double latitude)
        {
            return true;
        }

        @Override
        public AreaRelation relate(double west, double south, double east, double north)
        {
            return AreaRelation.INSIDE;
        }

        @Override
        public String function()
        {
            return GEO_DISTANCE;
        }

        @Override
        public String toCQLString(ColumnIdentifier column, Redaction redaction)
        {
            return String.format("ORDER BY %s(%s, %s)", GEO_DISTANCE, column.toCQLString(), pointToCQLString(longitude, latitude, redaction));
        }
    }
}
