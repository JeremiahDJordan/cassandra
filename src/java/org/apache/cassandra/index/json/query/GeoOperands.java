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
package org.apache.cassandra.index.json.query;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import javax.annotation.Nullable;

import com.esri.core.geometry.GeometryException;
import com.esri.core.geometry.ogc.OGCGeometry;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.index.json.geo.PointArea;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.json.model.JsonValue.ArrayValue;
import org.apache.cassandra.index.json.model.JsonValue.Kind;
import org.apache.cassandra.index.json.model.JsonValue.NumberValue;
import org.apache.cassandra.index.json.model.JsonValue.ObjectValue;
import org.apache.cassandra.index.json.model.JsonValue.TextValue;
import org.apache.cassandra.index.json.model.ValuePath;

/**
 * Checks the operand of {@code $geoWithin}.
 */
final class GeoOperands
{
    private static final String CIRCLE = "circle";
    private static final String BOX = "box";
    private static final String POLYGON = "polygon";
    private static final String EXCLUDES_EDGE = "excludesEdge";

    private static final int WKB_POLYGON = 3;
    private static final int MIN_POSITIONS = 4;

    private GeoOperands()
    {
    }

    /**
     * @param position of the operand in the expression
     */
    static PointArea within(JsonValue operand, ValuePath position) throws InvalidExpressionException
    {
        if (operand.kind() != Kind.OBJECT || operand.size() != 1)
            throw InvalidExpressionException.at(position, "Not an object with one of " + CIRCLE + ", " + BOX + " and " + POLYGON);
        String shape = ((ObjectValue) operand).name(0);
        JsonValue value = ((ObjectValue) operand).value(0);
        ValuePath shapePosition = position.member(shape);
        switch (shape)
        {
            case CIRCLE:
                return circle(value, shapePosition);
            case BOX:
                return box(value, shapePosition);
            case POLYGON:
                return polygon(value, shapePosition);
            default:
                throw InvalidExpressionException.at(shapePosition, "Unknown shape");
        }
    }

    private static PointArea circle(JsonValue value, ValuePath position) throws InvalidExpressionException
    {
        ObjectValue circle = object(value, position, "center", "radius", EXCLUDES_EDGE);
        double[] center = point(circle, "center", position);
        JsonValue radius = member(circle, "radius", position);
        Number meters = radius.kind() == Kind.NUMBER ? ((NumberValue) radius).canonical() : null;
        if (meters == null || meters.doubleValue() < 0)
            throw InvalidExpressionException.at(position.member("radius"), "Not a number of meters from 0");
        JsonValue excludes = circle.get(EXCLUDES_EDGE);
        boolean excludesEdge = excludes != null && PatternOperands.bool(excludes, position.member(EXCLUDES_EDGE));
        return PointArea.circle(center[0], center[1], meters.doubleValue(), !excludesEdge);
    }

    private static PointArea box(JsonValue value, ValuePath position) throws InvalidExpressionException
    {
        ObjectValue box = object(value, position, "southwest", "northeast", null);
        double[] southwest = point(box, "southwest", position);
        double[] northeast = point(box, "northeast", position);
        if (southwest[1] > northeast[1])
            throw InvalidExpressionException.at(position, "The southwest corner is north of the northeast one");
        return PointArea.box(southwest[0], southwest[1], northeast[0], northeast[1]);
    }

    private static ObjectValue object(JsonValue value, ValuePath position, String first, String second, @Nullable String optional) throws InvalidExpressionException
    {
        if (value.kind() != Kind.OBJECT)
            throw InvalidExpressionException.at(position, "Not an object with " + first + " and " + second);
        ObjectValue object = (ObjectValue) value;
        for (int i = 0; i < object.size(); i++)
        {
            String name = object.name(i);
            if (!name.equals(first) && !name.equals(second) && !name.equals(optional))
                throw InvalidExpressionException.at(position.member(name), "Unknown option");
        }
        return object;
    }

    private static JsonValue member(ObjectValue object, String name, ValuePath position) throws InvalidExpressionException
    {
        JsonValue value = object.get(name);
        if (value == null)
            throw InvalidExpressionException.at(position, "No " + name);
        return value;
    }

    private static double[] point(ObjectValue object, String name, ValuePath position) throws InvalidExpressionException
    {
        double[] point = PointArea.point(member(object, name, position));
        if (point == null)
            throw InvalidExpressionException.at(position.member(name), "Not a point on the earth: an object with " + PointArea.LATITUDE + " and " +
                                                                       PointArea.LONGITUDE + " in degrees, or a GeoJSON Point");
        return point;
    }

    private static PointArea polygon(JsonValue value, ValuePath position) throws InvalidExpressionException
    {
        JsonValue type = value.kind() == Kind.OBJECT ? ((ObjectValue) value).get(PointArea.TYPE) : null;
        if (type == null || type.kind() != Kind.STRING || !((TextValue) type).text().equals("Polygon"))
            throw InvalidExpressionException.at(position, "Not a GeoJSON Polygon");
        ValuePath ringsPosition = position.member(PointArea.COORDINATES);
        JsonValue coordinates = member((ObjectValue) value, PointArea.COORDINATES, position);
        if (coordinates.kind() != Kind.ARRAY || coordinates.size() == 0)
            throw InvalidExpressionException.at(ringsPosition, "Not an array of rings");

        ArrayValue rings = (ArrayValue) coordinates;
        int size = Byte.BYTES + 2 * Integer.BYTES;
        for (int i = 0; i < rings.size(); i++)
        {
            JsonValue ring = rings.element(i);
            if (ring.kind() != Kind.ARRAY || ring.size() < MIN_POSITIONS)
                throw InvalidExpressionException.at(ringsPosition.element(i), "Not an array of at least " + MIN_POSITIONS + " positions");
            size += Integer.BYTES + ring.size() * 2 * Double.BYTES;
        }

        int maxSize = CassandraRelevantProperties.SAI_GEO_MAX_POLYGON_BYTES.getInt();
        if (size > maxSize)
            throw InvalidExpressionException.at(ringsPosition, "A polygon of " + size + " bytes in memory, more than " + maxSize);

        ByteBuffer wkb = ByteBuffer.allocate(size).order(ByteOrder.nativeOrder());
        wkb.put((byte) (ByteOrder.nativeOrder() == ByteOrder.BIG_ENDIAN ? 0 : 1)).putInt(WKB_POLYGON).putInt(rings.size());
        double west = 180;
        double south = 90;
        double east = -180;
        double north = -90;
        for (int i = 0; i < rings.size(); i++)
        {
            ArrayValue ring = (ArrayValue) rings.element(i);
            ValuePath ringPosition = ringsPosition.element(i);
            wkb.putInt(ring.size());
            double[] first = null;
            double[] last = null;
            for (int j = 0; j < ring.size(); j++)
            {
                double[] corner = PointArea.position(ring.element(j));
                if (corner == null)
                    throw InvalidExpressionException.at(ringPosition.element(j), "Not a longitude from -180 to 180 and a latitude from -90 to 90");
                double span = last == null ? 0 : Math.abs(corner[0] - last[0]);
                // an edge around the whole earth is meant as one
                if (span > 180 && span < 360)
                    throw InvalidExpressionException.at(ringPosition.element(j), "The edge to this position spans more than 180 degrees of longitude. For an area across the " +
                                                                                 "date line use two polygons with $or, for a wider one add a position in the middle of the edge");
                wkb.putDouble(corner[0]).putDouble(corner[1]);
                west = Math.min(west, corner[0]);
                south = Math.min(south, corner[1]);
                east = Math.max(east, corner[0]);
                north = Math.max(north, corner[1]);
                first = first == null ? corner : first;
                last = corner;
            }
            if (first[0] != last[0] || first[1] != last[1])
                throw InvalidExpressionException.at(ringPosition, "The last position is not the first one");
        }
        wkb.flip();
        checkRings(wkb, ringsPosition);
        wkb.order(ByteOrder.BIG_ENDIAN);
        return PointArea.polygon(wkb, west, south, east, north);
    }

    private static void checkRings(ByteBuffer wkb, ValuePath position) throws InvalidExpressionException
    {
        boolean isSimple;
        try
        {
            isSimple = OGCGeometry.fromBinary(wkb.duplicate().order(ByteOrder.nativeOrder())).isSimple();
        }
        catch (GeometryException | IllegalArgumentException e)
        {
            isSimple = false;
        }
        if (!isSimple)
            throw InvalidExpressionException.at(position, "Not a valid polygon. A ring touches or crosses itself or another one, has no area, repeats a position or is a hole " +
                                                          "outside of the first ring. Positions closer than about a millimeter count as one");
    }
}
