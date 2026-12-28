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
import java.nio.ByteOrder;

import org.apache.cassandra.db.marshal.PointType;
import org.apache.cassandra.serializers.MarshalException;

/**
 * Distances and coordinates of {@link PointType} values: longitude first, in degrees, on a sphere.
 */
public final class GeoUtils
{
    public static final double EARTH_RADIUS_METERS = 6_371_008.7714;

    // the only one that the geometric types accept
    private static final byte NATIVE_BYTE_ORDER = (byte) (ByteOrder.nativeOrder() == ByteOrder.BIG_ENDIAN ? 0 : 1);
    private static final int WKB_HEADER_SIZE = Byte.BYTES + Integer.BYTES;
    private static final int WKB_POINT = 1;
    // added to the type of a geometry whose points have a measure after their coordinates
    private static final int WKB_MEASURED = 2000;
    private static final int WKB_POINT_SIZE = WKB_HEADER_SIZE + 2 * Double.BYTES;

    private GeoUtils()
    {
    }

    /**
     * Whether the coordinates are a place on the earth. {@link PointType} accepts any other ones too.
     */
    public static boolean isValid(double longitude, double latitude)
    {
        return longitude >= -180 && longitude <= 180 && latitude >= -90 && latitude <= 90;
    }

    /**
     * The great-circle distance in meters, the same from either end. The result is visible to clients and decides which
     * rows match, so it must stay the same on all nodes and versions, which {@link StrictMath} guarantees.
     */
    public static double distance(double longitude1, double latitude1, double longitude2, double latitude2)
    {
        double south = Math.min(latitude1, latitude2);
        double north = Math.max(latitude1, latitude2);
        // all meridians meet at a pole
        double deltaLongitude = south == -90 || north == 90 ? 0 : StrictMath.toRadians(longitudeDifference(longitude1, longitude2));
        double sin1 = StrictMath.sin(StrictMath.toRadians(south));
        double cos1 = StrictMath.cos(StrictMath.toRadians(south));
        double sin2 = StrictMath.sin(StrictMath.toRadians(north));
        double cos2 = StrictMath.cos(StrictMath.toRadians(north));
        double cosDelta = StrictMath.cos(deltaLongitude);

        double a = cos2 * StrictMath.sin(deltaLongitude);
        double b = cos1 * sin2 - sin1 * cos2 * cosDelta;
        double c = sin1 * sin2 + cos1 * cos2 * cosDelta;
        return EARTH_RADIUS_METERS * StrictMath.atan2(StrictMath.sqrt(a * a + b * b), c);
    }

    /**
     * The degrees between two longitudes, the short way round. The parts on each side of the date line are added, so that
     * 180 and -180 give exactly the same.
     */
    static double longitudeDifference(double longitude1, double longitude2)
    {
        double degrees = Math.abs(longitude1 - longitude2);
        return degrees > 180 ? (180 - Math.abs(longitude1)) + (180 - Math.abs(longitude2)) : degrees;
    }

    public static ByteBuffer toPoint(double longitude, double latitude)
    {
        ByteBuffer point = ByteBuffer.allocate(WKB_POINT_SIZE).order(ByteOrder.nativeOrder());
        point.put(NATIVE_BYTE_ORDER).putInt(WKB_POINT).putDouble(longitude).putDouble(latitude).flip();
        return point.order(ByteOrder.BIG_ENDIAN);
    }

    public static double longitude(ByteBuffer point)
    {
        return pointWkb(point).getDouble(point.position() + WKB_HEADER_SIZE);
    }

    public static double latitude(ByteBuffer point)
    {
        return pointWkb(point).getDouble(point.position() + WKB_HEADER_SIZE + Double.BYTES);
    }

    private static ByteBuffer pointWkb(ByteBuffer point)
    {
        ByteBuffer wkb = wkb(point, WKB_POINT_SIZE);
        int type = wkbType(wkb);
        if (type != WKB_POINT && type != WKB_POINT + WKB_MEASURED)
            throw new MarshalException("Unexpected type of geometry: " + type);
        return wkb;
    }

    /**
     * @return a view of the given well-known binary in its byte order, at the same position. The geometric types only
     * accept the one of the machine.
     */
    static ByteBuffer wkb(ByteBuffer value, int minSize)
    {
        if (value.remaining() < minSize)
            throw new MarshalException("Not enough bytes for a geometry: " + value.remaining());
        byte order = value.get(value.position());
        if (order != NATIVE_BYTE_ORDER)
            throw new MarshalException("Unexpected byte order of a geometry: " + order);
        return value.duplicate().order(ByteOrder.nativeOrder());
    }

    static int wkbType(ByteBuffer wkb)
    {
        return wkb.getInt(wkb.position() + Byte.BYTES);
    }
}
