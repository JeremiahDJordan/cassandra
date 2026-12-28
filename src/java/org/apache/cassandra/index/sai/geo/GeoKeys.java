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

/**
 * The keys that points are indexed by: 32 bits each of longitude and latitude, interleaved from the highest one of the
 * longitude on, compared as unsigned numbers. All points of a cell, the area whose keys start with the same pairs of
 * bits, stand next to each other in this order.
 * <p>
 * This is the on-disk format of the index.
 */
public final class GeoKeys
{
    public static final int KEY_SIZE = Long.BYTES;

    /** More than the size of the area of a single key. */
    static final double CELL_METERS = 0.02;

    /** The number of times the earth can be divided into four. */
    static final int MAX_LEVEL = 32;

    private static final double STEPS = 1L << MAX_LEVEL;
    private static final double LONGITUDE_STEPS_PER_DEGREE = STEPS / 360;
    private static final double LATITUDE_STEPS_PER_DEGREE = STEPS / 180;

    private GeoKeys()
    {
    }

    public static long key(double longitude, double latitude)
    {
        return key(step((longitude + 180) * LONGITUDE_STEPS_PER_DEGREE), step((latitude + 90) * LATITUDE_STEPS_PER_DEGREE));
    }

    /**
     * @return the key of a {@link org.apache.cassandra.db.marshal.PointType} value, or an empty buffer if the value isn't
     * a place on the earth
     */
    public static ByteBuffer keyOf(ByteBuffer point)
    {
        double longitude = GeoUtils.longitude(point);
        double latitude = GeoUtils.latitude(point);
        if (!GeoUtils.isValid(longitude, latitude))
            return ByteBuffer.allocate(0);
        ByteBuffer key = ByteBuffer.allocate(KEY_SIZE);
        key.putLong(0, key(longitude, latitude));
        return key;
    }

    private static long step(double value)
    {
        return Math.min((1L << MAX_LEVEL) - 1, (long) Math.floor(value));
    }

    static long key(long x, long y)
    {
        return spread(x) << 1 | spread(y);
    }

    static long x(long key)
    {
        return squash(key >>> 1);
    }

    static long y(long key)
    {
        return squash(key);
    }

    static double longitude(double x)
    {
        return x / LONGITUDE_STEPS_PER_DEGREE - 180;
    }

    static double latitude(double y)
    {
        return y / LATITUDE_STEPS_PER_DEGREE - 90;
    }

    static double centerLongitude(long key)
    {
        return longitude(x(key) + 0.5);
    }

    static double centerLatitude(long key)
    {
        return latitude(y(key) + 0.5);
    }

    // puts the 32 low bits at the even positions
    private static long spread(long value)
    {
        value = (value | value << 16) & 0x0000FFFF0000FFFFL;
        value = (value | value << 8) & 0x00FF00FF00FF00FFL;
        value = (value | value << 4) & 0x0F0F0F0F0F0F0F0FL;
        value = (value | value << 2) & 0x3333333333333333L;
        return (value | value << 1) & 0x5555555555555555L;
    }

    private static long squash(long value)
    {
        value &= 0x5555555555555555L;
        value = (value | value >>> 1) & 0x3333333333333333L;
        value = (value | value >>> 2) & 0x0F0F0F0F0F0F0F0FL;
        value = (value | value >>> 4) & 0x00FF00FF00FF00FFL;
        value = (value | value >>> 8) & 0x0000FFFF0000FFFFL;
        return (value | value >>> 16) & 0xFFFFFFFFL;
    }
}
