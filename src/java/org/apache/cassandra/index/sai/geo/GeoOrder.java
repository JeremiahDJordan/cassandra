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
 * Orders places by their distance to a point. The distances of an index are those of the {@link GeoKeys}, as angles.
 */
public final class GeoOrder
{
    private final double longitude;
    private final double latitude;
    private final Haversine haversine;

    GeoOrder(double longitude, double latitude)
    {
        this.longitude = longitude;
        this.latitude = latitude;
        this.haversine = new Haversine(longitude, latitude);
    }

    /**
     * @return the exact distance in meters of a {@link org.apache.cassandra.db.marshal.PointType} value, or infinity if
     * it isn't a place on the earth
     */
    public double distance(ByteBuffer point)
    {
        double toLongitude = GeoUtils.longitude(point);
        double toLatitude = GeoUtils.latitude(point);
        return GeoUtils.isValid(toLongitude, toLatitude)
               ? GeoUtils.distance(longitude, latitude, toLongitude, toLatitude)
               : Double.POSITIVE_INFINITY;
    }

    /**
     * @return a number that grows with the distance of the places with the given key
     */
    public double of(long key)
    {
        return haversine.angle(GeoKeys.centerLongitude(key), GeoKeys.centerLatitude(key));
    }

    /**
     * @return at most {@link #of} for the keys in the area between the given steps
     */
    double lowerBound(long x1, long y1, long x2, long y2)
    {
        return Haversine.angle(haversine.lowerBound(GeoKeys.longitude(x1), GeoKeys.latitude(y1), GeoKeys.longitude(x2), GeoKeys.latitude(y2)));
    }
}
