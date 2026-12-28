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

/**
 * The haversine of the angle between places and a fixed one: 0 for the same place, 1 for the opposite side of the
 * earth. It grows with the distance and is cheaper to compute, but not as exact. The index only needs bounds, and
 * {@link GeoUtils#distance} decides.
 */
final class Haversine
{
    // more than the rounding errors of the computations here
    private static final double SLACK = 1e-14;

    private final double longitude;
    private final double latitude;
    private final double cosLatitude;

    Haversine(double longitude, double latitude)
    {
        this.longitude = longitude;
        this.latitude = latitude;
        this.cosLatitude = Math.cos(Math.toRadians(latitude));
    }

    double of(double toLongitude, double toLatitude)
    {
        return to(longitudeDifference(toLongitude), toLatitude);
    }

    /**
     * The angle to a place, in radians. The haversine can't tell places apart that are close to the opposite side of the
     * earth, where this takes the angle to that side.
     */
    double angle(double toLongitude, double toLatitude)
    {
        double difference = longitudeDifference(toLongitude);
        double haversine = to(difference, toLatitude);
        if (haversine <= 0.5)
            return angle(haversine);
        double opposite = ofDegrees(latitude + toLatitude)
                          + cosLatitude * Math.cos(Math.toRadians(toLatitude)) * ofDegrees(180 - difference);
        return Math.PI - angle(opposite);
    }

    static double angle(double haversine)
    {
        return 2 * Math.asin(Math.sqrt(Math.max(0, Math.min(1, haversine))));
    }

    /**
     * An upper bound of the haversines of the places within the given distance in meters.
     */
    static double ofDistance(double distance)
    {
        double halfAngle = distance / GeoUtils.EARTH_RADIUS_METERS / 2;
        return halfAngle >= Math.PI / 2 ? 2 : square(Math.sin(halfAngle)) * (1 + SLACK) + SLACK;
    }

    /**
     * A lower bound for the places of an area. The closest one is at the longitude closest to the fixed place.
     */
    double lowerBound(double west, double south, double east, double north)
    {
        double bound;
        if (longitude >= west && longitude <= east)
        {
            bound = latitude < south ? ofDegrees(south - latitude) : latitude > north ? ofDegrees(latitude - north) : 0;
        }
        else
        {
            double delta = Math.min(longitudeDifference(west), longitudeDifference(east));
            bound = Math.min(to(delta, south), to(delta, north));
            if (delta < 90)
            {
                // where the great circle through the fixed place meets the meridian at a right angle
                double closest = Math.toDegrees(Math.atan2(Math.sin(Math.toRadians(latitude)), cosLatitude * Math.cos(Math.toRadians(delta))));
                if (closest > south && closest < north)
                    bound = Math.min(bound, to(delta, closest));
            }
        }
        return bound * (1 - SLACK) - SLACK;
    }

    /**
     * An upper bound for the places of an area, 1 for one that reaches more than 90 degrees of longitude away. Within
     * that, the farthest place is a corner.
     */
    double upperBound(double west, double south, double east, double north)
    {
        double opposite = longitude > 0 ? longitude - 180 : longitude + 180;
        if (opposite >= west && opposite <= east)
            return 1;

        double delta = Math.max(longitudeDifference(west), longitudeDifference(east));
        return delta > 90 ? 1 : Math.max(to(delta, south), to(delta, north));
    }

    private double to(double longitudeDifference, double toLatitude)
    {
        return ofDegrees(toLatitude - latitude)
               + cosLatitude * Math.cos(Math.toRadians(toLatitude)) * ofDegrees(longitudeDifference);
    }

    private static double ofDegrees(double degrees)
    {
        return square(Math.sin(Math.toRadians(degrees) / 2));
    }

    private static double square(double value)
    {
        return value * value;
    }

    private double longitudeDifference(double toLongitude)
    {
        return GeoUtils.longitudeDifference(longitude, toLongitude);
    }
}
