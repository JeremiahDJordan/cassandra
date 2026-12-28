/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.cassandra.index.sai.utils;

public class GeoUtil
{
    // The distance in meters between two lines of latitude, or two lines of longitude at the equator. We round down
    // slightly to be more conservative and therefore include more results.
    private static final double METERS_PER_DEGREE = 110_000;

    /**
     * @param lat the search latitude
     * @param degrees the search radius in degrees of a great circle
     * @return the largest difference in longitude between the search point and any point within the search radius
     */
    private static double maxLongitudeDifference(float lat, double degrees)
    {
        // The search area contains a pole, and with it points of every longitude.
        if (Math.abs(lat) + degrees >= 90)
            return 180;

        double sine = Math.sin(Math.toRadians(degrees)) / Math.cos(Math.toRadians(lat));
        return Math.toDegrees(Math.asin(Math.min(sine, 1)));
    }

    /**
     * Calculate the maximum bound for a squared distance between lat/long points on the earth. The result is
     * increased with the latitudes of the search area because the distance between two lines of
     * longitude decreases as you move away from the equator.
     * @param vector search vector
     * @param distanceInMeters the search radius
     * @return the threshold to use for the given geo point and distance
     */
    public static float amplifiedEuclideanSimilarityThreshold(float[] vector, float distanceInMeters)
    {
        double radius = distanceInMeters / METERS_PER_DEGREE;

        // The points of the search area differ from the search point by at most these latitudes and longitudes.
        double degrees = Math.hypot(radius, maxLongitudeDifference(vector[0], radius));

        // A degree of longitude is shortest at the latitude of the search area that is closest to a pole. This is the
        // smaller bound for small search areas.
        double maxLatitude = Math.abs(vector[0]) + radius;
        if (maxLatitude < 90)
            degrees = Math.min(degrees, radius / Math.cos(Math.toRadians(maxLatitude)));

        // The same float arithmetic as in the index, so that rounding doesn't exclude a point at this distance
        return 1f / (1f + (float) (degrees * degrees));
    }

    /**
     * Determine if the lat/lon intersects with the antimeridian for the given distance.
     * @param lat the latitude
     * @param lon the longitude
     * @param distanceInMeters the search radius
     * @return true if the search radius crosses the antimeridian
     */
    public static boolean crossesAntimeridian(float lat, float lon, float distanceInMeters)
    {
        return maxLongitudeDifference(lat, distanceInMeters / METERS_PER_DEGREE) > 180.0 - Math.abs(lon);
    }
}
