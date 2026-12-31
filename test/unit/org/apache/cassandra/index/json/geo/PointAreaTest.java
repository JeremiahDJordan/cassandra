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

import java.util.Random;

import org.junit.Test;

import org.apache.cassandra.index.json.model.DocumentParser;
import org.apache.cassandra.index.json.model.JsonValue;
import org.apache.cassandra.index.sai.geo.GeoUtils;
import org.apache.cassandra.utils.ByteBufferUtil;

import static org.assertj.core.api.Assertions.assertThat;

public class PointAreaTest
{
    private static final double[] SPECIAL_LONGITUDES = { -180, -179.9999999, 0, 179.9999999, 180 };
    private static final double[] SPECIAL_LATITUDES = { -90, -89.9999999, 0, 89.9999999, 90 };

    /**
     * No point of a circle is outside of its bounds, at the poles and the date line too.
     */
    @Test
    public void testBoundsOfCircle()
    {
        Random random = new Random(1);
        int inside = 0;
        for (int i = 0; i < 20_000; i++)
        {
            double longitude = random.nextInt(4) == 0 ? SPECIAL_LONGITUDES[random.nextInt(5)] : random.nextDouble() * 360 - 180;
            double latitude = random.nextInt(4) == 0 ? SPECIAL_LATITUDES[random.nextInt(5)] : random.nextDouble() * 180 - 90;
            double radius = Math.pow(10, random.nextDouble() * 9.4 - 2);
            PointArea circle = PointArea.circle(longitude, latitude, radius);
            for (int j = 0; j < 20; j++)
            {
                // near the rim, where the formula of a sphere gives the place at an angle
                double angle = radius * (1 - random.nextDouble() * 1e-6) / GeoUtils.EARTH_RADIUS_METERS;
                double direction = j < 4 ? j * Math.PI / 2 : random.nextDouble() * 2 * Math.PI;
                double y = Math.toRadians(latitude);
                double sine = Math.sin(y) * Math.cos(angle) + Math.cos(y) * Math.sin(angle) * Math.cos(direction);
                double pointLatitude = Math.toDegrees(Math.asin(Math.max(-1, Math.min(1, sine))));
                double pointLongitude = longitude + Math.toDegrees(Math.atan2(Math.sin(direction) * Math.sin(angle) * Math.cos(y), Math.cos(angle) - Math.sin(y) * sine));
                pointLongitude = pointLongitude > 180 ? pointLongitude - 360 : pointLongitude < -180 ? pointLongitude + 360 : pointLongitude;
                if (GeoUtils.distance(longitude, latitude, pointLongitude, pointLatitude) > radius)
                    continue;
                inside++;
                assertInBounds(circle, pointLongitude, pointLatitude);
                if (Math.abs(pointLongitude) == 180)
                    assertInBounds(circle, -pointLongitude, pointLatitude);
            }
        }
        assertThat(inside).isGreaterThan(200_000);
    }

    /**
     * The farthest meridian of a circle that nearly reaches a pole depends on the last digits of the radius.
     */
    @Test
    public void testBoundsOfCircleNearPole()
    {
        Random random = new Random(2);
        int inside = 0;
        for (int i = 0; i < 200_000; i++)
        {
            double latitude = i % 4 == 0 ? 0 : random.nextDouble() * 178 - 89;
            double gap = Math.pow(10, random.nextDouble() * 7 - 3);
            double radius = GeoUtils.EARTH_RADIUS_METERS * Math.toRadians(90 - Math.abs(latitude)) - gap;
            PointArea circle = PointArea.circle(0, latitude, radius);
            // where the circle touches the meridian, whose place comes from a tangent, as the sine hardly changes there
            double angle = radius / GeoUtils.EARTH_RADIUS_METERS;
            double y = Math.toRadians(latitude);
            double sine = Math.sin(angle);
            double cosine = Math.sqrt(Math.max(0, Math.sin(Math.PI / 2 - Math.abs(y) - angle) * Math.sin(Math.PI / 2 - Math.abs(y) + angle)));
            double pointLongitude = Math.toDegrees(Math.atan2(sine, cosine));
            double pointLatitude = Math.toDegrees(Math.atan2(Math.sin(y), cosine));
            if (GeoUtils.distance(0, latitude, pointLongitude, pointLatitude) > radius)
                continue;
            inside++;
            assertInBounds(circle, pointLongitude, pointLatitude);
        }
        assertThat(inside).isGreaterThan(20_000);
    }

    private static void assertInBounds(PointArea area, double longitude, double latitude)
    {
        boolean isInRange = false;
        for (double[] range : area.longitudes())
            isInRange |= longitude >= range[0] && longitude <= range[1];
        assertThat(isInRange && latitude >= area.south() && latitude <= area.north()).as("%s %s", longitude, latitude).isTrue();
    }

    @Test
    public void testBounds()
    {
        PointArea circle = PointArea.circle(4.9, 52.37, 1000);
        assertThat(circle.north() - circle.south()).isBetween(0.0179, 0.0181);
        assertThat(circle.longitudes()).hasDimensions(1, 2);
        assertThat(circle.longitudes()[0][1] - circle.longitudes()[0][0]).isBetween(0.0294, 0.0296);
        assertThat(circle.hasAllLongitudes()).isFalse();
        assertThat(PointArea.circle(4.9, 89.999, 1000).hasAllLongitudes()).isTrue();

        // the date line is at both ends
        assertThat(PointArea.circle(179.999, 0, 1000).longitudes()).hasDimensions(2, 2);
        PointArea box = PointArea.box(170, 0, -170, 10);
        assertInBounds(box, 180, 5);
        assertInBounds(box, -180, 5);
        assertThat(box.longitudes()[0][1]).isBetween(-170.0, -169.99);
        assertThat(box.longitudes()[1][0]).isBetween(169.99, 170.0);
    }

    @Test
    public void testCircleExcludesEdge() throws Exception
    {
        JsonValue center = DocumentParser.parseExpression(ByteBufferUtil.bytes("{\"lat\": 5, \"lon\": 15}"), 30).root();
        JsonValue edge = DocumentParser.parseExpression(ByteBufferUtil.bytes("{\"lat\": 10, \"lon\": 20}"), 30).root();
        double distance = GeoUtils.distance(15, 5, 20, 10);

        assertThat(PointArea.circle(15, 5, 0, true).contains(center)).isTrue();
        assertThat(PointArea.circle(15, 5, 0, false).contains(center)).isFalse();
        assertThat(PointArea.circle(15, 5, distance, true).contains(edge)).isTrue();
        assertThat(PointArea.circle(15, 5, distance, false).contains(edge)).isFalse();
        assertThat(PointArea.circle(15, 5, distance, false).contains(center)).isTrue();
    }
}
