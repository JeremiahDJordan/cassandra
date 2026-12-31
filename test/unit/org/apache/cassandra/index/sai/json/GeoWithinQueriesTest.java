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

package org.apache.cassandra.index.sai.json;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.TreeMap;
import java.util.function.Predicate;
import java.util.stream.DoubleStream;

import org.junit.Test;

import com.datastax.driver.core.exceptions.InvalidQueryException;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.InvalidRequestException;
import org.apache.cassandra.index.json.JsonCQLTester;
import org.apache.cassandra.index.sai.geo.GeoUtils;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@code $geoWithin} on a table, compared with rows found by hand or by a look at all of them.
 */
public class GeoWithinQueriesTest extends JsonCQLTester
{
    private String index;

    private void createTableWithIndex()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text)");
        disableCompaction();
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + '\'');
    }

    private void insert(String id, String doc)
    {
        execute("INSERT INTO %s (id, doc) VALUES (?, ?)", id, doc);
    }

    private List<String> ids(String expression, int pageSize)
    {
        Iterable<UntypedResultSet.Row> result = searchRows("SELECT id FROM %s WHERE expr(" + index + ", '" + expression + "')", pageSize);
        List<String> ids = new ArrayList<>();
        for (UntypedResultSet.Row row : result)
            ids.add(row.getString("id"));
        return ids;
    }

    private void assertWithin(String area, String... expected)
    {
        assertFilter(within(area), expected);
    }

    private void assertFilter(String filter, String... expected)
    {
        for (int pageSize : new int[]{ 1, 100 })
            assertThat(ids("{\"filter\": " + filter + '}', pageSize)).as(filter).containsExactlyInAnyOrder(expected);
    }

    private static String within(String area)
    {
        return "{\"a\": {\"$geoWithin\": " + area + "}}";
    }

    private static String circle(double latitude, double longitude, double radius)
    {
        return circle(latitude, longitude, radius, false);
    }

    private static String circle(double latitude, double longitude, double radius, boolean excludesEdge)
    {
        return "{\"circle\": {\"center\": " + pair(latitude, longitude) + ", \"radius\": " + radius + (excludesEdge ? ", \"excludesEdge\": true" : "") + "}}";
    }

    private static String box(double south, double west, double north, double east)
    {
        return "{\"box\": {\"southwest\": " + pair(south, west) + ", \"northeast\": " + pair(north, east) + "}}";
    }

    private static String pair(double latitude, double longitude)
    {
        return "{\"lat\": " + latitude + ", \"lon\": " + longitude + '}';
    }

    private static String geoJson(double latitude, double longitude)
    {
        return "{\"type\": \"Point\", \"coordinates\": [" + longitude + ", " + latitude + "]}";
    }

    @Test
    public void testAnswersByHand()
    {
        createTableWithIndex();
        insert("pair", "{\"a\": " + pair(5, 15) + '}');
        insert("geojson", "{\"a\": " + geoJson(5, 15) + '}');
        insert("height", "{\"a\": {\"type\": \"Point\", \"coordinates\": [15, 5, 100]}}");
        insert("array", "{\"a\": [1, " + pair(50, 15) + ", " + geoJson(5, 15) + "]}");
        insert("edge", "{\"a\": " + pair(10, 20) + '}');
        insert("beside", "{\"a\": {\"lat\": 10.000000000000002, \"lon\": 15}}");
        // 20 digits, which are 10 and 20 as doubles
        insert("digits", "{\"a\": {\"lat\": 10.000000000000000001, \"lon\": 20.000000000000000001}}");
        insert("dateline", "{\"a\": " + pair(5, 180) + '}');
        insert("other side", "{\"a\": " + pair(5, -179) + '}');
        insert("pole", "{\"a\": " + geoJson(90, 77) + '}');
        // stored, and never found
        insert("impossible", "{\"a\": " + pair(95, 15) + '}');
        insert("impossible geojson", "{\"a\": " + geoJson(5, 181) + '}');
        insert("string", "{\"a\": {\"lat\": \"5\", \"lon\": 15}}");
        insert("half", "{\"a\": {\"lat\": 5}}");
        insert("lng", "{\"a\": {\"lat\": 5, \"lng\": 15}}");
        insert("numbers", "{\"a\": [15, 5]}");
        insert("line", "{\"a\": {\"type\": \"LineString\", \"coordinates\": [[15, 5], [16, 5]]}}");
        insert("null", "{\"a\": null}");
        insert("none", "{}");
        insert("below", "{\"a\": {\"b\": [" + pair(5, 15) + "]}}");

        for (int i = 0; i < 3; i++)
        {
            double toEdge = GeoUtils.distance(15, 5, 20, 10);
            assertWithin(box(0, 0, 10, 20), "pair", "geojson", "height", "array", "edge", "digits");
            assertWithin(circle(5, 15, 0), "pair", "geojson", "height", "array");
            assertWithin(circle(5, 15, 0, true));
            assertWithin(circle(5, 15, toEdge), "pair", "geojson", "height", "array", "edge", "digits", "beside");
            assertWithin(circle(5, 15, toEdge, true), "pair", "geojson", "height", "array", "beside");
            assertWithin(circle(5, 15, 1e9), "pair", "geojson", "height", "array", "edge", "beside", "digits", "dateline", "other side", "pole");
            assertWithin("{\"polygon\": {\"type\": \"Polygon\", \"coordinates\": [[[10, 0], [20, 0], [20, 10], [10, 0]]]}}", "pair", "geojson", "height", "array", "edge", "digits");
            // 180 and -180 are one place for a circle, but not for a box
            assertWithin(circle(5, -180, 1000), "dateline");
            assertWithin(circle(5, 179, 250_000), "dateline", "other side");
            assertWithin(box(0, 170, 10, -170), "dateline", "other side");
            assertWithin(box(0, -180, 10, -170), "other side");
            assertWithin(circle(89.9, 0, 20_000), "pole");
            assertWithin(circle(-60, 0, 1000));

            assertFilter("{\"a.b\": {\"$geoWithin\": " + circle(5, 15, 10) + "}}", "below");
            assertFilter("{\"a.b.0\": {\"$geoWithin\": " + circle(5, 15, 10) + "}}", "below");
            assertFilter("{\"$or\": [" + within(circle(5, 15, 10)) + ", {\"a\": null}]}", "pair", "geojson", "height", "array", "null");
            assertFilter("{\"$and\": [" + within(circle(5, 15, 10)) + ", " + within(box(40, 0, 60, 20)) + "]}", "array");
            assertFilter("{\"a\": {\"$geoWithin\": " + circle(5, 15, 10) + ", \"$size\": 3}}", "array");
            assertFilter("{\"$not\": " + within(circle(5, 15, 1e9)) + '}', "impossible", "impossible geojson", "string", "half", "lng", "numbers", "line", "null", "none", "below");
            assertThat(ids("{\"filter\": " + within(box(0, 0, 10, 20)) + ", \"sort\": {\"a.lat\": 1}}", 1)).containsExactlyInAnyOrder("pair", "geojson", "height", "array", "edge", "digits");
            if (i == 0)
                flush();
            else
                compact();
        }
        for (String filter : List.of(within(circle(95, 0, 1)), "{\"_id\": {\"$geoWithin\": " + circle(5, 0, 1) + "}}"))
            assertThatThrownBy(() -> ids("{\"filter\": " + filter + '}', 10)).as(filter).isInstanceOf(InvalidRequestException.class);
    }

    private static String ring(double south, double west, double north, double east)
    {
        return "[[" + west + ", " + south + "], [" + east + ", " + south + "], [" + east + ", " + north + "], [" + west + ", " + north + "], [" + west + ", " + south + "]]";
    }

    private static double[] place(Random random)
    {
        switch (random.nextInt(6))
        {
            case 0:
                return new double[]{ random.nextDouble() * 180 - 90, random.nextDouble() * 360 - 180 };
            case 1:
                return new double[]{ random.nextDouble() - 0.5, random.nextBoolean() ? 180 - random.nextDouble() : random.nextDouble() - 180 };
            case 2:
                return new double[]{ random.nextBoolean() ? 89 + random.nextDouble() : -90, random.nextDouble() * 360 - 180 };
            default:
                return new double[]{ 52 + random.nextInt(100) / 100.0, 4 + random.nextInt(100) / 100.0 };
        }
    }

    /** The document and the points at its path {@code a}. */
    private static String document(Random random, List<double[]> places)
    {
        int count = random.nextInt(5) == 0 ? random.nextInt(4) : -1;
        List<String> points = new ArrayList<>();
        for (int i = Math.abs(count); i > 0; i--)
        {
            double[] place = place(random);
            places.add(place);
            points.add(random.nextBoolean() ? pair(place[0], place[1]) : geoJson(place[0], place[1]));
        }
        return "{\"n\": " + random.nextInt(5) + ", \"a\": " + (count < 0 ? points.get(0) : points.toString()) + '}';
    }

    @Test
    public void testRandomDocuments()
    {
        for (int seed = 0; seed < 3; seed++)
        {
            createTableWithIndex();
            Random random = new Random(seed);
            Map<String, List<double[]>> all = new TreeMap<>();
            for (int round = 0; round < 8; round++)
            {
                for (int i = 0; i < 150; i++)
                {
                    String id = "k" + random.nextInt(600);
                    if (random.nextInt(6) == 0)
                    {
                        execute("DELETE FROM %s WHERE id = ?", id);
                        all.remove(id);
                        continue;
                    }
                    List<double[]> places = new ArrayList<>();
                    insert(id, document(random, places));
                    all.put(id, places);
                }
                int step = random.nextInt(4);
                if (step < 2)
                    flush();
                else if (step == 2)
                    compact();
                for (int i = 0; i < 25; i++)
                {
                    double[] first = place(random);
                    double[] second = place(random);
                    String area;
                    Predicate<double[]> isInside;
                    double[] third = place(random);
                    double[] fourth = place(random);
                    double[] latitudes = DoubleStream.of(first[0], second[0], third[0], fourth[0]).sorted().distinct().toArray();
                    double[] longitudes = DoubleStream.of(first[1], second[1], third[1], fourth[1]).sorted().distinct().toArray();
                    if (random.nextInt(3) == 0 && latitudes.length == 4 && longitudes.length == 4 && longitudes[3] - longitudes[0] <= 180)
                    {
                        area = "{\"polygon\": {\"type\": \"Polygon\", \"coordinates\": [" + ring(latitudes[0], longitudes[0], latitudes[3], longitudes[3]) + ", " +
                               ring(latitudes[1], longitudes[1], latitudes[2], longitudes[2]) + "]}}";
                        // the edge of the hole belongs to the area
                        isInside = place -> place[0] >= latitudes[0] && place[0] <= latitudes[3] && place[1] >= longitudes[0] && place[1] <= longitudes[3] &&
                                            !(place[0] > latitudes[1] && place[0] < latitudes[2] && place[1] > longitudes[1] && place[1] < longitudes[2]);
                    }
                    else if (random.nextInt(3) == 0)
                    {
                        double south = Math.min(first[0], second[0]);
                        double north = Math.max(first[0], second[0]);
                        double west = first[1];
                        double east = second[1];
                        area = box(south, west, north, east);
                        isInside = place -> place[0] >= south && place[0] <= north && (west <= east ? place[1] >= west && place[1] <= east : place[1] >= west || place[1] <= east);
                    }
                    else
                    {
                        // some have a point exactly on the edge
                        double radius = random.nextInt(3) == 0 ? GeoUtils.distance(first[1], first[0], second[1], second[0]) : Math.pow(10, 1 + 6 * random.nextDouble());
                        boolean excludesEdge = random.nextBoolean();
                        area = circle(first[0], first[1], radius, excludesEdge);
                        isInside = excludesEdge ? place -> GeoUtils.distance(first[1], first[0], place[1], place[0]) < radius
                                                : place -> GeoUtils.distance(first[1], first[0], place[1], place[0]) <= radius;
                    }
                    List<String> expected = new ArrayList<>();
                    all.forEach((id, places) -> {
                        if (places.stream().anyMatch(isInside))
                            expected.add(id);
                    });
                    assertThat(ids("{\"filter\": " + within(area) + '}', random.nextBoolean() ? 7 : 1000)).as("seed %s, round %s, %s", seed, round, area)
                                                                                                         .containsExactlyInAnyOrderElementsOf(expected);
                }
            }
        }
    }

    /**
     * The rows in the area in the order of a text or of a vector.
     */
    @Test
    public void testWithSortByTextAndByVector()
    {
        createTable("CREATE TABLE %s (id text PRIMARY KEY, doc text, v vector<float, 2>)");
        disableCompaction();
        createIndex("CREATE CUSTOM INDEX ON %s (v) USING 'StorageAttachedIndex'");
        index = createIndex("CREATE CUSTOM INDEX ON %s (doc) USING '" + JsonIndex.class.getName() + "' WITH OPTIONS = {'text_paths': 'title', 'vector_column': 'v'}");
        String insert = "INSERT INTO %s (id, doc, v) VALUES (?, ?, ?)";
        execute(insert, "best outside", "{\"title\": \"red red red\", \"a\": " + pair(50, 15) + '}', vector(1f, 0f));
        execute(insert, "second", "{\"title\": \"red blue green\", \"a\": " + pair(5, 15) + '}', vector(1f, 1f));
        execute(insert, "first", "{\"title\": \"red red blue\", \"a\": [" + geoJson(5, 15) + "]}", vector(1f, 0.1f));
        execute(insert, "other word", "{\"title\": \"blue blue blue\", \"a\": " + geoJson(5, 15) + '}', vector(0f, 1f));
        for (int i = 0; i < 2; i++)
        {
            String filter = "{\"filter\": " + within(circle(5, 15, 1000)) + ", \"sort\": ";
            assertThat(firstIds(filter + "{\"$search\": {\"query\": \"red\", \"path\": \"title\"}}}")).containsExactly("first", "second");
            assertThat(firstIds(filter + "{\"$vector\": [1, 0]}}")).containsExactly("first", "second", "other word");
            flush();
        }
    }

    private List<String> firstIds(String expression)
    {
        List<String> ids = new ArrayList<>();
        for (UntypedResultSet.Row row : executeSearch("SELECT id FROM %s WHERE expr(" + index + ", '" + expression + "') LIMIT 10"))
            ids.add(row.getString("id"));
        return ids;
    }

    /**
     * A client learns that the area can be the reason.
     */
    @Test
    public void testAreaThatIsTooExpensive()
    {
        createTableWithIndex();
        for (int i = 0; i < 1000; i++)
            insert("k" + i, "{\"a\": " + pair(i % 50, i / 50) + '}');
        for (int i = 0; i < 2; i++)
        {
            assertWithin(circle(40, 30, 1000));
            try (WithProperties properties = new WithProperties().set(CassandraRelevantProperties.JSON_INDEX_SEARCH_STEP_LIMIT, 1))
            {
                String box = "{\"query\":{\"geo_bounding_box\":{\"a\":{\"top_left\":[0,40],\"bottom_right\":[40,0]}}}}";
                assertThatThrownBy(() -> executeNet("SELECT id FROM %s WHERE expr(" + index + ", ?)", box))
                .isInstanceOf(InvalidQueryException.class)
                .hasMessage("The search on index " + index + " is too expensive. The area at 'a' may be too wide, as the points at the same " +
                            "latitudes and longitudes count too. Make it smaller. A document with an array there is read for any area, unless another condition excludes it. " +
                            "Another condition in the filter helps as well.");
            }
            flush();
        }
    }
}
