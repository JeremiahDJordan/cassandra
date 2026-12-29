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

import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.CassandraRelevantProperties;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.PointType;
import org.apache.cassandra.db.marshal.PolygonType;
import org.apache.cassandra.index.sai.SAITester;

import static org.junit.Assert.assertEquals;

/**
 * Tests the geo functions on point columns without an index on them.
 */
public class GeoFunctionsTest extends SAITester
{
    private static final String AMSTERDAM = "POINT(4.8932 52.3731)";
    private static final String UTRECHT = "POINT(5.1214 52.0907)";
    private static final String PARIS = "POINT(2.2945 48.8584)";
    private static final String SUVA = "POINT(178.4419 -18.1416)";
    private static final String APIA = "POINT(-171.7667 -13.8333)";

    @Before
    public void createPlaces() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, loc 'PointType', kind text, home 'PointType' static, PRIMARY KEY (k, c))");
        insert(1, AMSTERDAM, "city");
        insert(2, UTRECHT, "city");
        insert(3, PARIS, "tower");
        insert(4, SUVA, "city");
        insert(5, APIA, "city");
        execute("INSERT INTO %s (k, c, kind) VALUES (6, 0, 'city')");
        // the type accepts coordinates that aren't a place on the earth
        insert(7, "POINT(52.3731 95)", "city");
        insert(8, "POINT(200 10)", "city");
        // and points with a measure, which doesn't matter
        insert(9, "POINT M (100 10 3)", "city");
    }

    private void insert(int k, String point, String kind) throws Throwable
    {
        execute("INSERT INTO %s (k, c, loc, kind) VALUES (?, 0, '" + point + "', ?)", k, kind);
    }

    @Test
    public void testFiltering() throws Throwable
    {
        beforeAndAfterFlush(() -> {
            assertPlaces("GEO_DISTANCE(loc, '" + AMSTERDAM + "') < 50000", 1, 2);
            assertPlaces("GEO_DISTANCE(loc, '" + AMSTERDAM + "') <= 0", 1);
            assertPlaces("GEO_DISTANCE(loc, '" + AMSTERDAM + "') < 0");
            assertPlaces("GEO_DISTANCE(loc, 'POINT(180 -16)') < 1000000", 4, 5);
            assertPlaces("GEO_DISTANCE(loc, 'POINT(0 0)') < 21000000", 1, 2, 3, 4, 5, 9);

            assertPlaces("GEO_WITHIN(loc, 'POLYGON((4 51, 6 51, 6 53, 4 53, 4 51))')", 1, 2);
            assertPlaces("GEO_WITHIN(loc, 'POLYGON((4 51, 6 51, 6 53, 4 53, 4 51), (4.5 52.2, 4.5 52.5, 5 52.5, 5 52.2, 4.5 52.2))')", 2);

            assertPlaces("GEO_WITHIN_BOX(loc, 'POINT(2 48)', 'POINT(5 53)')", 1, 3);
            assertPlaces("GEO_WITHIN_BOX(loc, '" + UTRECHT + "', '" + UTRECHT + "')", 2);
            assertPlaces("GEO_WITHIN_BOX(loc, 'POINT(170 -20)', 'POINT(-170 0)')", 4, 5);
            assertPlaces("GEO_WITHIN_BOX(loc, 'POINT(-180 -90)', 'POINT(180 90)')", 1, 2, 3, 4, 5, 9);
            assertPlaces("GEO_DISTANCE(loc, 'POINT M (100 10 7)') < 1", 9);
        });
    }

    @Test
    public void testCombinations() throws Throwable
    {
        String near = "GEO_DISTANCE(loc, '" + AMSTERDAM + "') < 600000";
        assertPlaces(near + " AND kind = 'city'", 1, 2);
        assertPlaces(near + " AND GEO_WITHIN_BOX(loc, 'POINT(0 40)', 'POINT(5 60)')", 1, 3);
        assertPlaces(near + " AND GEO_DISTANCE(loc, '" + PARIS + "') < 425000 AND GEO_WITHIN(loc, 'POLYGON((4 51, 6 51, 6 53, 4 53, 4 51))')", 2);

        // the location is checked on the rows that an index on another column finds
        createIndex("CREATE CUSTOM INDEX ON %s(kind) USING 'StorageAttachedIndex'");
        beforeAndAfterFlush(() -> {
            assertPlaces(near + " AND kind = 'city'", 1, 2);
            assertPlaces(near + " AND GEO_WITHIN_BOX(loc, 'POINT(5 40)', 'POINT(6 60)') AND kind = 'city'", 2);
            assertPlaces("kind = 'city' AND (GEO_DISTANCE(loc, '" + UTRECHT + "') < 10 OR GEO_DISTANCE(loc, '" + SUVA + "') < 10)", 2, 4);
        });
    }

    /**
     * The rows without a place, those whose place isn't on the earth, and those outside.
     */
    @Test
    public void testNegation() throws Throwable
    {
        beforeAndAfterFlush(() -> {
            assertPlaces("NOT (GEO_DISTANCE(loc, '" + AMSTERDAM + "') < 50000)", 3, 4, 5, 6, 7, 8, 9);
            assertPlaces("NOT (GEO_DISTANCE(loc, '" + AMSTERDAM + "') <= 0)", 2, 3, 4, 5, 6, 7, 8, 9);
            assertPlaces("NOT (GEO_DISTANCE(loc, '" + AMSTERDAM + "') < 0)", 1, 2, 3, 4, 5, 6, 7, 8, 9);
            assertPlaces("NOT (GEO_WITHIN(loc, 'POLYGON((4 51, 6 51, 6 53, 4 53, 4 51))'))", 3, 4, 5, 6, 7, 8, 9);
            assertPlaces("NOT (GEO_WITHIN_BOX(loc, 'POINT(-180 -90)', 'POINT(180 90)'))", 6, 7, 8);
            assertPlaces("NOT (GEO_WITHIN_BOX(loc, 'POINT(-180 -90)', 'POINT(180 90)')) AND loc IS NOT NULL", 7, 8);

            String near = "GEO_DISTANCE(loc, '" + AMSTERDAM + "') < 600000";
            assertPlaces(near + " AND NOT (GEO_DISTANCE(loc, '" + UTRECHT + "') < 10)", 1, 3);
            assertPlaces("NOT (" + near + ") AND kind = 'city' AND NOT (GEO_DISTANCE(loc, '" + SUVA + "') < 10)", 5, 6, 7, 8, 9);
            assertPlaces("NOT (" + near + ") OR kind = 'tower'", 3, 4, 5, 6, 7, 8, 9);
        });
    }

    @Test
    public void testStaticColumn() throws Throwable
    {
        execute("UPDATE %s SET home = '" + PARIS + "' WHERE k = 1");
        assertRows(execute("SELECT k, c FROM %s WHERE GEO_DISTANCE(home, '" + PARIS + "') < 10 ALLOW FILTERING"), row(1, 0));
        assertPlaces("NOT (GEO_DISTANCE(home, '" + PARIS + "') < 10)", 2, 3, 4, 5, 6, 7, 8, 9);
    }

    @Test
    public void testUpdatesAndDeletions() throws Throwable
    {
        execute("UPDATE %s SET loc = '" + PARIS + "' WHERE k = 1 AND c = 0");
        execute("DELETE loc FROM %s WHERE k = 2 AND c = 0");
        execute("DELETE FROM %s WHERE k = 4");
        assertPlaces("GEO_WITHIN_BOX(loc, 'POINT(-180 -90)', 'POINT(180 90)')", 1, 3, 5, 9);
        assertPlaces("GEO_DISTANCE(loc, '" + PARIS + "') < 10", 1, 3);
    }

    @Test
    public void testBindValues() throws Throwable
    {
        ByteBuffer point = PointType.instance.fromString(AMSTERDAM);
        ByteBuffer polygon = PolygonType.instance.fromString("POLYGON((4 51, 6 51, 6 53, 4 53, 4 51))");
        assertPlaces(execute("SELECT k FROM %s WHERE GEO_DISTANCE(loc, ?) < ? ALLOW FILTERING", point, 50000.0), 1, 2);
        assertPlaces(execute("SELECT k FROM %s WHERE GEO_DISTANCE(loc, geo_point(?, ?)) < ? ALLOW FILTERING", 4.8932, 52.3731, 50000.0), 1, 2);
        assertPlaces(execute("SELECT k FROM %s WHERE GEO_WITHIN(loc, ?) ALLOW FILTERING", polygon), 1, 2);
        assertPlaces(execute("SELECT k FROM %s WHERE GEO_WITHIN_BOX(loc, ?, ?) ALLOW FILTERING", point, point), 1);

        assertInvalidMessage("Invalid null value for the point of GEO_DISTANCE on column loc",
                             "SELECT k FROM %s WHERE GEO_DISTANCE(loc, ?) < 1 ALLOW FILTERING", (Object) null);
        assertInvalidMessage("Invalid unset value for the radius of GEO_DISTANCE on column loc",
                             "SELECT k FROM %s WHERE GEO_DISTANCE(loc, ?) < ? ALLOW FILTERING", point, unset());
        assertInvalidMessage("Invalid empty value for the radius of GEO_DISTANCE on column loc",
                             "SELECT k FROM %s WHERE GEO_DISTANCE(loc, ?) < ? ALLOW FILTERING", point, ByteBuffer.allocate(0));
    }

    @Test
    public void testSelectedFunctions() throws Throwable
    {
        assertRows(execute("SELECT geo_distance(loc, 'POINT(0 0)') FROM %s WHERE k IN (6, 7, 8)"), row((Object) null), row((Object) null), row((Object) null));
        assertRows(execute("SELECT GEO_DISTANCE(loc, '" + AMSTERDAM + "') FROM %s WHERE k = 1"), row(0.0));
        UntypedResultSet.Row oneDegree = execute("SELECT geo_distance(loc, geo_point(?, ?)) AS distance FROM %s WHERE k = 1", 4.8932, 53.3731).one();
        assertEquals(111195.0797, oneDegree.getDouble("distance"), 0.0001);
        // a returned distance finds its row, from whichever end it was computed
        for (String selected : new String[]{ "geo_distance(loc, '" + SUVA + "')", "geo_distance('" + SUVA + "', loc)" })
        {
            for (int k = 1; k <= 5; k++)
            {
                double distance = execute("SELECT " + selected + " AS distance FROM %s WHERE k = ?", k).one().getDouble("distance");
                assertPlaces("k = " + k + " AND GEO_DISTANCE(loc, '" + SUVA + "') <= " + distance, k);
                assertPlaces("k = " + k + " AND GEO_DISTANCE(loc, '" + SUVA + "') < " + distance);
            }
        }

        execute("INSERT INTO %s (k, c, loc) VALUES (10, 0, geo_point(?, ?))", 4.9, 52.4);
        assertRows(execute("SELECT loc FROM %s WHERE k = 10"), row(PointType.instance.fromString("POINT(4.9 52.4)")));
        assertInvalidMessage("geo_point needs a longitude between -180 and 180 degrees and a latitude between -90 and 90, " +
                             "got longitude 52.4 and latitude 104.9",
                             "INSERT INTO %s (k, c, loc) VALUES (10, 0, geo_point(52.4, 104.9))");
    }

    @Test
    public void testRequiresFiltering() throws Throwable
    {
        assertInvalidMessage("ALLOW FILTERING", "SELECT k FROM %s WHERE GEO_WITHIN_BOX(loc, 'POINT(2 48)', 'POINT(5 53)')");
    }

    @Test
    public void testInvalidQueries() throws Throwable
    {
        assertInvalid("The radius of GEO_DISTANCE must be a finite number that isn't negative, got -1.0", "GEO_DISTANCE(loc, 'POINT(0 0)') < -1");
        assertInvalid("The radius of GEO_DISTANCE must be a finite number that isn't negative, got Infinity", "GEO_DISTANCE(loc, 'POINT(0 0)') < Infinity");
        assertInvalid("The radius of GEO_DISTANCE must be a finite number that isn't negative, got NaN", "GEO_DISTANCE(loc, 'POINT(0 0)') < NaN");
        assertInvalid("> cannot be used with the GEO_DISTANCE function", "GEO_DISTANCE(loc, 'POINT(0 0)') > 1");
        assertInvalid("= cannot be used with the GEO_DISTANCE function", "GEO_DISTANCE(loc, 'POINT(0 0)') = 1");
        assertInvalid("got longitude 0.0 and latitude 91.0", "GEO_DISTANCE(loc, 'POINT(0 91)') < 1");
        assertInvalid("got longitude 181.0 and latitude 0.0", "GEO_WITHIN_BOX(loc, 'POINT(0 0)', 'POINT(181 0)')");
        assertInvalid("The first corner of GEO_WITHIN_BOX must be the southwest one", "GEO_WITHIN_BOX(loc, 'POINT(0 2)', 'POINT(1 1)')");
        assertInvalid("Only polygons without measures are supported", "GEO_WITHIN(loc, 'POLYGON M ((0 0 1, 1 0 1, 1 1 1, 0 0 1))')");
        assertInvalid("The polygon of GEO_WITHIN must not be empty", "GEO_WITHIN(loc, 'POLYGON EMPTY')");
        assertInvalid("The polygon of GEO_WITHIN must have longitudes between", "GEO_WITHIN(loc, 'POLYGON((0 0, 1 0, 1 91, 0 0))')");
        assertInvalid("has an edge that spans more than 180 degrees of longitude", "GEO_WITHIN(loc, 'POLYGON((170 0, -170 0, -170 10, 170 10, 170 0))')");
        assertInvalid("Unable to make PolygonType", "GEO_WITHIN(loc, 'POINT(0 0)')");
        assertInvalid("loc cannot be restricted by both GEO_DISTANCE and another operator", "GEO_DISTANCE(loc, 'POINT(0 0)') < 1 AND loc = 'POINT(0 0)'");
        assertInvalid("loc cannot be restricted by more than one relation if it includes an Equal", "loc = 'POINT(0 0)' AND GEO_WITHIN_BOX(loc, 'POINT(0 0)', 'POINT(1 0)')");
        assertInvalid("GEO_WITHIN is only supported on 'PointType', 'LineStringType' and 'PolygonType' columns, and kind has type text", "GEO_WITHIN(kind, 'POLYGON((0 0, 1 0, 1 1, 0 0))')");
        assertInvalid("GEO_DISTANCE on the text column kind requires a storage-attached index with the option 'geo_format'", "GEO_DISTANCE(kind, 'POINT(0 0)') < 1");
        assertInvalid("GEO_DISTANCE is only supported against vector<float, 2> and 'PointType' columns", "GEO_DISTANCE(c, 'POINT(0 0)') < 1");
        assertInvalid("> cannot be used with the GEO_DISTANCE function", "NOT (GEO_DISTANCE(loc, 'POINT(0 0)') > 1)");
        assertInvalid("loc cannot be restricted by both GEO_DISTANCE and another operator", "NOT (GEO_DISTANCE(loc, 'POINT(0 0)') < 1) AND loc = 'POINT(0 0)'");
        createTable("CREATE TABLE %s (k int PRIMARY KEY, v vector<float, 2>)");
        assertInvalid("NOT is not supported with GEO_DISTANCE on vector columns", "NOT (GEO_DISTANCE(v, [1, 2]) < 1000)");

        createTable("CREATE TABLE %s (k int, c 'PointType', PRIMARY KEY (k, c))");
        assertInvalid("GEO_WITHIN_BOX is not supported on the PRIMARY KEY column c", "GEO_WITHIN_BOX(c, 'POINT(2 48)', 'POINT(5 53)')");
    }

    @Test
    public void testMaterializedViews() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c 'PointType', loc 'PointType', v int, PRIMARY KEY (k, c))");
        for (String condition : new String[]{ "c = geo_point(1.0, 2.0)", "c IS NOT NULL AND GEO_WITHIN_BOX(loc, 'POINT(1 2)', 'POINT(3 4)')",
                                               "c IS NOT NULL AND NOT (GEO_WITHIN_BOX(loc, 'POINT(1 2)', 'POINT(3 4)'))" })
            assertInvalidMessage("cannot contain geo functions of places or shapes",
                                 "CREATE MATERIALIZED VIEW " + KEYSPACE + ".geo_view AS SELECT * FROM %s WHERE k IS NOT NULL AND " + condition + " PRIMARY KEY (c, k)");
    }

    @Test
    public void testEdgesAroundTheEarth() throws Throwable
    {
        assertPlaces("GEO_WITHIN(loc, 'POLYGON((-180 -90, 180 -90, 180 90, -180 90, -180 -90))')", 1, 2, 3, 4, 5, 9);
        assertPlaces("GEO_WITHIN(loc, 'POLYGON((170 -20, 180 -20, 180 0, 170 0, 170 -20))') OR " +
                   "GEO_WITHIN(loc, 'POLYGON((-180 -20, -170 -20, -170 0, -180 0, -180 -20))')", 4, 5);
    }

    @Test
    public void testPolygonSizeLimit() throws Throwable
    {
        String polygon = "GEO_WITHIN(loc, 'POLYGON((4 51, 6 51, 6 53, 4 53, 4 51))')";
        CassandraRelevantProperties.SAI_GEO_MAX_POLYGON_BYTES.setInt(92);
        try
        {
            assertInvalid("The polygon of GEO_WITHIN is too large: 93 bytes, the maximum is 92", polygon);
        }
        finally
        {
            CassandraRelevantProperties.SAI_GEO_MAX_POLYGON_BYTES.reset();
        }
        assertPlaces(polygon, 1, 2);
    }

    @Test
    public void testNamesAreNotReserved() throws Throwable
    {
        createTable("CREATE TABLE %s (geo_within int PRIMARY KEY, geo_within_box int, geo_point int, geo_contains text)");
        execute("INSERT INTO %s (geo_within, geo_within_box, geo_point) VALUES (1, 2, 3)");
        assertRows(execute("SELECT geo_within, geo_within_box, geo_point FROM %s WHERE geo_within = 1 AND geo_within_box = 2 ALLOW FILTERING"), row(1, 2, 3));
        assertRows(execute("SELECT geo_within FROM %s WHERE NOT (geo_contains LIKE 'a%%') ALLOW FILTERING"), row(1));

        // the case of an unquoted name doesn't matter, as before they were keywords
        execute("CREATE FUNCTION " + KEYSPACE + ".GEO_WITHIN (a int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return a;'");
        assertRows(execute("SELECT " + KEYSPACE + ".geo_within(geo_within), " + KEYSPACE + ".\"geo_within\"(geo_point) FROM %s"), row(1, 3));
        execute("DROP FUNCTION " + KEYSPACE + ".Geo_Within");
        execute("CREATE TYPE " + KEYSPACE + ".geo_within_box (a int)");
        execute("DROP TYPE " + KEYSPACE + ".GEO_WITHIN_BOX");
    }

    private void assertInvalid(String message, String condition) throws Throwable
    {
        assertInvalidMessage(message, "SELECT k FROM %s WHERE " + condition + " ALLOW FILTERING");
    }

    private void assertPlaces(String condition, Integer... keys) throws Throwable
    {
        assertPlaces(execute("SELECT k FROM %s WHERE " + condition + " ALLOW FILTERING"), keys);
    }

    private void assertPlaces(UntypedResultSet result, Integer... keys)
    {
        Object[][] rows = new Object[keys.length][];
        for (int i = 0; i < keys.length; i++)
            rows[i] = row(keys[i]);
        assertRowsIgnoringOrder(result, rows);
    }
}
