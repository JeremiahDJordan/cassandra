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
import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.marshal.AbstractType;
import org.apache.cassandra.db.marshal.LineStringType;
import org.apache.cassandra.db.marshal.PointType;
import org.apache.cassandra.db.marshal.PolygonType;
import org.apache.cassandra.index.sai.SAITester;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests the geo functions on lines and polygons without an index on them.
 */
public class GeoShapeFunctionsTest extends SAITester
{
    private static final String SQUARE = "POLYGON((0 0, 10 0, 10 10, 0 10, 0 0))";
    private static final String SQUARE_WITH_HOLE = "POLYGON((0 0, 10 0, 10 10, 0 10, 0 0), (4 4, 4 6, 6 6, 6 4, 4 4))";

    private void createShapes(String type, String... shapes) throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, shape '" + type + "')");
        for (int k = 0; k < shapes.length; k++)
            execute("INSERT INTO %s (k, shape) VALUES (?, '" + shapes[k] + "')", k);
        execute("INSERT INTO %s (k) VALUES (100)");
    }

    @Test
    public void testPolygons() throws Throwable
    {
        createShapes("PolygonType",
                     "POLYGON((1 1, 2 1, 2 2, 1 2, 1 1))",
                     "POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))",           // shares a corner and two edges with the square
                     "POLYGON((8 8, 12 8, 12 12, 8 12, 8 8))",       // across the edge
                     "POLYGON((10 0, 20 0, 20 10, 10 10, 10 0))",    // shares an edge, on the outside
                     "POLYGON((20 20, 30 20, 30 30, 20 30, 20 20))",
                     "POLYGON((-5 -5, 15 -5, 15 15, -5 15, -5 -5))", // around the square
                     "POLYGON((4.5 4.5, 5.5 4.5, 5.5 5.5, 4.5 5.5, 4.5 4.5))",
                     "POLYGON((3 3, 7 3, 7 7, 3 7, 3 3))",
                     SQUARE,
                     // these match nothing
                     "POLYGON EMPTY",
                     "POLYGON((1 1, 200 1, 1 2, 1 1))");
        beforeAndAfterFlush(() -> {
            assertShapes("GEO_WITHIN(shape, '" + SQUARE + "')", 0, 1, 6, 7, 8);
            assertShapes("GEO_WITHIN(shape, '" + SQUARE_WITH_HOLE + "')", 0, 1);
            assertShapes("GEO_INTERSECTS(shape, '" + SQUARE + "')", 0, 1, 2, 3, 5, 6, 7, 8);
            assertShapes("GEO_INTERSECTS(shape, '" + SQUARE_WITH_HOLE + "')", 0, 1, 2, 3, 5, 7, 8);
            assertShapes("GEO_WITHIN_BOX(shape, 'POINT(0 0)', 'POINT(10 10)')", 0, 1, 6, 7, 8);
            assertShapes("GEO_WITHIN_BOX(shape, 'POINT(0 0)', 'POINT(9.999999999 10)')", 0, 1, 6, 7);
            assertShapes("GEO_WITHIN_BOX(shape, 'POINT(-180 -90)', 'POINT(180 90)')", 0, 1, 2, 3, 4, 5, 6, 7, 8);

            assertShapes("GEO_CONTAINS(shape, 'POINT(1 1)')", 0, 1, 5, 8);
            assertShapes("GEO_CONTAINS(shape, 'POINT(10 5)')", 3, 5, 8);
            assertShapes("GEO_CONTAINS(shape, 'POINT(5 5)')", 5, 6, 7, 8);
            assertShapes("GEO_CONTAINS(shape, 'POINT(50 5)')");

            assertShapes("GEO_CONTAINS(shape, 'POINT(1 1)') AND GEO_WITHIN(shape, '" + SQUARE + "')", 0, 1, 8);
            assertShapes("GEO_CONTAINS(shape, 'POINT(25 25)') OR GEO_WITHIN(shape, '" + SQUARE_WITH_HOLE + "')", 0, 1, 4);
        });
    }

    @Test
    public void testStoredHoles() throws Throwable
    {
        createShapes("PolygonType", SQUARE_WITH_HOLE);
        assertShapes("GEO_CONTAINS(shape, 'POINT(3 3)')", 0);
        assertShapes("GEO_CONTAINS(shape, 'POINT(4 5)')", 0);
        assertShapes("GEO_CONTAINS(shape, 'POINT(5 5)')");
        assertShapes("GEO_INTERSECTS(shape, 'POLYGON((4.5 4.5, 5.5 4.5, 5.5 5.5, 4.5 5.5, 4.5 4.5))')");
        assertShapes("GEO_INTERSECTS(shape, 'POLYGON((3.5 4.5, 5.5 4.5, 5.5 5.5, 3.5 5.5, 3.5 4.5))')", 0);
        assertShapes("GEO_WITHIN(shape, '" + SQUARE + "')", 0);
    }

    @Test
    public void testLines() throws Throwable
    {
        createShapes("LineStringType",
                     "LINESTRING(1 1, 2 2)",
                     "LINESTRING(0 0, 10 0)",      // along the edge
                     "LINESTRING(-5 5, 15 5)",     // across the square and its hole
                     "LINESTRING(10 10, 20 20)",   // starts at a corner
                     "LINESTRING(-5 20, 15 20)",
                     "LINESTRING(5 4.5, 5 5.5)",
                     "LINESTRING EMPTY",
                     "LINESTRING(1 1, 1 95)");
        beforeAndAfterFlush(() -> {
            assertShapes("GEO_WITHIN(shape, '" + SQUARE + "')", 0, 1, 5);
            assertShapes("GEO_WITHIN(shape, '" + SQUARE_WITH_HOLE + "')", 0, 1);
            assertShapes("GEO_INTERSECTS(shape, '" + SQUARE + "')", 0, 1, 2, 3, 5);
            assertShapes("GEO_INTERSECTS(shape, '" + SQUARE_WITH_HOLE + "')", 0, 1, 2, 3);
            assertShapes("GEO_WITHIN_BOX(shape, 'POINT(0 0)', 'POINT(10 10)')", 0, 1, 5);
        });
    }

    @Test
    public void testDateLine() throws Throwable
    {
        createShapes("LineStringType",
                     "LINESTRING(175 0, 180 5)",
                     "LINESTRING(-180 0, -175 5)",
                     "LINESTRING(-175 0, 175 0)",
                     "LINESTRING(160 0, 180 0)");
        assertShapes("GEO_WITHIN_BOX(shape, 'POINT(170 -10)', 'POINT(-170 10)')", 0, 1);
        // 180 and -180 aren't the same place for a polygon
        assertShapes("GEO_INTERSECTS(shape, 'POLYGON((178 -10, 180 -10, 180 10, 178 10, 178 -10))')", 0, 3);
    }

    @Test
    public void testMeasures() throws Throwable
    {
        createShapes("PolygonType", "POLYGON M((1 1 7, 2 1 7, 2 2 7, 1 2 7, 1 1 7))");
        assertShapes("GEO_WITHIN(shape, '" + SQUARE + "')", 0);
        assertShapes("GEO_WITHIN_BOX(shape, 'POINT(1 1)', 'POINT(2 2)')", 0);
        assertShapes("GEO_INTERSECTS(shape, '" + SQUARE + "')", 0);
        assertShapes("GEO_CONTAINS(shape, 'POINT(1.5 1.5)')", 0);
        assertShapes("GEO_CONTAINS(shape, 'POINT(7 1.5)')");

        createShapes("LineStringType", "LINESTRING M(1 1 7, 2 2 7)");
        assertShapes("GEO_WITHIN(shape, '" + SQUARE + "')", 0);
        assertShapes("GEO_WITHIN_BOX(shape, 'POINT(1 1)', 'POINT(2 2)')", 0);
        assertShapes("GEO_INTERSECTS(shape, 'POLYGON((1 1.5, 2 1.5, 2 3, 1 3, 1 1.5))')", 0);
    }

    /**
     * Shapes of about a centimeter, for which a comparison with a tolerance doesn't end.
     */
    @Test(timeout = 60_000)
    public void testTinyShapes() throws Throwable
    {
        createShapes("PolygonType", "POLYGON((-47.478391744854434 -43.0989594183832, -47.478391684910804 -43.09895943009242, " +
                                    "-47.4783916810206 -43.098959376580666, -47.478391744854434 -43.0989594183832))");
        String area = "POLYGON((-47.478391745414655 -43.098959461514056, -47.47839165128934 -43.098959461514056, " +
                      "-47.47839165128934 -43.098959367388744, -47.478391745414655 -43.098959367388744, -47.478391745414655 -43.098959461514056), " +
                      "(-47.47839173177999 -43.0989594022676, -47.478391677801575 -43.0989594022676, " +
                      "-47.478391677801575 -43.09895943056601, -47.47839173177999 -43.09895943056601, -47.47839173177999 -43.0989594022676))";
        assertShapes("GEO_WITHIN(shape, '" + area + "')");
        assertShapes("GEO_INTERSECTS(shape, '" + area + "')", 0);
    }

    /**
     * A polygon that is a millimeter wide has an inside, too.
     */
    @Test
    public void testThinShapes() throws Throwable
    {
        createShapes("PolygonType",
                     "POLYGON((4.5 4.5, 5.5 4.5, 5.5 4.500000015, 4.5 4.500000015, 4.5 4.5))",
                     "POLYGON((1 1, 2 1, 2 1.000000015, 1 1.000000015, 1 1))",
                     "POLYGON((3 5, 5 5, 5 5.000000015, 3 5.000000015, 3 5))");
        assertShapes("GEO_WITHIN(shape, '" + SQUARE_WITH_HOLE + "')", 1);
        assertShapes("GEO_INTERSECTS(shape, '" + SQUARE_WITH_HOLE + "')", 1, 2);
    }

    /**
     * The types accept any bytes after the shape.
     */
    @Test
    public void testBytesAfterShape() throws Throwable
    {
        for (AbstractType<?> type : new AbstractType<?>[]{ PolygonType.instance, LineStringType.instance })
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, shape '" + type.getClass().getSimpleName() + "')");
            ByteBuffer shape = type.fromString(type == PolygonType.instance ? "POLYGON((1 1, 2 1, 2 2, 1 1))" : "LINESTRING(1 1, 2 2)");
            ByteBuffer longer = ByteBuffer.allocate(shape.remaining() + 5);
            longer.put(shape.duplicate()).clear();
            execute("INSERT INTO %s (k, shape) VALUES (0, ?)", longer);
            assertShapes("GEO_WITHIN(shape, '" + SQUARE + "')", 0);
            assertShapes("GEO_WITHIN_BOX(shape, 'POINT(1 1)', 'POINT(2 2)')", 0);
            assertShapes("GEO_INTERSECTS(shape, '" + SQUARE + "')", 0);
            // across the shape
            assertShapes("GEO_WITHIN(shape, 'POLYGON((1.5 0, 10 0, 10 10, 1.5 10, 1.5 0))')");
            assertShapes("GEO_INTERSECTS(shape, 'POLYGON((1.5 0, 10 0, 10 10, 1.5 10, 1.5 0))')", 0);
        }
    }

    /**
     * A polygon contains the same points that are within it.
     */
    @Test
    public void testContainsIsWithin() throws Throwable
    {
        String[] polygons = { SQUARE, SQUARE_WITH_HOLE, "POLYGON((0 5, 4 0, 8 5, 12 0, 16 5, 8 10, 0 5))", "POLYGON((0.1 0.1, 9.7 3.3, 5.1 9.9, 0.1 0.1))" };
        String[] points = { "POINT(0 0)", "POINT(5 0)", "POINT(4 5)", "POINT(5 5)", "POINT(8 5)", "POINT(2 2.5)", "POINT(4.9 1.7)", "POINT(7.4 6.6)", "POINT(12 5)" };
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc 'PointType', shape 'PolygonType')");
        for (int i = 0; i < points.length; i++)
            execute("INSERT INTO %s (k, loc) VALUES (?, ?)", i, PointType.instance.fromString(points[i]));
        for (int j = 0; j < polygons.length; j++)
            execute("INSERT INTO %s (k, shape) VALUES (?, ?)", 100 + j, PolygonType.instance.fromString(polygons[j]));
        int found = 0;
        for (int i = 0; i < points.length; i++)
        {
            for (int j = 0; j < polygons.length; j++)
            {
                int within = execute("SELECT k FROM %s WHERE k = ? AND GEO_WITHIN(loc, ?) ALLOW FILTERING", i, PolygonType.instance.fromString(polygons[j])).size();
                int contains = execute("SELECT k FROM %s WHERE k = ? AND GEO_CONTAINS(shape, ?) ALLOW FILTERING", 100 + j, PointType.instance.fromString(points[i])).size();
                assertThat(contains).as("%s in %s", points[i], polygons[j]).isEqualTo(within);
                found += contains;
            }
        }
        assertThat(found).isBetween(1, points.length * polygons.length - 1);
    }

    @Test
    public void testInvalidQueries() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc 'PointType', line 'LineStringType', polygon 'PolygonType', v int)");
        assertInvalid("GEO_INTERSECTS is only supported on 'LineStringType' and 'PolygonType' columns, and loc has type 'org.apache.cassandra.db.marshal.PointType'",
                      "GEO_INTERSECTS(loc, '" + SQUARE + "')");
        assertInvalid("GEO_CONTAINS is only supported on 'PolygonType' columns, and line has type", "GEO_CONTAINS(line, 'POINT(0 0)')");
        assertInvalid("GEO_WITHIN is only supported on 'PointType', 'LineStringType' and 'PolygonType' columns, and v has type int", "GEO_WITHIN(v, '" + SQUARE + "')");
        assertInvalid("GEO_DISTANCE is only supported against vector<float, 2> and 'PointType' columns", "GEO_DISTANCE(polygon, 'POINT(0 0)') < 1");
        assertInvalid("The polygon of GEO_INTERSECTS must not be empty", "GEO_INTERSECTS(polygon, 'POLYGON EMPTY')");
        assertInvalid("The points of GEO_CONTAINS must have a longitude between", "GEO_CONTAINS(polygon, 'POINT(0 91)')");
        assertInvalid("Invalid null value for the point of GEO_CONTAINS on column polygon", "GEO_CONTAINS(polygon, null)");
        assertInvalidMessage("cannot contain geo functions of places or shapes",
                             "CREATE MATERIALIZED VIEW " + KEYSPACE + ".shape_view AS SELECT * FROM %s WHERE k IS NOT NULL AND v IS NOT NULL AND GEO_CONTAINS(polygon, 'POINT(0 0)') PRIMARY KEY (v, k)");
    }

    @Test
    public void testNamesAreNotReserved() throws Throwable
    {
        createTable("CREATE TABLE %s (geo_intersects int PRIMARY KEY, geo_contains int)");
        execute("INSERT INTO %s (geo_intersects, geo_contains) VALUES (1, 2)");
        assertRows(execute("SELECT geo_intersects, geo_contains FROM %s WHERE geo_intersects = 1 AND geo_contains = 2 ALLOW FILTERING"), row(1, 2));
        execute("CREATE FUNCTION " + KEYSPACE + ".GEO_CONTAINS (a int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return a;'");
        assertRows(execute("SELECT " + KEYSPACE + ".geo_contains(geo_intersects) FROM %s"), row(1));
        execute("CREATE TYPE " + KEYSPACE + ".geo_intersects (a int)");
        execute("DROP TYPE " + KEYSPACE + ".GEO_INTERSECTS");
    }

    private void assertInvalid(String message, String condition) throws Throwable
    {
        assertInvalidMessage(message, "SELECT k FROM %s WHERE " + condition + " ALLOW FILTERING");
    }

    private void assertShapes(String condition, Integer... keys) throws Throwable
    {
        List<Integer> found = new ArrayList<>();
        for (UntypedResultSet.Row row : execute("SELECT k FROM %s WHERE " + condition + " ALLOW FILTERING"))
            found.add(row.getInt("k"));
        assertThat(found).as(condition).containsExactlyInAnyOrder(keys);
    }
}
