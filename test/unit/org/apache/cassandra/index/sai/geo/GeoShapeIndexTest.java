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
import java.util.Random;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.db.guardrails.Guardrails;
import org.apache.cassandra.db.marshal.PolygonType;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests storage-attached indexes on lines and polygons.
 */
public class GeoShapeIndexTest extends SAITester
{
    private static final String EVERYWHERE = "GEO_WITHIN_BOX(shape, 'POINT(-180 -90)', 'POINT(180 90)')";

    private int savedSegmentWriteBufferSpace;

    @Before
    public void setUp()
    {
        savedSegmentWriteBufferSpace = DatabaseDescriptor.getSAISegmentWriteBufferSpace();
        requireNetwork();
    }

    @After
    public void tearDown()
    {
        DatabaseDescriptor.setSAISegmentWriteBufferSpace(savedSegmentWriteBufferSpace);
    }

    /**
     * Creates an index in a compatibility mode that allows it, whatever that of the test configuration.
     */
    private String createGeoIndex()
    {
        StorageCompatibilityMode mode = DatabaseDescriptor.getStorageCompatibilityMode();
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        try
        {
            return createIndex("CREATE CUSTOM INDEX ON %s(shape) USING 'StorageAttachedIndex'");
        }
        finally
        {
            DatabaseDescriptor.setStorageCompatibilityMode(mode);
        }
    }

    @Test
    public void testPolygons() throws Throwable
    {
        testSameRowsAsWithoutIndex("PolygonType", 1500);
    }

    @Test
    public void testPolygonsInManySegments() throws Throwable
    {
        DatabaseDescriptor.setSAISegmentWriteBufferSpace(0);
        testSameRowsAsWithoutIndex("PolygonType", 600);
    }

    @Test
    public void testLines() throws Throwable
    {
        testSameRowsAsWithoutIndex("LineStringType", 1500);
    }

    private void testSameRowsAsWithoutIndex(String type, int rows) throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, shape '" + type + "', v int, PRIMARY KEY (k, c))");
        disableCompaction();
        String index = createGeoIndex();

        Random random = new Random(12);
        boolean polygons = type.equals("PolygonType");
        List<double[][]> shapes = new ArrayList<>();
        for (int i = 0; i < rows; i++)
        {
            double[][] shape = polygons ? randomPolygon(random, shapes) : randomLine(random);
            shapes.add(shape);
            insert(i, polygons, shape);
            if (i % 500 == 499 && i < rows - 1)
                flush();
        }
        for (int i = 0; i < 150; i++)
        {
            int row = random.nextInt(rows);
            if (i % 3 == 0)
                execute("DELETE shape FROM %s WHERE k = ? AND c = ?", row / 10, row % 10);
            else if (i % 3 == 1)
                execute("DELETE FROM %s WHERE k = ? AND c = ?", row / 10, row % 10);
            else
                insert(row, polygons, polygons ? randomPolygon(random, shapes) : randomLine(random));
        }

        List<String> conditions = new ArrayList<>();
        for (int i = 0; i < 60; i++)
            conditions.add(randomCondition(random, polygons, shapes));
        conditions.add(EVERYWHERE);
        conditions.add("GEO_WITHIN(shape, 'POLYGON((-180 -90, 180 -90, 180 90, -180 90, -180 -90))')");
        conditions.add("GEO_INTERSECTS(shape, 'POLYGON((-180 60, 180 60, 180 90, -180 90, -180 60))')");
        for (int i = 0; i < 8; i++)
        {
            conditions.add(randomCondition(random, polygons, shapes) + " AND v < 30");
            conditions.add('(' + randomCondition(random, polygons, shapes) + " OR " + randomCondition(random, polygons, shapes) + ')');
            conditions.add("NOT (" + randomCondition(random, polygons, shapes) + ')');
            conditions.add("NOT (" + randomCondition(random, polygons, shapes) + ") AND " + randomCondition(random, polygons, shapes));
        }

        assertSameRowsAsWithoutIndex(index, conditions, rows);
        flush();
        assertSameRowsAsWithoutIndex(index, conditions, rows);
        compact();
        waitForCompactionsFinished();
        assertSameRowsAsWithoutIndex(index, conditions, rows);
    }

    private void insert(int row, boolean polygon, double[][] shape) throws Throwable
    {
        execute("INSERT INTO %s (k, c, shape, v) VALUES (?, ?, '" + (polygon ? polygon(shape) : line(shape)) + "', ?)", row / 10, row % 10, row % 100);
    }

    private void assertSameRowsAsWithoutIndex(String index, List<String> conditions, int rows) throws Throwable
    {
        int found = 0;
        for (String condition : conditions)
        {
            String query = "SELECT k, c FROM %s WHERE " + condition + " ALLOW FILTERING";
            List<String> expected = rows(query + " WITH excluded_indexes = {" + index + '}');
            assertThat(rows(query)).as(condition).containsExactlyInAnyOrderElementsOf(expected);
            found += expected.size();
        }
        assertThat(found).isGreaterThan(2 * rows);
    }

    private List<String> rows(String query) throws Throwable
    {
        List<String> rows = new ArrayList<>();
        for (UntypedResultSet.Row row : execute(query))
            rows.add(row.getInt("k") + ":" + row.getInt("c"));
        return rows;
    }

    @Test
    public void testServedByTheIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, shape 'PolygonType', loc 'PointType')");
        createGeoIndex();
        execute("INSERT INTO %s (k, shape) VALUES (1, 'POLYGON((0 0, 10 0, 10 10, 0 10, 0 0))')");
        execute("INSERT INTO %s (k, shape) VALUES (2, 'POLYGON M((5 5 1, 6 5 1, 6 6 1, 5 5 1))')");
        execute("INSERT INTO %s (k, shape) VALUES (3, 'POLYGON EMPTY')");
        execute("INSERT INTO %s (k) VALUES (4)");
        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT k FROM %s WHERE GEO_CONTAINS(shape, 'POINT(1 1)')"), row(1));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE GEO_CONTAINS(shape, 'POINT(5.9 5.5)')"), row(1), row(2));
            assertRows(execute("SELECT k FROM %s WHERE GEO_WITHIN(shape, 'POLYGON((4 4, 9 4, 9 9, 4 9, 4 4))')"), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE GEO_INTERSECTS(shape, 'POLYGON((4 4, 9 4, 9 9, 4 9, 4 4))')"), row(1), row(2));
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE " + EVERYWHERE), row(1), row(2));
        });
        assertInvalidMessage("does not support", "SELECT k FROM %s WHERE shape = 'POLYGON EMPTY'");
        assertInvalidMessage("ORDER BY GEO_DISTANCE is only supported on 'PointType' columns", "SELECT k FROM %s ORDER BY GEO_DISTANCE(shape, 'POINT(0 0)') LIMIT 1");
        assertInvalidMessage("Cannot write a line or polygon to column shape", "INSERT INTO %s (k, shape) VALUES (5, 'POLYGON((0 0, 200 0, 0 10, 0 0))')");
    }

    /**
     * The type accepts any bytes after the shape.
     */
    @Test
    public void testBytesAfterShape() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, shape 'PolygonType')");
        ByteBuffer shape = PolygonType.instance.fromString("POLYGON((0 0, 1 0, 1 1, 0 0))");
        ByteBuffer longer = ByteBuffer.allocate(shape.remaining() + 1);
        longer.put(shape).clear();
        execute("INSERT INTO %s (k, shape) VALUES (0, ?)", longer);
        flush();
        createGeoIndex();
        execute("INSERT INTO %s (k, shape) VALUES (1, ?)", longer);
        beforeAndAfterFlush(() -> assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE GEO_CONTAINS(shape, 'POINT(0.5 0.5)')"), row(0), row(1)));
    }

    /**
     * The limits on the size of terms aren't for those of a shape, which always have 8 bytes.
     */
    @Test
    public void testTermSizeLimit() throws Throwable
    {
        String warn = Guardrails.instance.getSaiStringTermSizeWarnThreshold();
        String fail = Guardrails.instance.getSaiStringTermSizeFailThreshold();
        Guardrails.instance.setSaiStringTermSizeThreshold(null, "7B");
        try
        {
            createTable("CREATE TABLE %s (k int PRIMARY KEY, shape 'LineStringType')");
            execute("INSERT INTO %s (k, shape) VALUES (0, 'LINESTRING(0 0, 1 1)')");
            flush();
            createGeoIndex();
            execute("INSERT INTO %s (k, shape) VALUES (1, 'LINESTRING(0 0, 1 1)')");
            beforeAndAfterFlush(() -> assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE GEO_WITHIN_BOX(shape, 'POINT(0 0)', 'POINT(1 1)')"), row(0), row(1)));
        }
        finally
        {
            Guardrails.instance.setSaiStringTermSizeThreshold(warn, fail);
        }
    }

    @Test
    public void testUpdates() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, shape 'LineStringType')");
        // written before the index, so it isn't refused
        execute("INSERT INTO %s (k, shape) VALUES (0, 'LINESTRING(0 0, 200 0)')");
        createGeoIndex();
        execute("INSERT INTO %s (k, shape) VALUES (1, 'LINESTRING(0 0, 1 1)')");
        execute("INSERT INTO %s (k, shape) VALUES (2, 'LINESTRING(0 0, 1 1)')");
        execute("INSERT INTO %s (k, shape) VALUES (3, 'LINESTRING(0 0, 1 1)')");
        execute("UPDATE %s SET shape = 'LINESTRING(0 0, 1 0)' WHERE k = 1"); // has boxes in common
        flush();
        execute("UPDATE %s SET shape = 'LINESTRING(50 50, 51 51)' WHERE k = 2");
        execute("DELETE shape FROM %s WHERE k = 3");
        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT k FROM %s WHERE GEO_INTERSECTS(shape, 'POLYGON((0.9 0.9, 1.1 0.9, 1.1 1.1, 0.9 1.1, 0.9 0.9))')"));
            assertRows(execute("SELECT k FROM %s WHERE GEO_INTERSECTS(shape, 'POLYGON((-1 -1, 1 -1, 1 1, -1 1, -1 -1))')"), row(1));
            assertRows(execute("SELECT k FROM %s WHERE GEO_WITHIN_BOX(shape, 'POINT(40 40)', 'POINT(60 60)')"), row(2));
        });
    }

    @Test
    public void testStaticColumn() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, shape 'PolygonType' static, PRIMARY KEY (k, c))");
        createGeoIndex();
        execute("INSERT INTO %s (k, c, shape) VALUES (1, 1, 'POLYGON((0 0, 10 0, 10 10, 0 10, 0 0))')");
        execute("INSERT INTO %s (k, c) VALUES (1, 2)");
        execute("INSERT INTO %s (k, c, shape) VALUES (2, 1, 'POLYGON((20 0, 30 0, 30 10, 20 10, 20 0))')");
        beforeAndAfterFlush(() -> assertRows(execute("SELECT k, c FROM %s WHERE GEO_CONTAINS(shape, 'POINT(1 1)')"), row(1, 1), row(1, 2)));
    }

    /**
     * A shape is in the index several times, but counts once.
     */
    @Test
    public void testPlannedWithAnotherIndex() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, shape 'PolygonType', v int)");
        disableCompaction();
        String geo = createGeoIndex();
        String other = createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        int rows = 3000;
        Random random = new Random(8);
        String point = null;
        for (int i = 0; i < rows; i++)
        {
            double x = 4 + random.nextDouble();
            double y = 52 + random.nextDouble();
            double size = 0.001 + 0.02 * random.nextDouble();
            if (i == 0)
                point = "POINT(" + (x + size / 3) + ' ' + (y + size / 3) + ')';
            execute("INSERT INTO %s (k, shape, v) VALUES (?, '" + polygon(new double[][]{ { x, y }, { x + size, y }, { x + size / 3, y + size } }) + "', ?)", i, i);
            if (i % 500 == 499 && i < rows - 1)
                flush();
        }

        // in the first one
        String around = "SELECT k FROM %s WHERE GEO_CONTAINS(shape, '" + point + "')";
        String inside = "SELECT k FROM %s WHERE GEO_WITHIN(shape, 'POLYGON((4.2 52.2, 4.7 52.2, 4.7 52.7, 4.2 52.7, 4.2 52.2))')";
        int found = execute(inside).size();
        assertThat(found).isBetween(500, 1000);
        beforeAndAfterFlush(() -> {
            assertRows(execute(around), row(0));
            assertThatPlanFor(around, 1).hasEstimatedRowsCountBetween(0.9, 4);
            assertThatPlanFor(inside, found).hasEstimatedRowsCountBetween(found / 2.0, 2.0 * found);
            assertThatPlanFor("SELECT k FROM %s WHERE " + EVERYWHERE, rows).hasEstimatedRowsCountBetween(0.9 * rows, 1.1 * rows);
            assertThatPlanFor(around + " AND v < " + rows, 1).uses(geo);
            assertThatPlanFor("SELECT k FROM %s WHERE " + EVERYWHERE + " AND v < 10", 10).uses(other);
        });
    }

    @Test
    public void testManyEqualShapes() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, shape 'PolygonType', PRIMARY KEY (k, c))");
        createGeoIndex();
        int rows = 6000;
        ByteBuffer shape = PolygonType.instance.fromString("POLYGON((59.99 52.49, 60.01 52.49, 60.01 52.51, 59.99 52.51, 59.99 52.49))");
        // in one shard of the memtable
        for (int i = 0; i < rows; i++)
            execute("INSERT INTO %s (k, c, shape) VALUES (0, ?, ?)", i, shape);
        beforeAndAfterFlush(() -> {
            for (String condition : new String[]{ "GEO_CONTAINS(shape, 'POINT(60 52.5)')", EVERYWHERE })
                assertThatPlanFor("SELECT c FROM %s WHERE " + condition, rows).hasEstimatedRowsCountBetween(0.9 * rows, 1.1 * rows);
        });
    }

    // corners at growing angles around a center, so that edges don't cross each other
    private static double[][] randomPolygon(Random random, List<double[][]> shapes)
    {
        // two polygons with a common edge
        if (!shapes.isEmpty() && random.nextInt(8) == 0)
        {
            double[][] other = shapes.get(random.nextInt(shapes.size()));
            double[] a = other[0];
            double[] b = other[1];
            double[] tip = { b[0] + (b[1] - a[1]), b[1] - (b[0] - a[0]) };
            if (GeoUtils.isValid(tip[0], tip[1]))
                return new double[][]{ b, a, tip };
        }

        double[] center = randomPlace(random);
        double radius = randomSize(random);
        int corners = 3 + random.nextInt(random.nextInt(5) == 0 ? 60 : 6);
        double[][] polygon = new double[corners][];
        for (int i = 0; i < corners; i++)
        {
            double angle = 2 * Math.PI * (i + 0.8 * random.nextDouble()) / corners;
            double distance = radius * (0.5 + 0.5 * random.nextDouble());
            polygon[i] = new double[]{ center[0] + distance * Math.cos(angle), center[1] + 0.7 * distance * Math.sin(angle) };
            // near the date line or a pole
            if (!GeoUtils.isValid(polygon[i][0], polygon[i][1]))
                return randomPolygon(random, shapes);
        }
        return polygon;
    }

    // to the east, so that edges don't cross each other
    private static double[][] randomLine(Random random)
    {
        double[] place = randomPlace(random);
        double step = randomSize(random);
        double[][] line = new double[2 + random.nextInt(20)][];
        for (int i = 0; i < line.length; i++)
            line[i] = new double[]{ Math.min(160, place[0]) + i * Math.min(1, step), Math.max(-90, Math.min(90, place[1] + step * (random.nextInt(3) - 1))) };
        return line;
    }

    private static double randomSize(Random random)
    {
        return 0.001 * Math.pow(10, 4 * random.nextDouble());
    }

    // around some cities, on a grid, near the date line and the poles, or anywhere
    private static double[] randomPlace(Random random)
    {
        switch (random.nextInt(8))
        {
            case 0:
                return new double[]{ random.nextInt(5), random.nextInt(5) };
            case 1:
                return new double[]{ (random.nextBoolean() ? 1 : -1) * (179.9 - random.nextDouble()), 20 * random.nextGaussian() };
            case 2:
                return new double[]{ 340 * random.nextDouble() - 170, 160 * random.nextDouble() - 80 };
            default:
                int city = random.nextInt(4);
                return new double[]{ 4 + city + 0.1 * random.nextGaussian(), 50 + city + 0.1 * random.nextGaussian() };
        }
    }

    private static String randomCondition(Random random, boolean onPolygons, List<double[][]> shapes)
    {
        double[][] shape = shapes.get(random.nextInt(shapes.size()));
        switch (random.nextInt(onPolygons ? 5 : 3))
        {
            case 0:
                return "GEO_WITHIN(shape, '" + polygon(searchPolygon(random, onPolygons, shape)) + "')";
            case 1:
                return "GEO_INTERSECTS(shape, '" + polygon(searchPolygon(random, onPolygons, shape)) + "')";
            case 2:
                // the shape touches all sides, and sometimes the box is on the date line
                double west = 180;
                double south = 90;
                double east = -180;
                double north = -90;
                for (double[] corner : shape)
                {
                    west = Math.min(west, corner[0]);
                    south = Math.min(south, corner[1]);
                    east = Math.max(east, corner[0]);
                    north = Math.max(north, corner[1]);
                }
                boolean overDateLine = random.nextInt(4) == 0;
                return String.format("GEO_WITHIN_BOX(shape, 'POINT(%s %s)', 'POINT(%s %s)')", overDateLine ? east : west, south, overDateLine ? west : east, north);
            case 3:
                return String.format("GEO_CONTAINS(shape, 'POINT(%s %s)')", shape[1][0], shape[1][1]);
            default:
                double[] place = randomPlace(random);
                return String.format("GEO_CONTAINS(shape, 'POINT(%s %s)')", place[0], place[1]);
        }
    }

    // a stored polygon, or one around a corner of a stored shape
    private static double[][] searchPolygon(Random random, boolean onPolygons, double[][] shape)
    {
        if (onPolygons && random.nextInt(4) == 0)
            return shape;
        double size = randomSize(random);
        double x = Math.max(-179, Math.min(179, shape[0][0]));
        double y = Math.max(-89, Math.min(89, shape[0][1]));
        size = Math.min(size, Math.min(180 - Math.abs(x), 90 - Math.abs(y)));
        return new double[][]{ { x - size, y - size }, { x + size, y - size / 2 }, { x + size / 2, y + size }, { x - size, y + size } };
    }

    private static String polygon(double[][] corners)
    {
        return "POLYGON((" + coordinates(corners) + ", " + corners[0][0] + ' ' + corners[0][1] + "))";
    }

    private static String line(double[][] corners)
    {
        return "LINESTRING(" + coordinates(corners) + ')';
    }

    private static String coordinates(double[][] corners)
    {
        StringBuilder text = new StringBuilder();
        for (double[] corner : corners)
            text.append(text.length() == 0 ? "" : ", ").append(corner[0]).append(' ').append(corner[1]);
        return text.toString();
    }
}
