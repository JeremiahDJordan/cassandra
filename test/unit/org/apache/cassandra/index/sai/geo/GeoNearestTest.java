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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import com.datastax.driver.core.ResultSet;
import org.apache.cassandra.config.DatabaseDescriptor;
import org.apache.cassandra.cql3.UntypedResultSet;
import org.apache.cassandra.cql3.restrictions.StatementRestrictions;
import org.apache.cassandra.distributed.shared.WithProperties;
import org.apache.cassandra.exceptions.SyntaxException;
import org.apache.cassandra.index.sai.SAITester;
import org.apache.cassandra.index.sai.disk.v1.TermsReader;
import org.apache.cassandra.utils.StorageCompatibilityMode;

import static org.apache.cassandra.config.CassandraRelevantProperties.SAI_ENABLE_DEEP_PAGING;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Tests ORDER BY GEO_DISTANCE on point columns.
 */
public class GeoNearestTest extends SAITester
{
    private static final String AMSTERDAM = "POINT(4.8932 52.3731)";
    private static final String UTRECHT = "POINT(5.1214 52.0907)";
    private static final String PARIS = "POINT(2.2945 48.8584)";
    private static final String CREATE_INDEX = "CREATE CUSTOM INDEX ON %s(loc) USING 'StorageAttachedIndex'";
    // the order is only exact to this
    private static final double METERS = 0.04;

    private StorageCompatibilityMode savedMode;
    private int savedSegmentWriteBufferSpace;

    @Before
    public void setUp()
    {
        savedMode = DatabaseDescriptor.getStorageCompatibilityMode();
        savedSegmentWriteBufferSpace = DatabaseDescriptor.getSAISegmentWriteBufferSpace();
        requireNetwork();
    }

    @After
    public void tearDown()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        DatabaseDescriptor.setSAISegmentWriteBufferSpace(savedSegmentWriteBufferSpace);
    }

    private String createGeoIndex()
    {
        DatabaseDescriptor.setStorageCompatibilityMode(StorageCompatibilityMode.NONE);
        String index = createIndex(CREATE_INDEX);
        DatabaseDescriptor.setStorageCompatibilityMode(savedMode);
        return index;
    }

    @Test
    public void testNearest() throws Throwable
    {
        testNearest(6000);
    }

    @Test
    public void testNearestInManySegments() throws Throwable
    {
        DatabaseDescriptor.setSAISegmentWriteBufferSpace(0);
        testNearest(3000);
    }

    private void testNearest(int rows) throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, loc 'PointType', v int, w int, PRIMARY KEY (k, c))");
        disableCompaction();
        createGeoIndex();
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        createIndex("CREATE CUSTOM INDEX ON %s(w) USING 'StorageAttachedIndex'");

        Random random = new Random(30);
        TreeMap<Integer, double[]> places = new TreeMap<>();
        for (int i = 0; i < rows; i++)
        {
            insert(random, places, i);
            if (i % 2000 == 1999)
                flush();
        }
        for (int i = 0; i < 100; i++)
        {
            int row = random.nextInt(rows);
            execute((i % 2 == 0 ? "DELETE" : "DELETE loc") + " FROM %s WHERE k = ? AND c = ?", row / 10, row % 10);
            places.remove(row);
            insert(random, places, random.nextInt(rows));
        }

        assertNearest(random, places);
        flush();
        assertNearest(random, places);
        compact();
        waitForCompactionsFinished();
        assertNearest(random, places);
    }

    private void insert(Random random, TreeMap<Integer, double[]> places, int row) throws Throwable
    {
        double[] place = randomPlace(random);
        places.put(row, place);
        execute("INSERT INTO %s (k, c, loc, v, w) VALUES (?, ?, ?, ?, ?)", row / 10, row % 10, GeoUtils.toPoint(place[0], place[1]), row % 2, row % 100);
    }

    // around some cities, on a grid, on the date line, at a pole or anywhere
    private static double[] randomPlace(Random random)
    {
        switch (random.nextInt(8))
        {
            case 0:
                return new double[]{ random.nextInt(11) - 5, random.nextInt(11) - 5 };
            case 1:
                return new double[]{ random.nextBoolean() ? 180 : -180, 20 * random.nextGaussian() };
            case 2:
                return new double[]{ 360 * random.nextDouble() - 180, random.nextBoolean() ? 90 : -90 };
            case 3:
                return new double[]{ 360 * random.nextDouble() - 180, 180 * random.nextDouble() - 90 };
            default:
                int city = random.nextInt(5);
                return new double[]{ 4 + city + 0.05 * random.nextGaussian(), 50 + city + 0.05 * random.nextGaussian() };
        }
    }

    private void assertNearest(Random random, TreeMap<Integer, double[]> places) throws Throwable
    {
        for (int i = 0; i < 40; i++)
        {
            double[] from = randomPlace(random);
            int limit = i % 4 == 0 ? 1000 : 1 + random.nextInt(50);
            assertNearest(places, from, limit, "", (row, distance) -> true);
            assertNearest(places, from, limit, "WHERE v = 1", (row, distance) -> row % 2 == 1);
            assertNearest(places, from, limit, "WHERE w = 7", (row, distance) -> row % 100 == 7);
            assertNearest(places, from, limit, "WHERE w = 7 AND v = 0", (row, distance) -> false);
            String circle = String.format("GEO_DISTANCE(loc, 'POINT(%s %s)') < 20000", from[0], from[1]);
            assertNearest(places, from, limit, "WHERE " + circle, (row, distance) -> distance < 20000);
            assertNearest(places, from, limit, "WHERE v = 0 AND " + circle, (row, distance) -> row % 2 == 0 && distance < 20000);
            String box = String.format("GEO_WITHIN_BOX(loc, 'POINT(%s %s)', 'POINT(%s %s)')", from[0], Math.max(-90, from[1] - 5), Math.min(180, from[0] + 5), from[1]);
            assertNearest(places, from, limit, "WHERE " + box, (row, distance) -> isBetween(places.get(row)[0], from[0], Math.min(180, from[0] + 5)) && isBetween(places.get(row)[1], Math.max(-90, from[1] - 5), from[1]));
            int k = random.nextInt(100);
            assertNearest(places, from, limit, "WHERE k = " + k, (row, distance) -> row / 10 == k);
            assertNearest(places, from, limit, "WHERE k = " + k + " AND c > 3 AND v = 1", (row, distance) -> row / 10 == k && row % 10 > 3 && row % 2 == 1);
        }
    }

    private static boolean isBetween(double value, double min, double max)
    {
        return value >= min && value <= max;
    }

    private interface Condition
    {
        boolean matches(int row, double distance);
    }

    /**
     * The rows returned have to match, be in order, and be as near as the nearest ones found without the index.
     */
    private void assertNearest(TreeMap<Integer, double[]> places, double[] from, int limit, String where, Condition condition) throws Throwable
    {
        List<Double> expected = new ArrayList<>();
        places.forEach((row, place) -> {
            double distance = GeoUtils.distance(from[0], from[1], place[0], place[1]);
            if (condition.matches(row, distance))
                expected.add(distance);
        });
        Collections.sort(expected);

        // both ways of planning a filter, too
        for (String options : where.isEmpty() ? new String[]{ "" } : new String[]{ "", FILTER_THEN_SORT, SORT_THEN_FILTER })
            assertNearest(places, from, limit, where, condition, expected, options);
    }

    private void assertNearest(TreeMap<Integer, double[]> places, double[] from, int limit, String where, Condition condition, List<Double> expected, String options) throws Throwable
    {
        UntypedResultSet result = execute("SELECT k, c, geo_distance(loc, geo_point(?, ?)) AS distance FROM %s " + where + " ORDER BY GEO_DISTANCE(loc, geo_point(?, ?)) LIMIT " + limit + options,
                                          from[0], from[1], from[0], from[1]);
        String description = String.format("%s from %s %s limit %s%s", where, from[0], from[1], limit, options);
        assertThat(result.size()).as(description).isEqualTo(Math.min(limit, expected.size()));
        Set<Integer> found = new HashSet<>();
        int i = 0;
        double last = 0;
        for (UntypedResultSet.Row row : result)
        {
            int key = 10 * row.getInt("k") + row.getInt("c");
            double[] place = places.get(key);
            assertThat(place).as(description).isNotNull();
            assertThat(found.add(key)).as(description).isTrue();
            double distance = row.getDouble("distance");
            assertThat(condition.matches(key, distance)).as(description).isTrue();
            assertThat(distance).as(description).isEqualTo(GeoUtils.distance(from[0], from[1], place[0], place[1]));
            assertThat(distance).as(description).isGreaterThanOrEqualTo(last);
            assertThat(distance).as(description).isBetween(expected.get(i) - METERS, expected.get(i) + METERS);
            last = distance;
            i++;
        }
    }

    @Test
    public void testPlannedWithFilter() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc 'PointType', v int, w int)");
        disableCompaction();
        String geo = createGeoIndex();
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        String w = createIndex("CREATE CUSTOM INDEX ON %s(w) USING 'StorageAttachedIndex'");
        Random random = new Random(8);
        for (int i = 0; i < 5000; i++)
            execute("INSERT INTO %s (k, loc, v, w) VALUES (?, ?, ?, ?)", i, GeoUtils.toPoint(4 + random.nextDouble(), 52 + random.nextDouble()), i % 2, i % 50);
        flush();

        // few rows are skipped to find the nearest ones, or very many
        String order = " ORDER BY GEO_DISTANCE(loc, 'POINT(4.5 52.5)') LIMIT ";
        assertThatPlanFor("SELECT k FROM %s WHERE v = 1" + order + 5, 5).uses(geo);
        assertThatPlanFor("SELECT k FROM %s WHERE w = 1" + order + 1, 1).usesAtLeast(w);
    }

    /**
     * Places close to the opposite side of the earth, whose haversines are all the same.
     */
    @Test
    public void testOppositeSideOfTheEarth() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, loc 'PointType', PRIMARY KEY (k, c))");
        createGeoIndex();
        // the farthest first
        double[] longitudes = { 180, 179.9999991, -179.999998, 179.99999, 179.9999 };
        for (int c = 0; c < longitudes.length; c++)
            execute("INSERT INTO %s (k, c, loc) VALUES (0, ?, ?)", c, GeoUtils.toPoint(longitudes[c], 0));
        beforeAndAfterFlush(() -> {
            for (String where : new String[]{ "", "WHERE k = 0" })
            {
                String nearest = "SELECT c FROM %s " + where + " ORDER BY GEO_DISTANCE(loc, 'POINT(0 0)') LIMIT ";
                assertRows(execute(nearest + 1), row(4));
                assertRows(execute(nearest + 4), row(4), row(3), row(2), row(1));
                assertRows(execute(nearest + 5), row(4), row(3), row(2), row(1), row(0));
            }
            assertRows(execute("SELECT c FROM %s WHERE GEO_WITHIN_BOX(loc, 'POINT(179.99999899 -1)', 'POINT(180 1)') ORDER BY GEO_DISTANCE(loc, 'POINT(0 0)') LIMIT 1"), row(1));
        });
    }

    /**
     * All of these places are equally far from the pole, with one row each or so many that they have a list of their own.
     */
    @Test
    public void testManyPlacesAtOneDistance() throws Throwable
    {
        testManyPlacesAtOneDistance(1000, 1);
        int lists = TermsReader.getMaxLazyPostingLists();
        TermsReader.setMaxLazyPostingLists(4);
        try
        {
            testManyPlacesAtOneDistance(10, 300);
        }
        finally
        {
            TermsReader.setMaxLazyPostingLists(lists);
        }
    }

    private void testManyPlacesAtOneDistance(int places, int rowsPerPlace) throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc 'PointType', v int)");
        disableCompaction();
        createGeoIndex();
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        for (int i = 0; i < places * rowsPerPlace; i++)
            execute("INSERT INTO %s (k, loc, v) VALUES (?, ?, ?)", i, GeoUtils.toPoint(i % places * 0.01, 0), i % 7);
        String order = " ORDER BY GEO_DISTANCE(loc, 'POINT(0 90)') LIMIT ";
        beforeAndAfterFlush(() -> {
            List<Integer> all = keys(execute("SELECT k FROM %s" + order + 1000));
            assertThat(new HashSet<>(all)).hasSize(1000);
            assertThat(keys(execute("SELECT k FROM %s" + order + 10))).isEqualTo(all.subList(0, 10));
            all.removeIf(k -> k % 7 != 3);
            for (String options : new String[]{ "", FILTER_THEN_SORT, SORT_THEN_FILTER })
                assertThat(keys(execute("SELECT k FROM %s WHERE v = 3" + order + 100 + options))).isEqualTo(all.subList(0, 100));
        });
    }

    private static List<Integer> keys(UntypedResultSet rows)
    {
        List<Integer> keys = new ArrayList<>();
        for (UntypedResultSet.Row row : rows)
            keys.add(row.getInt("k"));
        return keys;
    }

    @Test
    public void testManyRowsAtOnePlace() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, loc 'PointType', PRIMARY KEY (k, c))");
        disableCompaction();
        createGeoIndex();
        for (int i = 0; i < 1000; i++)
            execute("INSERT INTO %s (k, c, loc) VALUES (1, ?, '" + AMSTERDAM + "')", (i * 7) % 1000);
        execute("INSERT INTO %s (k, c, loc) VALUES (2, 0, '" + UTRECHT + "')");

        beforeAndAfterFlush(() -> {
            // the first ones in the order of the table
            assertRows(execute("SELECT k, c FROM %s ORDER BY GEO_DISTANCE(loc, '" + UTRECHT + "') LIMIT 4"), row(2, 0), row(1, 0), row(1, 1), row(1, 2));
            assertThat(execute("SELECT k, c FROM %s ORDER BY GEO_DISTANCE(loc, '" + PARIS + "') LIMIT 1000").size()).isEqualTo(1000);
        });
    }

    @Test
    public void testRowsWithoutAPlace() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, loc 'PointType', v int, PRIMARY KEY (k, c))");
        execute("INSERT INTO %s (k, c, loc, v) VALUES (0, 1, 'POINT(4 95)', 1)");
        createGeoIndex();
        createIndex("CREATE CUSTOM INDEX ON %s(v) USING 'StorageAttachedIndex'");
        execute("INSERT INTO %s (k, c, v) VALUES (0, 2, 1)");
        execute("INSERT INTO %s (k, c, loc, v) VALUES (0, 3, '" + PARIS + "', 1)");
        execute("INSERT INTO %s (k, c, loc, v) VALUES (0, 4, '" + UTRECHT + "', 1)");
        execute("DELETE loc FROM %s WHERE k = 0 AND c = 4");
        execute("INSERT INTO %s (k, c, loc, v) VALUES (0, 5, null, 1)");
        execute("INSERT INTO %s (k, c, loc, v) VALUES (0, 6, '" + UTRECHT + "', 1)");
        execute("INSERT INTO %s (k, c, loc, v) VALUES (0, 7, '" + UTRECHT + "', 1)");
        execute("UPDATE %s USING TTL 1 SET loc = '" + UTRECHT + "' WHERE k = 0 AND c = 7");
        // so many others that the rows of the filter and of the partition are read
        for (int i = 0; i < 3000; i++)
            execute("INSERT INTO %s (k, c, loc, v) VALUES (?, 0, '" + AMSTERDAM + "', 0)", 1 + i);
        Thread.sleep(1500);
        beforeAndAfterFlush(() -> {
            for (String options : new String[]{ "", FILTER_THEN_SORT, SORT_THEN_FILTER })
            {
                assertRows(execute("SELECT c FROM %s WHERE v = 1 ORDER BY GEO_DISTANCE(loc, '" + AMSTERDAM + "') ASC LIMIT 10" + options), row(6), row(3));
                assertRows(execute("SELECT c FROM %s WHERE k = 0 ORDER BY GEO_DISTANCE(loc, '" + AMSTERDAM + "') LIMIT 10" + options), row(6), row(3));
            }
            assertRows(execute("SELECT c FROM %s WHERE k = -1 ORDER BY GEO_DISTANCE(loc, '" + AMSTERDAM + "') LIMIT 10"));
        });
    }

    /**
     * So many rows that the index is used, which finds the nearer rows of the other partitions too.
     */
    @Test
    public void testLargePartition() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, loc 'PointType', PRIMARY KEY (k, c))");
        createGeoIndex();
        for (int i = 0; i < 1000; i++)
        {
            execute("INSERT INTO %s (k, c, loc) VALUES (0, ?, ?)", i, GeoUtils.toPoint(20 - i * 0.01, 0));
            execute("INSERT INTO %s (k, c, loc) VALUES (?, 0, ?)", 1 + i, GeoUtils.toPoint(i * 0.001, 0));
        }
        beforeAndAfterFlush(() -> assertRows(execute("SELECT k, c FROM %s WHERE k = 0 ORDER BY GEO_DISTANCE(loc, 'POINT(0 0)') LIMIT 3"), row(0, 999), row(0, 998), row(0, 997)));
    }

    @Test
    public void testPartitionWithStaticRow() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, s int static, loc 'PointType', PRIMARY KEY (k, c))");
        createGeoIndex();
        for (int k = 0; k < 1500; k++)
        {
            execute("INSERT INTO %s (k, c, s, loc) VALUES (?, 0, 1, '" + PARIS + "')", k);
            execute("INSERT INTO %s (k, c, loc) VALUES (?, 1, '" + UTRECHT + "')", k);
        }
        beforeAndAfterFlush(() -> assertRows(execute("SELECT k, c FROM %s WHERE k = 1 ORDER BY GEO_DISTANCE(loc, '" + AMSTERDAM + "') LIMIT 2"), row(1, 1), row(1, 0)));
    }

    @Test
    public void testPerPartitionLimit() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, loc 'PointType', PRIMARY KEY (k, c))");
        createGeoIndex();
        execute("INSERT INTO %s (k, c, loc) VALUES (1, 1, '" + AMSTERDAM + "')");
        execute("INSERT INTO %s (k, c, loc) VALUES (1, 2, '" + UTRECHT + "')");
        execute("INSERT INTO %s (k, c, loc) VALUES (2, 1, '" + PARIS + "')");
        beforeAndAfterFlush(() -> assertRows(execute("SELECT k, c FROM %s ORDER BY GEO_DISTANCE(loc, '" + AMSTERDAM + "') PER PARTITION LIMIT 1 LIMIT 2"), row(1, 1), row(2, 1)));
    }

    @Test
    public void testUpdates() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc 'PointType')");
        createGeoIndex();
        execute("INSERT INTO %s (k, loc) VALUES (1, '" + AMSTERDAM + "')");
        execute("INSERT INTO %s (k, loc) VALUES (2, '" + UTRECHT + "')");
        flush();
        execute("UPDATE %s SET loc = '" + PARIS + "' WHERE k = 1");
        beforeAndAfterFlush(() -> {
            assertRows(execute("SELECT k FROM %s ORDER BY GEO_DISTANCE(loc, '" + AMSTERDAM + "') LIMIT 2"), row(2), row(1));
            assertRows(execute("SELECT k FROM %s ORDER BY GEO_DISTANCE(loc, '" + AMSTERDAM + "') LIMIT 1"), row(2));
        });
    }

    /**
     * The paging of the other orderings doesn't apply, so a query returns its rows in one page, up to the usual limit.
     */
    @Test
    public void testWithDeepPagingEnabled() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc 'PointType')");
        createGeoIndex();
        for (int i = 0; i < 30; i++)
            execute("INSERT INTO %s (k, loc) VALUES (?, ?)", i, GeoUtils.toPoint(i, 0));

        String query = "SELECT k FROM %s ORDER BY GEO_DISTANCE(loc, 'POINT(0 0)')";
        try (WithProperties properties = new WithProperties().set(SAI_ENABLE_DEEP_PAGING, true))
        {
            ResultSet rows = executeNetWithPaging(query + " LIMIT 20", 5);
            assertThat(rows.getAvailableWithoutFetching()).isEqualTo(20);
            for (int i = 0; i < 20; i++)
                assertThat(rows.one().getInt("k")).isEqualTo(i);
            assertThatThrownBy(() -> executeNetWithPaging(query + " LIMIT 1001", 5)).hasMessageContaining("LIMIT");
        }
    }

    @Test
    public void testInvalidQueries() throws Throwable
    {
        createTable("CREATE TABLE %s (k int, c int, n int, loc 'PointType', home 'PointType' static, v vector<float, 2>, PRIMARY KEY (k, c))");
        String select = "SELECT k FROM %s ";
        assertInvalidMessage("requires the column to be indexed", select + "ORDER BY GEO_DISTANCE(loc, '" + AMSTERDAM + "') LIMIT 1");
        createGeoIndex();
        assertInvalidMessage("Descending GEO_DISTANCE ordering is not supported", select + "ORDER BY GEO_DISTANCE(loc, '" + AMSTERDAM + "') DESC LIMIT 1");
        assertInvalidMessage("ORDER BY GEO_DISTANCE is only supported on 'PointType' columns, and v has type vector<float, 2>", select + "ORDER BY GEO_DISTANCE(v, [1, 2]) LIMIT 1");
        assertInvalidMessage("ORDER BY GEO_DISTANCE is only supported on regular columns, and home is not one", select + "ORDER BY GEO_DISTANCE(home, '" + AMSTERDAM + "') LIMIT 1");
        assertInvalidMessage("got longitude 0.0 and latitude 91.0", select + "ORDER BY GEO_DISTANCE(loc, 'POINT(0 91)') LIMIT 1");
        assertInvalidMessage("Invalid null value for the point of GEO_DISTANCE on column loc", select + "ORDER BY GEO_DISTANCE(loc, ?) LIMIT 1", (Object) null);
        assertInvalidMessage("LIMIT", select + "ORDER BY GEO_DISTANCE(loc, '" + AMSTERDAM + "') LIMIT 1001");
        assertInvalidMessage("LIMIT", select + "ORDER BY GEO_DISTANCE(loc, '" + AMSTERDAM + "')");
        createIndex("CREATE INDEX ON %s (n) USING 'sai'");
        String distance = "GEO_DISTANCE(loc, '" + AMSTERDAM + "')";
        for (String order : List.of(distance + ", n", "n, " + distance, distance + ", c", distance + ", v ANN OF [1, 2]", distance + ", " + distance))
            assertInvalidMessage(StatementRestrictions.SCORED_ORDERING_WITH_OTHER_COLUMNS_MESSAGE, select + "ORDER BY " + order + " LIMIT 1");
        assertInvalidMessage("SAI based ordering on column loc of type", select + "ORDER BY n, loc LIMIT 1");
        assertInvalidMessage("score() can only be selected", "SELECT k, score() FROM %s ORDER BY " + distance + " LIMIT 1");
        for (String condition : List.of(distance + " < 5", "GEO_WITHIN_BOX(loc, 'POINT(1 1)', 'POINT(2 2)')"))
            assertInvalidThrow(SyntaxException.class, select + "WHERE NOT (" + condition + ") ALLOW FILTERING");
    }

    @Test
    public void testWithNegatedPattern() throws Throwable
    {
        createTable("CREATE TABLE %s (k int PRIMARY KEY, loc 'PointType', name text)");
        createGeoIndex();
        createIndex("CREATE INDEX ON %s (name) USING 'sai'");
        String insert = "INSERT INTO %s (k, loc, name) VALUES (?, ?, ?)";
        execute(insert, 1, GeoUtils.toPoint(0.01, 0), "abc");
        execute(insert, 2, GeoUtils.toPoint(0.02, 0), "bcd");
        execute(insert, 3, GeoUtils.toPoint(0.03, 0), null);
        execute(insert, 4, GeoUtils.toPoint(3, 0), "bcd");
        execute(insert, 5, null, "bcd");
        beforeAndAfterFlush(() -> {
            assertRowsIgnoringOrder(execute("SELECT k FROM %s WHERE GEO_DISTANCE(loc, 'POINT(0 0)') < 5000 AND NOT (name LIKE 'a%%')"), row(2), row(3));
            assertRows(execute("SELECT k FROM %s WHERE NOT (name LIKE 'a%%') ORDER BY GEO_DISTANCE(loc, 'POINT(0 0)') LIMIT 5"), row(2), row(3), row(4));
        });
    }
}
